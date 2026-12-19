package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/update"
)

// nodeupdate.go — P2-1: Hub-coordinated rolling upgrades of remote
// workers.
//
// For each eligible worker the coordinator:
//
//  1. pauses NEW assignments to it (serial turns wait in acquireSlot,
//     DAG auto-selection steers away, explicit pins defer);
//  2. sends update_coord "hold" so the worker rejects new RPCs on that
//     connection;
//  3. waits until EVERY busy signal is zero — hub-side pending RPCs and
//     turns, scheduler execution slots, active DAG tasks, and the
//     worker's own process-wide idle_status (turns/execs/approvals/
//     requests across ALL hub connections it serves, so multi-Hub
//     workers only report idle when truly drained everywhere);
//  4. sends update_coord "check" — the worker then runs its OWN
//     configured, signature-verified release pipeline (it never accepts
//     a URL, binary or command from the Hub) and switches through the
//     same journal/supervisor/rollback machinery as the Hub;
//  5. waits for the worker to reconnect and verifies the NEW hello
//     reports the target version BEFORE resuming scheduling on it.
//
// Safety rules: nodes that are offline, too old to report a version,
// update-incapable, locally disabled, already upgrading (another Hub
// may share the worker), or still busy at the deadline are DEFERRED
// with an explicit reason — never forced. A worker that attempts and
// fails (rolled back, timeout, unexpected version) FAILS the roll:
// remaining nodes are untouched and the caller aborts its own switch
// so the fleet never splits across a half-applied upgrade.

// NodeUpgradeOptions tunes one rolling-upgrade pass. Zero values get
// production defaults; drills shrink them.
type NodeUpgradeOptions struct {
	TargetVersion string
	// IdleTimeout bounds the per-node drain wait after "hold".
	IdleTimeout time.Duration
	// UpgradeTimeout bounds check+download+switch+reconnect per node.
	UpgradeTimeout time.Duration
	// PollInterval is the observation cadence.
	PollInterval time.Duration
	// Abort, when non-nil, is polled before every node and inside every
	// wait. A non-empty reason cancels the roll: the in-flight node is
	// released (its worker authorization dies pre-install; an install
	// already past the point of no return completes safely), remaining
	// nodes are never touched, and the caller sees ErrUpgradeAborted.
	Abort func(ctx context.Context) string
}

func (o *NodeUpgradeOptions) withDefaults() {
	if o.IdleTimeout <= 0 {
		o.IdleTimeout = 10 * time.Minute
	}
	if o.UpgradeTimeout <= 0 {
		o.UpgradeTimeout = 20 * time.Minute
	}
	if o.PollInterval <= 0 {
		o.PollInterval = 2 * time.Second
	}
}

// NodeUpgradeReport is the per-node outcome of one roll.
type NodeUpgradeReport struct {
	NodeID  string `json:"node_id"`
	Outcome string `json:"outcome"` // upgraded | deferred | skipped | failed
	Detail  string `json:"detail"`
}

// inProgressUpdateStates are worker update phases that mean an upgrade
// is actively coordinated — by THIS hub's roll or another hub sharing
// the worker. Hubs must defer new assignments and further rolls rather
// than issue a second concurrent upgrade attempt. "ready" counts: the
// worker only reports it while a live install authorization exists.
var inProgressUpdateStates = map[string]bool{
	node.UpdatePhaseHeld:        true,
	node.UpdatePhaseChecking:    true,
	node.UpdatePhaseDownloading: true,
	node.UpdatePhaseReady:       true,
	node.UpdatePhaseSwitching:   true,
}

// RollNodeUpgrade coordinates a rolling upgrade of every eligible
// remote worker to TargetVersion. The Hub itself is NOT touched here —
// callers run this BEFORE their own switch so workers always land
// first. Returns per-node reports; a worker upgrade FAILURE aborts the
// roll with an error after releasing that node's pause.
func (s *Scheduler) RollNodeUpgrade(ctx context.Context, opts NodeUpgradeOptions) ([]NodeUpgradeReport, error) {
	opts.withDefaults()
	nm := s.getNodeMgr()
	if nm == nil {
		return nil, nil // no workers configured — nothing to roll
	}
	target := strings.TrimPrefix(strings.TrimSpace(opts.TargetVersion), "v")
	if target == "" {
		return nil, errors.New("roll upgrade: empty target version")
	}

	infos := remoteNodeInfos(nm)
	reports := make([]NodeUpgradeReport, 0, len(infos))
	for i, info := range infos {
		if reason := opts.abortReason(ctx); reason != "" {
			reports = append(reports, NodeUpgradeReport{
				NodeID: info.ID, Outcome: "aborted", Detail: reason,
			})
			for _, rest := range infos[i+1:] {
				reports = append(reports, NodeUpgradeReport{
					NodeID: rest.ID, Outcome: "aborted", Detail: "roll cancelled before this node",
				})
			}
			return reports, fmt.Errorf("%w: %s", update.ErrUpgradeAborted, reason)
		}
		rep := s.rollOneNode(ctx, nm, info, target, &opts)
		reports = append(reports, rep)
		if rep.Outcome == "failed" {
			return reports, fmt.Errorf("worker %s upgrade failed: %s", rep.NodeID, rep.Detail)
		}
		if rep.Outcome == "aborted" {
			for _, rest := range infos[i+1:] {
				reports = append(reports, NodeUpgradeReport{
					NodeID: rest.ID, Outcome: "aborted", Detail: "roll cancelled before this node",
				})
			}
			return reports, fmt.Errorf("%w: %s", update.ErrUpgradeAborted, rep.Detail)
		}
		if ctx.Err() != nil {
			return reports, ctx.Err()
		}
	}
	return reports, nil
}

// abortReason evaluates the caller's cancel predicate; empty means go
// on. A nil Abort never cancels.
func (o *NodeUpgradeOptions) abortReason(ctx context.Context) string {
	if o.Abort == nil {
		return ""
	}
	return o.Abort(ctx)
}

// remoteNodeInfos lists remote (non-local) nodes sorted by id.
func remoteNodeInfos(nm *node.Manager) []node.NodeInfo {
	infos := nm.ListNodes()
	out := make([]node.NodeInfo, 0, len(infos))
	for _, info := range infos {
		if !info.IsLocal {
			out = append(out, info)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// LaggingCapableNodes returns online remote workers that support coordinated
// upgrades, have auto-update enabled locally, are not already mid-upgrade,
// and run a semver strictly older than target.
func (s *Scheduler) LaggingCapableNodes(target string) []node.NodeInfo {
	nm := s.getNodeMgr()
	if nm == nil {
		return nil
	}
	target = strings.TrimPrefix(strings.TrimSpace(target), "v")
	if target == "" {
		return nil
	}
	if _, err := update.ParseSemver(target); err != nil {
		return nil
	}
	var out []node.NodeInfo
	for _, info := range remoteNodeInfos(nm) {
		if !info.Online || !info.Update.Capable || !info.Update.Enabled {
			continue
		}
		if inProgressUpdateStates[info.Update.State] {
			continue
		}
		cmp, err := update.CompareSemver(info.Version, target)
		if err != nil || cmp >= 0 {
			continue
		}
		out = append(out, info)
	}
	return out
}

// rollOneNode runs the pause → hold → drain → check → verify cycle for
// a single worker. Deferred/skipped outcomes return without touching
// scheduling; only attempted nodes pause.
func (s *Scheduler) rollOneNode(ctx context.Context, nm *node.Manager, info node.NodeInfo, target string, opts *NodeUpgradeOptions) NodeUpgradeReport {
	id := info.ID
	rep := NodeUpgradeReport{NodeID: id}

	// --- candidacy gate: defer with an explicit reason, never force ---
	switch {
	case !info.Online:
		rep.Outcome, rep.Detail = "deferred", "worker offline"
		return rep
	case strings.TrimSpace(info.Version) == "":
		rep.Outcome, rep.Detail = "deferred", "worker too old: hello carries no version"
		return rep
	case !info.Update.Capable:
		rep.Outcome, rep.Detail = "deferred", "worker lacks update capability (old protocol)"
		return rep
	case !info.Update.Enabled:
		rep.Outcome, rep.Detail = "deferred", "worker auto-update disabled locally"
		return rep
	case inProgressUpdateStates[info.Update.State]:
		rep.Outcome, rep.Detail = "deferred", fmt.Sprintf("worker update already in progress (%s)", info.Update.State)
		return rep
	}
	cmp, err := update.CompareSemver(info.Version, target)
	if err != nil {
		rep.Outcome, rep.Detail = "deferred", fmt.Sprintf("unparseable worker version %q", info.Version)
		return rep
	}
	if cmp >= 0 {
		rep.Outcome, rep.Detail = "skipped", fmt.Sprintf("already at %s", info.Version)
		return rep
	}

	// --- attempt: pause NEW assignments, then hold the connection ---
	attemptID := fmt.Sprintf("roll-%d-%s", time.Now().UnixNano(), id)
	reason := fmt.Sprintf("协调升级 %s → %s", info.Version, target)
	s.PauseNode(id, reason)
	paused := true
	finish := func() {
		if paused {
			s.UnpauseNode(id)
			paused = false
		}
	}
	defer finish()

	if err := nm.SendUpdateCoord(id, node.UpdateCoordPayload{
		AttemptID: attemptID, Action: node.UpdateCoordHold, Version: target,
	}); err != nil {
		rep.Outcome, rep.Detail = "deferred", "hold failed: "+err.Error()
		return rep
	}

	// --- drain: every busy signal must reach zero AND the worker must
	// confirm it actually holds this connection ---
	drained, abortWhy := s.waitNodeDrained(ctx, nm, id, opts.IdleTimeout, opts.PollInterval, opts.abortReason)
	if !drained {
		_ = nm.SendUpdateCoord(id, node.UpdateCoordPayload{AttemptID: attemptID, Action: node.UpdateCoordRelease})
		if abortWhy != "" {
			rep.Outcome, rep.Detail = "aborted", abortWhy
			return rep
		}
		if ctx.Err() != nil {
			rep.Outcome, rep.Detail = "deferred", "drain aborted: "+ctx.Err().Error()
			return rep
		}
		rep.Outcome, rep.Detail = "deferred", fmt.Sprintf("still busy after %s drain window", opts.IdleTimeout)
		return rep
	}

	// --- trigger the worker's own verified pipeline. The deadline bounds
	// the install authorization the worker grants: past it the worker
	// must not install even if this Hub dies mid-roll. ---
	if err := nm.SendUpdateCoord(id, node.UpdateCoordPayload{
		AttemptID: attemptID, Action: node.UpdateCoordCheck, Version: target,
		DeadlineUnix: time.Now().Add(opts.UpgradeTimeout + 5*time.Minute).Unix(),
	}); err != nil {
		_ = nm.SendUpdateCoord(id, node.UpdateCoordPayload{AttemptID: attemptID, Action: node.UpdateCoordRelease})
		rep.Outcome, rep.Detail = "deferred", "check trigger failed: "+err.Error()
		return rep
	}
	// The drain is proven and the install trigger accepted: THIS
	// connection generation's disconnect is now the planned restart.
	// markNodeSwitching only records it while the node stays paused.
	s.markNodeSwitching(id, info.ConnID)

	// --- verify: reconnect must hello the TARGET version, prove the
	// health window committed (no hold left) and answer RPCs ---
	outcome, detail := s.waitNodeUpgraded(ctx, nm, id, target, opts.UpgradeTimeout, opts.PollInterval, opts.abortReason)
	if outcome != "upgraded" {
		// The worker may still be connected on the old version with its
		// hold flag set — release it so scheduling can resume. On a
		// successful switch the old connection is already gone and this
		// is a harmless no-op (ErrNodeOffline).
		_ = nm.SendUpdateCoord(id, node.UpdateCoordPayload{AttemptID: attemptID, Action: node.UpdateCoordRelease})
	}
	rep.Outcome, rep.Detail = outcome, detail
	return rep
}

// waitNodeDrained polls until the node shows zero in-flight work on
// every signal the Hub can observe AND the worker confirms the hold is
// engaged. drained=true means proceed; drained=false with a non-empty
// abortReason means the caller's Abort predicate fired — timeout and
// context cancellation return an empty reason so the caller reports
// them as ordinary deferrals.
func (s *Scheduler) waitNodeDrained(ctx context.Context, nm *node.Manager, nodeID string, timeout, poll time.Duration, abort func(context.Context) string) (drained bool, abortReason string) {
	deadline := time.Now().Add(timeout)
	for {
		st := s.nodeBusy(ctx, nm, nodeID)
		if !st.busy && st.online && st.held {
			return true, ""
		}
		if reason := abort(ctx); reason != "" {
			return false, reason
		}
		if time.Now().After(deadline) {
			return false, ""
		}
		select {
		case <-ctx.Done():
			return false, ""
		case <-time.After(poll):
		}
	}
}

// nodeDrainState aggregates every Hub-observable drain signal for one
// node: pending RPC envelopes + active turns (hub side), scheduler
// execution slots, active DAG tasks, the worker's own process-wide
// idle_status (which covers sibling hub connections too), and whether
// the worker confirmed the hold is engaged. online=false means the node
// is currently disconnected — treated as not-drained here because the
// hold cannot be confirmed.
type nodeDrainState struct {
	busy, online, held bool
}

func (s *Scheduler) nodeBusy(ctx context.Context, nm *node.Manager, nodeID string) nodeDrainState {
	var st nodeDrainState
	for _, info := range nm.ListNodes() {
		if info.ID == nodeID {
			st.online = info.Online
			break
		}
	}
	if !st.online {
		st.busy = true
		return st
	}
	if n, ok := nm.RemoteInFlight(nodeID); ok && n > 0 {
		st.busy = true
		return st
	}
	s.semMu.Lock()
	slots := s.activeSlotsByNode[nodeID]
	s.semMu.Unlock()
	if slots > 0 {
		st.busy = true
		return st
	}
	// A failed DAG count means idle CANNOT be confirmed — fail closed,
	// never treat an unverifiable node as drained.
	n, err := s.store.CountActiveDagTasksForNode(ctx, nodeID)
	if err != nil || n > 0 {
		st.busy = true
		return st
	}
	if resp, ok := nm.NodeIdleStatus(ctx, nodeID); ok {
		st.held = resp.Held || resp.UpdateHold
		if resp.Busy {
			st.busy = true
		}
		return st
	}
	// Online but idle_status unanswered: cannot confirm drain OR hold.
	st.busy = true
	return st
}

// waitNodeUpgraded polls until the worker reconnects hello-ing the
// target version AND proves it can actually serve work: the new
// connection must answer idle_status with NO hold left — a worker still
// inside its post-upgrade health window answers RPCs but rejects
// business traffic, so version+RPC alone is not readiness. Worker-
// reported failure/deferred phases end the wait early; the Abort
// predicate ends it as "aborted".
func (s *Scheduler) waitNodeUpgraded(ctx context.Context, nm *node.Manager, nodeID, target string, timeout, poll time.Duration, abort func(context.Context) string) (outcome, detail string) {
	deadline := time.Now().Add(timeout)
	for {
		var info *node.NodeInfo
		for _, cand := range nm.ListNodes() {
			if cand.ID == nodeID {
				cp := cand
				info = &cp
				break
			}
		}
		if info != nil && info.Online {
			// Version strings carry the release "v" prefix while the
			// roll target is normalized — compare by semver precedence.
			if cmp, cerr := update.CompareSemver(info.Version, target); cerr == nil && cmp == 0 {
				// Readiness = answers RPC AND no hold of any kind is
				// still engaged (coord hold, per-worker update hold or
				// the post-upgrade health window). A held worker would
				// hand every new assignment a node_held rejection.
				if resp, ok := nm.NodeIdleStatus(ctx, nodeID); ok && !resp.Held && !resp.UpdateHold {
					return "upgraded", fmt.Sprintf("%s → %s verified on reconnect", nodeID, target)
				}
			}
			switch info.Update.State {
			case node.UpdatePhaseFailed:
				return "failed", info.Update.Detail
			case node.UpdatePhaseDeferred:
				return "deferred", info.Update.Detail
			}
		}
		if reason := abort(ctx); reason != "" {
			return "aborted", reason
		}
		if time.Now().After(deadline) {
			return "failed", fmt.Sprintf("no reconnect at version %s within %s", target, timeout)
		}
		select {
		case <-ctx.Done():
			return "failed", "upgrade wait cancelled: " + ctx.Err().Error()
		case <-time.After(poll):
		}
	}
}
