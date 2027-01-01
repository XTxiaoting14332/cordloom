package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"cordloom/internal/node"
	"cordloom/internal/store"
)

// P2-3 cross-node task assignment. Every DAG task gets a persisted node
// decision (assigned_node + reason + capability snapshot + lease) before
// its turn starts. Selection is deterministic:
//
//   - node_hint ""      → pinned to the thread's bound node (workspace
//     locality: the parent workspace, its git repo, approvals, and
//     verification all live there).
//   - node_hint "<id>"  → explicit pin; the node must be online and
//     capable or the task fails — never silently rerouted.
//   - node_hint "auto"  → allocator: online + capable nodes only, the
//     workspace node wins when capable, otherwise least-loaded by
//     (active slots, active DAG tasks, node id).
//
// Capability gates: the agent's runtime must be reported by the node;
// remote nodes must declare the workspace-task RPC capability (old
// workers report nothing → excluded, never downgraded onto the Hub).
// The local Hub node always qualifies for its own runtimes/workspace.

// dagAutoNodeHint is the dispatch-spec marker requesting allocator
// selection instead of the thread-bound node.
const dagAutoNodeHint = "auto"

// errNodePaused marks an assignment decision deferred because the chosen
// node is paused for a coordinated upgrade. It is NOT a task failure:
// the engine requeues the claim and retries once the node resumes.
var errNodePaused = errors.New("execution node paused for upgrade")

// normalizeNodeHint canonicalizes the dispatch node hint. "" and
// "auto" (case-insensitive) are keywords; anything else is an explicit
// node id kept verbatim — capability checks at assign time produce the
// authoritative accept/reject.
func normalizeNodeHint(h string) string {
	h = strings.TrimSpace(h)
	if strings.EqualFold(h, dagAutoNodeHint) {
		return dagAutoNodeHint
	}
	return h
}

// dagAssignment is the persisted outcome of one node-selection decision.
type dagAssignment struct {
	nodeID   string
	reason   string
	snapshot string
}

// nodeCandidate is one online node evaluated for a task.
type nodeCandidate struct {
	info       node.NodeInfo
	activeSlot int
	activeDag  int
	// paused marks a node temporarily excluded from NEW assignments
	// (coordinated rolling upgrade). In-flight work is unaffected.
	paused bool
}

// assignDagTaskNode resolves the execution node for a ready DAG task.
// It never picks a node that cannot serve the task: missing runtime,
// missing workspace-task RPC on a remote node, or an offline node all
// produce an error (the task fails with an explicit reason surfaced to
// the coordinator) rather than a silent wrong-node execution.
//
// hasWriteDeps marks tasks whose dependency closure contains a write
// task: their file-level artifacts exist only as branches in the
// workspace node's repository, so no foreign node can prove it holds
// the same result SHAs — such tasks are confined to the workspace node
// regardless of hint ('auto' collapses to it, an explicit foreign pin
// is rejected).
func (s *Scheduler) assignDagTaskNode(ctx context.Context, th store.Thread, t store.DagTask, agent store.Agent, hasWriteDeps bool) (dagAssignment, error) {
	bound := node.NormalizeNodeID(th.NodeID)
	hint := strings.TrimSpace(t.NodeHint)

	cands, err := s.dagNodeCandidates(ctx)
	if err != nil {
		return dagAssignment{}, err
	}
	byID := make(map[string]*nodeCandidate, len(cands))
	for i := range cands {
		byID[cands[i].info.ID] = &cands[i]
	}

	pick := func(id, reason string) (dagAssignment, error) {
		c := byID[id]
		if c == nil {
			return dagAssignment{}, fmt.Errorf("node %s is not online", id)
		}
		if c.paused {
			return dagAssignment{}, fmt.Errorf("%w: %s", errNodePaused, id)
		}
		if err := checkDagNodeCapability(c.info, t, agent, bound); err != nil {
			return dagAssignment{}, fmt.Errorf("node %s cannot run task %s: %w", id, t.ID, err)
		}
		snap, _ := json.Marshal(c.info)
		return dagAssignment{nodeID: id, reason: reason, snapshot: string(snap)}, nil
	}

	switch {
	case hint != "" && hint != dagAutoNodeHint:
		// Explicit pin: no fallback — a wrong-node silent reroute is
		// worse than a clear failure. A pin to a foreign node is also
		// rejected up front when the task needs write-dependency file
		// artifacts that only exist in the workspace node's repo.
		if hasWriteDeps && hint != bound {
			return dagAssignment{}, fmt.Errorf("task %s depends on write tasks whose result branches only exist on workspace node %s; pin it there or use \"auto\"", t.ID, bound)
		}
		return pick(hint, "explicit:"+hint)
	case hint == "":
		// Thread-bound default: the workspace node is authoritative.
		return pick(bound, "thread_bound:"+bound)
	default:
		// "auto": write-dependency tasks collapse to the workspace node —
		// no other node can prove it holds the same result SHAs.
		if hasWriteDeps {
			if _, held := s.nodeSchedulingHeld(bound); held {
				return dagAssignment{}, fmt.Errorf("%w: %s", errNodePaused, bound)
			}
			return pick(bound, "auto:write_deps_workspace:"+bound)
		}
		// "auto": workspace node first when capable, else least-loaded.
		// Paused nodes are skipped — work migrates to surviving nodes
		// for the duration of a coordinated upgrade.
		if c := byID[bound]; c != nil && !c.paused && checkDagNodeCapability(c.info, t, agent, bound) == nil {
			snap, _ := json.Marshal(c.info)
			return dagAssignment{nodeID: bound, reason: "auto:workspace_node", snapshot: string(snap)}, nil
		}
		var best *nodeCandidate
		sawPaused := false
		for i := range cands {
			c := &cands[i]
			if err := checkDagNodeCapability(c.info, t, agent, bound); err != nil {
				continue
			}
			if c.paused {
				sawPaused = true
				continue
			}
			if best == nil || lessLoaded(c, best) {
				best = c
			}
		}
		if best == nil {
			if sawPaused {
				return dagAssignment{}, fmt.Errorf("%w: all capable nodes paused for upgrade", errNodePaused)
			}
			return dagAssignment{}, fmt.Errorf("no online node can run task %s (runtime %q, access %s)", t.ID, agent.Runtime, t.Access)
		}
		return pick(best.info.ID, "auto:least_loaded:"+best.info.ID)
	}
}

// lessLoaded orders candidates deterministically: fewer active slots,
// then fewer in-flight DAG tasks, then stable node id.
func lessLoaded(a, b *nodeCandidate) bool {
	if a.activeSlot != b.activeSlot {
		return a.activeSlot < b.activeSlot
	}
	if a.activeDag != b.activeDag {
		return a.activeDag < b.activeDag
	}
	return a.info.ID < b.info.ID
}

// checkDagNodeCapability reports whether a node can execute the task:
// the agent runtime must be advertised, remote nodes must declare the
// workspace-task RPC capability (old workers send none → excluded), and
// WRITE tasks are restricted to the workspace node — their result
// branches are merged by graph integration on that node, so a branch
// committed on a foreign node could never be integrated. The local Hub
// node always qualifies for its own runtimes/workspace.
func checkDagNodeCapability(info node.NodeInfo, t store.DagTask, agent store.Agent, bound string) error {
	if t.Access == "write" && info.ID != bound {
		return fmt.Errorf("write tasks must run on the workspace node %s (task branches integrate there)", bound)
	}
	rt := strings.TrimSpace(agent.Runtime)
	if rt != "" {
		found := false
		for _, r := range info.Runtimes {
			if r == rt {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("runtime %q not advertised", rt)
		}
	}
	if !info.IsLocal && !info.Capabilities.WorkspaceTaskRPC {
		return fmt.Errorf("worker protocol lacks workspace task RPC (protocol_version=%d)", info.ProtocolVersion)
	}
	return nil
}

// dagMaxNodeMigrations bounds how many times a claimed-but-unstarted read
// task may be requeued after its node disappears. Past the cap the task
// goes to awaiting_human instead of bouncing between nodes forever.
const dagMaxNodeMigrations = 3

// dagSnapshotConnID extracts the connection generation recorded in a
// task's persisted capability snapshot. Empty means the snapshot is
// absent or predates connection tagging — callers treat that as
// "unprovable" and freeze conservatively.
func dagSnapshotConnID(snapshot string) string {
	var info node.NodeInfo
	if json.Unmarshal([]byte(snapshot), &info) != nil {
		return ""
	}
	return info.ConnID
}

// handleNodeOffline freezes DAG tasks that were claimed by the dead
// connection connID of nodeID. The connID generation check is what makes
// a late callback safe: if the node already reconnected and received new
// claims, only tasks whose snapshot proves they belonged to the dead
// connection are touched — tasks claimed on the new connection are left
// alone. Semantics:
//
//   - 'running': the turn may be in flight on the lost node — possibly
//     with remote side effects — so the task becomes outcome_unknown,
//     its run row is frozen the same way, and the parent thread is
//     parked in outcome_unknown (auto-scheduling pauses; !confirm /
//     !retry / !reset are the recovery path). Never auto-migrated.
//   - 'assigned': the claim exists but StartDagTask (and therefore the
//     remote turn) has not run yet — nothing was delivered. Read tasks
//     are requeued to 'pending' for reassignment on a surviving node,
//     attempt-capped. Write tasks are NOT auto-requeued even at this
//     stage — conservatively they go to awaiting_human so a human
//     confirms no worktree/branch was left behind on the dead node.
//
// Terminal tasks are untouched (guarded updates). Live engines are
// woken so dependency re-evaluation observes the new statuses.
func (s *Scheduler) handleNodeOffline(nodeID, connID string) {
	// Only the MARKED planned restart is exempt: the roll confirmed the
	// drain (zero in-flight on every signal) and the worker accepted the
	// install trigger before this connection generation was recorded.
	// A paused node that drops ANY OTHER way — crash, network failure,
	// an unexpected second connection — still runs the full
	// outcome_unknown protection below.
	if s.nodeExpectedRestart(nodeID, connID) {
		s.logger.Info("node disconnect ignored: planned upgrade restart",
			"component", "scheduler", "node_id", nodeID, "conn_id", connID)
		return
	}
	ctx := context.Background()
	tasks, err := s.store.ListDagTasksForNode(ctx, nodeID)
	if err != nil {
		s.logger.Warn("dag node-loss scan failed",
			"component", "scheduler", "node_id", nodeID, "err", err)
		return
	}
	frozenThreads := make(map[string]map[string]bool)
	for _, t := range tasks {
		if cid := dagSnapshotConnID(t.NodeSnapshot); cid != "" && cid != connID {
			// Claimed on a different (newer) connection — not ours to freeze.
			continue
		}
		reason := fmt.Sprintf("execution node %s (connection %s) disconnected", nodeID, connID)
		switch t.Status {
		case "running", "in_review":
			if err := s.store.SetDagTaskNodeOutcome(ctx, t.GraphID, t.ID,
				"outcome_unknown", reason+" while task was running"); err != nil && !errors.Is(err, store.ErrConflict) {
				s.logger.Warn("dag node-loss outcome update failed",
					"component", "scheduler", "graph_id", t.GraphID, "task_id", t.ID, "err", err)
				continue
			}
			if err := s.store.MarkDagRunOutcomeUnknown(ctx, t.RunID, reason, "node", nodeID, connID); err != nil {
				s.logger.Warn("dag node-loss run freeze failed",
					"component", "scheduler", "graph_id", t.GraphID, "task_id", t.ID, "err", err)
			}
			if frozenThreads[t.ThreadID] == nil {
				frozenThreads[t.ThreadID] = make(map[string]bool)
			}
			frozenThreads[t.ThreadID][t.GraphID] = true
		case "assigned":
			if t.Access == "read" && t.MigrateTries < dagMaxNodeMigrations {
				if err := s.store.RequeueDagTaskNode(ctx, t.GraphID, t.ID); err != nil && !errors.Is(err, store.ErrConflict) {
					s.logger.Warn("dag node-loss requeue failed",
						"component", "scheduler", "graph_id", t.GraphID, "task_id", t.ID, "err", err)
				}
			} else {
				// Write tasks and over-cap read tasks wait for a human:
				// a write task may have left a branch/worktree on the
				// dead node that must be inspected before re-dispatch.
				if err := s.store.SetDagTaskNodeOutcome(ctx, t.GraphID, t.ID,
					"awaiting_human", reason+" before task started (access="+t.Access+")"); err != nil && !errors.Is(err, store.ErrConflict) {
					s.logger.Warn("dag node-loss outcome update failed",
						"component", "scheduler", "graph_id", t.GraphID, "task_id", t.ID, "err", err)
				}
			}
		}
	}
	for threadID, gids := range frozenThreads {
		refs := make([]string, 0, len(gids))
		for gid := range gids {
			refs = append(refs, gid)
		}
		sort.Strings(refs)
		s.freezeThreadForUnknownOutcome(threadID, nodeID, connID, refs)
	}
	s.wakeDagEngines()
}

// freezeThreadForUnknownOutcome parks a thread in outcome_unknown after
// its DAG graph lost in-flight work — identical semantics to a serial
// turn whose remote result was never observed: auto-scheduling stops,
// the aggregation summary still lands for forensics, and the freeze
// marker lets automatic node-reconnect recovery resume it once every
// implicated node is back (a human !confirm/!retry/!reset or WebUI
// action still works and takes precedence).
func (s *Scheduler) freezeThreadForUnknownOutcome(threadID, nodeID, connID string, graphIDs []string) {
	ctx := context.Background()
	th, err := s.store.GetThread(ctx, threadID)
	if err != nil {
		return
	}
	switch th.Status {
	case "open", "waiting_human", "paused":
	default:
		return // done/stopped/already-frozen threads need no transition
	}
	// The dead connection id is the lost generation: automatic recovery
	// only fires once the node is back on a NEWER connection. The graph
	// ids pin recovery to exactly the graphs that lost in-flight work.
	kind, ref := "", ""
	if len(graphIDs) > 0 {
		kind, ref = "graphs", strings.Join(graphIDs, ",")
	}
	if err := s.store.MarkThreadOutcomeUnknown(ctx, threadID, "node", nodeID, connID, kind, ref); err != nil {
		s.logger.Warn("dag node-loss thread freeze failed",
			"component", "scheduler", "thread_id", threadID, "err", err)
		return
	}
	if m := s.getMessenger(); m != nil {
		_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("⚠️ 任务图执行期间执行节点 `%s` 断开连接，任务结果未知（`outcome_unknown`），已暂停自动调度；执行节点恢复连接后将自动解除保护并唤醒派发者核对进度继续。也可发送 `!confirm`（标记已生效并继续）或 `!reset` 后重新派发，或在 WebUI 处理。", nodeID))
	}
	// Rescan immediately: a worker that reconnected while this freeze was
	// being persisted already fired its online callback before the marker
	// existed, and the engine's own unregister rescan may have run even
	// earlier — without this the thread could wait forever for an event
	// that already happened. Nodes still down simply skip inside.
	s.ResumeOutcomeUnknownThreads(ctx)
}

// NodeLoadInfo is the per-node load snapshot exposed to the WebUI:
// execution slots held, in-flight DAG tasks claimed by the node, and
// serial turns currently queued for a slot on it.
type NodeLoadInfo struct {
	NodeID         string `json:"node_id"`
	ActiveSlots    int    `json:"active_slots"`
	ActiveDagTasks int    `json:"active_dag_tasks"`
	WaitingTurns   int    `json:"waiting_turns"`
}

// NodeLoadSnapshot reports load for every node the Hub knows about
// (online or not) so the WebUI can render capacity even for offline
// workers. Store failures degrade to zero counts rather than failing
// the whole observability call.
func (s *Scheduler) NodeLoadSnapshot(ctx context.Context) ([]NodeLoadInfo, error) {
	var ids []string
	if nm := s.getNodeMgr(); nm != nil {
		for _, info := range nm.ListNodes() {
			ids = append(ids, info.ID)
		}
	} else {
		ids = []string{node.LocalNodeID}
	}
	sort.Strings(ids)

	s.semMu.Lock()
	slots := make(map[string]int, len(s.activeSlotsByNode))
	for k, v := range s.activeSlotsByNode {
		slots[k] = v
	}
	s.semMu.Unlock()

	// Waiting turns: threads parked on the per-node execution slot are
	// queued for their bound node. Approval waits share waitReason but
	// are not slot queue depth, so only the slot message counts.
	s.mu.Lock()
	var waitingIDs []string
	for tid, tc := range s.threads {
		if strings.HasPrefix(tc.waitReason, "正在等待同一节点") {
			waitingIDs = append(waitingIDs, tid)
		}
	}
	s.mu.Unlock()
	waiting := make(map[string]int)
	for _, tid := range waitingIDs {
		if th, err := s.store.GetThread(ctx, tid); err == nil {
			waiting[node.NormalizeNodeID(th.NodeID)]++
		}
	}

	out := make([]NodeLoadInfo, 0, len(ids))
	for _, id := range ids {
		li := NodeLoadInfo{NodeID: id, ActiveSlots: slots[id], WaitingTurns: waiting[id]}
		if n, err := s.store.CountActiveDagTasksForNode(ctx, id); err == nil {
			li.ActiveDagTasks = n
		}
		out = append(out, li)
	}
	return out, nil
}

// wakeDagEngines nudges every live task-graph engine so dependency
// re-evaluation and scheduling observe freshly persisted task states
// without waiting for the poll interval.
func (s *Scheduler) wakeDagEngines() {
	s.mu.Lock()
	engines := make([]*dagEngine, 0, len(s.dagEngines))
	for _, e := range s.dagEngines {
		engines = append(engines, e)
	}
	s.mu.Unlock()
	for _, e := range engines {
		select {
		case e.finished <- struct{}{}:
		default:
		}
	}
}

// dagNodeCandidates enumerates online execution nodes with their current
// load signals. Without a node manager (single-process tests) the Hub
// local node is the only candidate, synthesized from scheduler state.
func (s *Scheduler) dagNodeCandidates(ctx context.Context) ([]nodeCandidate, error) {
	var infos []node.NodeInfo
	if nm := s.getNodeMgr(); nm != nil {
		infos = nm.ListNodes()
	} else {
		// No remote workers: synthesize the local candidate. Runtime
		// advertisement mirrors runtimeForNode's local fallback — every
		// configured runtime is considered available.
		rts := make([]string, 0, len(s.runtimes))
		for k := range s.runtimes {
			rts = append(rts, k)
		}
		sort.Strings(rts)
		infos = []node.NodeInfo{{
			ID:              node.LocalNodeID,
			Name:            "local",
			Runtimes:        rts,
			Online:          true,
			IsLocal:         true,
			ProtocolVersion: node.NodeProtocolVersion,
			Capabilities: node.NodeCapabilities{
				WorkspaceTaskRPC: s.getWSMgr() != nil,
				VerifyExec:       true,
			},
		}}
	}

	s.semMu.Lock()
	slots := make(map[string]int, len(s.activeSlotsByNode))
	for k, v := range s.activeSlotsByNode {
		slots[k] = v
	}
	s.semMu.Unlock()

	out := make([]nodeCandidate, 0, len(infos))
	for _, info := range infos {
		if !info.Online {
			continue
		}
		_, paused := s.nodePausedReason(info.ID)
		if !paused {
			// A worker mid-roll under ANOTHER hub's coordination
			// reports its phase; treat it like a pause so this hub's
			// DAG work also steers away until it recovers.
			paused = inProgressUpdateStates[info.Update.State]
		}
		c := nodeCandidate{info: info, activeSlot: slots[info.ID], paused: paused}
		if n, err := s.store.CountActiveDagTasksForNode(ctx, info.ID); err == nil {
			c.activeDag = n
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].info.ID < out[j].info.ID })
	return out, nil
}
