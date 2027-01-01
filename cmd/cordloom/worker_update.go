package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/user"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cordloom/internal/config"
	"cordloom/internal/node"
	"cordloom/internal/store"
	"cordloom/internal/update"
	"cordloom/internal/version"
)

// worker_update.go — P2-1: the worker side of Hub-coordinated rolling
// upgrades.
//
// A worker process NEVER accepts a URL, binary or command from the Hub.
// update_coord "check" only asks the local update.Manager to re-run its
// own configured release pipeline: same trusted source, same signed
// manifest + payload hash verification, same journal/supervisor/
// rollback machinery as the Hub daemon. The Hub decides WHEN; the
// worker's local auto_update setting decides WHETHER.
//
// workerFleet is the single process-wide update coordinator: it
// implements writeGate (connection holds around the switch),
// node.WorkerUpdater (hello status + "check" handling) and
// node.WorkerConnectListener (commit timer armed on real handshake).

type workerFleet struct {
	shared  *node.WorkerSharedState
	mgr     *update.Manager
	journal *update.Journal
	gate    workerWriteGate
	log     *slog.Logger
	deps    upgradeDeps

	mu          sync.Mutex
	workers     []*node.Worker
	ctx         context.Context
	coordState  string // coord-driven override: "", checking, deferred, switching
	coordDetail string
	coordTarget string
	auth        *installAuth // Hub-granted install authorization
	// released tombstones attemptIDs the Hub released (or that died with
	// their connection) BEFORE an authorization could be granted — a
	// late "check" completion must never resurrect a cancelled attempt.
	released map[string]time.Time

	upgrading  atomic.Bool
	checkWG    sync.WaitGroup
	armed      atomic.Bool
	holdRec    *update.UpgradeRecord
	healthHold atomic.Bool // post-upgrade journal health window engaged

	// Timing knobs — zero means production defaults; drills shrink them.
	idleWindow time.Duration // continuous idle required before install (60s)
	idlePoll   time.Duration // busy-sample cadence (5s)
	coordPoll  time.Duration // pending-payload poll inside OnCoord (2s)
}

// installAuth is the Hub's coordinated install authorization: granted by
// a "check" frame after the worker staged the exact target payload, it
// permits ONE install attempt — bound to the attempt id, the target
// version, the coordinating connection's lifetime and a deadline. It is
// the ONLY path by which this process installs: the update manager runs
// detect-only (no Switch hook), so autonomous checks/downloads/verify
// happen freely while installation strictly requires coordination.
type installAuth struct {
	attemptID  string
	version    string // normalized, no "v" prefix
	display    string // version as the Hub sent it
	deadline   time.Time
	connDone   <-chan struct{}
	installing bool
}

// workerWriteGate fans write protection out to every node.Worker in
// the process. A worker has no scheduler — its "business writes" are
// hub RPCs, gated per-connection by hold flags.
type workerWriteGate struct {
	fleet *workerFleet
}

func (g workerWriteGate) setHold(on bool) {
	// The shared flag covers Worker objects registered AFTER the gate
	// engaged (boot health window starts before any hub connects);
	// per-worker flags keep already-live connections explicit.
	g.fleet.shared.SetHold(on)
	g.fleet.mu.Lock()
	workers := append([]*node.Worker(nil), g.fleet.workers...)
	g.fleet.mu.Unlock()
	for _, w := range workers {
		w.SetUpdateHold(on)
	}
}

func (g workerWriteGate) FreezeWrites() { g.setHold(true) }
func (g workerWriteGate) UnfreezeWrites() {
	g.setHold(false)
}

// SetUpdateDraining drives the HEALTH window (post-upgrade journal
// commit), not the coordination hold: it maps to the shared health gate
// so a coordination release can never clear an uncommitted upgrade
// early, and the health release broadcasts availability to every hub.
func (g workerWriteGate) SetUpdateDraining(on bool) { g.fleet.setHealthHold(on) }
func (g workerWriteGate) ResumeUnconsumedHumanWork(context.Context) {
}
func (g workerWriteGate) ResumePendingChains() {}

// Workers own no scheduler state — outcome_unknown recovery is a Hub
// concern; the interface method is a no-op here.
func (g workerWriteGate) ResumeOutcomeUnknownThreads(context.Context) {}

// setHealthHold engages/releases the post-upgrade health-window gate.
// The false->true edge is silent (workers report the state through
// hello/Status); the true->false edge means the journal committed and
// the new version proved itself — every connected hub is told the node
// is usable again instead of waiting for the next hello.
func (f *workerFleet) setHealthHold(on bool) {
	prev := f.healthHold.Swap(on)
	f.shared.SetHealthHold(on)
	if prev && !on {
		f.broadcast(node.UpdateEventPayload{
			Phase:  "",
			Detail: "post-upgrade health check passed; worker available",
		})
	}
}

func (f *workerFleet) addWorker(w *node.Worker) {
	f.mu.Lock()
	f.workers = append(f.workers, w)
	f.mu.Unlock()
}

func (f *workerFleet) broadcast(ev node.UpdateEventPayload) {
	f.mu.Lock()
	workers := append([]*node.Worker(nil), f.workers...)
	f.mu.Unlock()
	for _, w := range workers {
		w.BroadcastUpdateEvent(ev)
	}
}

// --- node.WorkerUpdater -------------------------------------------------

func (f *workerFleet) Status() node.NodeUpdateInfo {
	info := node.NodeUpdateInfo{Capable: f.mgr != nil}
	if f.mgr == nil {
		return info
	}
	info.Enabled = f.mgr.Enabled()
	f.mu.Lock()
	state, detail, target := f.coordState, f.coordDetail, f.coordTarget
	auth := f.auth
	f.mu.Unlock()
	if state == node.UpdatePhaseDeferred && target != "" {
		obsolete := false
		if p := f.mgr.PendingSnapshot(); p != nil && strings.TrimPrefix(p.Version, "v") == target {
			obsolete = true
		} else if !version.IsDev() {
			if cmp, err := update.CompareSemver(version.Version, target); err == nil && cmp >= 0 {
				obsolete = true
			}
		}
		if obsolete {
			f.mu.Lock()
			if f.coordState == node.UpdatePhaseDeferred && f.coordTarget == target {
				f.coordState, f.coordDetail, f.coordTarget = "", "", ""
				state, detail, target = "", "", ""
			}
			f.mu.Unlock()
		}
	}
	if state == "" {
		// A post-upgrade health window rejects business RPCs while still
		// answering idle_status — report it as held so EVERY hub defers
		// assignment and further rolls until the journal commits. This
		// must outrank a stale authorization: the new version has not
		// proven itself yet.
		if f.healthHold.Load() {
			state = node.UpdatePhaseHeld
			detail = "post-upgrade health check in progress"
			if f.holdRec != nil {
				target = f.holdRec.To
			}
		} else if auth != nil && time.Now().Before(auth.deadline) {
			state = node.UpdatePhaseReady
			target = auth.display
			detail = "verified payload staged; awaiting coordinated install"
		} else {
			st := f.mgr.Status()
			switch {
			case st.Downloading:
				state = node.UpdatePhaseDownloading
			case st.Checking:
				state = node.UpdatePhaseChecking
			}
			if state == "" && st.LastResult == "switch_failed" {
				state = node.UpdatePhaseFailed
				detail = st.LastError
			}
		}
	}
	info.State, info.Detail, info.Target = state, detail, target
	return info
}

func (f *workerFleet) setCoord(state, detail, target string) {
	f.mu.Lock()
	f.coordState, f.coordDetail, f.coordTarget = state, detail, target
	f.mu.Unlock()
}

// OnCoord handles Hub -> Worker update_coord frames that need the host
// process. hold/release are handled inside the node package; only
// "check" lands here. It runs on a per-connection goroutine.
//
// "check" does NOT install anything: it asks the local manager to
// re-run its own configured, signature-verified release pipeline and,
// once a payload matching the Hub's target is staged, grants a bounded
// install authorization (attempt id + version + connection lifetime +
// deadline). The actual install fires from installWhenAuthorized only
// after the WHOLE process — every hub connection — stays idle, and is
// re-validated against the live authorization immediately beforehand.
// With no authorization the manager's detect-only mode can never
// install: autonomous checks/downloads/verify are free, installation
// is always coordinated.
func (f *workerFleet) OnCoord(ctx context.Context, coord node.UpdateCoordPayload, report func(phase, detail string)) {
	target := strings.TrimPrefix(strings.TrimSpace(coord.Version), "v")
	if f.mgr == nil {
		report(node.UpdatePhaseDeferred, "worker update manager unavailable")
		return
	}
	// A deadline already in the past authorizes NOTHING — it is a hard
	// bound, never extended to a minimum TTL.
	if coord.DeadlineUnix > 0 && time.Now().Unix() >= coord.DeadlineUnix {
		report(node.UpdatePhaseDeferred, "authorization deadline already passed")
		return
	}
	if !f.upgrading.CompareAndSwap(false, true) {
		report(node.UpdatePhaseDeferred, "another upgrade attempt is already running")
		return
	}
	defer f.upgrading.Store(false)

	en, err := f.mgr.EnabledStrict()
	if err != nil || !en {
		f.setCoord(node.UpdatePhaseDeferred, "worker auto-update disabled", target)
		report(node.UpdatePhaseDeferred, "worker auto-update disabled")
		return
	}
	if f.attemptReleased(coord.AttemptID) {
		f.setCoord("", "", "")
		report(node.UpdatePhaseDeferred, "coordination released before install authorization")
		return
	}
	f.setCoord(node.UpdatePhaseChecking, "", target)

	// Ask the local manager for a fresh check+verify cycle and wait for it
	// to complete before inspecting PendingSnapshot — a stale pre-existing
	// pending payload must be refreshed, and check errors must fail fast.
	checkCtx, cancelCheck := context.WithTimeout(ctx, 12*time.Minute)
	if coord.DeadlineUnix > 0 {
		var cancelDL context.CancelFunc
		checkCtx, cancelDL = context.WithDeadline(checkCtx, time.Unix(coord.DeadlineUnix, 0))
		defer cancelDL()
	}
	defer cancelCheck()

	checkCh := make(chan update.Status, 1)
	f.checkWG.Add(1)
	go func() {
		defer f.checkWG.Done()
		checkCh <- f.mgr.CheckSync(checkCtx)
	}()

	var st update.Status
	reportedDownloading := false
	poll := time.NewTicker(f.coordPollDur())
	defer poll.Stop()
waitCheck:
	for {
		if f.attemptReleased(coord.AttemptID) {
			cancelCheck()
			f.setCoord("", "", "")
			report(node.UpdatePhaseDeferred, "coordination released before install authorization")
			return
		}
		if coord.DeadlineUnix > 0 && time.Now().Unix() >= coord.DeadlineUnix {
			cancelCheck()
			f.setCoord(node.UpdatePhaseDeferred, "authorization deadline passed while staging", target)
			report(node.UpdatePhaseDeferred, "authorization deadline passed while staging")
			return
		}
		select {
		case st = <-checkCh:
			break waitCheck
		case <-ctx.Done():
			cancelCheck()
			f.setCoord("", "", "")
			return
		case <-poll.C:
			if !reportedDownloading && f.mgr.Status().Downloading {
				reportedDownloading = true
				f.setCoord(node.UpdatePhaseDownloading, "", target)
				report(node.UpdatePhaseDownloading, "")
			}
		}
	}

	if f.attemptReleased(coord.AttemptID) {
		f.setCoord("", "", "")
		report(node.UpdatePhaseDeferred, "coordination released before install authorization")
		return
	}
	if coord.DeadlineUnix > 0 && time.Now().Unix() >= coord.DeadlineUnix {
		f.setCoord(node.UpdatePhaseDeferred, "authorization deadline passed while staging", target)
		report(node.UpdatePhaseDeferred, "authorization deadline passed while staging")
		return
	}

	p := f.mgr.PendingSnapshot()
	if p != nil && strings.TrimPrefix(p.Version, "v") == target {
		if !f.grantAuth(ctx, coord, target, *p) {
			// Released (or deadline-expired) between the check
			// completion and the grant — never resurrect it.
			f.setCoord("", "", "")
			report(node.UpdatePhaseDeferred, "install authorization refused: attempt already released")
			return
		}
		f.setCoord("", "", "")
		report(node.UpdatePhaseReady, "verified payload staged; awaiting coordinated install")
		return
	}
	if detail := strings.TrimSpace(st.LastError); detail != "" {
		f.setCoord(node.UpdatePhaseDeferred, detail, target)
		report(node.UpdatePhaseDeferred, detail)
		return
	}
	if p != nil {
		f.setCoord(node.UpdatePhaseDeferred,
			fmt.Sprintf("verified release is %s, hub targets %s", p.Version, coord.Version), target)
		report(node.UpdatePhaseDeferred,
			fmt.Sprintf("release mismatch: pending %s, target %s", p.Version, coord.Version))
		return
	}

	detail := fmt.Sprintf("release check did not stage %s (%s)", coord.Version, st.LastResult)
	f.setCoord(node.UpdatePhaseDeferred, detail, target)
	report(node.UpdatePhaseDeferred, detail)
}

func (f *workerFleet) coordPollDur() time.Duration {
	if f.coordPoll > 0 {
		return f.coordPoll
	}
	return 2 * time.Second
}

// authTTL resolves the authorization lifetime: the Hub's deadline wins
// and is a HARD bound — it is never extended, not even to a minimum.
// Past deadlines yield 0 (refused); absent one (old Hub) a conservative
// default applies — long enough for the idle window plus install,
// short enough that a dead Hub cannot park this worker in "ready"
// forever.
func authTTL(coord node.UpdateCoordPayload) time.Duration {
	const (
		defaultTTL = 30 * time.Minute
		maxTTL     = 2 * time.Hour
	)
	if coord.DeadlineUnix <= 0 {
		return defaultTTL
	}
	d := time.Until(time.Unix(coord.DeadlineUnix, 0))
	if d <= 0 {
		return 0
	}
	if d > maxTTL {
		return maxTTL
	}
	return d
}

// attemptReleased reports whether attemptID was released before an
// authorization could be granted. Tombstones are swept after 24h —
// attempt ids are unique per roll, so expiry only bounds memory.
func (f *workerFleet) attemptReleased(attemptID string) bool {
	if attemptID == "" {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.released[attemptID]
	return ok
}

// tombstoneRelease records a release/cancel for attemptID so a "check"
// still staging its payload cannot grant an authorization afterwards.
func (f *workerFleet) tombstoneRelease(attemptID string) {
	if attemptID == "" {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.released == nil {
		f.released = make(map[string]time.Time)
	}
	cutoff := time.Now().Add(-24 * time.Hour)
	for id, ts := range f.released {
		if ts.Before(cutoff) {
			delete(f.released, id)
		}
	}
	f.released[attemptID] = time.Now()
}

// grantAuth registers the install authorization and engages the
// process-wide hold: EVERY hub connection — the coordinating one and
// every sibling served by this process — now rejects new work, so all
// Hubs observe the drain through the worker's own busy accounting.
// Other Hubs additionally see Update.State=ready via the broadcast and
// defer their own rolls (multi-Hub dedup).
func (f *workerFleet) grantAuth(ctx context.Context, coord node.UpdateCoordPayload, target string, pend update.PendingInfo) bool {
	ttl := authTTL(coord)
	if ttl <= 0 {
		return false
	}
	a := &installAuth{
		attemptID: coord.AttemptID,
		version:   target,
		display:   coord.Version,
		deadline:  time.Now().Add(ttl),
		connDone:  ctx.Done(),
	}
	f.mu.Lock()
	// The release may have landed between the caller's poll check and
	// this lock — the tombstone and the auth slot are checked together
	// so a cancelled attempt can never be granted.
	if _, dead := f.released[a.attemptID]; dead {
		f.mu.Unlock()
		return false
	}
	f.auth = a
	f.mu.Unlock()
	f.gate.setHold(true)
	f.broadcast(node.UpdateEventPayload{
		AttemptID: coord.AttemptID, Phase: node.UpdatePhaseReady, Version: coord.Version,
		Detail: "verified payload staged; awaiting coordinated install",
	})
	// Release paths: the coordinating connection dies, the deadline
	// passes, or the Hub sends "release" (CoordReleased). Each clears
	// the authorization and the process hold unless an install already
	// owns the gate.
	go func() {
		<-a.connDone
		f.clearAuth(a.attemptID, "coordinating connection lost")
	}()
	time.AfterFunc(ttl, func() {
		f.clearAuth(a.attemptID, "install authorization expired")
	})
	go f.installWhenAuthorized(a, pend)
	return true
}

// authCurrent reports whether a is still THE live authorization and
// unexpired. The connDone channel is checked too — the watcher goroutine
// may not have run yet.
func (f *workerFleet) authCurrent(a *installAuth) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.auth != a || !time.Now().Before(a.deadline) {
		return false
	}
	select {
	case <-a.connDone:
		return false
	default:
		return true
	}
}

// clearAuth drops the authorization for attemptID and releases the
// process hold — unless the install already started, in which case the
// switch path owns the gate (its failure path unfreezes).
func (f *workerFleet) clearAuth(attemptID, why string) {
	f.mu.Lock()
	a := f.auth
	if a == nil || a.attemptID != attemptID {
		f.mu.Unlock()
		return
	}
	installing := a.installing
	f.auth = nil
	f.mu.Unlock()
	if installing {
		return
	}
	f.gate.setHold(false)
	f.setCoord("", "", "")
	f.broadcast(node.UpdateEventPayload{
		AttemptID: attemptID, Phase: node.UpdatePhaseReleased, Detail: why,
	})
}

// CoordReleased implements node.WorkerCoordReleaser: the Hub aborted
// the roll, so this attempt's authorization dies with it. The release
// is tombstoned FIRST: a "check" still waiting on its payload must not
// grant an authorization for an attempt the Hub already abandoned.
func (f *workerFleet) CoordReleased(attemptID string) {
	f.tombstoneRelease(attemptID)
	f.clearAuth(attemptID, "hub released coordination")
}

// installWhenAuthorized waits for a continuous whole-process idle
// window, re-validates the authorization and pending payload identity,
// then runs the SAME verified switch pipeline the Hub uses. Every
// earlier exit leaves the process untouched and the hold released.
func (f *workerFleet) installWhenAuthorized(a *installAuth, pend update.PendingInfo) {
	idleWindow := f.idleWindow
	if idleWindow <= 0 {
		idleWindow = 60 * time.Second
	}
	idlePoll := f.idlePoll
	if idlePoll <= 0 {
		idlePoll = 5 * time.Second
	}
	f.mu.Lock()
	fctx := f.ctx
	f.mu.Unlock()
	if fctx == nil {
		fctx = context.Background()
	}
	var idleSince time.Time
	for {
		if !f.authCurrent(a) {
			return
		}
		turns, execs, approvals, reqs := f.shared.Busy()
		now := time.Now()
		if turns+execs+approvals+reqs > 0 {
			idleSince = time.Time{}
		} else if idleSince.IsZero() {
			idleSince = now
		}
		if !idleSince.IsZero() && now.Sub(idleSince) >= idleWindow {
			break
		}
		select {
		case <-fctx.Done():
			return
		case <-a.connDone:
			return
		case <-time.After(idlePoll):
		}
	}

	// Final gate: authorization still live, the post-upgrade health
	// window is not holding this process, local enablement still on,
	// and the pending payload is still EXACTLY what was authorized —
	// a cancel/re-download since staging aborts before any disk write.
	if !f.authCurrent(a) {
		return
	}
	if f.healthHold.Load() {
		f.clearAuth(a.attemptID, "post-upgrade health window still active")
		return
	}
	en, err := f.mgr.EnabledStrict()
	if err != nil || !en {
		f.clearAuth(a.attemptID, "auto-update disabled before install")
		return
	}
	cur := f.mgr.PendingSnapshot()
	if cur == nil || strings.TrimPrefix(cur.Version, "v") != a.version ||
		cur.SHA256 != pend.SHA256 || cur.Path != pend.Path {
		f.clearAuth(a.attemptID, "pending update changed or was cancelled")
		return
	}

	f.mu.Lock()
	if f.auth != a || a.installing {
		f.mu.Unlock()
		return
	}
	a.installing = true
	f.mu.Unlock()

	f.setCoord(node.UpdatePhaseSwitching, "verified payload authorized; installing", a.display)
	f.broadcast(node.UpdateEventPayload{
		AttemptID: a.attemptID, Phase: node.UpdatePhaseSwitching, Version: a.display,
		Detail: "verified payload authorized; installing",
	})
	// The authorization must stay provable right up to the launch-entry
	// swap: switchVersion runs this inside EVERY pre-swap reverify, so a
	// release/deadline/conn-loss landing during backup, staging or
	// journal work still aborts before any binary mutation. Once the
	// entry swaps the install is committed and completes normally.
	d := f.deps
	d.authRecheck = func() error {
		if !f.authCurrent(a) {
			return errors.New("install authorization no longer valid")
		}
		if f.healthHold.Load() {
			return errors.New("post-upgrade health window still active")
		}
		return nil
	}
	err = switchVersion(fctx, pend, d)
	if err != nil {
		f.broadcast(node.UpdateEventPayload{
			AttemptID: a.attemptID, Phase: node.UpdatePhaseFailed, Version: a.display,
			Detail: err.Error(),
		})
		// The switch already released the process hold on its failure
		// path; just drop the authorization record and coord override.
		f.mu.Lock()
		if f.auth == a {
			f.auth = nil
		}
		f.mu.Unlock()
		f.setCoord("", "", "")
		return
	}
	// Success hands off to the respawn path and this process exits;
	// a surviving process keeps writes frozen until the journal
	// resolves, mirroring the Hub.
}

// OnWorkerConnected runs on EVERY completed hub handshake. Two duties:
//
//  1. Publish the upgrade readiness proof. While a journal upgrade is in
//     flight the respawn supervisor only trusts this process after
//     ready.json carries the target version + this PID — without it the
//     supervisor would kill a perfectly healthy reconnected worker and
//     roll the upgrade back. Written on every handshake: idempotent,
//     and a post-switch reconnect is exactly when it matters.
//  2. Arm the upgrade commit timer once per process — the worker-side
//     mirror of "commit only after readiness".
func (f *workerFleet) OnWorkerConnected() {
	if rf := os.Getenv(update.ReadyFileEnv); rf != "" {
		if err := update.WriteReadyFile(rf, version.Version); err != nil {
			f.log.Warn("publish worker upgrade readiness failed", "component", "update", "err", err)
		}
	}
	if f.holdRec == nil || !f.armed.CompareAndSwap(false, true) {
		return
	}
	go runUpgradeCommitTimer(f.holdRec, f.journal, f.gate, f.log)
}

// --- construction --------------------------------------------------------

// workerStateDir resolves where a worker keeps update state. Explicit
// config wins; otherwise a per-user directory — never inside
// workspace_root, which holds task worktrees.
func workerStateDir(configured string) string {
	if d := strings.TrimSpace(configured); d != "" {
		return d
	}
	if cfgDir, err := os.UserConfigDir(); err == nil && cfgDir != "" {
		return filepath.Join(cfgDir, "cordloom-worker")
	}
	if u, err := user.Current(); err == nil && u.HomeDir != "" {
		return filepath.Join(u.HomeDir, ".cordloom-worker")
	}
	return "./.cordloom-worker-state"
}

// hubHTTPBase derives a Hub's HTTP(S) base URL from its worker WebSocket URL
// while preserving any reverse-proxy path prefix.
func hubHTTPBase(wsURL string) string {
	u, err := url.Parse(strings.TrimSpace(wsURL))
	if err != nil || u.Host == "" {
		return ""
	}
	switch strings.ToLower(u.Scheme) {
	case "ws":
		u.Scheme = "http"
	case "wss":
		u.Scheme = "https"
	case "http", "https":
	default:
		return ""
	}
	u.Path = strings.TrimSuffix(u.Path, "/api/worker/ws")
	u.RawQuery = ""
	u.Fragment = ""
	return strings.TrimRight(u.String(), "/")
}

func workerMirrorSources(specs []config.WorkerConfig) []update.MirrorSource {
	seen := make(map[string]bool, len(specs))
	var out []update.MirrorSource
	for _, s := range specs {
		base := hubHTTPBase(s.Hub)
		if base == "" || seen[base] {
			continue
		}
		seen[base] = true
		out = append(out, update.MirrorSource{
			BaseURL: base,
			Token:   strings.TrimSpace(s.Token),
		})
	}
	return out
}

// workerAutoUpdateEnabled ANDs the per-spec local authorization: every
// configured worker entry must leave auto_update unset or true.
func workerAutoUpdateEnabled(specs []config.WorkerConfig) bool {
	for _, s := range specs {
		if s.AutoUpdate != nil && !*s.AutoUpdate {
			return false
		}
	}
	return true
}

// setupWorkerFleet builds the process-wide update stack BEFORE the
// node.Worker objects exist: state store, installer, journal,
// suppression, service detection, boot recovery, then the manager.
// Returns (fleet, exitCode): exitCode < 0 means "continue boot"; >= 0
// means the boot-upgrade path already arranged the process exit.
func setupWorkerFleet(ctx context.Context, daemonArgs []string, specs []config.WorkerConfig, logger *slog.Logger) (*workerFleet, int) {
	stateDir := workerStateDir("")
	for _, s := range specs {
		if d := strings.TrimSpace(s.StateDir); d != "" {
			stateDir = d
			break
		}
	}

	exePath, _ := os.Executable()
	installRoot := update.DetectInstallRoot(exePath)
	updInstaller := &update.Installer{Root: installRoot, TrustedDir: filepath.Join(stateDir, "updates")}
	journal := &update.Journal{Root: installRoot}
	svc := update.DetectService(ctx)
	wd, _ := os.Getwd()
	spec := update.StandaloneSpec{
		InstallRoot: installRoot,
		Args:        append([]string{"worker"}, daemonArgs...),
		Env:         os.Environ(),
		Dir:         wd,
	}

	fleet := &workerFleet{
		shared:  node.NewWorkerSharedState(),
		journal: journal,
		log:     logger,
	}
	fleet.gate = workerWriteGate{fleet: fleet}

	// Boot-time upgrade recovery — same journal semantics as the Hub:
	// hold writes inside a health window, roll a failed target back,
	// abort a half-finished install. Worker "readiness" is a completed
	// hub handshake, so the commit timer arms in OnWorkerConnected.
	bootOutcome, bootRec, bootErr := journal.RecoverOnBoot(version.Version, update.HealthWindow, update.MaxHealthBoots)
	switch {
	case bootErr != nil:
		logger.Error("worker upgrade journal recovery failed", "component", "update", "err", bootErr)
	case bootOutcome == update.BootHold:
		fleet.holdRec = bootRec
		fleet.gate.SetUpdateDraining(true)
		logger.Info("worker upgrade health window engaged",
			"component", "update", "to", bootRec.To, "boots", bootRec.Boots)
	case bootOutcome == update.BootRollback:
		logger.Warn("worker upgrade target failed health checks; rolling back",
			"component", "update", "to", bootRec.To, "prev", bootRec.PrevVer, "boots", bootRec.Boots)
		if rbErr := update.RollbackUpgrade(updInstaller, bootRec); rbErr != nil {
			logger.Error("worker upgrade rollback failed; journal kept for retry", "component", "update", "err", rbErr)
			return fleet, 1
		}
		restarted := false
		if update.IsSupervised() {
			requestSelfStop()
			restarted = true
		} else if svc.Kind == update.ServiceSystemdSystem || svc.Kind == update.ServiceSystemdUser ||
			svc.Kind == update.ServiceLaunchd || svc.Kind == update.ServiceWindowsTask {
			if err := svc.Restart(ctx); err == nil {
				restarted = true
			} else {
				logger.Warn("worker service restart for rollback failed", "component", "update", "err", err)
			}
		}
		if !restarted {
			switch {
			case (svc.Kind == update.ServiceSystemdSystem || svc.Kind == update.ServiceSystemdUser ||
				svc.Kind == update.ServiceLaunchd || svc.Kind == update.ServiceWindowsTask) && svc.WillRespawnOnExit(ctx):
				requestSelfStop()
			case svc.Kind == update.ServiceSystemdSystem || svc.Kind == update.ServiceSystemdUser ||
				svc.Kind == update.ServiceLaunchd || svc.Kind == update.ServiceWindowsTask:
				logger.Error("worker rollback restart unconfirmed; exiting non-zero for manager retry",
					"component", "update", "unit", svc.Unit)
				return fleet, 1
			default:
				if err := update.EnsureSupervisor(updInstaller, spec, svc); err != nil {
					logger.Error("worker rollback supervisor spawn failed", "component", "update", "err", err)
					return fleet, 1
				}
				requestSelfStop()
			}
		}
		return fleet, 0
	case bootOutcome == update.BootAbort:
		logger.Info("worker aborted incomplete upgrade transaction",
			"component", "update", "to", bootRec.To)
	}

	st, err := store.Open(filepath.Join(stateDir, "worker-state.db"))
	if err != nil {
		logger.Warn("worker update state store unavailable; auto-update disabled", "component", "update", "err", err)
		return fleet, -1
	}

	suppression, supErr := update.LoadSuppression(installRoot)
	if supErr != nil {
		logger.Warn("worker upgrade suppression file unreadable; treating as empty", "component", "update", "err", supErr)
		suppression = &update.Suppression{Root: installRoot, Failed: map[string]int64{}}
	}

	probe := func(context.Context) (map[string]int, error) {
		turns, execs, approvals, reqs := fleet.shared.Busy()
		return map[string]int{
			"worker_turns":     turns,
			"worker_execs":     execs,
			"worker_approvals": approvals,
			"worker_requests":  reqs,
		}, nil
	}

	var client *update.ReleaseClient
	if mirrors := workerMirrorSources(specs); len(mirrors) > 0 {
		client = &update.ReleaseClient{Mirrors: mirrors}
	}
	var mgr *update.Manager
	mgr, mgrErr := update.NewManager(update.Options{
		Store:              st,
		Dir:                filepath.Join(stateDir, "updates"),
		Client:             client,
		DefaultEnabled:     workerAutoUpdateEnabled(specs),
		DefaultIntervalMin: 30,
		Logger:             logger,
		ActivityProbe:      probe,
		Suppression:        suppression,
		// NO Switch hook: the manager stays detect-only. It checks,
		// downloads and verifies releases autonomously, but installation
		// is exclusively driven by a Hub's coordinated authorization
		// (installWhenAuthorized) — an unmanaged worker can never
		// self-install outside a rolling upgrade.
	})
	if mgrErr != nil {
		logger.Warn("worker auto-update disabled: init failed", "component", "update", "err", mgrErr)
		return fleet, -1
	}
	fleet.mgr = mgr
	fleet.deps = upgradeDeps{
		mgr:            mgr,
		inst:           updInstaller,
		journal:        journal,
		svc:            svc,
		spec:           spec,
		gate:           fleet.gate,
		st:             st,
		probe:          probe,
		currentVersion: version.Version,
		log:            logger,
	}
	return fleet, -1
}

// runWorkerFleet starts the manager loop and returns its shutdown.
func (f *workerFleet) run(ctx context.Context) {
	f.mu.Lock()
	f.ctx = ctx
	f.mu.Unlock()
	if f.mgr != nil {
		go f.mgr.Run(ctx)
	}
}
