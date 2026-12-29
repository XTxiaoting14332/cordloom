package scheduler

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/update"
)

// rollStubUpdater is a test node.WorkerUpdater for roll drills: it
// reports a fixed status, records "check" frames, and can run a hook
// (e.g. swapping in a newer worker) when the Hub triggers the upgrade.
type rollStubUpdater struct {
	mu      sync.Mutex
	status  node.NodeUpdateInfo
	coords  []node.UpdateCoordPayload
	onCheck func()
}

func (s *rollStubUpdater) Status() node.NodeUpdateInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

func (s *rollStubUpdater) OnCoord(ctx context.Context, coord node.UpdateCoordPayload, report func(string, string)) {
	s.mu.Lock()
	s.coords = append(s.coords, coord)
	onCheck := s.onCheck
	s.mu.Unlock()
	if coord.Action == node.UpdateCoordCheck && onCheck != nil {
		go onCheck()
	}
	report(node.UpdatePhaseReady, "staged")
}

func (s *rollStubUpdater) coordCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.coords)
}

// rollWorker is one spawned test worker with its own cancel.
type rollWorker struct {
	w      *node.Worker
	cancel context.CancelFunc
	done   chan error
}

// rollFixture bundles a Hub manager + scheduler + spawnable workers.
type rollFixture struct {
	mgr    *node.Manager
	sched  *Scheduler
	st     *store.Store
	wsURL  string
	t      *testing.T
	ctx    context.Context
	cancel context.CancelFunc
}

func newRollFixture(t *testing.T) *rollFixture {
	t.Helper()
	st, sched, wsMgr := setupContextLayerTest(t, runtime.NewMockRuntime(nil))
	local := node.NewLocalNode(wsMgr, map[string]runtime.Runtime{"mock": runtime.NewMockRuntime(nil)})
	mgr := node.NewManager(local, nil, "tok", nil)
	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	sched.SetNodeManager(mgr)
	ctx, cancel := context.WithCancel(context.Background())
	f := &rollFixture{mgr: mgr, sched: sched, st: st, wsURL: wsURL, t: t, ctx: ctx, cancel: cancel}
	t.Cleanup(func() {
		cancel()
		srv.Close()
		mgr.Shutdown()
	})
	return f
}

func (f *rollFixture) spawn(id, version string, upd node.WorkerUpdater) *rollWorker {
	return f.spawnShared(id, version, upd, nil)
}

// spawnShared is spawn with an explicit process-wide shared state —
// tests use it to simulate a worker still inside its post-upgrade
// health window (shared hold engaged from birth).
func (f *rollFixture) spawnShared(id, version string, upd node.WorkerUpdater, shared *node.WorkerSharedState) *rollWorker {
	return f.spawnConfig(id, version, func(c *node.WorkerConfig) {
		c.Updater = upd
		c.Shared = shared
	})
}

// spawnCapped is spawn with an explicit advertised execution-slot
// ceiling (hello capabilities.max_concurrent).
func (f *rollFixture) spawnCapped(id, version string, maxConc int) *rollWorker {
	return f.spawnConfig(id, version, func(c *node.WorkerConfig) {
		c.MaxConcurrent = maxConc
	})
}

func (f *rollFixture) spawnConfig(id, version string, mutate func(*node.WorkerConfig)) *rollWorker {
	f.t.Helper()
	cfg := node.WorkerConfig{
		HubURL:          f.wsURL,
		Token:           "tok",
		NodeID:          id,
		WorkspaceRoot:   filepath.Join(f.t.TempDir(), "ws-"+id),
		Runtimes:        map[string]runtime.Runtime{"mock": runtime.NewMockRuntime(nil)},
		Version:         version,
		ApprovalTimeout: time.Minute,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	w, err := node.NewWorker(cfg)
	if err != nil {
		f.t.Fatalf("spawn worker %s: %v", id, err)
	}
	wctx, wcancel := context.WithCancel(f.ctx)
	done := make(chan error, 1)
	go func() { done <- w.Run(wctx) }()
	rw := &rollWorker{w: w, cancel: wcancel, done: done}
	// Wait for registration.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := f.mgr.Get(id); err == nil {
			break
		}
		if time.Now().After(deadline) {
			f.t.Fatalf("worker %s did not register", id)
		}
		time.Sleep(20 * time.Millisecond)
	}
	return rw
}

func (f *rollFixture) stop(rw *rollWorker) {
	rw.cancel()
	select {
	case <-rw.done:
	case <-time.After(3 * time.Second):
	}
	rw.w.Shutdown()
}

func (f *rollFixture) rollOpts() NodeUpgradeOptions {
	return NodeUpgradeOptions{
		TargetVersion:  "2.0.0",
		IdleTimeout:    5 * time.Second,
		UpgradeTimeout: 10 * time.Second,
		PollInterval:   50 * time.Millisecond,
	}
}

func TestRollNodeUpgradeSuccess(t *testing.T) {
	f := newRollFixture(t)
	ctx := context.Background()

	var old *rollWorker
	var once sync.Once
	upA := &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true}}
	// When the Hub sends "check", the "upgrade" happens: the old worker
	// is stopped and a new one hello-ing the target version registers.
	upA.onCheck = func() {
		once.Do(func() {
			go func() {
				if old != nil {
					f.stop(old)
				}
				f.spawn("w1", "2.0.0", &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true}})
			}()
		})
	}
	old = f.spawn("w1", "1.0.0", upA)
	defer func() { /* w1 already swapped; nothing */ }()

	// Sanity: hello carried version + capability.
	deadline := time.Now().Add(3 * time.Second)
	for {
		for _, info := range f.mgr.ListNodes() {
			if info.ID == "w1" && info.Version == "1.0.0" {
				goto seen
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("worker hello missing version")
		}
		time.Sleep(20 * time.Millisecond)
	}
seen:

	reports, err := f.sched.RollNodeUpgrade(ctx, f.rollOpts())
	if err != nil {
		t.Fatalf("roll failed: %v (reports=%+v)", err, reports)
	}
	if len(reports) != 1 || reports[0].Outcome != "upgraded" {
		t.Fatalf("reports = %+v, want one upgraded", reports)
	}
	// Node must be unpaused after the roll.
	if _, paused := f.sched.nodePausedReason("w1"); paused {
		t.Fatal("node still paused after successful roll")
	}
	// And the live executor reports the new version.
	exec, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	if exec.Info().Version != "2.0.0" {
		t.Fatalf("post-roll version = %q, want 2.0.0", exec.Info().Version)
	}
	// "check" really reached the worker updater.
	if upA.coordCount() != 1 {
		t.Fatalf("worker saw %d coords, want 1", upA.coordCount())
	}
}

func TestRollNodeUpgradeDeferredAndSkipped(t *testing.T) {
	f := newRollFixture(t)
	ctx := context.Background()

	old1 := f.spawn("w-old", "", nil)                   // no version → too old
	old2 := f.spawn("w-off", "1.0.0", &rollStubUpdater{ // disabled → deferred
		status: node.NodeUpdateInfo{Enabled: false},
	})
	old3 := f.spawn("w-new", "2.0.0", &rollStubUpdater{ // already target → skipped
		status: node.NodeUpdateInfo{Enabled: true},
	})
	old4 := f.spawn("w-incap", "1.0.0", nil) // no updater → incapable
	defer func() {
		f.stop(old1)
		f.stop(old2)
		f.stop(old3)
		f.stop(old4)
	}()

	opts := f.rollOpts()
	opts.TargetVersion = "9.9.9" // nothing reaches it; w-new is below → attempts? no: w-new 2.0.0 < 9.9.9 would attempt!
	// Use target 2.0.0 instead so w-new skips.
	opts.TargetVersion = "2.0.0"

	reports, err := f.sched.RollNodeUpgrade(ctx, opts)
	if err != nil {
		t.Fatalf("roll errored on deferred nodes: %v", err)
	}
	got := map[string]string{}
	for _, r := range reports {
		got[r.NodeID] = r.Outcome
	}
	for _, id := range []string{"w-old", "w-off", "w-incap"} {
		if got[id] != "deferred" {
			t.Fatalf("%s outcome = %q, want deferred", id, got[id])
		}
	}
	if got["w-new"] != "skipped" {
		t.Fatalf("w-new outcome = %q, want skipped", got["w-new"])
	}
	// Deferred nodes must never have been paused.
	for _, id := range []string{"w-old", "w-off", "w-incap", "w-new"} {
		if _, paused := f.sched.nodePausedReason(id); paused {
			t.Fatalf("%s left paused after deferred/skipped outcome", id)
		}
	}
}

func TestRollNodeUpgradeFailureStopsRoll(t *testing.T) {
	f := newRollFixture(t)
	ctx := context.Background()

	// w1 never actually upgrades: its updater records "check" but no new
	// worker appears → the roll must fail and release the pause.
	upA := &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true}}
	old := f.spawn("w1", "1.0.0", upA)
	defer f.stop(old)
	// A second node must remain untouched once the first fails.
	upB := &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true}}
	w2 := f.spawn("w2", "1.0.0", upB)
	defer f.stop(w2)

	opts := f.rollOpts()
	opts.UpgradeTimeout = 800 * time.Millisecond
	opts.IdleTimeout = 2 * time.Second

	reports, err := f.sched.RollNodeUpgrade(ctx, opts)
	if err == nil {
		t.Fatal("expected roll error on worker upgrade timeout")
	}
	if len(reports) != 1 || reports[0].Outcome != "failed" {
		t.Fatalf("reports = %+v, want single failed", reports)
	}
	if upB.coordCount() != 0 {
		t.Fatal("second worker received check after first failed — roll did not stop")
	}
	if _, paused := f.sched.nodePausedReason("w1"); paused {
		t.Fatal("w1 left paused after failed roll")
	}
}

func TestPauseNodeDefersDagAssignment(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	wb := f.spawn("node-b", "1.0.0", nil)
	defer f.stop(wb)

	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	agent, err := f.st.GetAgent(ctx, "planner")
	if err != nil {
		t.Fatal(err)
	}

	// Baseline: explicit pin to node-b works.
	a, err := f.sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t0", Access: "read", NodeHint: "node-b"}, agent, false)
	if err != nil || a.nodeID != "node-b" {
		t.Fatalf("baseline assign = %+v err=%v", a, err)
	}

	f.sched.PauseNode("node-b", "test upgrade")

	// Explicit pin to a paused node defers (errNodePaused), never fails.
	if _, err := f.sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t1", Access: "read", NodeHint: "node-b"}, agent, false); !errors.Is(err, errNodePaused) {
		t.Fatalf("paused pin err = %v, want errNodePaused", err)
	}
	// Thread-bound (local) still assigns — local is not paused.
	if _, err := f.sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t2", Access: "read"}, agent, false); err != nil {
		t.Fatalf("bound assign while node-b paused: %v", err)
	}

	f.sched.UnpauseNode("node-b")
	a, err = f.sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t3", Access: "read", NodeHint: "node-b"}, agent, false)
	if err != nil || a.nodeID != "node-b" {
		t.Fatalf("post-unpause assign = %+v err=%v", a, err)
	}
}

func TestAcquireSlotWaitsWhileNodePaused(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, sched, _ := setupContextLayerTest(t, runtime.NewMockRuntime(nil))

	sched.PauseNode("node-x", "upgrade")
	tc := &threadCtrl{}
	done := make(chan error, 1)
	go func() {
		_, err := sched.acquireSlot(ctx, tc, "th-1", "ag-1", "node-x", true)
		done <- err
	}()

	select {
	case <-done:
		t.Fatal("acquireSlot returned while node paused")
	case <-time.After(400 * time.Millisecond):
	}
	sched.UnpauseNode("node-x")
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("acquireSlot after unpause: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("acquireSlot still blocked after unpause")
	}
	sched.releaseSlot("node-x")
}

// A paused node that drops its connection BEFORE the drain is proven
// and the install trigger accepted must STILL get the full
// outcome_unknown protection — pause alone is not a restart exemption.
func TestPausedNodeUnexpectedDisconnectStillProtects(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	wb := f.spawn("w1", "1.0.0", nil)
	defer f.stop(wb)

	// Seed a running DAG task claimed by w1.
	seedDagGraph(t, f.st, "th-1", "g-prot", "planner",
		dagTask("t-run", "planner", "Planner", "write", "do work"))
	if err := f.st.MarkDagTaskReady(ctx, "g-prot", "t-run"); err != nil {
		t.Fatal(err)
	}
	if err := f.st.ClaimDagTaskNode(ctx, "g-prot", "t-run", "w1", "test", "{}"); err != nil {
		t.Fatal(err)
	}
	if err := f.st.StartDagTask(ctx, "g-prot", "t-run", "run-1"); err != nil {
		t.Fatal(err)
	}

	f.sched.PauseNode("w1", "upgrade in progress")
	// Pause WITHOUT the expected-restart mark: this disconnect is
	// unexpected (crash/network) and must freeze the running task.
	f.sched.handleNodeOffline("w1", "conn-dead")

	g, tasks, err := f.st.GetTaskGraphWithTasks(ctx, "g-prot")
	_ = g
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range tasks {
		if task.ID == "t-run" && task.Status != "outcome_unknown" {
			t.Fatalf("running task status = %q, want outcome_unknown", task.Status)
		}
	}
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread status = %q, want outcome_unknown", th.Status)
	}
}

// The marked planned restart — drain proven + install accepted + matching
// connection generation — IS exempt: the running-task protection is
// skipped because the drain already proved zero in-flight work.
func TestMarkedRestartDisconnectSkipsProtection(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	wb := f.spawn("w1", "1.0.0", nil)
	defer f.stop(wb)

	seedDagGraph(t, f.st, "th-1", "g-plan", "planner",
		dagTask("t-run", "planner", "Planner", "write", "do work"))
	if err := f.st.MarkDagTaskReady(ctx, "g-plan", "t-run"); err != nil {
		t.Fatal(err)
	}
	if err := f.st.ClaimDagTaskNode(ctx, "g-plan", "t-run", "w1", "test", "{}"); err != nil {
		t.Fatal(err)
	}
	if err := f.st.StartDagTask(ctx, "g-plan", "t-run", "run-1"); err != nil {
		t.Fatal(err)
	}

	// Live connID for the exemption check.
	exec, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	connID := exec.Info().ConnID
	if connID == "" {
		t.Fatal("worker conn id missing")
	}

	f.sched.PauseNode("w1", "upgrade")
	f.sched.markNodeSwitching("w1", connID)
	// A DIFFERENT generation disconnecting is NOT the planned restart.
	f.sched.handleNodeOffline("w1", "conn-other")
	// (protection ran — reset for the real assertion below is complex;
	// the task is already outcome_unknown, so use a fresh graph instead)

	// Fresh graph for the matching-generation case.
	seedDagGraph(t, f.st, "th-1", "g-plan2", "planner",
		dagTask("t-run2", "planner", "Planner", "write", "do work"))
	if err := f.st.MarkDagTaskReady(ctx, "g-plan2", "t-run2"); err != nil {
		t.Fatal(err)
	}
	if err := f.st.ClaimDagTaskNode(ctx, "g-plan2", "t-run2", "w1", "test", "{}"); err != nil {
		t.Fatal(err)
	}
	if err := f.st.StartDagTask(ctx, "g-plan2", "t-run2", "run-2"); err != nil {
		t.Fatal(err)
	}
	// th-1 was frozen by the first disconnect; reopen it so the second
	// protection path could freeze it again if it ran.
	if err := f.st.UpdateThreadStatus(ctx, "th-1", "open"); err != nil {
		t.Fatal(err)
	}

	f.sched.handleNodeOffline("w1", connID)

	_, tasks2, err := f.st.GetTaskGraphWithTasks(ctx, "g-plan2")
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range tasks2 {
		if task.ID == "t-run2" && task.Status == "outcome_unknown" {
			t.Fatal("planned restart disconnect froze the task — exemption failed")
		}
	}
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status == "outcome_unknown" {
		t.Fatal("planned restart disconnect froze the thread — exemption failed")
	}
}

// markNodeSwitching only records the exemption while the node is paused,
// and UnpauseNode clears it — a stale mark must never exempt a later
// unrelated disconnect.
func TestExpectedRestartLifecycle(t *testing.T) {
	f := newRollFixture(t)
	f.sched.PauseNode("w1", "x")
	f.sched.markNodeSwitching("w1", "conn-1")
	if !f.sched.nodeExpectedRestart("w1", "conn-1") {
		t.Fatal("expected restart not recorded")
	}
	if f.sched.nodeExpectedRestart("w1", "conn-2") {
		t.Fatal("wrong conn generation exempted")
	}
	f.sched.UnpauseNode("w1")
	if f.sched.nodeExpectedRestart("w1", "conn-1") {
		t.Fatal("stale mark survived unpause")
	}
	// markNodeSwitching on an unpaused node records nothing.
	f.sched.markNodeSwitching("w2", "conn-9")
	if f.sched.nodeExpectedRestart("w2", "conn-9") {
		t.Fatal("mark recorded without pause")
	}
}

// A failed DAG-activity query must be treated as "cannot confirm idle" —
// the drain defers instead of risking an upgrade over hidden work.
func TestRollNodeUpgradeDAGCountFailureDefers(t *testing.T) {
	f := newRollFixture(t)
	ctx := context.Background()
	old := f.spawn("w1", "1.0.0", &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true}})
	defer f.stop(old)

	// Close the scheduler's store handle in place: every DAG count now
	// errors, simulating a persistence fault mid-roll. Closing (rather
	// than swapping the field) keeps s.store race-free — concurrent
	// readers just observe query errors.
	_ = f.st.CheckpointAndClose()

	opts := f.rollOpts()
	opts.IdleTimeout = 600 * time.Millisecond
	opts.PollInterval = 50 * time.Millisecond
	opts.UpgradeTimeout = 2 * time.Second

	reports, err := f.sched.RollNodeUpgrade(ctx, opts)
	if err != nil {
		t.Fatalf("roll errored: %v", err)
	}
	if len(reports) != 1 || reports[0].Outcome != "deferred" {
		t.Fatalf("reports = %+v, want deferred", reports)
	}
}

// A worker reporting an upgrade-in-progress phase (e.g. coordinated by
// ANOTHER hub) must be avoided by DAG assignment and slot acquisition
// even though this hub never paused it.
func TestUpdateInProgressDefersAssignment(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	// Worker hello advertises Update.State=ready — only possible while a
	// live install authorization exists (worker-side invariant).
	up := &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true, State: node.UpdatePhaseReady, Target: "v2.0.0"}}
	wb := f.spawn("w1", "1.0.0", up)
	defer f.stop(wb)

	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	agent, err := f.st.GetAgent(ctx, "planner")
	if err != nil {
		t.Fatal(err)
	}

	// Explicit pin defers like a pause.
	if _, err := f.sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t1", Access: "read", NodeHint: "w1"}, agent, false); !errors.Is(err, errNodePaused) {
		t.Fatalf("in-progress pin err = %v, want errNodePaused", err)
	}
	// Auto selection must not pick the in-progress node either — local
	// (bound) wins while it is capable.
	a, err := f.sched.assignDagTaskNode(ctx, th, store.DagTask{ID: "t2", Access: "read"}, agent, false)
	if err != nil {
		t.Fatalf("auto assign while w1 upgrading: %v", err)
	}
	if a.nodeID == "w1" {
		t.Fatal("auto selection picked upgrade-in-progress node")
	}
	// acquireSlot on the in-progress node waits.
	tc := &threadCtrl{}
	done := make(chan error, 1)
	go func() {
		_, err := f.sched.acquireSlot(ctx, tc, "th-1", "ag-1", "w1", true)
		done <- err
	}()
	select {
	case <-done:
		t.Fatal("acquireSlot returned while node upgrade in progress")
	case <-time.After(300 * time.Millisecond):
	}
	f.sched.notifySlots() // wake; state still in-progress → re-waits
	select {
	case <-done:
		t.Fatal("acquireSlot returned while node upgrade in progress")
	case <-time.After(200 * time.Millisecond):
	}
	// Recovery: a real release frame makes the worker emit an
	// update_event the hub folds into NodeInfo — the predicate clears
	// and the waiter is woken via AddOnUpdateEvent → notifySlots.
	if err := f.mgr.SendUpdateCoord("w1", node.UpdateCoordPayload{
		AttemptID: "att-x", Action: node.UpdateCoordRelease,
	}); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("acquireSlot after release: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("acquireSlot still blocked after worker reported released")
	}
	f.sched.releaseSlot("w1")
	_ = up
}

// A worker that reconnects at the target version but is STILL HELD —
// e.g. inside its post-upgrade health window, answering idle_status
// while rejecting business RPCs — must NOT be declared upgraded. The
// roll only completes once the hold is actually released, and only then
// is a business RPC proven to work.
func TestRollNodeUpgradeWaitsForHoldRelease(t *testing.T) {
	f := newRollFixture(t)
	ctx := context.Background()

	// The replacement worker is born with its process hold engaged —
	// exactly what a post-upgrade health window looks like to the hub.
	shared := node.NewWorkerSharedState()
	shared.SetHealthHold(true)

	var old *rollWorker
	var once sync.Once
	upA := &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true}}
	upA.onCheck = func() {
		once.Do(func() {
			go func() {
				if old != nil {
					f.stop(old)
				}
				f.spawnShared("w1", "2.0.0", &rollStubUpdater{
					status: node.NodeUpdateInfo{Enabled: true},
				}, shared)
			}()
		})
	}
	old = f.spawn("w1", "1.0.0", upA)

	type rollResult struct {
		reports []NodeUpgradeReport
		err     error
	}
	resCh := make(chan rollResult, 1)
	go func() {
		reps, err := f.sched.RollNodeUpgrade(ctx, f.rollOpts())
		resCh <- rollResult{reps, err}
	}()

	// Wait until the NEW conn is online at target version AND reporting
	// held — the exact state that used to false-positive "upgraded".
	deadline := time.Now().Add(8 * time.Second)
	for {
		resp, ok := f.mgr.NodeIdleStatus(ctx, "w1")
		if ok && resp.Held {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("replacement worker never reported held idle_status")
		}
		time.Sleep(20 * time.Millisecond)
	}
	select {
	case r := <-resCh:
		t.Fatalf("roll declared done while worker still held: %+v err=%v", r.reports, r.err)
	case <-time.After(400 * time.Millisecond):
	}

	// Health commits: hold released → broadcast/state clears → the roll
	// may now verify and complete.
	shared.SetHealthHold(false)
	var res rollResult
	select {
	case res = <-resCh:
	case <-time.After(10 * time.Second):
		t.Fatal("roll did not complete after hold release")
	}
	if res.err != nil {
		t.Fatalf("roll errored: %v", res.err)
	}
	if len(res.reports) != 1 || res.reports[0].Outcome != "upgraded" {
		t.Fatalf("reports = %+v, want upgraded", res.reports)
	}

	// And the resumed node really serves business RPCs, not just
	// idle_status.
	exec, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	rn, ok := exec.(*node.RemoteNode)
	if !ok {
		t.Fatalf("executor is %T", exec)
	}
	if _, err := rn.InspectLocalPath(ctx, t.TempDir()); err != nil {
		t.Fatalf("business RPC after upgrade: %v", err)
	}
}

// Abort between nodes: once the predicate fires, remaining workers are
// never paused, held or checked — and the roll reports ErrUpgradeAborted.
func TestRollNodeUpgradeAbortBetweenNodes(t *testing.T) {
	f := newRollFixture(t)
	ctx := context.Background()

	var w1 *rollWorker
	w1up := &rollStubUpdater{
		status: node.NodeUpdateInfo{Enabled: true},
		onCheck: func() {
			// Simulate the swap so w1 completes upgraded.
			go func() {
				f.stop(w1)
				f.spawn("w1", "2.0.0", &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true}})
			}()
		},
	}
	w1 = f.spawn("w1", "1.0.0", w1up)
	w2up := &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true}}
	w2 := f.spawn("w2", "1.0.0", w2up)
	defer f.stop(w2)

	var abort atomic.Bool
	abort.Store(false)
	opts := f.rollOpts()
	opts.Abort = func(context.Context) string {
		if abort.Load() {
			return "new human work arrived"
		}
		return ""
	}
	// Flip abort once w1 is upgraded — w2 (sorted after w1) must be
	// skipped entirely.
	go func() {
		deadline := time.Now().Add(8 * time.Second)
		for time.Now().Before(deadline) {
			for _, info := range f.mgr.ListNodes() {
				if info.ID == "w1" && info.Version == "2.0.0" && info.Online {
					abort.Store(true)
					return
				}
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()

	reports, err := f.sched.RollNodeUpgrade(ctx, opts)
	if !errors.Is(err, update.ErrUpgradeAborted) {
		t.Fatalf("roll err = %v, want ErrUpgradeAborted", err)
	}
	byNode := map[string]string{}
	for _, r := range reports {
		byNode[r.NodeID] = r.Outcome
	}
	if byNode["w1"] != "upgraded" {
		t.Fatalf("w1 outcome = %q, want upgraded", byNode["w1"])
	}
	if byNode["w2"] != "aborted" {
		t.Fatalf("w2 outcome = %q, want aborted", byNode["w2"])
	}
	// w2 was never coordinated: no coords reached its updater and it is
	// not paused.
	if w2up.coordCount() != 0 {
		t.Fatalf("aborted node received %d coords", w2up.coordCount())
	}
	if _, paused := f.sched.nodePausedReason("w2"); paused {
		t.Fatal("aborted node left paused")
	}
	// And it still serves work — the release path restored scheduling.
	resp, ok := f.mgr.NodeIdleStatus(ctx, "w2")
	if !ok || resp.Held || resp.UpdateHold {
		t.Fatalf("w2 idle_status = %+v ok=%v, want unheld", resp, ok)
	}
}

// Abort during the drain wait: the in-flight node's hold is released
// and the roll stops — the worker authorization never gets created.
func TestRollNodeUpgradeAbortDuringDrain(t *testing.T) {
	f := newRollFixture(t)
	ctx := context.Background()

	w1 := f.spawn("w1", "1.0.0", &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true}})
	defer f.stop(w1)

	// Fake one in-flight slot so the drain can never complete; the
	// Abort predicate then ends the wait deterministically.
	f.sched.semMu.Lock()
	f.sched.activeSlotsByNode["w1"] = 1
	f.sched.semMu.Unlock()
	defer func() {
		f.sched.semMu.Lock()
		delete(f.sched.activeSlotsByNode, "w1")
		f.sched.semMu.Unlock()
	}()

	var fired atomic.Bool
	opts := f.rollOpts()
	opts.IdleTimeout = 30 * time.Second // long: only Abort can end this
	opts.Abort = func(context.Context) string {
		if fired.CompareAndSwap(false, true) {
			return "auto-update disabled"
		}
		return ""
	}

	reports, err := f.sched.RollNodeUpgrade(ctx, opts)
	if !errors.Is(err, update.ErrUpgradeAborted) {
		t.Fatalf("roll err = %v, want ErrUpgradeAborted", err)
	}
	if len(reports) != 1 || reports[0].Outcome != "aborted" {
		t.Fatalf("reports = %+v, want one aborted", reports)
	}
	// Hold was released: idle_status reports no hold on the still-old
	// connection, and the node is unpaused for normal scheduling.
	resp, ok := f.mgr.NodeIdleStatus(ctx, "w1")
	if !ok || resp.Held || resp.UpdateHold {
		t.Fatalf("post-abort idle_status = %+v ok=%v, want unheld", resp, ok)
	}
	if _, paused := f.sched.nodePausedReason("w1"); paused {
		t.Fatal("node still paused after abort")
	}
}

// Abort while waiting for the worker to come back at the target
// version: the roll sends release (killing any not-yet-started
// authorization worker-side) and reports aborted — the worker stays on
// its old version and keeps serving.
func TestRollNodeUpgradeAbortDuringUpgradeWait(t *testing.T) {
	f := newRollFixture(t)
	ctx := context.Background()

	// Worker accepts "check" but never swaps — the upgrade wait would
	// run to timeout unless Abort fires.
	var checked atomic.Bool
	up := &rollStubUpdater{
		status:  node.NodeUpdateInfo{Enabled: true},
		onCheck: func() { checked.Store(true) },
	}
	w1 := f.spawn("w1", "1.0.0", up)
	defer f.stop(w1)

	opts := f.rollOpts()
	opts.UpgradeTimeout = 30 * time.Second
	opts.Abort = func(context.Context) string {
		// Fire only once the check was delivered, so the abort lands
		// inside waitNodeUpgraded, not before the attempt.
		if checked.Load() {
			return "new human work arrived"
		}
		return ""
	}

	reports, err := f.sched.RollNodeUpgrade(ctx, opts)
	if !errors.Is(err, update.ErrUpgradeAborted) {
		t.Fatalf("roll err = %v, want ErrUpgradeAborted", err)
	}
	if len(reports) != 1 || reports[0].Outcome != "aborted" {
		t.Fatalf("reports = %+v, want one aborted", reports)
	}
	resp, ok := f.mgr.NodeIdleStatus(ctx, "w1")
	if !ok || resp.Held || resp.UpdateHold {
		t.Fatalf("post-abort idle_status = %+v ok=%v, want unheld", resp, ok)
	}
	if _, paused := f.sched.nodePausedReason("w1"); paused {
		t.Fatal("node still paused after abort")
	}
}

func TestLaggingCapableNodes(t *testing.T) {
	f := newRollFixture(t)

	// Lagging, online, capable, enabled → included.
	wLag := f.spawn("w-lag", "1.0.0", &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true}})
	defer f.stop(wLag)
	// Same version → excluded.
	wSame := f.spawn("w-same", "2.0.0", &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true}})
	defer f.stop(wSame)
	// Newer version → excluded.
	wNewer := f.spawn("w-newer", "2.1.0", &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true}})
	defer f.stop(wNewer)
	// Disabled auto-update → excluded.
	wDisabled := f.spawn("w-disabled", "1.0.0", &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: false}})
	defer f.stop(wDisabled)
	// Already mid-upgrade → excluded.
	wBusy := f.spawn("w-busy", "1.0.0", &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true, State: node.UpdatePhaseChecking}})
	defer f.stop(wBusy)
	// Incapable (no updater) → excluded.
	wIncap := f.spawn("w-incap", "1.0.0", nil)
	defer f.stop(wIncap)

	// Offline lagging worker → excluded.
	wOff := f.spawn("w-off", "1.0.0", &rollStubUpdater{status: node.NodeUpdateInfo{Enabled: true}})
	f.stop(wOff)
	deadline := time.Now().Add(5 * time.Second)
	for {
		stillOnline := false
		for _, info := range f.mgr.ListNodes() {
			if info.ID == "w-off" && info.Online {
				stillOnline = true
				break
			}
		}
		if !stillOnline {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("w-off remained online after stop")
		}
		time.Sleep(20 * time.Millisecond)
	}

	if got := f.sched.LaggingCapableNodes(""); len(got) != 0 {
		t.Fatalf("empty target: got %+v, want none", got)
	}
	if got := f.sched.LaggingCapableNodes("not-a-semver"); len(got) != 0 {
		t.Fatalf("invalid target: got %+v, want none", got)
	}

	got := f.sched.LaggingCapableNodes("v2.0.0")
	if len(got) != 1 || got[0].ID != "w-lag" {
		t.Fatalf("LaggingCapableNodes(v2.0.0) = %+v, want only [w-lag]", got)
	}
}
