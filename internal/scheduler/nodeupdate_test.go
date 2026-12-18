package scheduler

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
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
	f.t.Helper()
	w, err := node.NewWorker(node.WorkerConfig{
		HubURL:          f.wsURL,
		Token:           "tok",
		NodeID:          id,
		WorkspaceRoot:   filepath.Join(f.t.TempDir(), "ws-"+id),
		Runtimes:        map[string]runtime.Runtime{"mock": runtime.NewMockRuntime(nil)},
		Version:         version,
		Updater:         upd,
		ApprovalTimeout: time.Minute,
	})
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
		_, err := sched.acquireSlot(ctx, tc, "th-1", "ag-1", "node-x")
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
