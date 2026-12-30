package scheduler

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// agentTurnHandler counts RunTurn invocations for ONE agent only. DAG
// aggregation also drives a coordinator serial turn on the same
// connection after the graph ends, so unfiltered counters would
// over-count deliveries; tests pick a coordinator agent that is never
// the counted one.
func agentTurnHandler(calls *int32, agentID string) runtime.MockHandler {
	return func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == agentID {
			atomic.AddInt32(calls, 1)
		}
		return fmt.Sprintf("[%s] 已收到任务，Mock 回复完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"Mock 完成\"}\n```", agent.Name), nil
	}
}

// waitAgentRunDone blocks until a terminal run row for agentID exists on
// the thread — proof the post-graph coordinator chain actually started
// (its acquireSlotBound hook read already happened) before waitIdle is
// asked to drain it. waitIdle alone can return during the window between
// the graph going terminal and aggregate() spawning the chain.
func waitAgentRunDone(t *testing.T, st *store.Store, threadID, agentID string) {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(5 * time.Second)
	for {
		runs, err := st.ListRuns(ctx, threadID, 50)
		if err == nil {
			for _, r := range runs {
				if r.AgentID == agentID && (r.Status == "done" || r.Status == "failed" || r.Status == "cancelled") {
					return
				}
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("run for coordinator agent %s on %s never finished", agentID, threadID)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

// swapWorkerConn replaces nodeID's connection generation: the
// replacement registers FIRST (a pure conn swap — the dead conn's run
// tail observes the new registration and fires no offline callback, so
// no DAG task is frozen), then the old worker process is stopped before
// its reconnect backoff can evict the new connection. Returns the new
// conn id and the replacement worker.
func swapWorkerConn(f *rollFixture, old *rollWorker, nodeID, oldConnID string, maxConc int, calls *int32, agentID string) (string, *rollWorker, error) {
	rtNew := runtime.NewMockRuntime(agentTurnHandler(calls, agentID))
	rwNew := f.spawnConfig(nodeID, "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = maxConc
		c.Runtimes = map[string]runtime.Runtime{"mock": rtNew}
	})
	deadline := time.Now().Add(5 * time.Second)
	for {
		exec, err := f.mgr.Get(nodeID)
		if err == nil {
			if info := exec.Info(); info.ConnID != "" && info.ConnID != oldConnID {
				f.stop(old)
				return info.ConnID, rwNew, nil
			}
		}
		if time.Now().After(deadline) {
			f.stop(rwNew)
			return "", nil, fmt.Errorf("connection for %s was not replaced under a new conn id", nodeID)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A DAG task whose slot was granted against conn-A must not deliver on
// conn-B after a same-node connection swap that lowers the advertised
// cap: the stale grant is released, the claim is parked back to
// 'pending', re-claimed with a fresh conn-B snapshot, and only then
// re-acquired — parking on the NEW cap until the occupier frees its
// slot. The dead conn's late offline event must not freeze the
// re-claimed task either: its snapshot now names conn-B.
func TestDagTaskConnReplacedBeforeDeliveryHonoursNewCap(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	if err := f.st.SetSetting(ctx, "max_concurrent_runs", "2"); err != nil {
		t.Fatal(err)
	}

	var oldCalls, newCalls int32
	rtOld := runtime.NewMockRuntime(agentTurnHandler(&oldCalls, "planner"))
	rwA := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	defer f.stop(rwA)
	execA, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	connA := execA.Info().ConnID
	if connA == "" {
		t.Fatal("old connection has no conn id")
	}

	// Occupier holds one of conn-A's two advertised slots.
	f.sched.mu.Lock()
	holder := f.sched.getOrCreateThreadLocked("th-dag-cap-holder")
	f.sched.mu.Unlock()
	holderDone := make(chan error, 1)
	go func() {
		_, err := f.sched.acquireSlot(ctx, holder, "th-dag-cap-holder", "ag-1", "w1", true)
		holderDone <- err
	}()
	waitSlotCount(t, f.sched, "w1", 1)
	select {
	case err := <-holderDone:
		if err != nil {
			t.Fatalf("holder acquireSlot: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("holder acquireSlot did not return after slot grant")
	}

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "planner", "规划者", "read", "conn swap 降上限")
	task.NodeHint = "w1"
	// Coordinator is "executor" so its post-graph serial turn never
	// pollutes the planner delivery counters.
	seedDagGraph(t, f.st, "th-1", "g-conn-cap", "executor", task)

	// The hook fires inside the task's FIRST acquireSlotBound pass —
	// after conn-A's cap=2 was read but before the slot check — so the
	// stale snapshot still grants the second slot next to the occupier.
	// It must be installed BEFORE launchTaskGraph: the engine goroutine
	// reads the package var concurrently.
	var rwB *rollWorker
	var newConnID string
	var hookErr error
	hookDone := make(chan struct{})
	var once sync.Once
	acquireSlotEvalHook = func() {
		once.Do(func() {
			acquireSlotEvalHook = nil
			defer close(hookDone)
			newConnID, rwB, hookErr = swapWorkerConn(f, rwA, "w1", connA, 1, &newCalls, "planner")
		})
	}
	defer func() {
		acquireSlotEvalHook = nil
		if rwB != nil {
			f.stop(rwB)
		}
	}()
	// LIFO: drains the post-aggregate coordinator chain BEFORE the hook
	// var is cleared — its runChain still reads acquireSlotEvalHook.
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-conn-cap")

	select {
	case <-hookDone:
	case <-time.After(10 * time.Second):
		t.Fatal("acquireSlotEvalHook never fired for the task turn")
	}
	if hookErr != nil {
		t.Fatal(hookErr)
	}
	if newConnID == "" || newConnID == connA {
		t.Fatalf("conn id did not change: %q -> %q", connA, newConnID)
	}

	// Wait until the stale grant was released AND the claim re-claimed
	// on conn-B: only the occupier's slot may remain, no run may exist.
	deadline := time.Now().Add(10 * time.Second)
	for {
		cur, _ := f.st.GetDagTask(ctx, "g-conn-cap", "t1")
		parked := activeSlotCount(f.sched, "w1") == 1 &&
			newConnID != "" && dagSnapshotConnID(cur.NodeSnapshot) == newConnID
		runs, _ := f.st.ListRuns(ctx, "th-1", 10)
		if parked && len(runs) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("task never re-claimed on new conn and parked on new cap (slots=%d snapshot=%q runs=%d status=%s)",
				activeSlotCount(f.sched, "w1"), dagSnapshotConnID(cur.NodeSnapshot), len(runs), cur.Status)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// The stale conn-A grant must have been handed back: exactly the
	// occupier's slot remains on w1.
	if n := activeSlotCount(f.sched, "w1"); n != 1 {
		t.Fatalf("slots on w1 = %d, want 1 (occupier only — stale grant released)", n)
	}
	if got := atomic.LoadInt32(&oldCalls); got != 0 {
		t.Fatalf("dead connection RunTurn calls = %d, want 0 (nothing delivered pre-disconnect)", got)
	}
	if got := atomic.LoadInt32(&newCalls); got != 0 {
		t.Fatalf("new connection RunTurn calls = %d before release, want 0", got)
	}

	// A LATE disconnect event for the dead conn-A must not freeze the
	// re-claimed task: its snapshot now names conn-B.
	f.sched.handleNodeOffline("w1", connA)
	time.Sleep(200 * time.Millisecond)
	cur, err := f.st.GetDagTask(ctx, "g-conn-cap", "t1")
	if err != nil {
		t.Fatal(err)
	}
	if cur.Status == "outcome_unknown" || cur.Status == "awaiting_human" {
		t.Fatalf("late conn-A offline event froze re-claimed task: status=%s", cur.Status)
	}

	// Freeing the occupier lets the parked claim acquire on conn-B and
	// deliver exactly once there.
	f.sched.releaseSlot("w1")
	finalG := waitDagTerminal(t, f.st, "g-conn-cap")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got := graphTasks(t, f.st, "g-conn-cap")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.AssignedNode != "w1" {
		t.Fatalf("assigned_node = %q, want w1", got.AssignedNode)
	}
	if c := atomic.LoadInt32(&newCalls); c != 1 {
		t.Fatalf("new connection RunTurn calls = %d, want exactly 1", c)
	}
	if c := atomic.LoadInt32(&oldCalls); c != 0 {
		t.Fatalf("dead connection RunTurn calls = %d, want 0", c)
	}
	waitSlotCount(t, f.sched, "w1", 0)
	waitAgentRunDone(t, f.st, "th-1", "executor")
}

// The single-card review turn follows the same contract: after the write
// phase commits on conn-A, the review slot granted against conn-A must
// be released when the connection swaps to conn-B with a lower cap —
// the in_review claim is parked with its checkpoint intact and the
// review delivers exactly once on conn-B.
func TestDagReviewConnReplacedBeforeDeliveryHonoursNewCap(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	if err := f.st.SetSetting(ctx, "max_concurrent_runs", "2"); err != nil {
		t.Fatal(err)
	}

	var oldCalls, newCalls int32
	rtOld := runtime.NewMockRuntime(agentTurnHandler(&oldCalls, "executor"))
	rwA := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	defer f.stop(rwA)
	execA, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	connA := execA.Info().ConnID
	if connA == "" {
		t.Fatal("old connection has no conn id")
	}

	f.sched.mu.Lock()
	holder := f.sched.getOrCreateThreadLocked("th-dag-rev-holder")
	f.sched.mu.Unlock()
	holderDone := make(chan error, 1)
	go func() {
		_, err := f.sched.acquireSlot(ctx, holder, "th-dag-rev-holder", "ag-1", "w1", true)
		holderDone <- err
	}()
	waitSlotCount(t, f.sched, "w1", 1)
	select {
	case err := <-holderDone:
		if err != nil {
			t.Fatalf("holder acquireSlot: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("holder acquireSlot did not return after slot grant")
	}

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "executor", "执行者", "write", "实现功能并接受单卡审查")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	// Coordinator is "planner" so its post-graph serial turn never
	// pollutes the executor/reviewer delivery counters.
	seedDagGraph(t, f.st, "th-1", "g-conn-rev", "planner", task)

	// acquireSlotBound call order is deterministic: the write turn takes
	// call 1, the first review attempt takes call 2 — the swap lands
	// inside that pass after conn-A's cap=2 was read but before the
	// slot check, so the stale grant still binds conn-A. Installed
	// BEFORE launchTaskGraph so the engine goroutine's hook reads are
	// ordered after this write.
	var rwB *rollWorker
	var newConnID string
	var hookErr error
	var acquireCalls int32
	hookDone := make(chan struct{})
	acquireSlotEvalHook = func() {
		if atomic.AddInt32(&acquireCalls, 1) != 2 {
			return
		}
		acquireSlotEvalHook = nil
		defer close(hookDone)
		newConnID, rwB, hookErr = swapWorkerConn(f, rwA, "w1", connA, 1, &newCalls, "reviewer")
	}
	defer func() {
		acquireSlotEvalHook = nil
		if rwB != nil {
			f.stop(rwB)
		}
	}()
	// LIFO: drains the post-aggregate coordinator chain BEFORE the hook
	// var is cleared — its runChain still reads acquireSlotEvalHook.
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-conn-rev")

	select {
	case <-hookDone:
	case <-time.After(10 * time.Second):
		t.Fatal("acquireSlotEvalHook never fired for the review turn")
	}
	if hookErr != nil {
		t.Fatal(hookErr)
	}
	if newConnID == "" || newConnID == connA {
		t.Fatalf("conn id did not change: %q -> %q", connA, newConnID)
	}

	// Wait until the review claim re-claimed on conn-B and is parked on
	// the new cap: only the occupier's slot remains and no review run
	// row exists yet (the write run is the only one).
	deadline := time.Now().Add(10 * time.Second)
	for {
		cur, _ := f.st.GetDagTask(ctx, "g-conn-rev", "t1")
		parked := activeSlotCount(f.sched, "w1") == 1 &&
			newConnID != "" && dagSnapshotConnID(cur.NodeSnapshot) == newConnID
		runs, _ := f.st.ListRuns(ctx, "th-1", 10)
		if parked && len(runs) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("review never re-claimed on new conn and parked (slots=%d snapshot=%q runs=%d status=%s)",
				activeSlotCount(f.sched, "w1"), dagSnapshotConnID(cur.NodeSnapshot), len(runs), cur.Status)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if n := activeSlotCount(f.sched, "w1"); n != 1 {
		t.Fatalf("slots on w1 = %d, want 1 (occupier only — stale grant released)", n)
	}
	if got := atomic.LoadInt32(&newCalls); got != 0 {
		t.Fatalf("new connection RunTurn calls = %d before release, want 0", got)
	}
	// The write turn legitimately ran once on conn-A; nothing else may
	// have been delivered there.
	if got := atomic.LoadInt32(&oldCalls); got != 1 {
		t.Fatalf("dead connection RunTurn calls = %d, want exactly 1 (write turn only)", got)
	}

	// The in_review checkpoint must have survived the conn-swap requeue:
	// resuming must NOT re-run the write phase.
	cur, err := f.st.GetDagTask(ctx, "g-conn-rev", "t1")
	if err != nil {
		t.Fatal(err)
	}
	cp := parseDagTaskCheckpoint(cur.PauseCheckpoint)
	if cp.Phase != "in_review" || cp.WriteResult == "" {
		t.Fatalf("expected in_review checkpoint with write result after conn-swap requeue, got %+v", cp)
	}

	f.sched.releaseSlot("w1")
	finalG := waitDagTerminal(t, f.st, "g-conn-rev")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got := graphTasks(t, f.st, "g-conn-rev")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	// Write ran once on conn-A, review ran once on conn-B — the review
	// was never delivered across the connection swap.
	if c := atomic.LoadInt32(&oldCalls); c != 1 {
		t.Fatalf("dead connection RunTurn calls = %d, want exactly 1 (write only)", c)
	}
	if c := atomic.LoadInt32(&newCalls); c != 1 {
		t.Fatalf("new connection RunTurn calls = %d, want exactly 1 (review only)", c)
	}
	waitSlotCount(t, f.sched, "w1", 0)
	waitAgentRunDone(t, f.st, "th-1", "planner")
}

// A DAG task frozen by handleNodeOffline while its turn is genuinely
// ON THE WIRE must never be revived by the conn-swap requeue path: the
// request may have reached the worker, so the task stays
// outcome_unknown, nothing is ever delivered on the replacement
// connection, and the stale slot is handed back. (A provably
// PRE-dispatch attempt no longer freezes here — the live engine
// resolves it via the unsent-requeue path instead.)
func TestDagTaskFrozenByNodeOfflineNeverRevives(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	// The planner turn blocks inside the worker handler so the test can
	// land the offline event while run_turn is in flight — possibly
	// delivered, hence outcome_unknown rather than recoverable-unsent.
	started := make(chan struct{})
	var startedOnce sync.Once
	rtOld := runtime.NewMockRuntime(func(ctx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			startedOnce.Do(func() { close(started) })
			<-ctx.Done()
			return "", ctx.Err()
		}
		return "协调完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	})
	rwA := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	defer f.stop(rwA)
	execA, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	connA := execA.Info().ConnID
	if connA == "" {
		t.Fatal("old connection has no conn id")
	}

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "planner", "规划者", "read", "冻结后不得复活")
	task.NodeHint = "w1"
	// Coordinator is "executor": the thread freezes outcome_unknown so
	// aggregate() skips the chain anyway, and even if one ran its turns
	// would not pollute the planner counters.
	seedDagGraph(t, f.st, "th-1", "g-conn-frozen", "executor", task)

	var rwB *rollWorker
	var newCalls int32
	defer func() {
		if rwB != nil {
			f.stop(rwB)
		}
	}()
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-conn-frozen")

	// Wait until the planner turn is dispatched and blocked in-flight,
	// then swap the connection AND land the dead conn's offline event:
	// the claim snapshot still names conn-A, so handleNodeOffline
	// freezes the running task while the in-flight call resolves as
	// outcome_unknown.
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("planner turn never reached the worker")
	}
	var hookErr error
	_, rwB, hookErr = swapWorkerConn(f, rwA, "w1", connA, 0, &newCalls, "planner")
	if hookErr != nil {
		t.Fatal(hookErr)
	}
	f.sched.handleNodeOffline("w1", connA)

	finalG := waitDagTerminal(t, f.st, "g-conn-frozen")
	if finalG.Status == "done" {
		t.Fatalf("graph unexpectedly done: %+v", finalG)
	}
	got := graphTasks(t, f.st, "g-conn-frozen")["t1"]
	if got.Status != "outcome_unknown" {
		t.Fatalf("task = %s err=%s, want outcome_unknown (frozen, never revived)", got.Status, got.Error)
	}
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread status = %s, want outcome_unknown", th.Status)
	}
	// Nothing was ever delivered on the replacement connection — the
	// in-flight turn's outcome stayed unknown — and the stale slot was
	// handed back.
	time.Sleep(300 * time.Millisecond)
	if c := atomic.LoadInt32(&newCalls); c != 0 {
		t.Fatalf("new connection RunTurn calls = %d, want 0 (frozen task never replayed)", c)
	}
	if n := activeSlotCount(f.sched, "w1"); n != 0 {
		t.Fatalf("slots on w1 = %d, want 0 (stale grant released)", n)
	}
	// Give any erroneous revival a chance to surface, then re-verify.
	time.Sleep(300 * time.Millisecond)
	got = graphTasks(t, f.st, "g-conn-frozen")["t1"]
	if got.Status != "outcome_unknown" {
		t.Fatalf("frozen task revived: status=%s", got.Status)
	}
	if c := atomic.LoadInt32(&newCalls); c != 0 {
		t.Fatalf("new connection RunTurn calls = %d after settle, want 0", c)
	}
}
