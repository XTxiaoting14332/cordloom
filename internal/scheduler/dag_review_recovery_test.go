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

// reviewTurnCounts independently counts write-turn and review-turn
// deliveries for ONE connection generation. The write executor and the
// reviewer are different agents, so per-role counters prove exactly how
// many times each phase reached the node — a replayed write turn or a
// duplicated review turn can never hide inside a shared counter.
type reviewTurnCounts struct {
	write  atomic.Int32
	review atomic.Int32
	other  atomic.Int32
}

func (c *reviewTurnCounts) handler(writeReply string, reviewFn func(call int32) string) runtime.MockHandler {
	return func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			c.write.Add(1)
			return writeReply, nil
		case "reviewer":
			n := c.review.Add(1)
			return reviewFn(n), nil
		default:
			c.other.Add(1)
			return "协调完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
		}
	}
}

func passReview(int32) string { return "审查通过。" }

// replaceWorkerConn is swapWorkerConn with an explicit replacement
// handler so tests can count write/review deliveries per connection.
func replaceWorkerConn(f *rollFixture, old *rollWorker, nodeID, oldConnID string, maxConc int, handler runtime.MockHandler) (string, *rollWorker, error) {
	rtNew := runtime.NewMockRuntime(handler)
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

// waitDagTaskState polls until the task reaches pred or the deadline.
func waitDagTaskState(t *testing.T, st *store.Store, graphID, taskID string, pred func(store.DagTask) bool, what string) store.DagTask {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(10 * time.Second)
	for {
		cur, err := st.GetDagTask(ctx, graphID, taskID)
		if err == nil && pred(cur) {
			return cur
		}
		if time.Now().After(deadline) {
			t.Fatalf("task %s/%s never reached %s (status=%s checkpoint=%s)", graphID, taskID, what, cur.Status, cur.PauseCheckpoint)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A write turn that produced NO result text still owns a completed
// review phase: the in_review checkpoint legitimately carries an empty
// WriteResult, and a connection swap before review delivery must resume
// the review directly — never replay the finished write turn. The swap
// also lowers the advertised cap, so the re-claimed review parks on the
// new connection's single slot until the occupier releases it.
func TestDagReviewEmptyWriteResultConnSwapResumesReview(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	if err := f.st.SetSetting(ctx, "max_concurrent_runs", "2"); err != nil {
		t.Fatal(err)
	}

	var connA, connB reviewTurnCounts
	rtOld := runtime.NewMockRuntime(connA.handler("", passReview))
	rwA := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	defer f.stop(rwA)
	execA, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	connAID := execA.Info().ConnID
	if connAID == "" {
		t.Fatal("old connection has no conn id")
	}

	// Occupier holds one of conn-A's two advertised slots.
	f.sched.mu.Lock()
	holder := f.sched.getOrCreateThreadLocked("th-dag-rev-empty-holder")
	f.sched.mu.Unlock()
	holderDone := make(chan error, 1)
	go func() {
		_, err := f.sched.acquireSlot(ctx, holder, "th-dag-rev-empty-holder", "ag-1", "w1", true)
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
	task := dagTask("t1", "executor", "执行者", "write", "空输出写任务接受单卡审查")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	// Coordinator is "planner" so its post-graph serial turn never
	// pollutes the executor/reviewer delivery counters.
	seedDagGraph(t, f.st, "th-1", "g-rev-empty", "planner", task)

	// acquireSlotBound call order is deterministic: the write turn takes
	// call 1, the first review attempt takes call 2 — the swap lands
	// inside that pass after conn-A's cap=2 was read but before the slot
	// check, so the stale grant still binds conn-A.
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
		newConnID, rwB, hookErr = replaceWorkerConn(f, rwA, "w1", connAID, 1, connB.handler("不应到达", passReview))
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
	f.sched.launchTaskGraph(ctx, "th-1", "g-rev-empty")

	select {
	case <-hookDone:
	case <-time.After(10 * time.Second):
		t.Fatal("acquireSlotEvalHook never fired for the review turn")
	}
	if hookErr != nil {
		t.Fatal(hookErr)
	}
	if newConnID == "" || newConnID == connAID {
		t.Fatalf("conn id did not change: %q -> %q", connAID, newConnID)
	}

	// Parked on the new cap: only the occupier's slot remains, the claim
	// snapshot names conn-B, and only the write run row exists.
	parked := waitDagTaskState(t, f.st, "g-rev-empty", "t1", func(cur store.DagTask) bool {
		return activeSlotCount(f.sched, "w1") == 1 &&
			newConnID != "" && dagSnapshotConnID(cur.NodeSnapshot) == newConnID &&
			cur.Status == "in_review"
	}, "review re-claim parked on conn-B")
	runs, _ := f.st.ListRuns(ctx, "th-1", 10)
	if len(runs) != 1 {
		t.Fatalf("run rows while parked = %d, want exactly 1 (write turn only)", len(runs))
	}

	// The in_review checkpoint must have survived WITH its (empty)
	// write result: resuming must go straight to review.
	cp := parseDagTaskCheckpoint(parked.PauseCheckpoint)
	if cp.Phase != "in_review" {
		t.Fatalf("expected in_review checkpoint after conn-swap requeue, got %+v", cp)
	}
	if cp.WriteResult != "" {
		t.Fatalf("expected empty WriteResult checkpoint (empty write output), got %q", cp.WriteResult)
	}
	if got := connA.review.Load(); got != 0 {
		t.Fatalf("conn-A review turns = %d before release, want 0", got)
	}
	if got := connB.write.Load(); got != 0 {
		t.Fatalf("conn-B write turns = %d before release, want 0", got)
	}

	// Freeing the occupier lets the parked claim acquire on conn-B and
	// deliver the review exactly once there.
	f.sched.releaseSlot("w1")
	finalG := waitDagTerminal(t, f.st, "g-rev-empty")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got := graphTasks(t, f.st, "g-rev-empty")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.RetryCount != 0 {
		t.Fatalf("retry_count = %d, want 0 (review passed on first attempt)", got.RetryCount)
	}

	// Exactly one write turn (conn-A) and exactly one review turn
	// (conn-B): the empty-result checkpoint resumed review directly and
	// the completed write phase was never replayed.
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want exactly 1", c)
	}
	if c := connA.review.Load(); c != 0 {
		t.Fatalf("conn-A review turns = %d, want 0", c)
	}
	if c := connB.write.Load(); c != 0 {
		t.Fatalf("conn-B write turns = %d, want 0 (write turn must not replay)", c)
	}
	if c := connB.review.Load(); c != 1 {
		t.Fatalf("conn-B review turns = %d, want exactly 1", c)
	}
	waitAgentRunDone(t, f.st, "th-1", "planner")
	waitIdle(t, f.sched, "th-1")
	waitSlotCount(t, f.sched, "w1", 0)
}

// When the review node is only temporarily unschedulable (paused for a
// coordinated upgrade) at review-assignment time, nothing was delivered:
// the claim must park back to 'pending' with the full in_review
// checkpoint — ResultSHA/ChangeSummary/WriteResult preserved — and the
// resumed pass must run the review exactly once, never the write turn.
func TestDagReviewNodePausedBeforeDeliveryResumesReview(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	oldRetry := dagNodePauseRetry
	dagNodePauseRetry = 50 * time.Millisecond
	defer func() { dagNodePauseRetry = oldRetry }()

	var counts reviewTurnCounts
	var pauseOnce atomic.Bool
	rt := runtime.NewMockRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "executor" {
			counts.write.Add(1)
			// Pause the node as the write turn completes: the review
			// assignment that follows must defer, not fail.
			if pauseOnce.CompareAndSwap(false, true) {
				f.sched.PauseNode("w1", "test upgrade")
			}
			return "实现完成。", nil
		}
		if agent.ID == "reviewer" {
			counts.review.Add(1)
			return "审查通过。", nil
		}
		counts.other.Add(1)
		return "协调完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	})
	rw := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rt}
	})
	defer f.stop(rw)

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "executor", "执行者", "write", "审查节点暂停时等待恢复")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-rev-paused", "planner", task)

	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-rev-paused")

	// The review assignment defers while the node is paused: the task
	// must park as pending carrying the in_review checkpoint — never
	// fail and never re-run the write phase.
	parked := waitDagTaskState(t, f.st, "g-rev-paused", "t1", func(cur store.DagTask) bool {
		cp := parseDagTaskCheckpoint(cur.PauseCheckpoint)
		return cur.Status == "pending" && cp.Phase == "in_review"
	}, "review deferred park with in_review checkpoint")
	cp := parseDagTaskCheckpoint(parked.PauseCheckpoint)
	if cp.WriteResult == "" {
		t.Fatalf("in_review checkpoint lost the write result: %+v", cp)
	}
	if got := counts.review.Load(); got != 0 {
		t.Fatalf("review turns while node paused = %d, want 0", got)
	}
	if got := counts.write.Load(); got != 1 {
		t.Fatalf("write turns while node paused = %d, want exactly 1", got)
	}

	f.sched.UnpauseNode("w1")
	finalG := waitDagTerminal(t, f.st, "g-rev-paused")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got := graphTasks(t, f.st, "g-rev-paused")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.RetryCount != 0 {
		t.Fatalf("retry_count = %d, want 0", got.RetryCount)
	}
	if c := counts.write.Load(); c != 1 {
		t.Fatalf("write turns = %d, want exactly 1 (write phase never replayed)", c)
	}
	if c := counts.review.Load(); c != 1 {
		t.Fatalf("review turns = %d, want exactly 1", c)
	}
	waitIdle(t, f.sched, "th-1")
	waitSlotCount(t, f.sched, "w1", 0)
}

// A task frozen by node-loss bookkeeping in the window between the
// in_review liveness probe and the guarded checkpoint save must never be
// revived AND must never be reported as requeued: the checkpoint save
// conflicts, the progress state keeps its review phase, and the frozen
// task stays outcome_unknown with zero review deliveries.
func TestDagReviewCheckpointConflictNotReportedRequeue(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	oldRetry := dagNodePauseRetry
	dagNodePauseRetry = 50 * time.Millisecond
	defer func() { dagNodePauseRetry = oldRetry }()

	var counts reviewTurnCounts
	var pauseOnce atomic.Bool
	rt := runtime.NewMockRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "executor" {
			counts.write.Add(1)
			if pauseOnce.CompareAndSwap(false, true) {
				f.sched.PauseNode("w1", "test upgrade")
			}
			return "实现完成。", nil
		}
		if agent.ID == "reviewer" {
			counts.review.Add(1)
			return "审查通过。", nil
		}
		counts.other.Add(1)
		return "协调完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	})
	rw := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rt}
	})
	defer f.stop(rw)

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "executor", "执行者", "write", "检查点冲突不得复活")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-rev-conflict", "planner", task)

	// Freeze the task in the exact window between the liveness probe and
	// the guarded checkpoint save: the save then conflicts and the
	// requeue must not be reported.
	var hookOnce atomic.Bool
	dagReviewRequeueEvalHook = func() {
		if hookOnce.CompareAndSwap(false, true) {
			dagReviewRequeueEvalHook = nil
			_ = f.st.SetDagTaskNodeOutcome(ctx, "g-rev-conflict", "t1", "outcome_unknown", "test freeze")
		}
	}
	defer func() { dagReviewRequeueEvalHook = nil }()

	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-rev-conflict")
	eng := f.sched.dagEngineFor("th-1")
	if eng == nil {
		t.Fatal("dag engine not registered")
	}

	finalG := waitDagTerminal(t, f.st, "g-rev-conflict")
	if finalG.Status == "done" {
		t.Fatalf("graph unexpectedly done: %+v", finalG)
	}
	got := graphTasks(t, f.st, "g-rev-conflict")["t1"]
	if got.Status != "outcome_unknown" {
		t.Fatalf("task = %s err=%s, want outcome_unknown (frozen, never revived)", got.Status, got.Error)
	}
	if got.PauseCheckpoint != "" {
		t.Fatalf("frozen task must not carry a requeue checkpoint, got %q", got.PauseCheckpoint)
	}

	// The conflicting checkpoint save must not surface as a requeue in
	// the progress state: the card keeps its review phase markers.
	prog := eng.progress
	prog.mu.Lock()
	st := prog.tasks["t1"]
	var kind string
	var inReview bool
	if st != nil {
		kind = st.activity.Kind
		inReview = st.inReview
	}
	prog.mu.Unlock()
	if kind == "rework" || !inReview {
		t.Fatalf("checkpoint conflict falsely reported requeue: kind=%q inReview=%v", kind, inReview)
	}

	// Nothing was ever delivered to the reviewer; the write ran once.
	if c := counts.write.Load(); c != 1 {
		t.Fatalf("write turns = %d, want exactly 1", c)
	}
	if c := counts.review.Load(); c != 0 {
		t.Fatalf("review turns = %d, want 0 (frozen before delivery)", c)
	}
	f.sched.UnpauseNode("w1")
	waitIdle(t, f.sched, "th-1")
	waitSlotCount(t, f.sched, "w1", 0)
}

// A review claim frozen by node-loss bookkeeping while its review turn
// is genuinely ON THE WIRE must never be revived: the request may have
// reached the worker, so the task stays outcome_unknown, nothing is
// ever delivered on the replacement connection, and the write phase is
// never replayed. (A provably PRE-dispatch review attempt no longer
// freezes here — the live engine resolves it via the unsent-requeue
// path instead.)
func TestDagReviewFrozenByNodeOfflineNeverRevives(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	var connA, connB reviewTurnCounts
	// The review turn blocks inside the worker handler so the offline
	// event lands while run_turn is in flight — possibly delivered,
	// hence outcome_unknown rather than recoverable-unsent.
	started := make(chan struct{})
	var startedOnce sync.Once
	rtOld := runtime.NewMockRuntime(func(ctx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			connA.write.Add(1)
			return "实现完成。", nil
		case "reviewer":
			connA.review.Add(1)
			startedOnce.Do(func() { close(started) })
			<-ctx.Done()
			return "", ctx.Err()
		default:
			connA.other.Add(1)
			return "协调完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
		}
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
	connAID := execA.Info().ConnID
	if connAID == "" {
		t.Fatal("old connection has no conn id")
	}

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "executor", "执行者", "write", "审查阶段冻结不得复活")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	// Coordinator is "planner": the thread freezes outcome_unknown so
	// aggregate() skips the chain anyway.
	seedDagGraph(t, f.st, "th-1", "g-rev-frozen", "planner", task)

	var rwB *rollWorker
	defer func() {
		if rwB != nil {
			f.stop(rwB)
		}
	}()
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-rev-frozen")

	// Wait until the review turn is dispatched and blocked in-flight,
	// then swap the connection AND land the dead conn's offline event:
	// the in_review claim snapshot still names conn-A, so
	// handleNodeOffline freezes the task while the in-flight call
	// resolves as outcome_unknown.
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("review turn never reached the worker")
	}
	var hookErr error
	_, rwB, hookErr = replaceWorkerConn(f, rwA, "w1", connAID, 0, connB.handler("", passReview))
	if hookErr != nil {
		t.Fatal(hookErr)
	}
	f.sched.handleNodeOffline("w1", connAID)

	finalG := waitDagTerminal(t, f.st, "g-rev-frozen")
	if finalG.Status == "done" {
		t.Fatalf("graph unexpectedly done: %+v", finalG)
	}
	got := graphTasks(t, f.st, "g-rev-frozen")["t1"]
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

	// The write ran exactly once on conn-A; the in-flight review was
	// delivered once there too but its outcome stayed unknown — nothing
	// is ever delivered on the replacement connection.
	time.Sleep(300 * time.Millisecond)
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want exactly 1", c)
	}
	if c := connA.review.Load(); c != 1 {
		t.Fatalf("conn-A review turns = %d, want exactly 1 (in-flight delivery)", c)
	}
	if c := connB.write.Load(); c != 0 {
		t.Fatalf("conn-B write turns = %d, want 0", c)
	}
	if c := connB.review.Load(); c != 0 {
		t.Fatalf("conn-B review turns = %d, want 0 (frozen task never replayed)", c)
	}
	if c := connB.other.Load(); c != 0 {
		t.Fatalf("conn-B other turns = %d, want 0 (frozen thread never aggregates)", c)
	}
	if n := activeSlotCount(f.sched, "w1"); n != 0 {
		t.Fatalf("slots on w1 = %d, want 0 (stale grant released)", n)
	}
	// Give any erroneous revival a chance to surface, then re-verify.
	time.Sleep(300 * time.Millisecond)
	got = graphTasks(t, f.st, "g-rev-frozen")["t1"]
	if got.Status != "outcome_unknown" {
		t.Fatalf("frozen task revived: status=%s", got.Status)
	}
	if c := connB.review.Load(); c != 0 {
		t.Fatalf("conn-B review turns = %d after settle, want 0", c)
	}
	waitIdle(t, f.sched, "th-1")
}

// A legitimate review rejection after a conn-swap resume must still
// requeue the task for rework: the cleared checkpoint lets the write
// turn run again on the new connection, and the second review decides
// the outcome — proving resume-into-review never swallows real rework.
func TestDagReviewRejectionAfterConnSwapResumeStillReworks(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	if err := f.st.SetSetting(ctx, "max_concurrent_runs", "2"); err != nil {
		t.Fatal(err)
	}

	var connA, connB reviewTurnCounts
	rtOld := runtime.NewMockRuntime(connA.handler("实现完成。", passReview))
	rwA := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	defer f.stop(rwA)
	execA, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	connAID := execA.Info().ConnID
	if connAID == "" {
		t.Fatal("old connection has no conn id")
	}

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "executor", "执行者", "write", "审查驳回后正常返工")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-rev-rework", "planner", task)

	// Swap the connection inside the first review attempt's slot pass:
	// the claim parks with the in_review checkpoint and resumes on conn-B.
	rejectOnce := func(n int32) string {
		if n == 1 {
			return "TASK_FAILED: 边界处理缺失，请返工"
		}
		return "复审通过。"
	}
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
		newConnID, rwB, hookErr = replaceWorkerConn(f, rwA, "w1", connAID, 2, connB.handler("返工完成。", rejectOnce))
	}
	defer func() {
		acquireSlotEvalHook = nil
		if rwB != nil {
			f.stop(rwB)
		}
	}()
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-rev-rework")

	select {
	case <-hookDone:
	case <-time.After(10 * time.Second):
		t.Fatal("acquireSlotEvalHook never fired for the review turn")
	}
	if hookErr != nil {
		t.Fatal(hookErr)
	}
	if newConnID == "" || newConnID == connAID {
		t.Fatalf("conn id did not change: %q -> %q", connAID, newConnID)
	}

	finalG := waitDagTerminal(t, f.st, "g-rev-rework")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got := graphTasks(t, f.st, "g-rev-rework")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.RetryCount != 1 {
		t.Fatalf("retry_count = %d, want 1 (one review rejection)", got.RetryCount)
	}
	if got.ReviewFeedback == "" {
		t.Fatal("expected review feedback persisted for the rework")
	}

	// conn-A: the write turn only. conn-B: resumed review (reject),
	// rework write turn, second review (pass) — the rejection's rework
	// legitimately re-ran the write phase exactly once.
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want exactly 1", c)
	}
	if c := connA.review.Load(); c != 0 {
		t.Fatalf("conn-A review turns = %d, want 0", c)
	}
	if c := connB.write.Load(); c != 1 {
		t.Fatalf("conn-B write turns = %d, want exactly 1 (rework)", c)
	}
	if c := connB.review.Load(); c != 2 {
		t.Fatalf("conn-B review turns = %d, want exactly 2 (reject + pass)", c)
	}
	waitAgentRunDone(t, f.st, "th-1", "planner")
	waitIdle(t, f.sched, "th-1")
	waitSlotCount(t, f.sched, "w1", 0)
}
