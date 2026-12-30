package scheduler

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// connSwapResult carries the outcome of a hook-triggered connection
// replacement so the test can await the swap deterministically.
type connSwapResult struct {
	connID string
	rw     *rollWorker
	err    error
	done   chan struct{}
}

// connSwapOnCall builds an eval hook (preRunTurnEvalHook or
// sessionPrepareEvalHook — both are func()) that swaps the worker's
// connection generation exactly once, when the wantCall-th dispatch
// happens, then clears itself via clear so later dispatches (the
// re-claimed attempt, the coordinator turn) see a nil hook. The swap
// registers the replacement BEFORE stopping the old worker, so the dead
// conn's RemoteNode is already closed when the in-flight call resumes —
// run_turn rejects with ErrTurnNotSent and session RPCs with
// ErrNodeOffline, both provably pre-delivery.
func connSwapOnCall(want int32, swap func() (string, *rollWorker, error), clear func()) (*connSwapResult, func()) {
	res := &connSwapResult{done: make(chan struct{})}
	var calls int32
	hook := func() {
		if atomic.AddInt32(&calls, 1) != want {
			return
		}
		clear()
		res.connID, res.rw, res.err = swap()
		close(res.done)
	}
	return res, hook
}

// connSwapCleanup is the deferred counterpart of connSwapOnCall: it
// clears both eval hooks and stops the replacement worker if the swap
// produced one.
func connSwapCleanup(f *rollFixture, res *connSwapResult) {
	preRunTurnEvalHook = nil
	sessionPrepareEvalHook = nil
	if res != nil && res.rw != nil {
		f.stop(res.rw)
	}
}

// countRunsByAgent returns the statuses of run rows for agentID on the
// thread — proof of how many turn attempts reached the run-record stage.
func countRunsByAgent(t *testing.T, st *store.Store, threadID, agentID string) []string {
	t.Helper()
	runs, err := st.ListRuns(context.Background(), threadID, 50)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, r := range runs {
		if r.AgentID == agentID {
			out = append(out, r.Status)
		}
	}
	return out
}

// A DAG write turn whose run_turn request provably never reached the
// worker (connection replaced between entry verification and dispatch)
// must requeue instead of failing: the claim parks back to 'pending',
// the next pass re-claims on the live connection generation and the
// turn delivers exactly once there. Nothing may be delivered on the
// dead connection — ErrTurnNotSent means the request never hit the wire.
func TestDagWriteTurnNotSentRequeuesAndCompletesOnNewConn(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	// Tighten the thread budget to exactly ONE turn — the successful
	// retry is the only delivery the budget may pay for. The unsent
	// attempt must refund its reservation, or the retry would hit
	// budget exhaustion and fail the task visibly.
	ch, err := f.st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.TurnBudget = 1
	if err := f.st.UpdateChannel(ctx, ch); err != nil {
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
	task := dagTask("t1", "executor", "执行者", "write", "未投递写回合自动重排")
	task.NodeHint = "w1"
	// Coordinator is "planner" so its post-graph serial turn never
	// pollutes the executor delivery counters.
	seedDagGraph(t, f.st, "th-1", "g-unsent-write", "planner", task)

	// preRunTurnEvalHook call 1 is the write turn's RunTurn dispatch:
	// the entry was already verified against conn-A, the swap closes
	// conn-A before the request is written, and RunTurn returns
	// ErrTurnNotSent — provably no remote side effects.
	res, hook := connSwapOnCall(1, func() (string, *rollWorker, error) {
		return replaceWorkerConn(f, rwA, "w1", connAID, 2, connB.handler("实现完成。", passReview))
	}, func() { preRunTurnEvalHook = nil })
	preRunTurnEvalHook = hook
	defer connSwapCleanup(f, res)
	// LIFO: drains the post-aggregate coordinator chain BEFORE the hook
	// cleanup clears the package vars — its runChain still reads them.
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-unsent-write")

	select {
	case <-res.done:
	case <-time.After(10 * time.Second):
		t.Fatal("preRunTurnEvalHook never fired for the write turn")
	}
	if res.err != nil {
		t.Fatal(res.err)
	}
	if res.connID == "" || res.connID == connAID {
		t.Fatalf("conn id did not change: %q -> %q", connAID, res.connID)
	}

	finalG := waitDagTerminal(t, f.st, "g-unsent-write")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got := graphTasks(t, f.st, "g-unsent-write")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}

	// The unsent attempt never reached the worker handler; the re-claimed
	// attempt delivered exactly once on the replacement connection. The
	// failed dispatch still left an honest 'failed' run row.
	if c := connA.write.Load(); c != 0 {
		t.Fatalf("conn-A write turns = %d, want 0 (request never sent)", c)
	}
	if c := connB.write.Load(); c != 1 {
		t.Fatalf("conn-B write turns = %d, want exactly 1", c)
	}
	statuses := countRunsByAgent(t, f.st, "th-1", "executor")
	failed, done := 0, 0
	for _, s := range statuses {
		switch s {
		case "failed":
			failed++
		case "done":
			done++
		}
	}
	if failed != 1 || done != 1 {
		t.Fatalf("executor run rows = %v, want exactly one failed (unsent) + one done", statuses)
	}
	waitSlotCount(t, f.sched, "w1", 0)
	// Budget was exactly 1: the unsent attempt's reservation was
	// refunded, so only the delivered retry was charged — turns_used
	// settles at 1 and the post-graph coordinator turn is skipped.
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 1 {
		t.Fatalf("turns_used = %d, want exactly 1 (unsent attempt refunded; only the delivered retry charged)", th.TurnsUsed)
	}
}

// The same provably-undelivered contract applies one stage earlier: when
// session preparation (EnsureSession) loses the worker connection before
// the turn is dispatched, the DAG task requeues instead of failing. No
// run row exists for the failed attempt because CreateRun happens after
// session preparation.
func TestDagWriteEnsureSessionDisconnectRequeues(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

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
	task := dagTask("t1", "executor", "执行者", "write", "会话准备断线自动重排")
	task.NodeHint = "w1"
	seedDagGraph(t, f.st, "th-1", "g-unsent-ensure", "planner", task)

	// sessionPrepareEvalHook call 1 is the write turn's EnsureSession:
	// the swap closes conn-A first, so the session RPC rejects with
	// ErrNodeOffline — session preparation carries no turn side effects,
	// so the claim is safe to requeue.
	res, hook := connSwapOnCall(1, func() (string, *rollWorker, error) {
		return replaceWorkerConn(f, rwA, "w1", connAID, 2, connB.handler("实现完成。", passReview))
	}, func() { sessionPrepareEvalHook = nil })
	sessionPrepareEvalHook = hook
	defer connSwapCleanup(f, res)
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-unsent-ensure")

	select {
	case <-res.done:
	case <-time.After(10 * time.Second):
		t.Fatal("sessionPrepareEvalHook never fired for the write turn")
	}
	if res.err != nil {
		t.Fatal(res.err)
	}

	finalG := waitDagTerminal(t, f.st, "g-unsent-ensure")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got := graphTasks(t, f.st, "g-unsent-ensure")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if c := connA.write.Load(); c != 0 {
		t.Fatalf("conn-A write turns = %d, want 0", c)
	}
	if c := connB.write.Load(); c != 1 {
		t.Fatalf("conn-B write turns = %d, want exactly 1", c)
	}
	// EnsureSession failed before CreateRun: only the successful attempt
	// left a run row.
	statuses := countRunsByAgent(t, f.st, "th-1", "executor")
	if len(statuses) != 1 || statuses[0] != "done" {
		t.Fatalf("executor run rows = %v, want exactly one done (no row for pre-run failure)", statuses)
	}
	waitSlotCount(t, f.sched, "w1", 0)
	waitAgentRunDone(t, f.st, "th-1", "planner")
}

// The review turn follows the same contract: when its run_turn request
// provably never reached the worker, the in_review claim parks back to
// 'pending' with the checkpoint intact — the committed write phase is
// never replayed and the review delivers exactly once on the live
// connection.
func TestDagReviewTurnNotSentRequeuesAndReviewsOnce(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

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
	task := dagTask("t1", "executor", "执行者", "write", "未投递审查回合自动重排")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	// Budget exactly covers the two DELIVERED turns (write + review):
	// the unsent review attempt must refund its reservation or the
	// review retry would hit budget exhaustion.
	ch, err := f.st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.TurnBudget = 2
	if err := f.st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}
	seedDagGraph(t, f.st, "th-1", "g-unsent-review", "planner", task)

	// preRunTurnEvalHook call order is deterministic: call 1 is the
	// write turn's RunTurn (delivered on conn-A), call 2 is the review
	// turn's RunTurn — the swap lands there so the review request is
	// rejected before any bytes are written.
	res, hook := connSwapOnCall(2, func() (string, *rollWorker, error) {
		return replaceWorkerConn(f, rwA, "w1", connAID, 2, connB.handler("不应到达", passReview))
	}, func() { preRunTurnEvalHook = nil })
	preRunTurnEvalHook = hook
	defer connSwapCleanup(f, res)
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-unsent-review")

	select {
	case <-res.done:
	case <-time.After(10 * time.Second):
		t.Fatal("preRunTurnEvalHook never fired for the review turn")
	}
	if res.err != nil {
		t.Fatal(res.err)
	}

	finalG := waitDagTerminal(t, f.st, "g-unsent-review")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got := graphTasks(t, f.st, "g-unsent-review")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.RetryCount != 0 {
		t.Fatalf("retry_count = %d, want 0 (review passed on first delivery)", got.RetryCount)
	}

	// Write delivered once on conn-A; the unsent review attempt never
	// reached either worker and the re-claimed review delivered once on
	// conn-B — the write phase was never replayed.
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want exactly 1", c)
	}
	if c := connA.review.Load(); c != 0 {
		t.Fatalf("conn-A review turns = %d, want 0 (request never sent)", c)
	}
	if c := connB.write.Load(); c != 0 {
		t.Fatalf("conn-B write turns = %d, want 0 (write phase must not replay)", c)
	}
	if c := connB.review.Load(); c != 1 {
		t.Fatalf("conn-B review turns = %d, want exactly 1", c)
	}
	// The failed review dispatch recorded a run row before RunTurn; the
	// successful retry recorded another — two reviewer rows total.
	statuses := countRunsByAgent(t, f.st, "th-1", "reviewer")
	failed, done := 0, 0
	for _, s := range statuses {
		switch s {
		case "failed":
			failed++
		case "done":
			done++
		}
	}
	if failed != 1 || done != 1 {
		t.Fatalf("reviewer run rows = %v, want exactly one failed (unsent) + one done", statuses)
	}
	waitSlotCount(t, f.sched, "w1", 0)
	// Budget was exactly 2: write (1) + delivered review (1). The unsent
	// review attempt refunded its reservation, so turns_used settles at
	// 2 and the post-graph coordinator turn is skipped.
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 2 {
		t.Fatalf("turns_used = %d, want exactly 2 (unsent review attempt refunded)", th.TurnsUsed)
	}
}

// Review session preparation gets the same treatment: EnsureSession
// losing the connection proves the review turn was never dispatched, so
// the in_review claim requeues with its checkpoint — WriteResult and
// phase intact — instead of failing a committed write phase. No run row
// exists for the failed attempt (CreateRun follows session prep).
func TestDagReviewEnsureSessionDisconnectRequeues(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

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
	task := dagTask("t1", "executor", "执行者", "write", "审查会话准备断线自动重排")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-unsent-rev-ensure", "planner", task)

	// sessionPrepareEvalHook call order: call 1 is the write turn's
	// EnsureSession (succeeds on conn-A), call 2 is the review turn's
	// EnsureSession — the swap lands there.
	res, hook := connSwapOnCall(2, func() (string, *rollWorker, error) {
		return replaceWorkerConn(f, rwA, "w1", connAID, 2, connB.handler("不应到达", passReview))
	}, func() { sessionPrepareEvalHook = nil })
	sessionPrepareEvalHook = hook
	defer connSwapCleanup(f, res)
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-unsent-rev-ensure")

	select {
	case <-res.done:
	case <-time.After(10 * time.Second):
		t.Fatal("sessionPrepareEvalHook never fired for the review turn")
	}
	if res.err != nil {
		t.Fatal(res.err)
	}

	finalG := waitDagTerminal(t, f.st, "g-unsent-rev-ensure")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got := graphTasks(t, f.st, "g-unsent-rev-ensure")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.RetryCount != 0 {
		t.Fatalf("retry_count = %d, want 0", got.RetryCount)
	}
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want exactly 1", c)
	}
	if c := connA.review.Load(); c != 0 {
		t.Fatalf("conn-A review turns = %d, want 0", c)
	}
	if c := connB.write.Load(); c != 0 {
		t.Fatalf("conn-B write turns = %d, want 0 (write phase must not replay)", c)
	}
	if c := connB.review.Load(); c != 1 {
		t.Fatalf("conn-B review turns = %d, want exactly 1", c)
	}
	// The failed EnsureSession preceded CreateRun: only the successful
	// review attempt left a run row.
	statuses := countRunsByAgent(t, f.st, "th-1", "reviewer")
	if len(statuses) != 1 || statuses[0] != "done" {
		t.Fatalf("reviewer run rows = %v, want exactly one done (no row for pre-run failure)", statuses)
	}
	waitSlotCount(t, f.sched, "w1", 0)
	waitAgentRunDone(t, f.st, "th-1", "planner")
}

// A write turn that was genuinely dispatched and then lost its
// connection mid-flight keeps the outcome_unknown freeze: the request
// may have reached the worker, so the task must NOT be revived by the
// unsent-requeue path and nothing may be delivered on the replacement
// connection.
func TestDagWriteInFlightDisconnectStaysOutcomeUnknown(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	started := make(chan struct{})
	var startedOnce sync.Once
	rtOld := runtime.NewMockRuntime(func(ctx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "executor" {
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
	connAID := execA.Info().ConnID
	if connAID == "" {
		t.Fatal("old connection has no conn id")
	}

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "executor", "执行者", "write", "在途断线保持结果未知")
	task.NodeHint = "w1"
	seedDagGraph(t, f.st, "th-1", "g-unsent-inflight", "planner", task)

	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-unsent-inflight")

	// The write turn IS delivered (the worker handler is running), then
	// the connection dies mid-flight: the outcome is genuinely unknown.
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("write turn never reached the worker")
	}
	var connB reviewTurnCounts
	_, rwB, err := replaceWorkerConn(f, rwA, "w1", connAID, 2, connB.handler("不应到达", passReview))
	if err != nil {
		t.Fatal(err)
	}
	defer f.stop(rwB)

	finalG := waitDagTerminal(t, f.st, "g-unsent-inflight")
	if finalG.Status == "done" {
		t.Fatalf("graph unexpectedly done: %+v", finalG)
	}
	got := graphTasks(t, f.st, "g-unsent-inflight")["t1"]
	if got.Status != "outcome_unknown" {
		t.Fatalf("task = %s err=%s, want outcome_unknown (possibly delivered — never auto-retried)", got.Status, got.Error)
	}
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread status = %s, want outcome_unknown", th.Status)
	}

	// Nothing may be delivered on the replacement connection, and the
	// frozen task must not revive on later engine passes.
	time.Sleep(300 * time.Millisecond)
	if c := connB.write.Load(); c != 0 {
		t.Fatalf("conn-B write turns = %d, want 0 (frozen task never replayed)", c)
	}
	got = graphTasks(t, f.st, "g-unsent-inflight")["t1"]
	if got.Status != "outcome_unknown" {
		t.Fatalf("frozen task revived: status=%s", got.Status)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// Re-claiming an in_review task from a MIXED agent pool must not
// downgrade it to read access for a plan-mode candidate: that would
// route runTask past the review branch — skipping the pending review
// and silently treating the committed write phase as finished. The
// pool's first claim legitimately picks the write-capable executor;
// after the review defers, enabling the plan-mode pool member must
// still preserve Access=="write" so the review resumes.
func TestDagMixedPoolInReviewReclaimKeepsWriteAccess(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	oldRetry := dagNodePauseRetry
	dagNodePauseRetry = 50 * time.Millisecond
	defer func() { dagNodePauseRetry = oldRetry }()

	// planner2 starts DISABLED so the first pool claim can only pick
	// executor; it is enabled later so the in_review re-claim must
	// choose between a plan-mode and a write-mode candidate.
	if err := f.st.CreateAgent(ctx, store.Agent{
		ID:         "planner2",
		Name:       "规划二",
		RolePrompt: "第二规划者",
		Runtime:    "mock",
		Mode:       "plan",
		Enabled:    false,
	}); err != nil {
		t.Fatal(err)
	}

	var writeCalls, reviewCalls, poolCalls atomic.Int32
	var pauseOnce atomic.Bool
	rt := runtime.NewMockRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			writeCalls.Add(1)
			// Pause the node as the write turn completes: the review
			// assignment that follows must defer, not fail.
			if pauseOnce.CompareAndSwap(false, true) {
				f.sched.PauseNode("w1", "test upgrade")
			}
			return "实现完成。", nil
		case "reviewer":
			reviewCalls.Add(1)
			return "审查通过。", nil
		case "planner2":
			poolCalls.Add(1)
			return "规划二不应执行任务轮次。", nil
		default:
			return "协调完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
		}
	})
	rw := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rt}
	})
	defer f.stop(rw)

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "", "", "write", "混合池恢复不得降级为只读")
	task.AgentPool = `["planner2","executor"]`
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-pool-review", "planner", task)

	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-pool-review")

	// The write phase commits on executor, the review assignment defers
	// while the node is paused, and the claim parks pending carrying the
	// in_review checkpoint.
	waitDagTaskState(t, f.st, "g-pool-review", "t1", func(cur store.DagTask) bool {
		cp := parseDagTaskCheckpoint(cur.PauseCheckpoint)
		return cur.Status == "pending" && cp.Phase == "in_review"
	}, "in_review park before pool re-claim")

	// Enable the plan-mode pool member and release the node: the
	// re-claim picks planner2 (first pool member on a load tie) but must
	// keep Access=="write" because write-phase work is already owed.
	pl2, err := f.st.GetAgent(ctx, "planner2")
	if err != nil {
		t.Fatal(err)
	}
	pl2.Enabled = true
	if err := f.st.UpdateAgent(ctx, pl2); err != nil {
		t.Fatal(err)
	}
	f.sched.UnpauseNode("w1")

	finalG := waitDagTerminal(t, f.st, "g-pool-review")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got := graphTasks(t, f.st, "g-pool-review")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.AgentID != "planner2" {
		t.Fatalf("re-claim agent = %q, want planner2 (proves the plan-mode candidate won the pool claim)", got.AgentID)
	}
	if got.Access != "write" {
		t.Fatalf("re-claimed access = %q, want write (in_review must not downgrade to read)", got.Access)
	}
	if got.RetryCount != 0 {
		t.Fatalf("retry_count = %d, want 0", got.RetryCount)
	}

	// Exactly one write turn (executor) and one review turn (reviewer):
	// the plan-mode claimant never ran a task turn — the in_review
	// checkpoint routed straight to review.
	if c := writeCalls.Load(); c != 1 {
		t.Fatalf("write turns = %d, want exactly 1", c)
	}
	if c := reviewCalls.Load(); c != 1 {
		t.Fatalf("review turns = %d, want exactly 1 (review must not be skipped)", c)
	}
	if c := poolCalls.Load(); c != 0 {
		t.Fatalf("planner2 turns = %d, want 0 (in_review resume must not replay a write/read turn)", c)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// A REAL disconnect — the worker process dies and the hub's offline
// callback genuinely fires — must not freeze a task whose turn has
// provably not been dispatched yet. The offline scan sees status
// 'running' but the live engine reports turnPreDispatch, so the freeze
// is skipped; session preparation then fails on the dead connection,
// the sentinel requeue parks the claim, and the respawned worker
// completes the turn. With a budget of exactly one, completion also
// proves the unsent attempt's reservation was refunded.
func TestDagWriteRealDisconnectCallbackFirstRecovers(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	ch, err := f.st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.TurnBudget = 1
	if err := f.st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}

	var connA, connB reviewTurnCounts
	rtOld := runtime.NewMockRuntime(connA.handler("实现完成。", passReview))
	rwA := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	defer f.stop(rwA) // no-op if the hook already killed it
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
	task := dagTask("t1", "executor", "执行者", "write", "真实断线回调不得冻结未投递任务")
	task.NodeHint = "w1"
	seedDagGraph(t, f.st, "th-1", "g-real-disc-write", "planner", task)

	// Inside the write turn's session preparation — task is 'running'
	// but the turn has not crossed the node send boundary — kill the
	// worker for real:
	// the hub fires the offline callback while the claim is provably
	// pre-delivery. The manual handleNodeOffline makes the callback's
	// freeze scan deterministic (the real one races asynchronously and
	// is idempotent against the same guards). Respawn immediately so
	// the requeued claim can be assigned and delivered on conn-B.
	var rwB *rollWorker
	hookFired := make(chan struct{})
	sessionPrepareEvalHook = func() {
		sessionPrepareEvalHook = nil
		defer close(hookFired)
		stopWorkerAndWaitOffline(t, f, rwA, "w1")
		f.sched.handleNodeOffline("w1", connAID)
		rtNew := runtime.NewMockRuntime(connB.handler("实现完成。", passReview))
		rwB = f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
			c.MaxConcurrent = 2
			c.Runtimes = map[string]runtime.Runtime{"mock": rtNew}
		})
	}
	defer func() {
		sessionPrepareEvalHook = nil
		if rwB != nil {
			f.stop(rwB)
		}
	}()
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-real-disc-write")

	select {
	case <-hookFired:
	case <-time.After(10 * time.Second):
		t.Fatal("sessionPrepareEvalHook never fired for the write turn")
	}

	finalG := waitDagTerminal(t, f.st, "g-real-disc-write")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (pre-dispatch task must recover, not freeze)", finalG)
	}
	got := graphTasks(t, f.st, "g-real-disc-write")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if c := connA.write.Load(); c != 0 {
		t.Fatalf("conn-A write turns = %d, want 0 (EnsureSession died before dispatch)", c)
	}
	if c := connB.write.Load(); c != 1 {
		t.Fatalf("conn-B write turns = %d, want exactly 1", c)
	}
	// Budget was exactly 1: the killed attempt refunded its reservation,
	// so only the delivered retry was charged.
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 1 {
		t.Fatalf("turns_used = %d, want exactly 1 (unsent attempt refunded under real disconnect)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// Same real-disconnect ordering one stage later: the REVIEW turn's
// session preparation dies on the killed connection while the task sits
// 'in_review' with the turn still pre-dispatch. The offline callback must
// not freeze the claim; the sentinel requeue preserves the in_review
// checkpoint, and the respawned worker runs the review exactly once —
// the committed write phase is never replayed.
func TestDagReviewRealDisconnectCallbackFirstRecovers(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	ch, err := f.st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.TurnBudget = 2
	if err := f.st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}

	var connA, connB reviewTurnCounts
	rtOld := runtime.NewMockRuntime(connA.handler("实现完成。", passReview))
	rwA := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	defer f.stop(rwA) // no-op if the hook already killed it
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
	task := dagTask("t1", "executor", "执行者", "write", "真实断线回调不得冻结未投递审查")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-real-disc-review", "planner", task)

	// sessionPrepareEvalHook call order: call 1 is the write turn's
	// EnsureSession (succeeds on conn-A), call 2 is the review turn's —
	// the kill + offline callback + respawn land there while the task
	// sits 'in_review' pre-dispatch.
	var rwB *rollWorker
	var calls int32
	hookFired := make(chan struct{})
	sessionPrepareEvalHook = func() {
		if atomic.AddInt32(&calls, 1) != 2 {
			return
		}
		sessionPrepareEvalHook = nil
		defer close(hookFired)
		stopWorkerAndWaitOffline(t, f, rwA, "w1")
		f.sched.handleNodeOffline("w1", connAID)
		rtNew := runtime.NewMockRuntime(connB.handler("不应到达", passReview))
		rwB = f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
			c.MaxConcurrent = 2
			c.Runtimes = map[string]runtime.Runtime{"mock": rtNew}
		})
	}
	defer func() {
		sessionPrepareEvalHook = nil
		if rwB != nil {
			f.stop(rwB)
		}
	}()
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-real-disc-review")

	select {
	case <-hookFired:
	case <-time.After(10 * time.Second):
		t.Fatal("sessionPrepareEvalHook never fired for the review turn")
	}

	finalG := waitDagTerminal(t, f.st, "g-real-disc-review")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (pre-dispatch review must recover, not freeze)", finalG)
	}
	got := graphTasks(t, f.st, "g-real-disc-review")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.RetryCount != 0 {
		t.Fatalf("retry_count = %d, want 0", got.RetryCount)
	}
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want exactly 1", c)
	}
	if c := connA.review.Load(); c != 0 {
		t.Fatalf("conn-A review turns = %d, want 0 (EnsureSession died before dispatch)", c)
	}
	if c := connB.write.Load(); c != 0 {
		t.Fatalf("conn-B write turns = %d, want 0 (write phase must not replay)", c)
	}
	if c := connB.review.Load(); c != 1 {
		t.Fatalf("conn-B review turns = %d, want exactly 1", c)
	}
	// Budget was exactly 2: write (1) + delivered review (1); the killed
	// review attempt refunded its reservation.
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 2 {
		t.Fatalf("turns_used = %d, want exactly 2 (unsent review attempt refunded under real disconnect)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// A review REJECTION requeues the task for write rework. When the pool
// mixes a plan-mode agent with a write-capable one, the rework claim
// must skip plan candidates entirely: a plan-mode runtime cannot
// execute the owed write turn, so letting it win the claim would run
// write work under read-only permissions. Here planner2 is enabled
// only after the rejection — the re-claim must fall through to
// executor, which runs the rework write and the second review.
func TestDagMixedPoolReworkSkipsPlanAgents(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	// The paused-node claim defer backs off dagNodePauseRetry (15s by
	// default) before releasing the task — far beyond the test's
	// terminal wait. Shrink it so the post-unpause re-claim lands
	// quickly; same trick the in_review pool test uses.
	oldRetry := dagNodePauseRetry
	dagNodePauseRetry = 50 * time.Millisecond
	defer func() { dagNodePauseRetry = oldRetry }()

	if err := f.st.CreateAgent(ctx, store.Agent{
		ID:         "planner2",
		Name:       "规划二",
		RolePrompt: "第二规划者",
		Runtime:    "mock",
		Mode:       "plan",
		Enabled:    false,
	}); err != nil {
		t.Fatal(err)
	}

	var writeCalls, reviewCalls, plannerCalls atomic.Int32
	var pauseOnce atomic.Bool
	rt := runtime.NewMockRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			writeCalls.Add(1)
			return "实现完成。", nil
		case "reviewer":
			n := reviewCalls.Add(1)
			if n == 1 {
				// Pause the node as the rejection lands: the rework
				// re-claim must defer while the node is down, giving
				// the test a deterministic window to enable the
				// plan-mode pool member BEFORE the re-claim happens.
				if pauseOnce.CompareAndSwap(false, true) {
					f.sched.PauseNode("w1", "test rework window")
				}
				return "TASK_FAILED: 边界处理缺失，请返工", nil
			}
			return "复审通过。", nil
		case "planner2":
			plannerCalls.Add(1)
			return "规划二不应执行返工写回合。", nil
		default:
			return "协调完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
		}
	})
	rw := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rt}
	})
	defer f.stop(rw)

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "", "", "write", "混合池返工不得交给只读 Agent")
	task.AgentPool = `["planner2","executor"]`
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-pool-rework", "planner", task)

	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-pool-rework")

	// First review rejects: the task requeues with review_feedback —
	// write-phase work is owed again. The engine promotes pending ->
	// ready before the (paused) node assignment defers, so accept both.
	waitDagTaskState(t, f.st, "g-pool-rework", "t1", func(cur store.DagTask) bool {
		return (cur.Status == "pending" || cur.Status == "ready") &&
			cur.ReviewFeedback != "" && cur.RetryCount == 1
	}, "rework queued after review rejection")

	// Enable the plan-mode pool member and release the node: the
	// re-claim must skip planner2 — writeTurnPending excludes plan
	// candidates — and land on executor for the rework write turn.
	pl2, err := f.st.GetAgent(ctx, "planner2")
	if err != nil {
		t.Fatal(err)
	}
	pl2.Enabled = true
	if err := f.st.UpdateAgent(ctx, pl2); err != nil {
		t.Fatal(err)
	}
	f.sched.UnpauseNode("w1")

	finalG := waitDagTerminal(t, f.st, "g-pool-rework")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got := graphTasks(t, f.st, "g-pool-rework")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.AgentID != "executor" {
		t.Fatalf("rework agent = %q, want executor (plan-mode planner2 must be skipped)", got.AgentID)
	}
	if got.RetryCount != 1 {
		t.Fatalf("retry_count = %d, want 1", got.RetryCount)
	}

	// executor ran the initial write AND the rework write; the reviewer
	// rejected once then passed; planner2 never ran a task turn.
	if c := writeCalls.Load(); c != 2 {
		t.Fatalf("write turns = %d, want exactly 2 (initial + rework, both write-capable)", c)
	}
	if c := reviewCalls.Load(); c != 2 {
		t.Fatalf("review turns = %d, want exactly 2 (reject + pass)", c)
	}
	if c := plannerCalls.Load(); c != 0 {
		t.Fatalf("planner2 turns = %d, want 0 (plan-mode agent must not take write rework)", c)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}
