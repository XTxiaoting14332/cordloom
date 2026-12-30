package scheduler

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
)

// connSwapDeadlineOnCall builds a PreDispatch hook (assign to
// preRunTurnPreDispatchHook) that fires exactly once on the wantCall-th
// run_turn dispatch: it swaps the worker's connection generation — the
// dead conn's RemoteNode is closed before the transport's send checks —
// then sleeps several multiples of the turn budget so the turn
// sub-context's own deadline has certainly passed by the time RunTurn
// returns. callWithDelivery checks rn.closed BEFORE ctx.Err(), so the
// node reports the pure connection verdict (ErrTurnNotSent wrapping
// ErrNodeOffline, no context cause in the wrap chain) even though
// turnCtx.Err() would already read DeadlineExceeded — the exact window
// where judging the cause from a post-return sub-context snapshot
// misclassifies a reported disconnect as a turn timeout.
func connSwapDeadlineOnCall(want int32, turnTimeout time.Duration, swap func() (string, *rollWorker, error), clear func()) (*connSwapResult, func()) {
	res := &connSwapResult{done: make(chan struct{})}
	var calls int32
	hook := func() {
		if atomic.AddInt32(&calls, 1) != want {
			return
		}
		clear()
		res.connID, res.rw, res.err = swap()
		// The disconnect verdict is already determined; outlive the
		// turn deadline so the sub-context reads expired on return.
		time.Sleep(3 * turnTimeout)
		close(res.done)
	}
	return res, hook
}

// A write turn whose run_turn is rejected pre-send by a DEAD connection
// while the turn's own deadline expires inside the return window must
// still requeue: the node reported a pure disconnect cause — no
// context error in the wrap chain — so the expired sub-context cannot
// reclassify it as a timeout. The claim parks to 'pending', the retry
// delivers exactly once on the replacement connection, the unsent
// attempt's reservation is refunded exactly once, and nothing is
// replayed on the dead conn.
func TestDagWriteTurnNotSentConnDropOutlivesTurnDeadline(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	const turnTimeout = 150 * time.Millisecond
	f.sched.turnTimeout = turnTimeout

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
	task := dagTask("t1", "executor", "执行者", "write", "断线未送达且子上下文已过期的写回合")
	task.NodeHint = "w1"
	// Coordinator is "planner" so its post-graph serial turn never
	// pollutes the executor delivery counters — and the exhausted
	// budget skips it entirely.
	seedDagGraph(t, f.st, "th-1", "g-unsent-cause-write", "planner", task)

	// preRunTurnPreDispatchHook call 1 is the write turn's RunTurn
	// dispatch: the entry was already verified against conn-A, the swap
	// closes conn-A before the request is written, and the turn
	// deadline expires before RunTurn returns — the transport still
	// reports the pure disconnect verdict because rn.closed is checked
	// before ctx.Err().
	res, hook := connSwapDeadlineOnCall(1, turnTimeout, func() (string, *rollWorker, error) {
		return replaceWorkerConn(f, rwA, "w1", connAID, 2, connB.handler("实现完成。", passReview))
	}, func() { preRunTurnPreDispatchHook = nil })
	preRunTurnPreDispatchHook = hook
	defer connSwapCleanup(f, res)
	// LIFO: drains the post-aggregate coordinator chain BEFORE the hook
	// cleanup clears the package vars — its runChain still reads them.
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-unsent-cause-write")

	select {
	case <-res.done:
	case <-time.After(10 * time.Second):
		t.Fatal("preRunTurnPreDispatchHook never fired for the write turn")
	}
	if res.err != nil {
		t.Fatal(res.err)
	}
	if res.connID == "" || res.connID == connAID {
		t.Fatalf("conn id did not change: %q -> %q", connAID, res.connID)
	}

	finalG := waitDagTerminal(t, f.st, "g-unsent-cause-write")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (expired sub-context must not mask the disconnect requeue)", finalG)
	}
	got := graphTasks(t, f.st, "g-unsent-cause-write")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}

	// The unsent attempt never reached the worker handler; the
	// re-claimed attempt delivered exactly once on the replacement
	// connection. The failed dispatch still left an honest 'failed'
	// run row.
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
		t.Fatalf("turns_used = %d, want exactly 1 (unsent attempt refunded once; only the delivered retry charged)", th.TurnsUsed)
	}
	if th.Status == "outcome_unknown" {
		t.Fatal("thread must not be frozen: the unsent turn provably never reached the wire")
	}
}

// Same contract one stage later: the review turn's run_turn is rejected
// pre-send by the dead connection while its turn deadline expires in
// the return window. The in_review claim parks back to 'pending' with
// the checkpoint intact — the committed write phase is never replayed —
// and the review delivers exactly once on the live connection.
func TestDagReviewTurnNotSentConnDropOutlivesTurnDeadline(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	const turnTimeout = 150 * time.Millisecond
	f.sched.turnTimeout = turnTimeout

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
	task := dagTask("t1", "executor", "执行者", "write", "断线未送达且子上下文已过期的审查回合")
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
	seedDagGraph(t, f.st, "th-1", "g-unsent-cause-review", "planner", task)

	// preRunTurnPreDispatchHook call order is deterministic: call 1 is
	// the write turn's RunTurn (delivers normally on the live conn-A),
	// call 2 is the review turn's — the swap lands there so the review
	// request is rejected before any bytes are written while the turn
	// deadline expires before RunTurn returns.
	res, hook := connSwapDeadlineOnCall(2, turnTimeout, func() (string, *rollWorker, error) {
		return replaceWorkerConn(f, rwA, "w1", connAID, 2, connB.handler("不应到达", passReview))
	}, func() { preRunTurnPreDispatchHook = nil })
	preRunTurnPreDispatchHook = hook
	defer connSwapCleanup(f, res)
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-unsent-cause-review")

	select {
	case <-res.done:
	case <-time.After(10 * time.Second):
		t.Fatal("preRunTurnPreDispatchHook never fired for the review turn")
	}
	if res.err != nil {
		t.Fatal(res.err)
	}
	if res.connID == "" || res.connID == connAID {
		t.Fatalf("conn id did not change: %q -> %q", connAID, res.connID)
	}

	finalG := waitDagTerminal(t, f.st, "g-unsent-cause-review")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (expired sub-context must not mask the review requeue)", finalG)
	}
	got := graphTasks(t, f.st, "g-unsent-cause-review")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.RetryCount != 0 {
		t.Fatalf("retry_count = %d, want 0 (review passed on first delivery)", got.RetryCount)
	}

	// Write delivered once on conn-A and was never replayed; the unsent
	// review attempt never reached either worker and the re-claimed
	// review delivered once on conn-B.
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
		t.Fatalf("turns_used = %d, want exactly 2 (unsent review attempt refunded once)", th.TurnsUsed)
	}
	if th.Status == "outcome_unknown" {
		t.Fatal("thread must not be frozen: the unsent review provably never reached the wire")
	}
}
