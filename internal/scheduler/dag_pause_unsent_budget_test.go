package scheduler

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
)

// pauseOverlapResult captures everything the deterministic hard-pause /
// provably-unsent overlap produces so the test goroutine can assert once
// the hook has fired and the pause has fully drained.
type pauseOverlapResult struct {
	connID    string
	rw        *rollWorker
	swapErr   error
	hookErr   error
	pauseRes  PauseGraphResult
	pauseErr  error
	done      chan struct{}
	pauseDone chan struct{}
}

// pauseUnsentOverlapHook returns an eval hook (assign to
// sessionPrepareEvalHook or preRunTurnEvalHook) that fires exactly once
// on the wantCall-th dispatch. Inside that firing it:
//
//  1. runs swap — killing the worker connection and registering its
//     replacement BEFORE the imminent session RPC or run_turn executes,
//     so the turn provably never reaches the wire (ErrNodeOffline for
//     session preparation, node.ErrTurnNotSent for run_turn);
//  2. starts PauseTaskGraph on a separate goroutine — it must drain the
//     engine, so it can never run inline inside the hook;
//  3. blocks until the engine context is actually cancelled, guaranteeing
//     the unsent verdict is always processed AFTER the hard pause killed
//     e.ctx — the exact window where the turn-budget refund must still
//     fire exactly once.
//
// The wait is condition-polled on eng.ctx.Err(), never sleep-timed, and
// clear nils the package hook var so resumed turns and the post-graph
// coordinator chain see no hook.
func pauseUnsentOverlapHook(f *rollFixture, threadID string, want int32, swap func() (string, *rollWorker, error), clear func()) (*pauseOverlapResult, func()) {
	res := &pauseOverlapResult{
		done:      make(chan struct{}),
		pauseDone: make(chan struct{}),
	}
	var calls int32
	hook := func() {
		if atomic.AddInt32(&calls, 1) != want {
			return
		}
		clear()
		res.connID, res.rw, res.swapErr = swap()
		go func() {
			pres, perr := f.sched.PauseTaskGraph(context.Background(), threadID, "pause overlaps provably-unsent turn")
			res.pauseRes, res.pauseErr = pres, perr
			close(res.pauseDone)
		}()
		deadline := time.Now().Add(10 * time.Second)
		for {
			if eng := f.sched.dagEngineFor(threadID); eng != nil && eng.ctx.Err() != nil {
				break
			}
			if time.Now().After(deadline) {
				res.hookErr = fmt.Errorf("hard pause never cancelled the dag engine context")
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		close(res.done)
	}
	return res, hook
}

// pauseOverlapCleanup clears both eval hooks and stops the replacement
// worker if the swap produced one. Register it BEFORE the waitIdle defer
// so the post-aggregate coordinator chain drains while the hooks are
// still installed (its dispatches see want already consumed and no-op).
func pauseOverlapCleanup(f *rollFixture, res *pauseOverlapResult) {
	preRunTurnEvalHook = nil
	sessionPrepareEvalHook = nil
	if res != nil && res.rw != nil {
		f.stop(res.rw)
	}
}

// respawnWorkerConn kills the worker AND waits until the hub manager has
// fully dropped its RemoteNode (mgr.Get errors — the old conn's rn.closed
// is already true), then registers the replacement and waits for the new
// conn id. Unlike a bare conn swap this makes the dead generation's
// closed state observable, so the imminent session RPC or run_turn is
// GUARANTEED to report provably-unsent rather than racing an in-flight
// disconnect into outcome_unknown.
func respawnWorkerConn(f *rollFixture, old *rollWorker, nodeID, oldConnID string, maxConc int, handler runtime.MockHandler) (string, *rollWorker, error) {
	f.stop(old)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := f.mgr.Get(nodeID); err != nil {
			break
		}
		if time.Now().After(deadline) {
			return "", nil, fmt.Errorf("worker %s still registered after stop", nodeID)
		}
		time.Sleep(10 * time.Millisecond)
	}
	rtNew := runtime.NewMockRuntime(handler)
	rwNew := f.spawnConfig(nodeID, "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = maxConc
		c.Runtimes = map[string]runtime.Runtime{"mock": rtNew}
	})
	deadline = time.Now().Add(5 * time.Second)
	for {
		if exec, err := f.mgr.Get(nodeID); err == nil {
			if info := exec.Info(); info.ConnID != "" && info.ConnID != oldConnID {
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

// awaitPauseOverlap blocks until the overlap hook fired, the conn swap
// succeeded and PauseTaskGraph fully drained, then returns the pause
// result. Every failure is asserted here in the test goroutine — hooks
// never call t.Fatal.
func awaitPauseOverlap(t *testing.T, res *pauseOverlapResult, what string) PauseGraphResult {
	t.Helper()
	select {
	case <-res.done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s: eval hook never fired", what)
	}
	if res.hookErr != nil {
		t.Fatal(res.hookErr)
	}
	if res.swapErr != nil {
		t.Fatal(res.swapErr)
	}
	if res.connID == "" {
		t.Fatal("connection was not replaced under a new conn id")
	}
	select {
	case <-res.pauseDone:
	case <-time.After(15 * time.Second):
		t.Fatal("PauseTaskGraph did not return after engine drain")
	}
	if res.pauseErr != nil {
		t.Fatalf("PauseTaskGraph: %v", res.pauseErr)
	}
	return res.pauseRes
}

// A hard pause that lands while a write turn's session preparation is
// dying on a lost connection must still treat the attempt as provably
// unsent: the reservation is refunded exactly once even though the
// engine context is already cancelled, the task parks pending with its
// running checkpoint, and the tight budget still lets the resumed turn
// deliver — final turns_used counts only actually-delivered turns.
func TestDagWriteEnsureSessionPauseOverlapRefundsBudget(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	// Budget exactly covers the two DELIVERED turns (a + b's retry): the
	// unsent b attempt must refund its reservation or the resume hits
	// budget exhaustion and fails the graph.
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
	// Chained write tasks keep hook dispatch order deterministic: "a"
	// delivers on conn-A first, then "b"'s session preparation is the
	// second (and last) sessionPrepareEvalHook firing before pause.
	taskA := dagTask("a", "executor", "执行者", "write", "先完成的写任务")
	taskB := dagTask("b", "executor", "执行者", "write", "暂停重叠的未投递写任务", "a")
	taskA.NodeHint = "w1"
	taskB.NodeHint = "w1"
	seedDagGraph(t, f.st, "th-1", "g-pause-unsent-ensure", "planner", taskA, taskB)

	// sessionPrepareEvalHook call 2 is task b's EnsureSession: the conn
	// dies and the hard pause cancels e.ctx before the RPC resolves, so
	// the unsent verdict lands post-cancel.
	res, hook := pauseUnsentOverlapHook(f, "th-1", 2, func() (string, *rollWorker, error) {
		return respawnWorkerConn(f, rwA, "w1", connAID, 2, connB.handler("实现完成。", passReview))
	}, func() { sessionPrepareEvalHook = nil })
	sessionPrepareEvalHook = hook
	defer pauseOverlapCleanup(f, res)
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-pause-unsent-ensure")

	pres := awaitPauseOverlap(t, res, "write EnsureSession pause overlap")
	if res.connID == connAID {
		t.Fatalf("conn id did not change: %q", connAID)
	}
	if pres.Pending != 1 || pres.Checkpointed != 1 || pres.Succeeded != 1 {
		t.Fatalf("pause result = %+v, want 1 succeeded + 1 pending checkpointed", pres)
	}

	pg, err := f.st.GetTaskGraph(ctx, "g-pause-unsent-ensure")
	if err != nil {
		t.Fatal(err)
	}
	if pg.Status != "paused" {
		t.Fatalf("graph = %q, want paused", pg.Status)
	}
	tasks := graphTasks(t, f.st, "g-pause-unsent-ensure")
	if tasks["a"].Status != "succeeded" {
		t.Fatalf("task a = %s, want succeeded", tasks["a"].Status)
	}
	b := tasks["b"]
	if b.Status != "pending" {
		t.Fatalf("task b = %s, want pending after pause", b.Status)
	}
	cp := parseDagTaskCheckpoint(b.PauseCheckpoint)
	if cp.Phase != "running" || cp.PauseCount != 1 || cp.PausedAt == 0 {
		t.Fatalf("task b checkpoint = %+v, want running phase pause checkpoint", cp)
	}

	// Exactly-once refund proof: a's delivered turn kept its charge (1),
	// b's provably-unsent reservation was returned even though the engine
	// context was already dead — a missing refund reads 2, a double
	// refund reads 0.
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 1 {
		t.Fatalf("turns_used after pause = %d, want exactly 1 (unsent attempt refunded once despite cancelled ctx)", th.TurnsUsed)
	}
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want exactly 1 (task a only)", c)
	}
	if c := connB.write.Load(); c != 0 {
		t.Fatalf("conn-B write turns = %d before resume, want 0", c)
	}

	if _, err := f.sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	finalG := waitDagTerminal(t, f.st, "g-pause-unsent-ensure")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (tight budget must still cover the resumed turn)", finalG)
	}
	got := graphTasks(t, f.st, "g-pause-unsent-ensure")["b"]
	if got.Status != "succeeded" {
		t.Fatalf("task b = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want exactly 1", c)
	}
	if c := connB.write.Load(); c != 1 {
		t.Fatalf("conn-B write turns = %d, want exactly 1 (resumed turn delivered once)", c)
	}
	th, err = f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 2 {
		t.Fatalf("turns_used = %d, want exactly 2 (only actually-delivered turns charged)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// Same overlap one stage later: the write turn's run_turn request is
// rejected with node.ErrTurnNotSent while the hard pause cancels the
// engine context. The refund must still fire exactly once — the resumed
// attempt delivers on the live connection and the budget settles at the
// delivered count only.
func TestDagWriteTurnNotSentPauseOverlapRefundsBudget(t *testing.T) {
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
	taskA := dagTask("a", "executor", "执行者", "write", "先完成的写任务")
	taskB := dagTask("b", "executor", "执行者", "write", "暂停重叠的未投递写回合", "a")
	taskA.NodeHint = "w1"
	taskB.NodeHint = "w1"
	seedDagGraph(t, f.st, "th-1", "g-pause-unsent-turn", "planner", taskA, taskB)

	// preRunTurnEvalHook call 2 is task b's RunTurn dispatch: the conn
	// dies and the pause cancels e.ctx before the request is written —
	// RunTurn still reports ErrTurnNotSent (closed-before-send is
	// ctx-independent) and the refund must survive the cancelled ctx.
	res, hook := pauseUnsentOverlapHook(f, "th-1", 2, func() (string, *rollWorker, error) {
		return respawnWorkerConn(f, rwA, "w1", connAID, 2, connB.handler("实现完成。", passReview))
	}, func() { preRunTurnEvalHook = nil })
	preRunTurnEvalHook = hook
	defer pauseOverlapCleanup(f, res)
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-pause-unsent-turn")

	pres := awaitPauseOverlap(t, res, "write RunTurn pause overlap")
	if res.connID == connAID {
		t.Fatalf("conn id did not change: %q", connAID)
	}
	if pres.Pending != 1 || pres.Checkpointed != 1 || pres.Succeeded != 1 {
		t.Fatalf("pause result = %+v, want 1 succeeded + 1 pending checkpointed", pres)
	}

	pg, err := f.st.GetTaskGraph(ctx, "g-pause-unsent-turn")
	if err != nil {
		t.Fatal(err)
	}
	if pg.Status != "paused" {
		t.Fatalf("graph = %q, want paused", pg.Status)
	}
	tasks := graphTasks(t, f.st, "g-pause-unsent-turn")
	if tasks["a"].Status != "succeeded" {
		t.Fatalf("task a = %s, want succeeded", tasks["a"].Status)
	}
	b := tasks["b"]
	if b.Status != "pending" {
		t.Fatalf("task b = %s, want pending after pause", b.Status)
	}
	cp := parseDagTaskCheckpoint(b.PauseCheckpoint)
	if cp.Phase != "running" || cp.PauseCount != 1 || cp.PausedAt == 0 {
		t.Fatalf("task b checkpoint = %+v, want running phase pause checkpoint", cp)
	}
	// The session was ensured before dispatch, so the checkpoint keeps
	// its runtime session id for the resume path.
	if cp.SessionID == "" {
		t.Fatalf("task b checkpoint lost the ensured session id: %+v", cp)
	}

	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 1 {
		t.Fatalf("turns_used after pause = %d, want exactly 1 (unsent attempt refunded once despite cancelled ctx)", th.TurnsUsed)
	}
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want exactly 1 (task a only; b's request never sent)", c)
	}

	if _, err := f.sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	finalG := waitDagTerminal(t, f.st, "g-pause-unsent-turn")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (tight budget must still cover the resumed turn)", finalG)
	}
	got := graphTasks(t, f.st, "g-pause-unsent-turn")["b"]
	if got.Status != "succeeded" {
		t.Fatalf("task b = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want exactly 1", c)
	}
	if c := connB.write.Load(); c != 1 {
		t.Fatalf("conn-B write turns = %d, want exactly 1 (resumed turn delivered once)", c)
	}
	// Run rows: a done, b's paused attempt interrupted, b's retry done —
	// the unsent dispatch still left an honest run record.
	statuses := countRunsByAgent(t, f.st, "th-1", "executor")
	done, interrupted := 0, 0
	for _, s := range statuses {
		switch s {
		case "done":
			done++
		case "interrupted":
			interrupted++
		}
	}
	if done != 2 || interrupted != 1 || len(statuses) != 3 {
		t.Fatalf("executor run rows = %v, want 2 done + 1 interrupted", statuses)
	}
	th, err = f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 2 {
		t.Fatalf("turns_used = %d, want exactly 2 (only actually-delivered turns charged)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// The review turn gets the same contract: its EnsureSession dying on the
// killed connection while the hard pause cancels the engine context must
// still refund the reservation exactly once. The in_review checkpoint
// preserves the committed write phase, the resumed review delivers once
// on the live connection without replaying the write, and the tight
// budget settles at the two delivered turns only.
func TestDagReviewEnsureSessionPauseOverlapRefundsBudget(t *testing.T) {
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
	task := dagTask("t1", "executor", "执行者", "write", "审查会话准备断线与暂停重叠")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-pause-unsent-rev-ensure", "planner", task)

	// sessionPrepareEvalHook call order: call 1 is the write turn's
	// EnsureSession (succeeds on conn-A), call 2 is the review turn's —
	// the conn dies and the pause cancels e.ctx there.
	res, hook := pauseUnsentOverlapHook(f, "th-1", 2, func() (string, *rollWorker, error) {
		return respawnWorkerConn(f, rwA, "w1", connAID, 2, connB.handler("不应到达", passReview))
	}, func() { sessionPrepareEvalHook = nil })
	sessionPrepareEvalHook = hook
	defer pauseOverlapCleanup(f, res)
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-pause-unsent-rev-ensure")

	pres := awaitPauseOverlap(t, res, "review EnsureSession pause overlap")
	if res.connID == connAID {
		t.Fatalf("conn id did not change: %q", connAID)
	}
	if pres.Pending != 1 || pres.Checkpointed != 1 {
		t.Fatalf("pause result = %+v, want 1 pending checkpointed", pres)
	}

	pg, err := f.st.GetTaskGraph(ctx, "g-pause-unsent-rev-ensure")
	if err != nil {
		t.Fatal(err)
	}
	if pg.Status != "paused" {
		t.Fatalf("graph = %q, want paused", pg.Status)
	}
	got := graphTasks(t, f.st, "g-pause-unsent-rev-ensure")["t1"]
	if got.Status != "pending" {
		t.Fatalf("task = %s, want pending after pause", got.Status)
	}
	cp := parseDagTaskCheckpoint(got.PauseCheckpoint)
	if cp.Phase != "in_review" || cp.PauseCount != 1 || cp.PausedAt == 0 {
		t.Fatalf("task checkpoint = %+v, want in_review phase pause checkpoint", cp)
	}
	if cp.WriteResult != "实现完成。" {
		t.Fatalf("in_review checkpoint lost the write result: %q", cp.WriteResult)
	}

	// The write turn's charge stands (1); the review attempt's
	// reservation was refunded exactly once despite the cancelled ctx.
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 1 {
		t.Fatalf("turns_used after pause = %d, want exactly 1 (unsent review attempt refunded once)", th.TurnsUsed)
	}
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want exactly 1", c)
	}
	if c := connA.review.Load(); c != 0 {
		t.Fatalf("conn-A review turns = %d, want 0 (EnsureSession died before dispatch)", c)
	}
	if c := connB.review.Load(); c != 0 {
		t.Fatalf("conn-B review turns = %d before resume, want 0", c)
	}

	if _, err := f.sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	finalG := waitDagTerminal(t, f.st, "g-pause-unsent-rev-ensure")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (tight budget must still cover the resumed review)", finalG)
	}
	got = graphTasks(t, f.st, "g-pause-unsent-rev-ensure")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.RetryCount != 0 {
		t.Fatalf("retry_count = %d, want 0 (review passed on first delivery)", got.RetryCount)
	}
	// The committed write phase is never replayed: exactly one write on
	// conn-A, zero writes on conn-B, exactly one review on conn-B.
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
	// EnsureSession failed before CreateRun: only the successful review
	// attempt left a run row.
	statuses := countRunsByAgent(t, f.st, "th-1", "reviewer")
	if len(statuses) != 1 || statuses[0] != "done" {
		t.Fatalf("reviewer run rows = %v, want exactly one done (no row for pre-run failure)", statuses)
	}
	th, err = f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 2 {
		t.Fatalf("turns_used = %d, want exactly 2 (only actually-delivered turns charged)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// The review turn's run_turn rejected with node.ErrTurnNotSent while the
// hard pause cancels the engine context gets the same exactly-once
// refund: the in_review claim parks pending with its checkpoint, the
// resumed review delivers once on the live connection without replaying
// the write, and the budget settles at the two delivered turns.
func TestDagReviewTurnNotSentPauseOverlapRefundsBudget(t *testing.T) {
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
	task := dagTask("t1", "executor", "执行者", "write", "审查回合未投递与暂停重叠")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-pause-unsent-rev-turn", "planner", task)

	// preRunTurnEvalHook call order: call 1 is the write turn's RunTurn
	// (delivered on conn-A), call 2 is the review turn's — the conn dies
	// and the pause cancels e.ctx before the request is written.
	res, hook := pauseUnsentOverlapHook(f, "th-1", 2, func() (string, *rollWorker, error) {
		return respawnWorkerConn(f, rwA, "w1", connAID, 2, connB.handler("不应到达", passReview))
	}, func() { preRunTurnEvalHook = nil })
	preRunTurnEvalHook = hook
	defer pauseOverlapCleanup(f, res)
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-pause-unsent-rev-turn")

	pres := awaitPauseOverlap(t, res, "review RunTurn pause overlap")
	if res.connID == connAID {
		t.Fatalf("conn id did not change: %q", connAID)
	}
	if pres.Pending != 1 || pres.Checkpointed != 1 {
		t.Fatalf("pause result = %+v, want 1 pending checkpointed", pres)
	}

	pg, err := f.st.GetTaskGraph(ctx, "g-pause-unsent-rev-turn")
	if err != nil {
		t.Fatal(err)
	}
	if pg.Status != "paused" {
		t.Fatalf("graph = %q, want paused", pg.Status)
	}
	got := graphTasks(t, f.st, "g-pause-unsent-rev-turn")["t1"]
	if got.Status != "pending" {
		t.Fatalf("task = %s, want pending after pause", got.Status)
	}
	cp := parseDagTaskCheckpoint(got.PauseCheckpoint)
	if cp.Phase != "in_review" || cp.PauseCount != 1 || cp.PausedAt == 0 {
		t.Fatalf("task checkpoint = %+v, want in_review phase pause checkpoint", cp)
	}
	if cp.WriteResult != "实现完成。" {
		t.Fatalf("in_review checkpoint lost the write result: %q", cp.WriteResult)
	}

	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 1 {
		t.Fatalf("turns_used after pause = %d, want exactly 1 (unsent review attempt refunded once despite cancelled ctx)", th.TurnsUsed)
	}
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want exactly 1", c)
	}
	if c := connA.review.Load(); c != 0 {
		t.Fatalf("conn-A review turns = %d, want 0 (request never sent)", c)
	}

	if _, err := f.sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	finalG := waitDagTerminal(t, f.st, "g-pause-unsent-rev-turn")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (tight budget must still cover the resumed review)", finalG)
	}
	got = graphTasks(t, f.st, "g-pause-unsent-rev-turn")["t1"]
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
	// The failed review dispatch recorded a run row before RunTurn (as
	// interrupted by the pause); the successful retry recorded another.
	statuses := countRunsByAgent(t, f.st, "th-1", "reviewer")
	done, interrupted := 0, 0
	for _, s := range statuses {
		switch s {
		case "done":
			done++
		case "interrupted":
			interrupted++
		}
	}
	if done != 1 || interrupted != 1 || len(statuses) != 2 {
		t.Fatalf("reviewer run rows = %v, want 1 done + 1 interrupted", statuses)
	}
	th, err = f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 2 {
		t.Fatalf("turns_used = %d, want exactly 2 (only actually-delivered turns charged)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}
