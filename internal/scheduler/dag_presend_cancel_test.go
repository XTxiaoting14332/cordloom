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

// presendPauseResult captures everything the deterministic online
// hard-pause / pre-send-cancel overlap produces so the test goroutine
// can assert once the hook has fired and the pause has fully drained.
type presendPauseResult struct {
	hookErr   error
	pauseRes  PauseGraphResult
	pauseErr  error
	done      chan struct{}
	pauseDone chan struct{}
}

// presendPauseHook returns a PreDispatch hook (assign to
// preRunTurnPreDispatchHook) that fires exactly once on the wantCall-th
// dispatch — inside remoteRuntime.RunTurn after the turn is registered
// but before the transport's send checks. Unlike the connection-swap
// overlaps, the worker stays ONLINE here: the hook starts
// PauseTaskGraph on a separate goroutine (it must drain the engine, so
// it can never run inline inside the hook) and then blocks until the
// engine context is actually cancelled. The imminent run_turn is then
// rejected by the transport's pre-send ctx check with the connection
// still live — the provably-unsent path this file covers. The wait is
// condition-polled on eng.ctx.Err(), never sleep-timed, and clear nils
// the package hook var so resumed turns see no hook.
func presendPauseHook(f *rollFixture, threadID string, want int32, clear func()) (*presendPauseResult, func()) {
	res := &presendPauseResult{
		done:      make(chan struct{}),
		pauseDone: make(chan struct{}),
	}
	var calls int32
	hook := func() {
		if atomic.AddInt32(&calls, 1) != want {
			return
		}
		clear()
		go func() {
			pres, perr := f.sched.PauseTaskGraph(context.Background(), threadID, "hard pause overlaps pre-send cancel")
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

// awaitPresendPause blocks until the overlap hook fired and
// PauseTaskGraph fully drained, then returns the pause result. Every
// failure is asserted here in the test goroutine — hooks never call
// t.Fatal.
func awaitPresendPause(t *testing.T, res *presendPauseResult, what string) PauseGraphResult {
	t.Helper()
	select {
	case <-res.done:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s: PreDispatch hook never fired", what)
	}
	if res.hookErr != nil {
		t.Fatal(res.hookErr)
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

// A hard pause landing while a write turn's run_turn is still ONLINE —
// the engine context dies between turn registration and the transport's
// send checks — must abort the dispatch before any bytes reach the
// worker: the remote executes zero turns for the cancelled attempt, the
// reservation is refunded exactly once even though ctx is already dead,
// the task parks pending with its running checkpoint, and the tight
// budget still lets the resumed turn deliver on the SAME live
// connection.
func TestDagWriteTurnPresendCancelPauseRefundsBudget(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	// Budget exactly covers the two DELIVERED turns (a + b's retry):
	// the cancelled b attempt must refund its reservation or the resume
	// hits budget exhaustion and fails the graph.
	ch, err := f.st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.TurnBudget = 2
	if err := f.st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}

	var conn reviewTurnCounts
	rt := runtime.NewMockRuntime(conn.handler("实现完成。", passReview))
	rw := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rt}
	})
	defer f.stop(rw)
	exec, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	connID := exec.Info().ConnID
	if connID == "" {
		t.Fatal("connection has no conn id")
	}

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	taskA := dagTask("a", "executor", "执行者", "write", "先完成的写任务")
	taskB := dagTask("b", "executor", "执行者", "write", "在线硬暂停的未发送写回合", "a")
	taskA.NodeHint = "w1"
	taskB.NodeHint = "w1"
	seedDagGraph(t, f.st, "th-1", "g-presend-cancel-write", "planner", taskA, taskB)

	// preRunTurnPreDispatchHook call 2 is task b's RunTurn dispatch: the
	// node is still online — the hard pause cancels e.ctx inside the
	// pre-send window and the transport must reject the frame.
	res, hook := presendPauseHook(f, "th-1", 2, func() { preRunTurnPreDispatchHook = nil })
	preRunTurnPreDispatchHook = hook
	defer func() { preRunTurnPreDispatchHook = nil }()
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-presend-cancel-write")

	pres := awaitPresendPause(t, res, "write RunTurn pre-send cancel")
	if pres.Pending != 1 || pres.Checkpointed != 1 || pres.Succeeded != 1 {
		t.Fatalf("pause result = %+v, want 1 succeeded + 1 pending checkpointed", pres)
	}

	pg, err := f.st.GetTaskGraph(ctx, "g-presend-cancel-write")
	if err != nil {
		t.Fatal(err)
	}
	if pg.Status != "paused" {
		t.Fatalf("graph = %q, want paused", pg.Status)
	}
	tasks := graphTasks(t, f.st, "g-presend-cancel-write")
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
	if cp.SessionID == "" {
		t.Fatalf("task b checkpoint lost the ensured session id: %+v", cp)
	}

	// Exactly-once refund proof AND zero remote execution: a's
	// delivered turn kept its charge and its write; b's provably-unsent
	// attempt was refunded once despite the dead ctx and never reached
	// the worker — the node stayed online the whole time.
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 1 {
		t.Fatalf("turns_used after pause = %d, want exactly 1 (unsent attempt refunded once despite cancelled ctx)", th.TurnsUsed)
	}
	if th.Status == "outcome_unknown" {
		t.Fatal("thread must not be frozen: the cancelled turn provably never reached the wire")
	}
	if c := conn.write.Load(); c != 1 {
		t.Fatalf("write turns = %d, want exactly 1 (task a only; b's request never sent on the live conn)", c)
	}
	execAfter, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	if execAfter.Info().ConnID != connID {
		t.Fatalf("conn id changed across pause: %q -> %q, want the same live connection", connID, execAfter.Info().ConnID)
	}

	if _, err := f.sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	finalG := waitDagTerminal(t, f.st, "g-presend-cancel-write")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (tight budget must still cover the resumed turn)", finalG)
	}
	got := graphTasks(t, f.st, "g-presend-cancel-write")["b"]
	if got.Status != "succeeded" {
		t.Fatalf("task b = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if c := conn.write.Load(); c != 2 {
		t.Fatalf("write turns = %d, want exactly 2 (a + resumed b delivered once each)", c)
	}
	th, err = f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 2 {
		t.Fatalf("turns_used = %d, want exactly 2 (only actually-delivered turns charged)", th.TurnsUsed)
	}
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
	waitSlotCount(t, f.sched, "w1", 0)
}

// Same online hard pause one stage later: the REVIEW turn's run_turn is
// aborted by the pre-send ctx check while the node stays connected.
// The review attempt's reservation is refunded exactly once, the
// in_review claim parks pending with its checkpoint (committed write
// phase preserved), zero review turns execute remotely before resume,
// and the tight budget still covers the single delivered review.
func TestDagReviewTurnPresendCancelPauseRefundsBudget(t *testing.T) {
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

	var conn reviewTurnCounts
	rt := runtime.NewMockRuntime(conn.handler("实现完成。", passReview))
	rw := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rt}
	})
	defer f.stop(rw)
	exec, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	connID := exec.Info().ConnID
	if connID == "" {
		t.Fatal("connection has no conn id")
	}

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "executor", "执行者", "write", "在线硬暂停的未发送审查回合")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-presend-cancel-review", "planner", task)

	// preRunTurnPreDispatchHook call order: call 1 is the write turn's
	// RunTurn (delivers on the live conn), call 2 is the review turn's —
	// the pause cancels e.ctx inside its pre-send window.
	res, hook := presendPauseHook(f, "th-1", 2, func() { preRunTurnPreDispatchHook = nil })
	preRunTurnPreDispatchHook = hook
	defer func() { preRunTurnPreDispatchHook = nil }()
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-presend-cancel-review")

	pres := awaitPresendPause(t, res, "review RunTurn pre-send cancel")
	if pres.Pending != 1 || pres.Checkpointed != 1 {
		t.Fatalf("pause result = %+v, want 1 pending checkpointed", pres)
	}

	pg, err := f.st.GetTaskGraph(ctx, "g-presend-cancel-review")
	if err != nil {
		t.Fatal(err)
	}
	if pg.Status != "paused" {
		t.Fatalf("graph = %q, want paused", pg.Status)
	}
	got := graphTasks(t, f.st, "g-presend-cancel-review")["t1"]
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
	// reservation was refunded exactly once despite the cancelled ctx,
	// and the review request never executed remotely.
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 1 {
		t.Fatalf("turns_used after pause = %d, want exactly 1 (unsent review attempt refunded once)", th.TurnsUsed)
	}
	if th.Status == "outcome_unknown" {
		t.Fatal("thread must not be frozen: the cancelled review provably never reached the wire")
	}
	if c := conn.write.Load(); c != 1 {
		t.Fatalf("write turns = %d, want exactly 1", c)
	}
	if c := conn.review.Load(); c != 0 {
		t.Fatalf("review turns = %d, want 0 (request never sent on the live conn)", c)
	}
	execAfter, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	if execAfter.Info().ConnID != connID {
		t.Fatalf("conn id changed across pause: %q -> %q, want the same live connection", connID, execAfter.Info().ConnID)
	}

	if _, err := f.sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	finalG := waitDagTerminal(t, f.st, "g-presend-cancel-review")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (tight budget must still cover the resumed review)", finalG)
	}
	got = graphTasks(t, f.st, "g-presend-cancel-review")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.RetryCount != 0 {
		t.Fatalf("retry_count = %d, want 0 (review passed on first delivery)", got.RetryCount)
	}
	// The committed write phase is never replayed: exactly one write,
	// exactly one review — both on the same live connection.
	if c := conn.write.Load(); c != 1 {
		t.Fatalf("write turns = %d, want exactly 1", c)
	}
	if c := conn.review.Load(); c != 1 {
		t.Fatalf("review turns = %d, want exactly 1 (resumed review delivered once)", c)
	}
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
