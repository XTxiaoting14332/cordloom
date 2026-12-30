package scheduler

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
)

// presendTimeoutHook returns a PreDispatch hook (assign to
// preRunTurnPreDispatchHook) that fires exactly once on the wantCall-th
// run_turn dispatch and then blocks until the turn sub-context's own
// deadline has certainly passed. The worker stays ONLINE and the engine
// context stays alive the whole time: when callWithDelivery finally
// checks ctx.Err() it finds the turn deadline already exceeded, so the
// frame is rejected pre-send with node.ErrTurnNotSent — the same
// provably-undelivered verdict a dead connection produces, but caused
// by the turn's own timeout instead. The sleep is several multiples of
// the turn budget, so the deadline is guaranteed past regardless of
// scheduling jitter; Go sleeps never return early.
func presendTimeoutHook(want int32, sleep time.Duration, clear func()) func() {
	var calls int32
	return func() {
		if atomic.AddInt32(&calls, 1) != want {
			return
		}
		clear()
		time.Sleep(sleep)
	}
}

// A write turn whose run_turn is still inside the pre-send window when
// the per-turn deadline fires returns node.ErrTurnNotSent on a LIVE
// engine context and a LIVE worker connection. Non-delivery is proven,
// but the cause is the turn's own timeout — not a recoverable
// connection failure — so the attempt must converge through the normal
// failure path exactly once: the task fails, the graph fails, the
// reservation is refunded once, the worker never sees the request, and
// nothing is re-claimed.
func TestDagWriteTurnPresendTimeoutFailsWithoutRequeue(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	const turnTimeout = 120 * time.Millisecond
	f.sched.turnTimeout = turnTimeout

	var conn reviewTurnCounts
	rt := runtime.NewMockRuntime(conn.handler("实现完成。", passReview))
	rw := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rt}
	})
	defer f.stop(rw)

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "executor", "执行者", "write", "发送前超时的写回合")
	task.NodeHint = "w1"
	// Empty coordinator: no post-graph serial turn may consume budget
	// or deliver remotely — turns_used then counts task attempts only.
	seedDagGraph(t, f.st, "th-1", "g-presend-timeout-write", "", task)

	// PreDispatch call 1 is the task's only RunTurn dispatch: it parks
	// past the turn deadline inside the pre-send window.
	preRunTurnPreDispatchHook = presendTimeoutHook(1, 3*turnTimeout, func() { preRunTurnPreDispatchHook = nil })
	defer func() { preRunTurnPreDispatchHook = nil }()
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-presend-timeout-write")

	finalG := waitDagTerminal(t, f.st, "g-presend-timeout-write")
	if finalG.Status != "failed" {
		t.Fatalf("graph = %+v, want failed (timeout-unsent must not requeue)", finalG)
	}
	got := graphTasks(t, f.st, "g-presend-timeout-write")["t1"]
	if got.Status != "failed" {
		t.Fatalf("task = %s err=%s, want failed", got.Status, got.Error)
	}
	// The timeout cause stays visible through the wrap chain — the
	// failure is an honest turn timeout, not a masked requeue.
	if !strings.Contains(got.Error, "deadline exceeded") {
		t.Fatalf("task error = %q, want the deadline cause preserved", got.Error)
	}

	// Zero remote delivery on the still-live connection, and exactly
	// one run row: a single attempt, no repeated claiming.
	if c := conn.write.Load(); c != 0 {
		t.Fatalf("write turns = %d, want 0 (request never sent)", c)
	}
	statuses := countRunsByAgent(t, f.st, "th-1", "executor")
	if len(statuses) != 1 || statuses[0] != "failed" {
		t.Fatalf("executor run rows = %v, want exactly one failed", statuses)
	}

	// The provably-undelivered reservation was refunded exactly once:
	// turns_used settles at 0 — no delivered turn was ever charged.
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 0 {
		t.Fatalf("turns_used = %d, want 0 (unsent attempt refunded once)", th.TurnsUsed)
	}
	if th.Status == "outcome_unknown" {
		t.Fatal("thread must not be frozen: the timed-out turn provably never reached the wire")
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// The review turn follows the same contract one stage later: its
// run_turn dies pre-send on the turn's own deadline while the write
// phase already committed. The review attempt must fail — never
// requeue — with the committed write phase preserved (no write replay),
// zero review deliveries, and the budget settling at the single
// delivered write turn only.
func TestDagReviewTurnPresendTimeoutFailsWithoutRequeue(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	const turnTimeout = 120 * time.Millisecond
	f.sched.turnTimeout = turnTimeout

	var conn reviewTurnCounts
	rt := runtime.NewMockRuntime(conn.handler("实现完成。", passReview))
	rw := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rt}
	})
	defer f.stop(rw)

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "executor", "执行者", "write", "发送前超时的审查回合")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-presend-timeout-review", "", task)

	// PreDispatch call order is deterministic: call 1 is the write
	// turn's RunTurn (delivers normally on the live conn), call 2 is the
	// review turn's — its pre-send window outlives the turn deadline.
	preRunTurnPreDispatchHook = presendTimeoutHook(2, 3*turnTimeout, func() { preRunTurnPreDispatchHook = nil })
	defer func() { preRunTurnPreDispatchHook = nil }()
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-presend-timeout-review")

	finalG := waitDagTerminal(t, f.st, "g-presend-timeout-review")
	if finalG.Status != "failed" {
		t.Fatalf("graph = %+v, want failed (timeout-unsent must not requeue)", finalG)
	}
	got := graphTasks(t, f.st, "g-presend-timeout-review")["t1"]
	if got.Status != "failed" {
		t.Fatalf("task = %s err=%s, want failed", got.Status, got.Error)
	}
	if !strings.Contains(got.Error, "deadline exceeded") {
		t.Fatalf("task error = %q, want the deadline cause preserved", got.Error)
	}

	// The committed write phase delivered exactly once and was never
	// replayed; the review request never reached the wire.
	if c := conn.write.Load(); c != 1 {
		t.Fatalf("write turns = %d, want exactly 1 (no write replay)", c)
	}
	if c := conn.review.Load(); c != 0 {
		t.Fatalf("review turns = %d, want 0 (request never sent)", c)
	}

	// Run rows prove single attempts on both phases: one done write,
	// one failed review — no repeated claiming.
	execStatuses := countRunsByAgent(t, f.st, "th-1", "executor")
	if len(execStatuses) != 1 || execStatuses[0] != "done" {
		t.Fatalf("executor run rows = %v, want exactly one done", execStatuses)
	}
	revStatuses := countRunsByAgent(t, f.st, "th-1", "reviewer")
	if len(revStatuses) != 1 || revStatuses[0] != "failed" {
		t.Fatalf("reviewer run rows = %v, want exactly one failed", revStatuses)
	}

	// Budget: the write turn's charge stands (1); the review attempt's
	// reservation was refunded exactly once despite being a timeout.
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 1 {
		t.Fatalf("turns_used = %d, want exactly 1 (unsent review attempt refunded once)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}
