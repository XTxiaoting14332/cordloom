package scheduler

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// A same-generation disconnect landing AFTER RunTurn was entered but
// BEFORE the transport's closed check must not freeze the task: the
// delivery marker — set inside the same critical section that passes
// the closed check — still reads unsent, so the offline scan skips the
// freeze, RunTurn returns ErrTurnNotSent, the engine requeues, and the
// respawned worker delivers the turn exactly once. With a budget of
// exactly one, completion also proves the unsent attempt's reservation
// was refunded.
func TestDagWriteTurnPreSendDisconnectSkipsFreeze(t *testing.T) {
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
	task := dagTask("t1", "executor", "执行者", "write", "投递边界断线不得冻结写回合")
	task.NodeHint = "w1"
	seedDagGraph(t, f.st, "th-1", "g-pre-send-write", "planner", task)

	// preRunTurnPreDispatchHook fires inside RunTurn after the turn is
	// registered but before the transport's closed check — the exact
	// window where a same-generation disconnect can complete its offline
	// bookkeeping while delivery is still unproven. Kill the worker for
	// real and run the freeze scan synchronously (the hub's async
	// callback is idempotent against the same claim guards), then
	// respawn so the requeued claim delivers on conn-B.
	var rwB *rollWorker
	hookFired := make(chan struct{})
	preRunTurnPreDispatchHook = func() {
		preRunTurnPreDispatchHook = nil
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
		preRunTurnPreDispatchHook = nil
		if rwB != nil {
			f.stop(rwB)
		}
	}()
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-pre-send-write")

	select {
	case <-hookFired:
	case <-time.After(10 * time.Second):
		t.Fatal("preRunTurnPreDispatchHook never fired for the write turn")
	}

	finalG := waitDagTerminal(t, f.st, "g-pre-send-write")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (pre-send task must recover, not freeze)", finalG)
	}
	got := graphTasks(t, f.st, "g-pre-send-write")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if c := connA.write.Load(); c != 0 {
		t.Fatalf("conn-A write turns = %d, want 0 (request never reached the wire)", c)
	}
	if c := connB.write.Load(); c != 1 {
		t.Fatalf("conn-B write turns = %d, want exactly 1", c)
	}
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status == "outcome_unknown" {
		t.Fatal("thread must not be frozen: the turn provably never reached the wire")
	}
	if th.TurnsUsed != 1 {
		t.Fatalf("turns_used = %d, want exactly 1 (unsent attempt refunded)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// Same delivery boundary one stage later: the REVIEW turn's RunTurn is
// entered, the worker dies before the closed check, and the offline
// scan sees 'in_review' with the marker still unsent. The freeze must
// be skipped, the in_review claim requeues with its checkpoint intact,
// and the respawned worker runs the review exactly once — the committed
// write phase is never replayed.
func TestDagReviewTurnPreSendDisconnectSkipsFreeze(t *testing.T) {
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
	task := dagTask("t1", "executor", "执行者", "write", "投递边界断线不得冻结审查回合")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-pre-send-review", "planner", task)

	// preRunTurnPreDispatchHook call order: call 1 is the write turn's
	// RunTurn (delivers on conn-A), call 2 is the review turn's — the
	// kill + offline scan + respawn land inside the review's pre-send
	// window while the task sits 'in_review'.
	var rwB *rollWorker
	var calls int32
	hookFired := make(chan struct{})
	preRunTurnPreDispatchHook = func() {
		if atomic.AddInt32(&calls, 1) != 2 {
			return
		}
		preRunTurnPreDispatchHook = nil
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
		preRunTurnPreDispatchHook = nil
		if rwB != nil {
			f.stop(rwB)
		}
	}()
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-pre-send-review")

	select {
	case <-hookFired:
	case <-time.After(10 * time.Second):
		t.Fatal("preRunTurnPreDispatchHook never fired for the review turn")
	}

	finalG := waitDagTerminal(t, f.st, "g-pre-send-review")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (pre-send review must recover, not freeze)", finalG)
	}
	got := graphTasks(t, f.st, "g-pre-send-review")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want exactly 1", c)
	}
	if c := connA.review.Load(); c != 0 {
		t.Fatalf("conn-A review turns = %d, want 0 (review request never reached the wire)", c)
	}
	if c := connB.write.Load(); c != 0 {
		t.Fatalf("conn-B write turns = %d, want 0 (write phase must not replay)", c)
	}
	if c := connB.review.Load(); c != 1 {
		t.Fatalf("conn-B review turns = %d, want exactly 1", c)
	}
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status == "outcome_unknown" {
		t.Fatal("thread must not be frozen: the review turn provably never reached the wire")
	}
	if th.TurnsUsed != 2 {
		t.Fatalf("turns_used = %d, want exactly 2 (write + delivered review; unsent review refunded)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// The node-offline scan may hold a STALE 'assigned' snapshot while the
// row has already advanced to 'running' on the same claim and the live
// engine is still pre-dispatch. Replaying that snapshot through
// applyNodeOfflineScan must skip the freeze exactly like the running
// case — the guarded updates miss on the advanced status, and the
// delivery marker proves nothing reached the wire.
func TestDagOfflineScanAssignedAdvancePreDispatchSkipsFreeze(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	rt := runtime.NewMockRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "executor" {
			return "实现完成。", nil
		}
		return "协调完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	})
	rw := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rt}
	})
	defer f.stop(rw)
	execA, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	connAID := execA.Info().ConnID
	if connAID == "" {
		t.Fatal("connection has no conn id")
	}

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "executor", "执行者", "write", "assigned 快照推进 running 不得冻结")
	task.NodeHint = "w1"
	seedDagGraph(t, f.st, "th-1", "g-assigned-advance", "planner", task)

	// Inside session preparation the task is already 'running' on conn-A
	// while the engine has not dispatched its turn. Replay the offline
	// scan with the row as the scan would have seen it earlier —
	// 'assigned' on the same claim.
	var scanOnce atomic.Bool
	sessionPrepareEvalHook = func() {
		if !scanOnce.CompareAndSwap(false, true) {
			return
		}
		sessionPrepareEvalHook = nil
		cur, err := f.st.GetDagTask(ctx, "g-assigned-advance", "t1")
		if err != nil {
			t.Errorf("load task for stale snapshot: %v", err)
			return
		}
		stale := cur
		stale.Status = "assigned"
		f.sched.applyNodeOfflineScan(ctx, "w1", connAID, []store.DagTask{stale})
	}
	defer func() { sessionPrepareEvalHook = nil }()
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-assigned-advance")

	finalG := waitDagTerminal(t, f.st, "g-assigned-advance")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (pre-dispatch advance must not freeze)", finalG)
	}
	got := graphTasks(t, f.st, "g-assigned-advance")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status == "outcome_unknown" {
		t.Fatal("thread must not be frozen: the replayed scan hit a provably pre-dispatch turn")
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// A hard pause overlapping a provably-unsent attempt must still refund
// the turn reservation exactly once — the refund is decoupled from ctx
// liveness. With a budget of exactly one, the checkpointed resume can
// only deliver if the killed attempt's reservation came back; the pause
// must still persist the correct 'running' checkpoint and must NOT
// auto-requeue the task (it stays parked until !resume).
func TestDagHardPauseUnsentTurnRefundsTightBudget(t *testing.T) {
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
	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "executor", "执行者", "write", "硬暂停与未投递重叠须退款")
	task.NodeHint = "w1"
	seedDagGraph(t, f.st, "th-1", "g-pause-unsent", "planner", task)

	// Inside the write turn's session preparation: kill the worker so
	// EnsureSession provably never dispatches, then hard-pause the graph
	// and wait until the engine context is actually dead — the refund
	// site must observe ctx.Err() != nil. Respawn immediately so the
	// post-resume claim can deliver on conn-B.
	var rwB *rollWorker
	var pauseDone chan struct{}
	hookFired := make(chan struct{})
	sessionPrepareEvalHook = func() {
		sessionPrepareEvalHook = nil
		defer close(hookFired)
		stopWorkerAndWaitOffline(t, f, rwA, "w1")
		pauseDone = make(chan struct{})
		go func() {
			defer close(pauseDone)
			_, _ = f.sched.PauseTaskGraph(context.Background(), "th-1", "test hard pause")
		}()
		eng := f.sched.dagEngineFor("th-1")
		deadline := time.Now().Add(5 * time.Second)
		for eng == nil || !eng.isPausing() || eng.ctx.Err() == nil {
			if time.Now().After(deadline) {
				t.Error("engine context was not cancelled by hard pause")
				return
			}
			time.Sleep(5 * time.Millisecond)
			eng = f.sched.dagEngineFor("th-1")
		}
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
	f.sched.launchTaskGraph(ctx, "th-1", "g-pause-unsent")

	select {
	case <-hookFired:
	case <-time.After(10 * time.Second):
		t.Fatal("sessionPrepareEvalHook never fired for the write turn")
	}
	select {
	case <-pauseDone:
	case <-time.After(15 * time.Second):
		t.Fatal("PauseTaskGraph did not finish draining")
	}

	// The pause must park the task — NOT auto-requeue it — with a
	// 'running' checkpoint, and the dead attempt's reservation must be
	// refunded even though the engine context was already cancelled.
	g, err := f.st.GetTaskGraph(ctx, "g-pause-unsent")
	if err != nil {
		t.Fatal(err)
	}
	if g.Status != "paused" {
		t.Fatalf("graph = %s, want paused", g.Status)
	}
	got := graphTasks(t, f.st, "g-pause-unsent")["t1"]
	if got.Status != "pending" {
		t.Fatalf("task = %s, want pending (pause must checkpoint, not requeue)", got.Status)
	}
	cp := parseDagTaskCheckpoint(got.PauseCheckpoint)
	if cp.Phase != "running" || cp.PauseCount != 1 {
		t.Fatalf("unexpected pause checkpoint: %+v", cp)
	}
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 0 {
		t.Fatalf("turns_used = %d, want 0 (unsent attempt must refund under hard pause)", th.TurnsUsed)
	}
	if c := connA.write.Load(); c != 0 {
		t.Fatalf("conn-A write turns = %d, want 0", c)
	}

	// Resume: the checkpointed claim re-executes once on conn-B — only
	// possible because the tight budget's single slot was refunded.
	if _, err := f.sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	finalG := waitDagTerminal(t, f.st, "g-pause-unsent")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done after resume", finalG)
	}
	got = graphTasks(t, f.st, "g-pause-unsent")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if c := connB.write.Load(); c != 1 {
		t.Fatalf("conn-B write turns = %d, want exactly 1", c)
	}
	th, err = f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 1 {
		t.Fatalf("turns_used = %d, want exactly 1 (only the delivered retry was charged)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// After a review rejection the task owes a WRITE rework — plan-mode
// pool members must stay excluded while ReviewFeedback is pending. But
// once the rework write commits and the task parks 'in_review', the
// feedback column still holds the rejected round's notes: it is
// historical, not a pending write. When only read-only pool members
// remain claimable, the continuation review must still be claimable —
// the plan agent keeps Access=="write" and routes straight to review
// without replaying any turn of its own.
func TestDagMixedPoolStaleFeedbackInReviewPlanClaims(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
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

	var writeCalls, reviewCalls, poolCalls atomic.Int32
	var pauseOnce atomic.Bool
	rt := runtime.NewMockRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			n := writeCalls.Add(1)
			// Pause the node as the REWORK write completes: the review
			// assignment that follows must defer, parking the claim
			// 'in_review' with the stale rejection feedback still set.
			if n == 2 && pauseOnce.CompareAndSwap(false, true) {
				f.sched.PauseNode("w1", "test in_review window")
			}
			return "实现完成。", nil
		case "reviewer":
			n := reviewCalls.Add(1)
			if n == 1 {
				return "TASK_FAILED: 边界处理缺失，请返工", nil
			}
			return "复审通过。", nil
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
	task := dagTask("t1", "", "", "write", "返工完成后的续审仅剩只读池成员")
	task.AgentPool = `["planner2","executor"]`
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-pool-stale-review", "planner", task)

	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-pool-stale-review")

	// Write1 → review rejects → rework queued (ReviewFeedback set).
	// Write2 commits → review assignment defers on the paused node →
	// pending with an in_review checkpoint AND the stale feedback.
	waitDagTaskState(t, f.st, "g-pool-stale-review", "t1", func(cur store.DagTask) bool {
		cp := parseDagTaskCheckpoint(cur.PauseCheckpoint)
		return cur.Status == "pending" && cp.Phase == "in_review" && cur.ReviewFeedback != ""
	}, "in_review park with stale review feedback")

	// Only the plan-mode pool member remains claimable.
	pl2, err := f.st.GetAgent(ctx, "planner2")
	if err != nil {
		t.Fatal(err)
	}
	pl2.Enabled = true
	if err := f.st.UpdateAgent(ctx, pl2); err != nil {
		t.Fatal(err)
	}
	ex, err := f.st.GetAgent(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	ex.Enabled = false
	if err := f.st.UpdateAgent(ctx, ex); err != nil {
		t.Fatal(err)
	}
	f.sched.UnpauseNode("w1")

	finalG := waitDagTerminal(t, f.st, "g-pool-stale-review")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (continuation review must be claimable by the plan member)", finalG)
	}
	got := graphTasks(t, f.st, "g-pool-stale-review")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.AgentID != "planner2" {
		t.Fatalf("re-claim agent = %q, want planner2 (only remaining pool member)", got.AgentID)
	}
	if got.Access != "write" {
		t.Fatalf("re-claimed access = %q, want write (in_review keeps the committed write contract)", got.Access)
	}
	if got.ReviewFeedback == "" {
		t.Fatal("review_feedback must still hold the rejected round's notes (the stale-feedback condition)")
	}

	// executor ran both write turns; the reviewer rejected once then
	// passed; planner2 claimed the continuation review but never ran a
	// task turn of its own.
	if c := writeCalls.Load(); c != 2 {
		t.Fatalf("write turns = %d, want exactly 2 (initial + rework)", c)
	}
	if c := reviewCalls.Load(); c != 2 {
		t.Fatalf("review turns = %d, want exactly 2 (reject + pass)", c)
	}
	if c := poolCalls.Load(); c != 0 {
		t.Fatalf("planner2 turns = %d, want 0 (in_review resume must not replay a turn)", c)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// A 'running' checkpoint on a READ-access pooled task records an
// interrupted read turn — not an interrupted write. Re-claiming it must
// not exclude plan-mode pool members: the plan agent claims with
// Access=="read" and resumes the turn exactly once. (A non-plan
// claimant would have upgraded the persisted Access to "write", so the
// read checkpoint only exists when the plan member won the first claim
// too — the pool's load tie breaks to the first member.)
func TestDagMixedPoolReadCheckpointPlanClaims(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	if err := f.st.CreateAgent(ctx, store.Agent{
		ID:         "planner2",
		Name:       "规划二",
		RolePrompt: "第二规划者",
		Runtime:    "mock",
		Mode:       "plan",
		Enabled:    true,
	}); err != nil {
		t.Fatal(err)
	}

	var executorCalls, plannerCalls atomic.Int32
	started := make(chan struct{}, 1)
	rt := runtime.NewMockRuntime(func(tctx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "planner2":
			n := plannerCalls.Add(1)
			if n == 1 {
				select {
				case started <- struct{}{}:
				default:
				}
				<-tctx.Done()
				return "", fmt.Errorf("%w: %w", runtime.ErrTurnStoppedByCancel, tctx.Err())
			}
			return "规划完成。", nil
		case "executor":
			executorCalls.Add(1)
			return "executor 不应执行只读任务。", nil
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
	task := dagTask("t1", "", "", "read", "只读检查点恢复不得排除规划成员")
	task.AgentPool = `["planner2","executor"]`
	task.NodeHint = "w1"
	seedDagGraph(t, f.st, "th-1", "g-pool-read-cp", "planner", task)

	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-pool-read-cp")

	// The plan member wins the first claim on the load tie and its read
	// turn is delivered then blocked inside the handler; hard pause
	// cancels it mid-flight so the claim parks 'pending' with a
	// 'running' checkpoint and Access=="read".
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("read turn never started on planner2")
	}
	if _, err := f.sched.PauseTaskGraph(ctx, "th-1", "test read pause"); err != nil {
		t.Fatalf("PauseTaskGraph: %v", err)
	}
	got := graphTasks(t, f.st, "g-pool-read-cp")["t1"]
	cp := parseDagTaskCheckpoint(got.PauseCheckpoint)
	if got.Status != "pending" || cp.Phase != "running" {
		t.Fatalf("task = %s checkpoint=%+v, want pending with running checkpoint", got.Status, cp)
	}
	if got.Access != "read" {
		t.Fatalf("parked access = %q, want read", got.Access)
	}

	if _, err := f.sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}

	finalG := waitDagTerminal(t, f.st, "g-pool-read-cp")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got = graphTasks(t, f.st, "g-pool-read-cp")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.AgentID != "planner2" {
		t.Fatalf("re-claim agent = %q, want planner2 (read checkpoint must not exclude plan)", got.AgentID)
	}
	if got.Access != "read" {
		t.Fatalf("re-claimed access = %q, want read", got.Access)
	}
	if c := executorCalls.Load(); c != 0 {
		t.Fatalf("executor turns = %d, want 0", c)
	}
	if c := plannerCalls.Load(); c != 2 {
		t.Fatalf("planner2 turns = %d, want exactly 2 (interrupted attempt + resumed read turn)", c)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}
