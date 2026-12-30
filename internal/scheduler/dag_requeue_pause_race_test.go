package scheduler

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// waitDagEngineGone polls until the thread's dag engine has fully
// unregistered — ResumeTaskGraph refuses while a previous engine is
// still exiting.
func waitDagEngineGone(t *testing.T, sched *Scheduler, threadID string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for sched.dagEngineFor(threadID) != nil {
		if time.Now().After(deadline) {
			t.Fatalf("dag engine for %s still registered", threadID)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A write turn provably unsent (connection generation died before the
// request was written) requeues to 'pending' — but PauseTaskGraph commits
// the graph's 'paused' status BEFORE it marks the engine, so a hard
// pause can land inside the check-then-write window. The requeue write
// is ordered against the persisted graph status inside one transaction:
// the pause must win and the task must park with a full Phase="running"
// recovery checkpoint (session id, run id, node, pause count) — never an
// empty or stale checkpoint that would lose the recovery info, and never
// left behind in 'running'.
func TestDagUnsentRequeuePersistedPauseKeepsRunningCheckpoint(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	// Budget exactly covers the ONE delivered turn: the unsent attempt
	// must be refunded exactly once or the resumed write hits budget
	// exhaustion and fails the graph.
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
	task := dagTask("t1", "executor", "执行者", "write", "未投递重排与持久化暂停竞态")
	task.NodeHint = "w1"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-requeue-pause-write", "planner", task)

	// preRunTurnEvalHook call 1 is the write turn's RunTurn dispatch: the
	// conn dies and is replaced BEFORE the request is written, so the
	// turn provably reports ErrTurnNotSent on a live engine.
	var swapOnce atomic.Bool
	preRunTurnEvalHook = func() {
		if !swapOnce.CompareAndSwap(false, true) {
			return
		}
		preRunTurnEvalHook = nil
		_, _, _ = respawnWorkerConn(f, rwA, "w1", connAID, 2, connB.handler("不应到达", passReview))
	}
	defer func() { preRunTurnEvalHook = nil }()

	// dagRequeueEvalHook fires inside requeueDagTurnForConn after the
	// liveness probe and before the graph-ordered checkpoint write —
	// the exact window where PauseTaskGraph's store commit can land
	// while the engine is still unaware. Persist 'paused' there.
	var pauseOnce atomic.Bool
	dagRequeueEvalHook = func() {
		if !pauseOnce.CompareAndSwap(false, true) {
			return
		}
		dagRequeueEvalHook = nil
		if err := f.st.SetTaskGraphStatus(ctx, "g-requeue-pause-write", []string{"active"}, "paused", "test persisted pause in requeue window"); err != nil {
			t.Errorf("persist paused in requeue window: %v", err)
		}
	}
	defer func() { dagRequeueEvalHook = nil }()
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-requeue-pause-write")

	// The engine observes the persisted 'paused' on its next pass and
	// exits; the task must already be parked pending with the pause
	// checkpoint, not running and not checkpoint-less.
	waitDagEngineGone(t, f.sched, "th-1")

	pg, err := f.st.GetTaskGraph(ctx, "g-requeue-pause-write")
	if err != nil {
		t.Fatal(err)
	}
	if pg.Status != "paused" {
		t.Fatalf("graph = %q, want paused", pg.Status)
	}
	got := graphTasks(t, f.st, "g-requeue-pause-write")["t1"]
	if got.Status != "pending" {
		t.Fatalf("task = %s, want pending (never left behind in running)", got.Status)
	}
	cp := parseDagTaskCheckpoint(got.PauseCheckpoint)
	if cp.Phase != "running" || cp.PauseCount != 1 || cp.PausedAt == 0 {
		t.Fatalf("task checkpoint = %+v, want running phase pause checkpoint", cp)
	}
	if cp.SessionID == "" {
		t.Fatalf("pause checkpoint lost the ensured session id: %+v", cp)
	}
	if cp.RunID == "" {
		t.Fatalf("pause checkpoint lost the run id: %+v", cp)
	}
	if cp.AssignedNode != "w1" {
		t.Fatalf("pause checkpoint node = %q, want w1", cp.AssignedNode)
	}

	// Exactly-once refund: the unsent attempt's reservation was returned
	// even though the requeue raced the persisted pause — turns_used
	// reads 0, and a double refund would read -1 (impossible) while a
	// missing refund reads 1.
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 0 {
		t.Fatalf("turns_used after pause = %d, want 0 (unsent attempt refunded once)", th.TurnsUsed)
	}
	if c := connA.write.Load(); c != 0 {
		t.Fatalf("conn-A write turns = %d, want 0 (request never sent)", c)
	}

	if _, err := f.sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	finalG := waitDagTerminal(t, f.st, "g-requeue-pause-write")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (tight budget must still cover the resumed turn)", finalG)
	}
	got = graphTasks(t, f.st, "g-requeue-pause-write")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	// The write turn delivered exactly once on the live connection —
	// never on the dead one, never twice.
	if c := connA.write.Load(); c != 0 {
		t.Fatalf("conn-A write turns = %d, want 0", c)
	}
	if c := connB.write.Load(); c != 1 {
		t.Fatalf("conn-B write turns = %d, want exactly 1", c)
	}
	th, err = f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 1 {
		t.Fatalf("turns_used = %d, want exactly 1 (only the delivered turn charged)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// The review side of the same race: the review turn's run_turn is
// rejected with ErrTurnNotSent while 'paused' is persisted inside the
// requeue window. requeueLiveReview's ordered write keeps the full
// in_review checkpoint — write result preserved, review phase intact —
// so the resumed graph reviews without replaying the committed write.
func TestDagReviewUnsentRequeuePersistedPauseKeepsInReviewCheckpoint(t *testing.T) {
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
	task := dagTask("t1", "executor", "执行者", "write", "审查未投递重排与持久化暂停竞态")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-requeue-pause-review", "planner", task)

	// preRunTurnEvalHook call order: call 1 is the write turn's RunTurn
	// (delivered on conn-A), call 2 is the review turn's — the conn dies
	// and is replaced before the request is written.
	var calls atomic.Int32
	preRunTurnEvalHook = func() {
		if calls.Add(1) != 2 {
			return
		}
		preRunTurnEvalHook = nil
		_, _, _ = respawnWorkerConn(f, rwA, "w1", connAID, 2, connB.handler("不应到达", passReview))
	}
	defer func() { preRunTurnEvalHook = nil }()

	var pauseOnce atomic.Bool
	dagReviewRequeueEvalHook = func() {
		if !pauseOnce.CompareAndSwap(false, true) {
			return
		}
		dagReviewRequeueEvalHook = nil
		if err := f.st.SetTaskGraphStatus(ctx, "g-requeue-pause-review", []string{"active"}, "paused", "test persisted pause in review requeue window"); err != nil {
			t.Errorf("persist paused in review requeue window: %v", err)
		}
	}
	defer func() { dagReviewRequeueEvalHook = nil }()
	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-requeue-pause-review")

	waitDagEngineGone(t, f.sched, "th-1")

	pg, err := f.st.GetTaskGraph(ctx, "g-requeue-pause-review")
	if err != nil {
		t.Fatal(err)
	}
	if pg.Status != "paused" {
		t.Fatalf("graph = %q, want paused", pg.Status)
	}
	got := graphTasks(t, f.st, "g-requeue-pause-review")["t1"]
	if got.Status != "pending" {
		t.Fatalf("task = %s, want pending (never left behind in in_review)", got.Status)
	}
	cp := parseDagTaskCheckpoint(got.PauseCheckpoint)
	if cp.Phase != "in_review" || cp.PauseCount != 1 || cp.PausedAt == 0 {
		t.Fatalf("task checkpoint = %+v, want in_review phase pause checkpoint", cp)
	}
	if cp.WriteResult != "实现完成。" {
		t.Fatalf("in_review checkpoint lost the write result: %q", cp.WriteResult)
	}
	if cp.Reason == "" {
		t.Fatal("in_review checkpoint lost the pause reason")
	}

	// The write turn's charge stands (1); the unsent review attempt's
	// reservation was refunded exactly once.
	th, err := f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 1 {
		t.Fatalf("turns_used after pause = %d, want 1 (unsent review attempt refunded once)", th.TurnsUsed)
	}
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want 1", c)
	}
	if c := connA.review.Load(); c != 0 {
		t.Fatalf("conn-A review turns = %d, want 0 (request never sent)", c)
	}

	if _, err := f.sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	finalG := waitDagTerminal(t, f.st, "g-requeue-pause-review")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got = graphTasks(t, f.st, "g-requeue-pause-review")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.RetryCount != 0 {
		t.Fatalf("retry_count = %d, want 0 (review passed on first delivery)", got.RetryCount)
	}
	// The committed write phase is never replayed: exactly one write on
	// conn-A, zero writes anywhere after, exactly one review on conn-B.
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want 1", c)
	}
	if c := connB.write.Load(); c != 0 {
		t.Fatalf("conn-B write turns = %d, want 0 (write phase must not replay)", c)
	}
	if c := connB.review.Load(); c != 1 {
		t.Fatalf("conn-B review turns = %d, want exactly 1", c)
	}
	th, err = f.st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 2 {
		t.Fatalf("turns_used = %d, want exactly 2 (only delivered turns charged)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// A persisted in_review continuation routes straight into review — the
// pool claimant runs NO turn. Node capability for the re-claim must
// therefore be judged by the resolved REVIEWER's runtime under the same
// workspace constraints, not by each candidate's own runtime: a
// plan-mode pool member whose runtime the node does not advertise must
// still claim once every write-capable member is disabled, because the
// reviewer (not the claimant) owns the upcoming turn. Genuine rework
// keeps per-candidate checks — writeTurnPending still excludes plan
// members when a write turn is actually owed.
func TestDagInReviewContinuationClaimUsesReviewerRuntime(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	oldRetry := dagNodePauseRetry
	dagNodePauseRetry = 50 * time.Millisecond
	defer func() { dagNodePauseRetry = oldRetry }()

	// planner2 advertises a runtime the worker does NOT serve: under
	// per-candidate capability it can never claim, but the in_review
	// continuation never runs a claimant turn — only the reviewer does.
	if err := f.st.CreateAgent(ctx, store.Agent{
		ID:         "planner2",
		Name:       "规划二",
		RolePrompt: "第二规划者",
		Runtime:    "ghost-rt",
		Mode:       "plan",
		Enabled:    true,
	}); err != nil {
		t.Fatal(err)
	}

	var writeCalls, reviewCalls, poolCalls atomic.Int32
	rt := runtime.NewMockRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			n := writeCalls.Add(1)
			// Pause the node as the write completes: the review
			// assignment that follows must defer, parking the claim
			// pending with the in_review checkpoint.
			if n == 1 {
				f.sched.PauseNode("w1", "test in_review window")
			}
			return "实现完成。", nil
		case "reviewer":
			reviewCalls.Add(1)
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
	task := dagTask("t1", "", "", "write", "续审认领按审查者运行时校验节点能力")
	task.AgentPool = `["planner2","executor"]`
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-rev-claim-runtime", "planner", task)

	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-rev-claim-runtime")

	// The write lands on executor (planner2's ghost runtime fails the
	// fresh-claim capability check), then the node pause parks the task
	// pending with the in_review checkpoint — the review turn was never
	// delivered.
	parked := waitDagTaskState(t, f.st, "g-rev-claim-runtime", "t1", func(cur store.DagTask) bool {
		cp := parseDagTaskCheckpoint(cur.PauseCheckpoint)
		return cur.Status == "pending" && cp.Phase == "in_review"
	}, "in_review park after node pause")
	if got := parked.AgentID; got != "executor" {
		t.Fatalf("first claim agent = %q, want executor", got)
	}

	// Disable the only write-capable pool member and release the node:
	// planner2 is the sole remaining claimant. Its own runtime is not
	// advertised, but the continuation runs no claimant turn — the
	// reviewer (runtime "mock", advertised) owns the review.
	ex, err := f.st.GetAgent(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	ex.Enabled = false
	if err := f.st.UpdateAgent(ctx, ex); err != nil {
		t.Fatal(err)
	}
	f.sched.UnpauseNode("w1")

	finalG := waitDagTerminal(t, f.st, "g-rev-claim-runtime")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (in_review continuation must be claimable via reviewer runtime)", finalG)
	}
	got := graphTasks(t, f.st, "g-rev-claim-runtime")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.AgentID != "planner2" {
		t.Fatalf("re-claim agent = %q, want planner2 (only enabled pool member)", got.AgentID)
	}
	if got.Access != "write" {
		t.Fatalf("re-claimed access = %q, want write (in_review keeps the committed write contract)", got.Access)
	}

	// executor ran the write; the reviewer ran exactly once on resume;
	// planner2 claimed but never executed a task turn of its own.
	if c := writeCalls.Load(); c != 1 {
		t.Fatalf("write turns = %d, want exactly 1", c)
	}
	if c := reviewCalls.Load(); c != 1 {
		t.Fatalf("review turns = %d, want exactly 1 (delivered once on resume)", c)
	}
	if c := poolCalls.Load(); c != 0 {
		t.Fatalf("planner2 turns = %d, want 0 (in_review resume must not run a claimant turn)", c)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}
