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

// A review rejection reworks on the write-capable pool member, but the
// follow-up review assignment can defer again (node paused): the task
// then parks pending carrying BOTH the persisted review_feedback history
// AND an in_review checkpoint — the write phase is committed, only the
// review remains. When every write-capable pool member is then disabled,
// the surviving plan-mode member must still be able to claim the resume:
// it keeps Access=="write" (a read downgrade would route past the review
// branch and skip the pending review entirely) and goes straight into
// review — the plan claimant itself never runs a task turn.
func TestDagMixedPoolReworkedInReviewResumeByPlanMember(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	// The paused-node claim defer backs off dagNodePauseRetry (15s by
	// default) before releasing the task — far beyond the test's
	// terminal wait. Shrink it so each post-unpause re-claim lands
	// quickly; same trick the other pool-phase tests use.
	oldRetry := dagNodePauseRetry
	dagNodePauseRetry = 50 * time.Millisecond
	defer func() { dagNodePauseRetry = oldRetry }()

	// planner2 starts DISABLED: the initial write and the rework write
	// must both land on executor. It is enabled while the node is paused
	// so the final in_review re-claim has exactly one candidate.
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
	var pauseReject, pauseRework atomic.Bool
	rt := runtime.NewMockRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			n := writeCalls.Add(1)
			// Pause the node as the REWORK write completes: the review
			// assignment that follows must defer, parking the task
			// pending with the in_review checkpoint.
			if n == 2 && pauseRework.CompareAndSwap(false, true) {
				f.sched.PauseNode("w1", "test in_review window")
			}
			return "实现完成。", nil
		case "reviewer":
			n := reviewCalls.Add(1)
			if n == 1 {
				// Pause the node as the rejection lands: the rework
				// re-claim must defer, giving the test a deterministic
				// window to enable the plan-mode pool member first.
				if pauseReject.CompareAndSwap(false, true) {
					f.sched.PauseNode("w1", "test rework window")
				}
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
	task := dagTask("t1", "", "", "write", "混合池返工续审仅剩 plan 成员")
	task.AgentPool = `["planner2","executor"]`
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-pool-phase-review", "planner", task)

	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-pool-phase-review")

	// First review rejects: rework is queued with review_feedback and
	// the node is paused, so the re-claim defers. The engine promotes
	// pending -> ready before the (paused) node assignment defers, so
	// accept both statuses.
	waitDagTaskState(t, f.st, "g-pool-phase-review", "t1", func(cur store.DagTask) bool {
		return (cur.Status == "pending" || cur.Status == "ready") &&
			cur.ReviewFeedback != "" && cur.RetryCount == 1
	}, "rework queued after review rejection")

	// Enable the plan-mode pool member and release the node: the rework
	// claim must still skip planner2 (a write turn is owed) and land on
	// executor. When that write completes the node is paused again, so
	// the review assignment defers and the task parks in_review.
	pl2, err := f.st.GetAgent(ctx, "planner2")
	if err != nil {
		t.Fatal(err)
	}
	pl2.Enabled = true
	if err := f.st.UpdateAgent(ctx, pl2); err != nil {
		t.Fatal(err)
	}
	f.sched.UnpauseNode("w1")

	// The reworked task parks pending carrying the in_review checkpoint
	// AND the historical review_feedback — the feedback is history for
	// the rework prompt, not proof that another write turn is owed.
	parked := waitDagTaskState(t, f.st, "g-pool-phase-review", "t1", func(cur store.DagTask) bool {
		cp := parseDagTaskCheckpoint(cur.PauseCheckpoint)
		return (cur.Status == "pending" || cur.Status == "ready") &&
			cp.Phase == "in_review" && cur.ReviewFeedback != "" && cur.RetryCount == 1
	}, "in_review park after rework with feedback preserved")
	cp := parseDagTaskCheckpoint(parked.PauseCheckpoint)
	if cp.WriteResult == "" {
		t.Fatalf("in_review checkpoint lost the rework result: %+v", cp)
	}

	// Disable the only write-capable pool member while the node is still
	// paused, then release it: planner2 is the sole remaining claimant
	// and the independent reviewer is still available.
	ex, err := f.st.GetAgent(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	ex.Enabled = false
	if err := f.st.UpdateAgent(ctx, ex); err != nil {
		t.Fatal(err)
	}
	f.sched.UnpauseNode("w1")

	finalG := waitDagTerminal(t, f.st, "g-pool-phase-review")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (plan-only in_review resume must not fail the task)", finalG)
	}
	got := graphTasks(t, f.st, "g-pool-phase-review")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.AgentID != "planner2" {
		t.Fatalf("resume agent = %q, want planner2 (only enabled pool member)", got.AgentID)
	}
	if got.Access != "write" {
		t.Fatalf("resume access = %q, want write (in_review must not downgrade to read)", got.Access)
	}
	if got.RetryCount != 1 {
		t.Fatalf("retry_count = %d, want 1", got.RetryCount)
	}
	if got.ReviewFeedback == "" {
		t.Fatal("review feedback history must be preserved through the in_review park")
	}

	// executor ran the initial write AND the rework write; the reviewer
	// rejected once then passed on the plan claimant's resume; planner2
	// never ran a task turn — the in_review checkpoint routed straight
	// to review.
	if c := writeCalls.Load(); c != 2 {
		t.Fatalf("write turns = %d, want exactly 2 (initial + rework)", c)
	}
	if c := reviewCalls.Load(); c != 2 {
		t.Fatalf("review turns = %d, want exactly 2 (reject + pass)", c)
	}
	if c := poolCalls.Load(); c != 0 {
		t.Fatalf("planner2 turns = %d, want 0 (in_review resume must not replay a task turn)", c)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// A read-access task interrupted mid-turn by a hard pause keeps a
// "running" checkpoint: the owed work is the READ turn itself, not a
// write phase. When the pool's write-capable member is disabled during
// the pause and only a plan-mode member remains, the resume claim must
// still pick that member and keep Access=="read" — a "running"
// checkpoint on a read task is not write-pending work, so plan
// candidates stay eligible and re-run the read turn from the checkpoint.
func TestDagReadCheckpointResumeByPlanMember(t *testing.T) {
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

	var planCalls, execCalls atomic.Int32
	started := make(chan struct{})
	var startedOnce sync.Once
	rt := runtime.NewMockRuntime(func(tctx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "planner2":
			if planCalls.Add(1) == 1 {
				startedOnce.Do(func() { close(started) })
				<-tctx.Done()
				return "", fmt.Errorf("%w: %w", runtime.ErrTurnStoppedByCancel, tctx.Err())
			}
			return "规划完成。", nil
		case "executor":
			execCalls.Add(1)
			return "不应执行。", nil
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
	task := dagTask("t1", "", "", "write", "只读任务断点由 plan 成员恢复")
	task.AgentPool = `["planner2","executor"]`
	task.NodeHint = "w1"
	seedDagGraph(t, f.st, "th-1", "g-pool-read-resume", "planner", task)

	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-pool-read-resume")

	// The fresh pool claim negotiates Access="read" for the plan-mode
	// winner; its read turn blocks until the hard pause cancels it.
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("read turn never reached planner2")
	}
	if _, err := f.sched.PauseTaskGraph(ctx, "th-1", "test read checkpoint"); err != nil {
		t.Fatalf("PauseTaskGraph: %v", err)
	}

	paused := graphTasks(t, f.st, "g-pool-read-resume")["t1"]
	cp := parseDagTaskCheckpoint(paused.PauseCheckpoint)
	if paused.Status != "pending" || cp.Phase != "running" {
		t.Fatalf("paused task = %s checkpoint=%+v, want pending/running", paused.Status, cp)
	}
	if paused.Access != "read" {
		t.Fatalf("paused access = %q, want read", paused.Access)
	}
	if paused.AgentID != "planner2" {
		t.Fatalf("paused agent = %q, want planner2", paused.AgentID)
	}

	// Disable the write-capable pool member while paused: planner2 is
	// the only remaining claimant for the resume.
	ex, err := f.st.GetAgent(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	ex.Enabled = false
	if err := f.st.UpdateAgent(ctx, ex); err != nil {
		t.Fatal(err)
	}
	if _, err := f.sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}

	finalG := waitDagTerminal(t, f.st, "g-pool-read-resume")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (plan-only read resume must not fail)", finalG)
	}
	got := graphTasks(t, f.st, "g-pool-read-resume")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.AgentID != "planner2" {
		t.Fatalf("resume agent = %q, want planner2", got.AgentID)
	}
	if got.Access != "read" {
		t.Fatalf("resume access = %q, want read kept", got.Access)
	}
	if got.RetryCount != 0 {
		t.Fatalf("retry_count = %d, want 0", got.RetryCount)
	}
	if c := planCalls.Load(); c != 2 {
		t.Fatalf("planner2 turns = %d, want exactly 2 (interrupted read + checkpoint resume)", c)
	}
	if c := execCalls.Load(); c != 0 {
		t.Fatalf("executor turns = %d, want 0", c)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}
