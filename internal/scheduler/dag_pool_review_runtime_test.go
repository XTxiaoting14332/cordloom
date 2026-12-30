package scheduler

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// An in_review resume claimed by a pool member must not require the
// CLAIMANT's runtime to be advertised by the node: the claimant never
// runs a task turn — the checkpoint routes straight into review, and the
// review turn executes under the REVIEWER's runtime. Here the reworked
// task parks pending carrying both the historical review_feedback and
// the in_review checkpoint; the only write-capable pool member is then
// disabled, leaving a plan-mode member whose runtime ("planrt") node w1
// does not advertise while the actual reviewer runtime ("mock") is
// present. The resume claim must still succeed, keep Access=="write",
// preserve the committed write result, run exactly the review turn, and
// never replay a write.
func TestDagMixedPoolReviewRuntimePlanClaimRuntimeMissing(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	// Same paused-node claim defer backoff shrink as the other
	// pool-phase tests: each post-unpause re-claim lands quickly.
	oldRetry := dagNodePauseRetry
	dagNodePauseRetry = 50 * time.Millisecond
	defer func() { dagNodePauseRetry = oldRetry }()

	// planner2 starts DISABLED so the initial write and the rework write
	// both land on executor. Its runtime "planrt" is deliberately absent
	// from node w1's advertised runtimes: as the final in_review
	// claimant it only carries the claim — the review runs as reviewer
	// on "mock".
	if err := f.st.CreateAgent(ctx, store.Agent{
		ID:         "planner2",
		Name:       "规划二",
		RolePrompt: "第二规划者",
		Runtime:    "planrt",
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
	// Node w1 advertises ONLY "mock" — the executor/reviewer runtime.
	// planner2's "planrt" is absent on purpose.
	rw := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rt}
	})
	defer f.stop(rw)

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "", "", "write", "混合池续审认领者缺 runtime")
	task.AgentPool = `["planner2","executor"]`
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-pool-review-rt", "planner", task)

	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-pool-review-rt")

	// First review rejects: rework is queued with review_feedback and
	// the node is paused, so the re-claim defers.
	waitDagTaskState(t, f.st, "g-pool-review-rt", "t1", func(cur store.DagTask) bool {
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
	// AND the historical review_feedback.
	parked := waitDagTaskState(t, f.st, "g-pool-review-rt", "t1", func(cur store.DagTask) bool {
		cp := parseDagTaskCheckpoint(cur.PauseCheckpoint)
		return (cur.Status == "pending" || cur.Status == "ready") &&
			cp.Phase == "in_review" && cur.ReviewFeedback != "" && cur.RetryCount == 1
	}, "in_review park after rework with feedback preserved")
	cp := parseDagTaskCheckpoint(parked.PauseCheckpoint)
	if cp.WriteResult == "" {
		t.Fatalf("in_review checkpoint lost the rework result: %+v", cp)
	}

	// Disable the only write-capable pool member while the node is still
	// paused, then release it: planner2 is the sole remaining claimant.
	// Its runtime is not advertised by w1, but it will never execute a
	// turn — only the reviewer (runtime "mock", advertised) does.
	ex, err := f.st.GetAgent(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	ex.Enabled = false
	if err := f.st.UpdateAgent(ctx, ex); err != nil {
		t.Fatal(err)
	}
	f.sched.UnpauseNode("w1")

	finalG := waitDagTerminal(t, f.st, "g-pool-review-rt")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done (in_review resume must not require the claimant's runtime)", finalG)
	}
	got := graphTasks(t, f.st, "g-pool-review-rt")["t1"]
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
	// The committed write result and the passing review are both retained
	// in the final result — the write phase was never replayed.
	if !strings.Contains(got.Result, "实现完成。") {
		t.Fatalf("final result lost the committed write result: %q", got.Result)
	}
	if !strings.Contains(got.Result, "复审通过。") {
		t.Fatalf("final result missing the passing review: %q", got.Result)
	}

	// executor ran the initial write AND the rework write; the reviewer
	// rejected once then passed on the plan claimant's resume; planner2
	// never ran a task turn — and could not have, its runtime is absent
	// from the node.
	if c := writeCalls.Load(); c != 2 {
		t.Fatalf("write turns = %d, want exactly 2 (initial + rework, no replay)", c)
	}
	if c := reviewCalls.Load(); c != 2 {
		t.Fatalf("review turns = %d, want exactly 2 (reject + pass)", c)
	}
	if c := poolCalls.Load(); c != 0 {
		t.Fatalf("planner2 turns = %d, want 0 (in_review resume must not replay a task turn)", c)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// The mirror image: when the node does NOT advertise the actual
// reviewer runtime, the in_review resume must not execute the review
// turn anyway — no fallback onto the claimant's runtime, no silent
// pass. The claim itself may succeed (the claimant owes no turn), but
// the review node assignment must reject the missing reviewer runtime
// and fail the task explicitly instead of running review work on a
// runtime that cannot serve it.
func TestDagMixedPoolReviewRuntimeReviewerRuntimeMissing(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)
	oldRetry := dagNodePauseRetry
	dagNodePauseRetry = 50 * time.Millisecond
	defer func() { dagNodePauseRetry = oldRetry }()

	if err := f.st.CreateAgent(ctx, store.Agent{
		ID:         "planner2",
		Name:       "规划二",
		RolePrompt: "第二规划者",
		Runtime:    "planrt",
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
			if n == 2 && pauseRework.CompareAndSwap(false, true) {
				f.sched.PauseNode("w1", "test in_review window")
			}
			return "实现完成。", nil
		case "reviewer":
			n := reviewCalls.Add(1)
			if n == 1 {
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
	// Node w1 advertises "mock" AND "planrt" so the plan claimant's own
	// runtime is present — the ONLY missing runtime is the reviewer's,
	// which is switched to "revrt" while the task is parked.
	rw := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rt, "planrt": rt}
	})
	defer f.stop(rw)

	if err := f.st.UpdateThreadNodeID(ctx, "th-1", "w1"); err != nil {
		t.Fatal(err)
	}
	task := dagTask("t1", "", "", "write", "混合池续审审查者缺 runtime")
	task.AgentPool = `["planner2","executor"]`
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-1", "g-pool-review-rt-miss", "planner", task)

	defer waitIdle(t, f.sched, "th-1")
	f.sched.launchTaskGraph(ctx, "th-1", "g-pool-review-rt-miss")

	waitDagTaskState(t, f.st, "g-pool-review-rt-miss", "t1", func(cur store.DagTask) bool {
		return (cur.Status == "pending" || cur.Status == "ready") &&
			cur.ReviewFeedback != "" && cur.RetryCount == 1
	}, "rework queued after review rejection")

	pl2, err := f.st.GetAgent(ctx, "planner2")
	if err != nil {
		t.Fatal(err)
	}
	pl2.Enabled = true
	if err := f.st.UpdateAgent(ctx, pl2); err != nil {
		t.Fatal(err)
	}
	f.sched.UnpauseNode("w1")

	parked := waitDagTaskState(t, f.st, "g-pool-review-rt-miss", "t1", func(cur store.DagTask) bool {
		cp := parseDagTaskCheckpoint(cur.PauseCheckpoint)
		return (cur.Status == "pending" || cur.Status == "ready") &&
			cp.Phase == "in_review" && cur.ReviewFeedback != "" && cur.RetryCount == 1
	}, "in_review park after rework with feedback preserved")
	cp := parseDagTaskCheckpoint(parked.PauseCheckpoint)
	if cp.WriteResult == "" {
		t.Fatalf("in_review checkpoint lost the rework result: %+v", cp)
	}

	// While the node is still paused: disable the write-capable member
	// AND move the reviewer onto a runtime the node does not advertise.
	// The first review already ran on "mock"; only the resumed review
	// must observe the missing runtime.
	ex, err := f.st.GetAgent(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	ex.Enabled = false
	if err := f.st.UpdateAgent(ctx, ex); err != nil {
		t.Fatal(err)
	}
	rev, err := f.st.GetAgent(ctx, "reviewer")
	if err != nil {
		t.Fatal(err)
	}
	rev.Runtime = "revrt"
	if err := f.st.UpdateAgent(ctx, rev); err != nil {
		t.Fatal(err)
	}
	f.sched.UnpauseNode("w1")

	finalG := waitDagTerminal(t, f.st, "g-pool-review-rt-miss")
	if finalG.Status != "failed" {
		t.Fatalf("graph = %+v, want failed (missing reviewer runtime must not be bypassed)", finalG)
	}
	got := graphTasks(t, f.st, "g-pool-review-rt-miss")["t1"]
	if got.Status != "failed" {
		t.Fatalf("task = %s err=%s, want failed (review must not execute without its runtime)", got.Status, got.Error)
	}
	if !strings.Contains(got.Error, "runtime") {
		t.Fatalf("task error = %q, want the reviewer-runtime capability rejection", got.Error)
	}

	// The review turn NEVER ran on the resumed claim: no fallback onto
	// the claimant's "planrt" or the scheduler's "mock" set, and the
	// committed write phase was not replayed.
	if c := reviewCalls.Load(); c != 1 {
		t.Fatalf("review turns = %d, want exactly 1 (the pre-park rejection only)", c)
	}
	if c := writeCalls.Load(); c != 2 {
		t.Fatalf("write turns = %d, want exactly 2 (initial + rework, no replay)", c)
	}
	if c := poolCalls.Load(); c != 0 {
		t.Fatalf("planner2 turns = %d, want 0", c)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}
