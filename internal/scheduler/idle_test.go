package scheduler

import (
	"context"
	"strings"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

func idleMockHandler(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
	return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
}

func TestInFlightCountsReflectsSchedulerState(t *testing.T) {
	_, sched, _, _ := setupSchedulerTest(t, idleMockHandler)

	if counts := sched.InFlightCounts(); len(counts) != 0 {
		t.Fatalf("empty scheduler must report no in-flight work: %+v", counts)
	}

	sched.mu.Lock()
	tc := sched.getOrCreateThreadLocked("th-1")
	tc.running = true
	tc.humanPending = true
	tc.pendingChain = &pendingChainTrigger{agentID: "executor", msgID: 7}
	tc.resetting = true
	dagCtx, dagCancel := context.WithCancel(context.Background())
	sched.dagEngines["th-1"] = &dagEngine{ctx: dagCtx, cancel: dagCancel}
	sched.mu.Unlock()

	counts := sched.InFlightCounts()
	want := map[string]int{
		"running_turns":  1,
		"human_pending":  1,
		"pending_chains": 1,
		"resetting":      1,
		"dag_engines":    1,
	}
	for k, v := range want {
		if counts[k] != v {
			t.Fatalf("InFlightCounts[%q]=%d want %d (all: %+v)", k, counts[k], v, counts)
		}
	}
	if len(counts) != len(want) {
		t.Fatalf("unexpected extra counts: %+v", counts)
	}
}

// While update draining is engaged a human message must still be persisted
// (deduplicated on discord_msg_id) but must not admit a new turn; releasing
// the drain plus ResumeUnconsumedHumanWork then drives it normally.
func TestUpdateDrainingPersistsMessageWithoutAdmittingWork(t *testing.T) {
	ctx := context.Background()
	st, sched, fm, _ := setupSchedulerTest(t, idleMockHandler)

	sched.SetUpdateDraining(true)
	if !sched.UpdateDraining() {
		t.Fatal("UpdateDraining did not report engaged state")
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "实现一个功能", "m-drain-1"); err != nil {
		t.Fatal(err)
	}

	// Persisted exactly once.
	msgs, err := st.ListThreadMessages(ctx, "th-1", 50)
	if err != nil {
		t.Fatal(err)
	}
	human := 0
	for _, m := range msgs {
		if m.AuthorType == "human" {
			human++
		}
	}
	if human != 1 {
		t.Fatalf("human messages=%d want 1 (must persist during drain)", human)
	}
	// Duplicate delivery dedups before the drain check.
	if err := sched.HandleHumanMessage(ctx, "th-1", "实现一个功能", "m-drain-1"); err != nil {
		t.Fatal(err)
	}
	msgs, _ = st.ListThreadMessages(ctx, "th-1", 50)
	human = 0
	for _, m := range msgs {
		if m.AuthorType == "human" {
			human++
		}
	}
	if human != 1 {
		t.Fatalf("duplicate delivery inserted again: human=%d", human)
	}

	// No turn admitted, no runs created.
	sched.mu.Lock()
	tc := sched.threads["th-1"]
	running := tc != nil && tc.running
	sched.mu.Unlock()
	if running {
		t.Fatal("turn admitted while draining")
	}
	if runs, _ := st.ListRuns(ctx, "th-1", 10); len(runs) != 0 {
		t.Fatalf("runs created during drain: %d", len(runs))
	}
	if !fm.hasSystem("正在升级") {
		t.Fatal("user not notified that the message was recorded during upgrade")
	}

	// Release drain: the persisted message is picked up by the resume scan.
	sched.SetUpdateDraining(false)
	sched.ResumeUnconsumedHumanWork(ctx)
	waitIdle(t, sched, "th-1")

	runs, _ := st.ListRuns(ctx, "th-1", 10)
	if len(runs) == 0 {
		t.Fatal("unconsumed message was not resumed after drain release")
	}
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" {
		t.Fatalf("thread status=%q want done after resumed turn", th.Status)
	}
}

// Commands that only mutate control state keep working during drain; work-
// starting commands are refused.
func TestUpdateDrainingBlocksRetryButNotConfirm(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, idleMockHandler)

	// Build an outcome_unknown thread: one consumed trigger message plus an
	// unknown-outcome run.
	if err := sched.HandleHumanMessage(ctx, "th-1", "做一件事", "m-u1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if err := st.UpdateThreadStatus(ctx, "th-1", "outcome_unknown"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, store.Run{
		ID:           "run-unknown-1",
		ThreadID:     "th-1",
		AgentID:      "executor",
		TriggerMsgID: 1,
		Status:       "outcome_unknown",
	}); err != nil {
		t.Fatal(err)
	}

	sched.SetUpdateDraining(true)
	defer sched.SetUpdateDraining(false)

	if err := sched.RetryUnknownThread(ctx, "th-1"); err == nil ||
		!strings.Contains(err.Error(), "updating") {
		t.Fatalf("retry during drain: err=%v want updating refusal", err)
	}
	// !confirm-equivalent is bookkeeping only and must still work.
	if err := sched.ResolveUnknownThread(ctx, "th-1"); err != nil {
		t.Fatalf("resolve during drain should be allowed: %v", err)
	}
}

// ResumeUnconsumedHumanWork must not replay already-consumed messages on
// idle threads.
func TestResumeUnconsumedSkipsConsumedThreads(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, idleMockHandler)

	if err := sched.HandleHumanMessage(ctx, "th-1", "做一件事", "m-c1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	runsBefore, _ := st.ListRuns(ctx, "th-1", 20)

	sched.ResumeUnconsumedHumanWork(ctx)
	// Give any spurious chain a moment to start, then assert nothing ran.
	time.Sleep(100 * time.Millisecond)
	sched.mu.Lock()
	tc := sched.threads["th-1"]
	running := tc != nil && tc.running
	sched.mu.Unlock()
	if running {
		t.Fatal("resume replayed an already-consumed thread")
	}
	runsAfter, _ := st.ListRuns(ctx, "th-1", 20)
	if len(runsAfter) != len(runsBefore) {
		t.Fatalf("resume created runs on a consumed thread: %d -> %d", len(runsBefore), len(runsAfter))
	}
}

// A chain continuation triggered inside the drain window (e.g. a DAG
// aggregation resume) must be deferred, not admitted; releasing the drain
// fires it via ResumePendingChains.
func TestTriggerChainDefersDuringDrainAndResumes(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, idleMockHandler)

	msg, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "system", AuthorID: "system",
		Kind: "speech", Content: "aggregation",
	})
	if err != nil {
		t.Fatal(err)
	}

	sched.SetUpdateDraining(true)
	sched.triggerChainForMessage("th-1", "planner", msg.ID)

	sched.mu.Lock()
	tc := sched.threads["th-1"]
	deferred := tc != nil && tc.pendingChain != nil && !tc.running
	sched.mu.Unlock()
	if !deferred {
		t.Fatal("chain continuation was not deferred during drain")
	}
	if runs, _ := st.ListRuns(ctx, "th-1", 10); len(runs) != 0 {
		t.Fatalf("runs created during drain: %d", len(runs))
	}

	sched.SetUpdateDraining(false)
	sched.ResumePendingChains()
	waitIdle(t, sched, "th-1")
	runs, _ := st.ListRuns(ctx, "th-1", 10)
	if len(runs) == 0 {
		t.Fatal("deferred chain continuation was not resumed")
	}
}

// The admission lock must re-check updateDraining: a message that passed
// the early check must still be persisted-but-deferred when draining
// engages during routing/preemption prep.
func TestHandleHumanMessageAdmissionRecheckUnderLock(t *testing.T) {
	ctx := context.Background()
	st, sched, fm, _ := setupSchedulerTest(t, idleMockHandler)

	sched.preAdmitHook = func() { sched.SetUpdateDraining(true) }
	defer func() {
		sched.preAdmitHook = nil
		sched.SetUpdateDraining(false)
	}()

	if err := sched.HandleHumanMessage(ctx, "th-1", "竞态消息", "m-race-1"); err != nil {
		t.Fatal(err)
	}

	// Persisted but never admitted.
	msgs, err := st.ListThreadMessages(ctx, "th-1", 50)
	if err != nil {
		t.Fatal(err)
	}
	human := 0
	for _, m := range msgs {
		if m.AuthorType == "human" {
			human++
		}
	}
	if human != 1 {
		t.Fatalf("human messages=%d want 1 (must persist through the race)", human)
	}
	if runs, _ := st.ListRuns(ctx, "th-1", 10); len(runs) != 0 {
		t.Fatalf("turn admitted despite drain engaging before the lock: %d runs", len(runs))
	}
	if !fm.hasSystem("正在升级") {
		t.Fatal("user not notified that the raced message was deferred")
	}

	// After release the deferred message resumes normally.
	sched.SetUpdateDraining(false)
	sched.ResumeUnconsumedHumanWork(ctx)
	waitIdle(t, sched, "th-1")
	if runs, _ := st.ListRuns(ctx, "th-1", 10); len(runs) == 0 {
		t.Fatal("raced message was not resumed after drain release")
	}
}

// Messages deferred onto non-open threads (done/stopped/waiting_human/
// paused) during a drain must still resume; outcome_unknown stays frozen.
func TestResumeUnconsumedCoversNonOpenThreads(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, idleMockHandler)

	mkThread := func(id, status string) {
		t.Helper()
		if err := st.CreateThread(ctx, store.Thread{
			ID: id, ChannelID: "ch-1", DiscordThreadID: "dth-" + id,
			Title: id, WorkspacePath: t.TempDir(), WorkspaceType: "empty",
			Status: status, TurnBudget: 12,
		}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := st.InsertMessage(ctx, store.Message{
			ThreadID: id, AuthorType: "human", AuthorID: "human",
			Kind: "speech", Content: " drain 期间的消息",
		}); err != nil {
			t.Fatal(err)
		}
	}
	mkThread("th-done", "done")
	mkThread("th-stopped", "stopped")
	mkThread("th-paused", "paused")
	mkThread("th-unknown", "outcome_unknown")

	sched.ResumeUnconsumedHumanWork(ctx)
	for _, id := range []string{"th-done", "th-stopped", "th-paused"} {
		waitIdle(t, sched, id)
		runs, err := st.ListRuns(ctx, id, 10)
		if err != nil {
			t.Fatal(err)
		}
		if len(runs) == 0 {
			t.Fatalf("%s: unconsumed message on %s-status thread was not resumed", id, "non-open")
		}
	}
	// outcome_unknown must remain frozen for human verification.
	time.Sleep(150 * time.Millisecond)
	if runs, _ := st.ListRuns(ctx, "th-unknown", 10); len(runs) != 0 {
		t.Fatalf("outcome_unknown thread replayed %d runs", len(runs))
	}
}

// The resume boundary must exclude already-consumed messages: an old
// @mention consumed by an earlier turn must not hijack agent selection
// for a newer unconsumed plain message.
func TestResumeUnconsumedSkipsStaleMentions(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, idleMockHandler)

	// Consumed turn explicitly targeting reviewer.
	if err := sched.HandleHumanMessage(ctx, "th-1", "@reviewer 旧任务", "m-old-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	runs, _ := st.ListRuns(ctx, "th-1", 10)
	if len(runs) == 0 || runs[0].AgentID != "reviewer" {
		t.Fatalf("setup: expected reviewer run, got %+v", runs)
	}

	// A newer plain message persisted but never consumed (drain window).
	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "human", AuthorID: "human",
		Kind: "speech", Content: "新的普通消息",
	}); err != nil {
		t.Fatal(err)
	}

	sched.ResumeUnconsumedHumanWork(ctx)
	waitIdle(t, sched, "th-1")
	runs, _ = st.ListRuns(ctx, "th-1", 10)
	if len(runs) < 2 {
		t.Fatalf("resume did not start a turn: %+v", runs)
	}
	// ListRuns is newest-first: runs[0] is the resumed turn.
	if runs[0].AgentID != "planner" {
		t.Fatalf("stale mention polluted resume: agent=%q want channel default planner", runs[0].AgentID)
	}
}

// Repeated resume scans (startup + every node reconnect + drain abort)
// must be idempotent: a consumed message is never re-driven.
func TestResumeUnconsumedDedupAcrossRepeatScans(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, idleMockHandler)

	sched.SetUpdateDraining(true)
	if err := sched.HandleHumanMessage(ctx, "th-1", "只处理一次", "m-dedup-1"); err != nil {
		t.Fatal(err)
	}
	sched.SetUpdateDraining(false)

	sched.ResumeUnconsumedHumanWork(ctx)
	waitIdle(t, sched, "th-1")
	runs1, _ := st.ListRuns(ctx, "th-1", 20)

	// Second and third scans must find nothing left to drive.
	sched.ResumeUnconsumedHumanWork(ctx)
	sched.ResumeUnconsumedHumanWork(ctx)
	time.Sleep(150 * time.Millisecond)
	runs2, _ := st.ListRuns(ctx, "th-1", 20)
	if len(runs2) != len(runs1) {
		t.Fatalf("repeat resume re-drove consumed work: %d -> %d runs", len(runs1), len(runs2))
	}
}

// Messages queued when !stop lands are cancelled work: restart recovery
// and ResumeUnconsumedHumanWork must never resurrect them, while a message
// arriving after the stop stays resumable and becomes the run trigger.
func TestStopBoundaryPreventsResumeResurrection(t *testing.T) {
	ctx := context.Background()
	gate := make(chan struct{})
	handler := func(ctx context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-gate:
		}
		return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	}
	st, sched, _, _ := setupSchedulerTest(t, handler)

	if err := sched.HandleHumanMessage(ctx, "th-1", "第一件", "m-s1"); err != nil {
		t.Fatal(err)
	}
	// Wait for the turn to be running (blocked inside the handler).
	deadline := time.Now().Add(5 * time.Second)
	for {
		runs, _ := st.ListRuns(ctx, "th-1", 10)
		if len(runs) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("turn never started")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Persist two queued human messages, then stop: both are cancelled.
	for _, c := range []string{"排队消息二", "排队消息三"} {
		if _, _, err := st.InsertMessage(ctx, store.Message{
			ThreadID: "th-1", AuthorType: "human", AuthorID: "u",
			Kind: "speech", Content: c,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if !sched.StopThread(ctx, "th-1") {
		t.Fatal("StopThread reported nothing to stop")
	}
	close(gate) // let any subsequently admitted turn complete
	waitIdle(t, sched, "th-1")

	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.CancelSeq == 0 {
		t.Fatal("stop did not persist a cancellation boundary")
	}
	runsBefore, _ := st.ListRuns(ctx, "th-1", 20)

	// Resume scans (restart recovery / worker-online / drain-resume all share
	// the same query) must not resurrect the cancelled messages.
	sched.ResumeUnconsumedHumanWork(ctx)
	time.Sleep(150 * time.Millisecond)
	sched.mu.Lock()
	running := sched.threads["th-1"] != nil && sched.threads["th-1"].running
	sched.mu.Unlock()
	if running {
		t.Fatal("cancelled pre-stop messages were resurrected by resume scan")
	}
	runsAfter, _ := st.ListRuns(ctx, "th-1", 20)
	if len(runsAfter) != len(runsBefore) {
		t.Fatalf("resume created runs from cancelled messages: %d -> %d", len(runsBefore), len(runsAfter))
	}

	// A message arriving AFTER the stop is new work: it resumes normally
	// and — because the consumption boundary sits at cancel_seq — becomes
	// the trigger instead of the cancelled mentions ahead of it.
	postMsg, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "human", AuthorID: "u",
		Kind: "speech", Content: "停止后到达的指令",
	})
	if err != nil {
		t.Fatal(err)
	}
	sched.ResumeUnconsumedHumanWork(ctx)
	waitIdle(t, sched, "th-1")
	runs, _ := st.ListRuns(ctx, "th-1", 20)
	if len(runs) != len(runsBefore)+1 {
		t.Fatalf("post-stop message did not resume exactly once: runs=%d want %d", len(runs), len(runsBefore)+1)
	}
	if runs[0].TriggerMsgID != postMsg.ID {
		t.Fatalf("resumed run trigger=%d want post-stop msg %d (cancelled msgs must not steer selection)", runs[0].TriggerMsgID, postMsg.ID)
	}
}
