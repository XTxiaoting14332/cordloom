package scheduler

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// TestStopCancelsActiveBatchAndNotifiesNextTurns proves !stop reaches a
// leftover active batch even with no live turn, persists a system note
// below the cancel boundary, and that the note plus the one-time batch
// invalidation notice reach both the incremental continuation session and
// a fresh session-rebuild — without ever looking like unconsumed human work.
func TestStopCancelsActiveBatchAndNotifiesNextTurns(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	prompts := map[string][]string{}
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, turnPrompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		prompts[agent.ID] = append(prompts[agent.ID], turnPrompt)
		n := len(prompts[agent.ID])
		mu.Unlock()
		if agent.ID == "planner" && n == 1 {
			return "下发批次。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"做批次\",\"batch\":{\"goal\":\"停止同步批次\",\"scope\":\"internal/scheduler\",\"acceptance\":\"go test ./internal/scheduler\"}}\n```", nil
		}
		if agent.ID == "executor" {
			return reportAction("批次进行中"), nil
		}
		return reportAction("收到"), nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开始批次", "m-sb1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	batch, err := st.ActiveThreadBatch(ctx, "th-1")
	if err != nil {
		t.Fatalf("expected active batch before stop: %v", err)
	}

	// !stop with no running turn must still succeed because the batch is
	// active work, cancel the batch, and leave a system note at/below the
	// new cancel_seq so human-only resume scans never see it.
	if err := sched.HandleHumanMessage(ctx, "th-1", "!stop", "m-sb2"); err != nil {
		t.Fatal(err)
	}
	if !fm.hasSystem("已触发 `!stop`") {
		t.Fatal("expected !stop confirmation")
	}
	if _, err := st.ActiveThreadBatch(ctx, "th-1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected batch cancelled by !stop, got %v", err)
	}
	got, _ := st.GetThreadBatch(ctx, batch.ID)
	if got.Status != "cancelled" {
		t.Fatalf("expected batch status cancelled, got %q", got.Status)
	}

	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	msgs, err := st.ListThreadMessages(ctx, "th-1", 100)
	if err != nil {
		t.Fatal(err)
	}
	var stopNote *store.Message
	for i := range msgs {
		if msgs[i].AuthorType == "system" && strings.Contains(msgs[i].Content, "人类执行了 !stop") {
			stopNote = &msgs[i]
		}
	}
	if stopNote == nil {
		t.Fatal("expected a system stop note in thread history")
	}
	if stopNote.ID > th.CancelSeq {
		t.Fatalf("stop note id %d must be at/below cancel_seq %d", stopNote.ID, th.CancelSeq)
	}
	unconsumed, err := st.ListThreadsWithUnconsumedHuman(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, u := range unconsumed {
		if u.ID == "th-1" {
			t.Fatal("system stop note must not count as unconsumed human work")
		}
	}

	// ResumeUnconsumedHumanWork must not re-drive anything from the note.
	runsBefore, err := st.ListRuns(ctx, "th-1", 100)
	if err != nil {
		t.Fatal(err)
	}
	sched.ResumeUnconsumedHumanWork(ctx)
	waitIdle(t, sched, "th-1")
	runsAfter, _ := st.ListRuns(ctx, "th-1", 100)
	if len(runsAfter) != len(runsBefore) {
		t.Fatalf("ResumeUnconsumedHumanWork spawned runs: before=%d after=%d", len(runsBefore), len(runsAfter))
	}

	// Incremental continuation: the executor's existing session sees the
	// stop note AND the one-time batch invalidation notice.
	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 继续", "m-sb3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	mu.Lock()
	execPrompts := append([]string(nil), prompts["executor"]...)
	mu.Unlock()
	if len(execPrompts) < 2 {
		t.Fatalf("expected executor continuation turn, got %d prompts", len(execPrompts))
	}
	lastExec := execPrompts[len(execPrompts)-1]
	for _, want := range []string{"人类执行了 !stop", "当前已无活动批次"} {
		if !strings.Contains(lastExec, want) {
			t.Fatalf("executor continuation prompt missing %q:\n%s", want, lastExec)
		}
	}

	// Session rebuild: a fresh agent replays recent speech and sees the
	// same stop note in history.
	if err := sched.HandleHumanMessage(ctx, "th-1", "@审查者 查看进展", "m-sb4"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	mu.Lock()
	revPrompts := append([]string(nil), prompts["reviewer"]...)
	mu.Unlock()
	if len(revPrompts) == 0 {
		t.Fatal("expected reviewer turn")
	}
	if !strings.Contains(revPrompts[len(revPrompts)-1], "人类执行了 !stop") {
		t.Fatalf("reviewer rebuild prompt missing stop note:\n%s", revPrompts[len(revPrompts)-1])
	}
}

// TestStopWithOnlyActiveBatch proves a thread with no running turn, no
// verification and no graph is still stoppable while an active batch
// exists — the batch is cancelled and the stop boundary is written.
func TestStopWithOnlyActiveBatch(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return reportAction("ok"), nil
	})
	if err := st.CreateThreadBatch(ctx, store.ThreadBatch{
		ID: "batch-lonely", ThreadID: "th-1", Goal: "残留批次", OwnerAgentID: "executor",
	}); err != nil {
		t.Fatal(err)
	}

	if !sched.StopThread(ctx, "th-1") {
		t.Fatal("StopThread reported nothing to stop despite active batch")
	}
	if _, err := st.ActiveThreadBatch(ctx, "th-1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected batch cancelled, got %v", err)
	}
	got, err := st.GetThreadBatch(ctx, "batch-lonely")
	if err != nil || got.Status != "cancelled" {
		t.Fatalf("batch = %+v err=%v, want cancelled", got, err)
	}
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "stopped" {
		t.Fatalf("thread status = %q, want stopped", th.Status)
	}
	if sched.StopThread(ctx, "th-1") {
		t.Fatal("second StopThread should report nothing to stop")
	}
}

// TestCommandSuccessSystemNotesVisibleNextTurn proves successful !pause,
// !resume and !bypass persist system notes that the next agent turn can
// perceive through the normal message window.
func TestCommandSuccessSystemNotesVisibleNextTurn(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	prompts := map[string][]string{}
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, turnPrompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		prompts[agent.ID] = append(prompts[agent.ID], turnPrompt)
		mu.Unlock()
		return reportAction("ok"), nil
	})
	sched.SetWorkspaceManager(workspace.NewManager(t.TempDir()))

	seedDagGraph(t, st, "th-1", "g-note", "planner",
		dagTask("a", "executor", "执行者", "read", "示例任务"))

	if err := sched.HandleHumanMessage(ctx, "th-1", "!pause", "m-cn1"); err != nil {
		t.Fatal(err)
	}
	if g, _ := st.GetTaskGraph(ctx, "g-note"); g.Status != "paused" {
		t.Fatalf("graph status = %q, want paused", g.Status)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "!bypass on", "m-cn2"); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 继续", "m-cn3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	mu.Lock()
	execPrompts := append([]string(nil), prompts["executor"]...)
	mu.Unlock()
	if len(execPrompts) == 0 {
		t.Fatal("expected executor turn after commands")
	}
	lastExec := execPrompts[len(execPrompts)-1]
	for _, want := range []string{"人类执行了 !pause", "g-note", "人类执行了 !bypass", "免审批模式已开启"} {
		if !strings.Contains(lastExec, want) {
			t.Fatalf("executor prompt missing %q:\n%s", want, lastExec)
		}
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "!resume", "m-cn4"); err != nil {
		t.Fatal(err)
	}
	waitDagTerminal(t, st, "g-note")
	for i := 0; i < 400 && sched.dagEngineFor("th-1") != nil; i++ {
		time.Sleep(10 * time.Millisecond)
	}
	waitIdle(t, sched, "th-1")

	var lastPlanner string
	for i := 0; i < 400; i++ {
		mu.Lock()
		if ps := prompts["planner"]; len(ps) > 0 {
			lastPlanner = ps[len(ps)-1]
		}
		mu.Unlock()
		if lastPlanner != "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if lastPlanner == "" {
		t.Fatal("expected coordinator turn after resume")
	}
	if !strings.Contains(lastPlanner, "人类执行了 !resume") || !strings.Contains(lastPlanner, "g-note") {
		t.Fatalf("coordinator prompt missing resume note:\n%s", lastPlanner)
	}
}
