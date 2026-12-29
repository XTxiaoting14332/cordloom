package scheduler

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/prompt"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// TestIncrementalHumanBacklogBatchesByBudget verifies unseen human messages
// are delivered complete in character-budgeted batches on the incremental
// path: the first turn carries only the prefix that fits, the cursor stops
// before the first deferred instruction, and the follow-up turn contains the
// next batch without re-injecting messages already marked read.
func TestIncrementalHumanBacklogBatchesByBudget(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	st, sched, _ := setupContextLayerTest(t, rt)

	send := func(text, id string) {
		t.Helper()
		if err := sched.HandleHumanMessage(ctx, "th-1", text, id); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-1")
	}
	send("@执行者 INIT-BATCH", "m-init")

	insertHuman := func(marker string) store.Message {
		t.Helper()
		m, _, err := st.InsertMessage(ctx, store.Message{
			ThreadID:   "th-1",
			AuthorType: "human",
			Kind:       "speech",
			Content:    "@执行者 " + marker + " " + strings.Repeat("积", 5000),
		})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	insertHuman("INC-B1")
	insertHuman("INC-B2")
	insertHuman("INC-B3")

	send("@执行者 BATCH-TRIG", "m-trig")

	_, _, _, turns := rt.snapshot()
	if len(turns) != 3 {
		t.Fatalf("expected initial + two backlog batches, got %d turns", len(turns))
	}
	first, second := turns[1].prompt, turns[2].prompt
	for _, want := range []string{"INC-B1", "INC-B2", "暂缓投递"} {
		if !strings.Contains(first, want) {
			t.Fatalf("first backlog batch missing %q:\n%.1200s", want, first)
		}
	}
	for _, banned := range []string{"INC-B3", "BATCH-TRIG", "INIT-BATCH"} {
		if strings.Contains(first, banned) {
			t.Fatalf("first backlog batch leaked %q:\n%.1200s", banned, first)
		}
	}
	for _, want := range []string{"INC-B3", "BATCH-TRIG"} {
		if !strings.Contains(second, want) {
			t.Fatalf("second backlog batch missing %q:\n%.1200s", want, second)
		}
	}
	for _, banned := range []string{"INC-B1", "INC-B2", "暂缓投递"} {
		if strings.Contains(second, banned) {
			t.Fatalf("second backlog batch re-injected read context %q:\n%.1200s", banned, second)
		}
	}

	sess, err := st.GetSession(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	msgs, err := st.ListThreadMessages(ctx, "th-1", 50)
	if err != nil {
		t.Fatal(err)
	}
	var trigID int64
	for _, m := range msgs {
		if m.AuthorType == "human" && strings.Contains(m.Content, "BATCH-TRIG") {
			trigID = m.ID
		}
	}
	if trigID == 0 {
		t.Fatal("trigger message not found")
	}
	if sess.LastSeenMsgID < trigID {
		t.Fatalf("cursor = %d did not cover delivered trigger %d", sess.LastSeenMsgID, trigID)
	}
}

// TestOversizedHumanDuringRunBlocksOnce verifies a human instruction that
// arrives while a turn is running and exceeds the incremental history budget
// produces one explicit abort, does not advance the persisted cursor, and is
// not re-triggered forever by runChain stop/preemption or humanPending.
func TestOversizedHumanDuringRunBlocksOnce(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	release := make(chan struct{})
	var calls int32
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if atomic.AddInt32(&calls, 1) == 1 && agent.ID == "executor" {
			close(started)
			<-release
		}
		return reportAction("ok"), nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 INIT-RUN", "m-run-init"); err != nil {
		t.Fatal(err)
	}
	<-started
	big := "@执行者 " + strings.Repeat("巨", prompt.DefaultIncrementalBudgetRunes+100)
	if err := sched.HandleHumanMessage(ctx, "th-1", big, "m-run-big"); err != nil {
		t.Fatal(err)
	}
	close(release)
	waitIdle(t, sched, "th-1")

	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("oversized instruction must abort before runtime, calls=%d", got)
	}
	if n := fm.countSystem("未读人类指令超过增量历史预算"); n != 1 {
		t.Fatalf("expected exactly one oversized-history notice, got %d", n)
	}
	msgs, err := st.ListThreadMessages(ctx, "th-1", 50)
	if err != nil {
		t.Fatal(err)
	}
	var bigID int64
	for _, m := range msgs {
		if m.AuthorType == "human" && strings.Contains(m.Content, "巨") {
			bigID = m.ID
		}
	}
	if bigID == 0 {
		t.Fatal("oversized human message not found")
	}
	sess, err := st.GetSession(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if sess.LastSeenMsgID >= bigID {
		t.Fatalf("persisted cursor skipped unread oversized instruction: %d >= %d", sess.LastSeenMsgID, bigID)
	}

	// Give any erroneous queued followup/preemption a chance to fire; the
	// explicit abort must leave the thread idle instead of looping.
	waitForNoCalls(t, &calls, 1, 150*time.Millisecond)
	if n := fm.countSystem("未读人类指令超过增量历史预算"); n != 1 {
		t.Fatalf("oversized-history notice repeated %d times", n)
	}
}

// systemContents returns every system message the fake messenger recorded.
func systemContents(fm *fakeMessenger) []string {
	fm.mu.Lock()
	defer fm.mu.Unlock()
	var out []string
	for _, e := range fm.events {
		if e.kind == "system" {
			out = append(out, e.content)
		}
	}
	return out
}

// TestOversizedHumanResetRecovery verifies the incremental blocking notice
// tells the user the oversized instruction still blocks later messages and
// that only !reset recovers: after an explicit reset plus a normal resend,
// execution resumes, pre-reset content is not re-injected, and there is no
// retry loop.
func TestOversizedHumanResetRecovery(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var prompts []string
	var calls int32
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, _ store.Agent, _ store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		atomic.AddInt32(&calls, 1)
		mu.Lock()
		prompts = append(prompts, p)
		mu.Unlock()
		return reportAction("ok"), nil
	})

	send := func(text, id string) {
		t.Helper()
		if err := sched.HandleHumanMessage(ctx, "th-1", text, id); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-1")
	}
	send("@执行者 INIT-OK", "m-init")

	// An oversized unread instruction followed by a normal one: the backlog
	// blocks at the first message that cannot fit, so nothing reaches runtime.
	big := "@执行者 OVERSIZED-MARKER " + strings.Repeat("巨", prompt.DefaultIncrementalBudgetRunes+100)
	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID:   "th-1",
		AuthorType: "human",
		Kind:       "speech",
		Content:    big,
	}); err != nil {
		t.Fatal(err)
	}
	send("@执行者 TRIG-AFTER-BIG", "m-trig")

	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("blocked backlog must not reach runtime, calls=%d", got)
	}
	var notice string
	for _, s := range systemContents(fm) {
		if strings.Contains(s, "未读人类指令超过增量历史预算") {
			if notice != "" {
				t.Fatal("oversized blocking notice sent more than once")
			}
			notice = s
		}
	}
	if notice == "" {
		t.Fatal("missing oversized-history blocking notice")
	}
	for _, want := range []string{"阻塞其后所有消息", "!reset", "历史记录仍保留"} {
		if !strings.Contains(notice, want) {
			t.Fatalf("blocking notice missing %q:\n%s", want, notice)
		}
	}
	// The incremental budget is a fixed constant — the notice must not point
	// at a rebuild-budget setting that cannot affect this path.
	if strings.Contains(notice, "session_rebuild_history_chars") {
		t.Fatalf("incremental notice must not mention rebuild budget setting:\n%s", notice)
	}
	waitForNoCalls(t, &calls, 1, 150*time.Millisecond)

	// Explicit reset, then resend the instruction split into normal sizes.
	if err := sched.HandleHumanMessage(ctx, "th-1", "!reset", "m-reset"); err != nil {
		t.Fatal(err)
	}
	send("@执行者 RESEND-PART-1", "m-resend")

	mu.Lock()
	defer mu.Unlock()
	if len(prompts) != 2 {
		t.Fatalf("expected init + recovery turns, got %d prompts", len(prompts))
	}
	last := prompts[1]
	if !strings.Contains(last, "RESEND-PART-1") {
		t.Fatalf("recovery prompt missing resent instruction:\n%.800s", last)
	}
	for _, banned := range []string{"OVERSIZED-MARKER", "TRIG-AFTER-BIG", "INIT-OK", "巨"} {
		if strings.Contains(last, banned) {
			t.Fatalf("recovery prompt re-injected pre-reset content %q:\n%.800s", banned, last)
		}
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("unexpected extra runtime calls after recovery: %d", got)
	}
}

// TestOversizedFirstMessageRebuildRecovery covers the rebuild-path blocking
// notice: a thread whose very first human instruction exceeds the rebuild
// history budget aborts once, explains that the message still blocks later
// ones, offers !reset recovery plus the applicable rebuild-budget setting,
// and resumes normally after reset + resend.
func TestOversizedFirstMessageRebuildRecovery(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var prompts []string
	var calls int32
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, _ store.Agent, _ store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		atomic.AddInt32(&calls, 1)
		mu.Lock()
		prompts = append(prompts, p)
		mu.Unlock()
		return reportAction("ok"), nil
	})
	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-2",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-2",
		Title:           "rebuild-block",
		WorkspacePath:   t.TempDir(),
		WorkspaceType:   "empty",
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}

	send := func(text, id string) {
		t.Helper()
		if err := sched.HandleHumanMessage(ctx, "th-2", text, id); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-2")
	}
	send("@执行者 REBUILD-OVERSIZED-MARKER "+strings.Repeat("巨", prompt.DefaultRebuildHistoryRunes+100), "m-big-first")

	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("oversized first message must abort before runtime, calls=%d", got)
	}
	var notice string
	for _, s := range systemContents(fm) {
		if strings.Contains(s, "未读人类指令超过重建历史预算") {
			if notice != "" {
				t.Fatal("rebuild blocking notice sent more than once")
			}
			notice = s
		}
	}
	if notice == "" {
		t.Fatal("missing rebuild blocking notice")
	}
	for _, want := range []string{"阻塞其后所有消息", "!reset", "历史记录仍保留", "session_rebuild_history_chars"} {
		if !strings.Contains(notice, want) {
			t.Fatalf("rebuild notice missing %q:\n%s", want, notice)
		}
	}
	waitForNoCalls(t, &calls, 0, 150*time.Millisecond)

	if err := sched.HandleHumanMessage(ctx, "th-2", "!reset", "m-reset2"); err != nil {
		t.Fatal(err)
	}
	send("@执行者 TH2-RESEND", "m-resend2")

	mu.Lock()
	defer mu.Unlock()
	if len(prompts) != 1 {
		t.Fatalf("expected exactly one recovery turn, got %d prompts", len(prompts))
	}
	if !strings.Contains(prompts[0], "TH2-RESEND") {
		t.Fatalf("recovery prompt missing resent instruction:\n%.800s", prompts[0])
	}
	for _, banned := range []string{"REBUILD-OVERSIZED-MARKER", "巨"} {
		if strings.Contains(prompts[0], banned) {
			t.Fatalf("recovery prompt re-injected pre-reset content %q:\n%.800s", banned, prompts[0])
		}
	}
}

func waitForNoCalls(t *testing.T, calls *int32, want int32, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if atomic.LoadInt32(calls) != want {
			t.Fatalf("runtime calls changed during idle window: want %d", want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestContextLimitRetryPreservesHandoffNote verifies the single context-limit
// rebuild retry keeps the handoff note assembled for the target agent
// (workflow/verification status), instead of dropping Git and verification
// context between the failed turn and its retry.
func TestContextLimitRetryPreservesHandoffNote(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var reviewerCalls int
	var reviewerPrompts []string
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			return "实现完毕。\n```action\n{\"action\":\"handoff\",\"to\":\"审查者\",\"summary\":\"请审查\"}\n```", nil
		case "reviewer":
			mu.Lock()
			reviewerCalls++
			n := reviewerCalls
			reviewerPrompts = append(reviewerPrompts, prompt)
			mu.Unlock()
			if n == 1 {
				return "", errors.New("maximum context length exceeded")
			}
			return reportAction("审查通过"), nil
		default:
			return reportAction("ok"), nil
		}
	})
	setChannelVerifyTasks(t, st, func(ch *store.Channel) {
		ch.VerifyTasks = []store.VerifyTask{{Name: "smoke", Command: "echo ok", Enabled: true, TimeoutSec: 30}}
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 实现功能", "m-note"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	mu.Lock()
	defer mu.Unlock()
	if reviewerCalls != 2 || len(reviewerPrompts) != 2 {
		t.Fatalf("expected one failed + one retried reviewer turn, calls=%d prompts=%d", reviewerCalls, len(reviewerPrompts))
	}
	for i, p := range reviewerPrompts {
		if !strings.Contains(p, "自动化验证") {
			t.Fatalf("reviewer prompt %d lost handoff verification note", i+1)
		}
	}
}
