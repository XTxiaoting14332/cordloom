package scheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// TestRebuildWindowRollsReadHumanHistory verifies that a rebuild no longer
// replays every human message since ResetSeq: humans at/below the agent's
// LastSeenMsgID are read history and compete for the rolling window, while
// the undelivered trigger instruction is always delivered.
func TestRebuildWindowRollsReadHumanHistory(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	st, sched, _ := setupContextLayerTest(t, rt)

	send := func(text string) {
		t.Helper()
		if err := sched.HandleHumanMessage(ctx, "th-1", text, fmt.Sprintf("m-%d", time.Now().UnixNano())); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-1")
	}

	send("@执行者 READ-OLD 已读旧任务")
	send("@执行者 READ-NEW 已读新任务")

	// Tighten the rebuild window so only the newest context entries survive,
	// then force a rebuild via a stable-layer change.
	if err := st.SetSetting(ctx, "session_rebuild_history_msgs", "2"); err != nil {
		t.Fatal(err)
	}
	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.ChannelPrompt = "新规则：重建窗口测试"
	if err := st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}

	send("@执行者 REBUILD-TRIG 触发重建")

	_, _, _, turns := rt.snapshot()
	if len(turns) < 3 {
		t.Fatalf("expected >=3 turns, got %d", len(turns))
	}
	p := turns[len(turns)-1].prompt
	if !strings.Contains(p, "REBUILD-TRIG") {
		t.Fatalf("undelivered trigger missing from rebuild:\n%.800s", p)
	}
	if !strings.Contains(p, "READ-NEW") {
		t.Fatalf("newest read history should be kept:\n%.800s", p)
	}
	if strings.Contains(p, "READ-OLD") {
		t.Fatalf("oldest read history should roll out of the window:\n%.800s", p)
	}

	// The cursor must have advanced past the delivered messages.
	sess, err := st.GetSession(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	msgs, err := st.ListThreadMessages(ctx, "th-1", 50)
	if err != nil {
		t.Fatal(err)
	}
	var maxID int64
	for _, m := range msgs {
		if m.ID > maxID {
			maxID = m.ID
		}
	}
	if sess.LastSeenMsgID < maxID-1 { // agent reply lands after the cursor
		t.Fatalf("cursor stalled at %d, max msg %d", sess.LastSeenMsgID, maxID)
	}
}

// TestRebuildDefersUndeliveredHumanOverflow verifies that when undelivered
// human instructions exceed the rebuild budget, the overflow is deferred
// explicitly (notice in the prompt) and the session cursor stops before the
// first deferred message instead of silently truncating or skipping it.
func TestRebuildDefersUndeliveredHumanOverflow(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	st, sched, _ := setupContextLayerTest(t, rt)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务一", "m-d0"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	// Two undelivered human instructions land while the session cursor sits
	// before them; a third arrives as the rebuild trigger.
	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "human", Kind: "speech",
		Content: "UNDEFERRED-H1 第一条",
	}); err != nil {
		t.Fatal(err)
	}
	h2, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "human", Kind: "speech",
		Content: "DEFERRED-H2 " + strings.Repeat("长", 60),
	})
	if err != nil {
		t.Fatal(err)
	}

	// Budget fits H1 (~20 runes) but not the 60-rune H2 or the trigger.
	if err := st.SetSetting(ctx, "session_rebuild_history_chars", "30"); err != nil {
		t.Fatal(err)
	}
	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.ChannelPrompt = "新规则：延期投递测试"
	if err := st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 DEFERRED-TRIG 触发", "m-d1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	_, _, _, turns := rt.snapshot()
	// turns[0] = 任务一, turns[1] = the forced rebuild, turns[2] = the
	// automatic redelivery turn for the deferred humans.
	if len(turns) < 3 {
		t.Fatalf("expected rebuild + redelivery turns, got %d", len(turns))
	}
	p := turns[1].prompt
	if !strings.Contains(p, "UNDEFERRED-H1") {
		t.Fatalf("first undelivered human must be delivered:\n%.800s", p)
	}
	if strings.Contains(p, "DEFERRED-H2") || strings.Contains(p, "DEFERRED-TRIG") {
		t.Fatalf("overflow humans must be deferred, not truncated/dropped:\n%.800s", p)
	}
	if !strings.Contains(p, "暂缓投递") {
		t.Fatalf("missing explicit overflow notice:\n%.800s", p)
	}

	// The cursor must have stopped before the first deferred human: the
	// follow-up turn still sees H2 and the trigger as undelivered.
	p2 := turns[2].prompt
	if !strings.Contains(p2, "DEFERRED-H2") || !strings.Contains(p2, "DEFERRED-TRIG") {
		t.Fatalf("deferred humans were not redelivered:\n%.800s", p2)
	}
	sess, err := st.GetSession(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if sess.LastSeenMsgID < h2.ID {
		t.Fatalf("cursor = %d, deferred human %d never delivered", sess.LastSeenMsgID, h2.ID)
	}
}

// TestRebuildBlocksOnSingleOversizedHuman verifies the recoverable path when
// even one undelivered human instruction exceeds the whole budget: the turn
// aborts with an explicit system notice instead of truncating the instruction.
func TestRebuildBlocksOnSingleOversizedHuman(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	st, sched, _ := setupContextLayerTest(t, rt)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务一", "m-b0"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	sessBefore, err := st.GetSession(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}

	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "human", Kind: "speech",
		Content: "OVERSIZED-HUMAN " + strings.Repeat("巨", 200),
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SetSetting(ctx, "session_rebuild_history_chars", "50"); err != nil {
		t.Fatal(err)
	}
	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.ChannelPrompt = "新规则：超限中止测试"
	if err := st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}

	_, _, _, turnsBefore := rt.snapshot()
	nBefore := len(turnsBefore)
	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 REBUILD-BLOCK 触发", "m-b1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	_, _, _, turnsAfter := rt.snapshot()
	if len(turnsAfter) != nBefore {
		t.Fatalf("blocking rebuild must not call the runtime, turns %d -> %d", nBefore, len(turnsAfter))
	}
	sessAfter, err := st.GetSession(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if sessAfter.LastSeenMsgID != sessBefore.LastSeenMsgID {
		t.Fatalf("cursor advanced on blocked rebuild: %d -> %d", sessBefore.LastSeenMsgID, sessAfter.LastSeenMsgID)
	}
}

// TestSessionContextBudgetTriggersRebuild verifies the cumulative per-session
// context budget proactively rebuilds instead of letting the runtime session
// grow without bound.
func TestSessionContextBudgetTriggersRebuild(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	st, sched, _ := setupContextLayerTest(t, rt)

	// ~10k runes: above a single rebuild payload but below
	// ContextChars + unseen estimate + the conservative reserve, so the
	// second turn must rebuild proactively.
	if err := st.SetSetting(ctx, "session_context_budget_chars", "10000"); err != nil {
		t.Fatal(err)
	}
	send := func(text string) {
		t.Helper()
		if err := sched.HandleHumanMessage(ctx, "th-1", text, fmt.Sprintf("m-%d", time.Now().UnixNano())); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-1")
	}

	send("@执行者 预算任务一")
	// First rebuild prompt is already several thousand runes (identity +
	// system prompt); a 20k budget forces the next turn to rebuild.
	send("@执行者 预算任务二")
	send("@执行者 预算任务三")

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	var sawBudget bool
	for _, r := range runs {
		if r.IsRepair || r.Metrics == nil {
			continue
		}
		if r.Metrics.RebuildReason == "context_budget" {
			sawBudget = true
		}
	}
	if !sawBudget {
		t.Fatal("expected a context_budget rebuild")
	}
	sess, err := st.GetSession(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if sess.ContextChars <= 0 {
		t.Fatal("session context_chars not tracked")
	}
}

// TestContextLimitRetriesOnceWithRebuild verifies that an explicit runtime
// context-limit error invalidates the session and retries exactly once via a
// rebuild; ordinary errors and post-tool failures are never replayed.
func TestContextLimitRetriesOnceWithRebuild(t *testing.T) {
	ctx := context.Background()
	var calls int32
	rt := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if atomic.AddInt32(&calls, 1) == 1 {
			return "", errors.New("openai HTTP 400: maximum context length exceeded")
		}
		return reportAction("ok"), nil
	})
	st, sched, _ := setupContextLayerTest(t, rt)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务一", "m-c0"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("expected exactly one retry (2 runtime calls), got %d", got)
	}
	ensured, _, _, _ := rt.snapshot()
	if ensured != 2 {
		t.Fatalf("expected session rebuild after context limit, ensured=%d", ensured)
	}
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	var sawLimit bool
	for _, r := range runs {
		if r.IsRepair || r.Metrics == nil {
			continue
		}
		if r.Metrics.RebuildReason == "context_limit" && r.Metrics.ContextPath == "rebuild" {
			sawLimit = true
		}
	}
	if !sawLimit {
		t.Fatal("expected context_limit rebuild metrics")
	}
	// The retried turn completed: agent speech exists and cursor advanced.
	msgs, err := st.ListThreadMessages(ctx, "th-1", 50)
	if err != nil {
		t.Fatal(err)
	}
	var agentSpeech int
	for _, m := range msgs {
		if m.AuthorType == "agent" && m.AuthorID == "executor" {
			agentSpeech++
		}
	}
	if agentSpeech != 1 {
		t.Fatalf("expected exactly one agent reply (no duplicate side effects), got %d", agentSpeech)
	}
}

func TestContextLimitClassifier(t *testing.T) {
	safe := []string{
		"openai HTTP 400: maximum context length exceeded",
		"prompt is too long: 300000 tokens > 128000 maximum",
		"request entity too large",
		"Error 413: request too large",
	}
	for _, s := range safe {
		if !contextLimitRetrySafe(errors.New(s)) {
			t.Fatalf("expected safe: %s", s)
		}
	}
	unsafe := []error{
		errors.New("context canceled"),
		errors.New("dial tcp: i/o timeout"),
		errors.New("authentication failed"),
		errors.New("rate limit exceeded"),
		runtime.ErrAuthRequired,
		&sideEffectTurnError{err: errors.New("maximum context length exceeded")},
	}
	for _, err := range unsafe {
		if contextLimitRetrySafe(err) {
			t.Fatalf("expected unsafe: %v", err)
		}
	}
	if !contextLimitRetrySafe(errors.New("maximum context length exceeded")) {
		t.Fatal("bare context-limit error should be safe")
	}
}
