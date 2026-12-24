package scheduler

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// fakeSummarizer wraps a MockRuntime with the optional Summarize capability
// the scheduler discovers via s.runtimes[provider].
type fakeSummarizer struct {
	*runtime.MockRuntime
	mu       sync.Mutex
	inputs   []string
	models   []string
	maxRunes []int
	handler  func(input string) (string, error)
	budget   int
}

func newFakeSummarizer(h runtime.MockHandler) *fakeSummarizer {
	return &fakeSummarizer{MockRuntime: runtime.NewMockRuntime(h)}
}

func (f *fakeSummarizer) Summarize(_ context.Context, model, input string, maxRunes int) (string, error) {
	f.mu.Lock()
	f.inputs = append(f.inputs, input)
	f.models = append(f.models, model)
	f.maxRunes = append(f.maxRunes, maxRunes)
	h := f.handler
	f.mu.Unlock()
	if h != nil {
		return h(input)
	}
	return "fake-summary", nil
}

func (f *fakeSummarizer) SummarizeInputBudget() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.budget
}

func (f *fakeSummarizer) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.inputs)
}

func (f *fakeSummarizer) lastInput() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.inputs) == 0 {
		return ""
	}
	return f.inputs[len(f.inputs)-1]
}

func (f *fakeSummarizer) lastModelMax() (string, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.models) == 0 {
		return "", 0
	}
	return f.models[len(f.models)-1], f.maxRunes[len(f.maxRunes)-1]
}

func setupSummaryTest(t *testing.T) (*store.Store, *Scheduler, *fakeSummarizer) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1",
		Title: "task", WorkspacePath: t.TempDir(), WorkspaceType: "empty", Status: "open",
	}); err != nil {
		t.Fatal(err)
	}
	sum := newFakeSummarizer(nil)
	sched := New(st, map[string]runtime.Runtime{"openai": sum}, nil, nil, t.TempDir())
	t.Cleanup(func() { sched.Shutdown(context.Background()) })
	return st, sched, sum
}

func summaryTestConfig() sessionSummaryConfig {
	return sessionSummaryConfig{enabled: true, provider: "openai", model: "sum-model", trigger: 60, maxChars: 200}
}

var summaryAgentNames = map[string]string{"executor": "执行者"}

func insertSpeech(t *testing.T, st *store.Store, threadID, authorType, authorID, content string) store.Message {
	t.Helper()
	m, _, err := st.InsertMessage(context.Background(), store.Message{
		ThreadID: threadID, AuthorType: authorType, AuthorID: authorID,
		Kind: "speech", Content: content,
	})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func summarySession(lastSeen int64) store.Session {
	return store.Session{AgentID: "executor", ThreadID: "th-1", LastSeenMsgID: lastSeen}
}

func TestSessionSummaryConfig(t *testing.T) {
	ctx := context.Background()
	st, sched, _ := setupSummaryTest(t)

	// Disabled by default (global default 0).
	if cfg := sched.sessionSummaryConfig(ctx); cfg.enabled {
		t.Fatal("summary should be disabled by default")
	}
	if err := st.SetSetting(ctx, "session_summary_enabled", "1"); err != nil {
		t.Fatal(err)
	}
	// Enabled but no provider → disabled.
	if cfg := sched.sessionSummaryConfig(ctx); cfg.enabled {
		t.Fatal("summary without provider should be disabled")
	}
	// Provider outside the allowed set → disabled.
	_ = st.SetSetting(ctx, "session_summary_provider", "mock")
	if cfg := sched.sessionSummaryConfig(ctx); cfg.enabled {
		t.Fatal("invalid provider should disable summary")
	}
	_ = st.SetSetting(ctx, "session_summary_provider", "OpenAI")
	_ = st.SetSetting(ctx, "session_summary_model", "gpt-x")
	_ = st.SetSetting(ctx, "session_summary_trigger_chars", "120")
	_ = st.SetSetting(ctx, "session_summary_max_chars", "77")
	cfg := sched.sessionSummaryConfig(ctx)
	if !cfg.enabled || cfg.provider != "openai" || cfg.model != "gpt-x" || cfg.trigger != 120 || cfg.maxChars != 77 {
		t.Fatalf("unexpected config: %+v", cfg)
	}
	// Unset/invalid numerics fall back to defaults.
	_ = st.SetSetting(ctx, "session_summary_trigger_chars", "bogus")
	_ = st.SetSetting(ctx, "session_summary_max_chars", "-3")
	cfg = sched.sessionSummaryConfig(ctx)
	if cfg.trigger != 4000 || cfg.maxChars != 2000 {
		t.Fatalf("defaults not applied: %+v", cfg)
	}
}

func TestSessionSummaryBelowThreshold(t *testing.T) {
	st, sched, sum := setupSummaryTest(t)
	ctx := context.Background()
	th, _ := st.GetThread(ctx, "th-1")

	m1 := insertSpeech(t, st, "th-1", "human", "u", "第一条指令")
	m2 := insertSpeech(t, st, "th-1", "agent", "executor", "第一条回复内容")

	// Everything still inside the window (keptIDs covers all read msgs).
	got := sched.refreshSessionSummary(ctx, th, summarySession(m2.ID), summaryAgentNames, []int64{m1.ID, m2.ID}, summaryTestConfig())
	if got != "" {
		t.Fatalf("expected no summary below threshold, got %q", got)
	}
	if n := sum.calls(); n != 0 {
		t.Fatalf("Summarize called %d times below threshold", n)
	}
	if _, err := st.GetSessionSummary(ctx, "executor", "th-1"); err != store.ErrNotFound {
		t.Fatalf("unexpected summary row: %v", err)
	}
}

func TestSessionSummaryTriggersPersistsAndReuses(t *testing.T) {
	st, sched, sum := setupSummaryTest(t)
	ctx := context.Background()
	th, _ := st.GetThread(ctx, "th-1")

	// Five read messages; the newest stays inside the raw window, the
	// first four are ex-window summary candidates.
	var ids []int64
	for i := 0; i < 5; i++ {
		m := insertSpeech(t, st, "th-1", "human", "u", fmt.Sprintf("历史指令-%d-%s", i, strings.Repeat("内", 30)))
		ids = append(ids, m.ID)
	}
	lastID := ids[4]
	kept := []int64{lastID}

	cfg := summaryTestConfig()
	got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg)
	if got != "fake-summary" {
		t.Fatalf("expected fake-summary, got %q", got)
	}
	if n := sum.calls(); n != 1 {
		t.Fatalf("expected 1 Summarize call, got %d", n)
	}
	in := sum.lastInput()
	if strings.Contains(in, "此前摘要") {
		t.Fatalf("first call should have no previous summary: %q", in[:200])
	}
	if !strings.Contains(in, "历史指令-0") {
		t.Fatalf("summary input missing oldest history: %q", in[:200])
	}
	if model, maxR := sum.lastModelMax(); model != "sum-model" || maxR != 200 {
		t.Fatalf("unexpected model/maxRunes: %q %d", model, maxR)
	}
	row, err := st.GetSessionSummary(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if row.Text != "fake-summary" || row.Epoch != th.ResetSeq || row.CoveredUpto < ids[0] || row.CoveredUpto >= lastID {
		t.Fatalf("bad persisted row: %+v", row)
	}

	// Drain remaining ex-window candidates; coverage converges to the last
	// id before the in-window message.
	for i := 0; i < 8 && row.CoveredUpto < ids[3]; i++ {
		got = sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg)
		if got != "fake-summary" {
			t.Fatalf("drain returned %q", got)
		}
		row, _ = st.GetSessionSummary(ctx, "executor", "th-1")
	}
	if row.CoveredUpto != ids[3] {
		t.Fatalf("coverage=%d want %d", row.CoveredUpto, ids[3])
	}
	callsAfterDrain := sum.calls()

	// No new exited history: cursor covered → no new call, stored summary
	// returned for injection.
	got = sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg)
	if got != "fake-summary" || sum.calls() != callsAfterDrain {
		t.Fatalf("expected reuse without new call, got %q calls=%d want %d", got, sum.calls(), callsAfterDrain)
	}

	// New exited history accumulates on top: the next Summarize input must
	// carry the previous summary (旧摘要复用).
	m6 := insertSpeech(t, st, "th-1", "human", "u", strings.Repeat("新", 80))
	m7 := insertSpeech(t, st, "th-1", "agent", "executor", strings.Repeat("复", 80))
	got = sched.refreshSessionSummary(ctx, th, summarySession(m7.ID), summaryAgentNames, []int64{m7.ID}, cfg)
	if got != "fake-summary" || sum.calls() != callsAfterDrain+1 {
		t.Fatalf("expected next summarize, got %q calls=%d", got, sum.calls())
	}
	in2 := sum.lastInput()
	if !strings.Contains(in2, "此前摘要：\nfake-summary") {
		t.Fatalf("next input missing previous summary: %q", in2[:300])
	}
	row, _ = st.GetSessionSummary(ctx, "executor", "th-1")
	if row.CoveredUpto != m6.ID {
		t.Fatalf("coverage=%d want %d", row.CoveredUpto, m6.ID)
	}
}

func TestSessionSummaryAccumulatesAcrossCalls(t *testing.T) {
	st, sched, sum := setupSummaryTest(t)
	ctx := context.Background()
	th, _ := st.GetThread(ctx, "th-1")
	cfg := summaryTestConfig() // trigger 60

	// Batch 1: below threshold → no call, cursor stays.
	insertSpeech(t, st, "th-1", "human", "u", "第一批-甲")
	mB := insertSpeech(t, st, "th-1", "agent", "executor", "第一批-乙")
	got := sched.refreshSessionSummary(ctx, th, summarySession(mB.ID), summaryAgentNames, []int64{mB.ID}, cfg)
	if got != "" || sum.calls() != 0 {
		t.Fatalf("batch1 should not trigger: got=%q calls=%d", got, sum.calls())
	}

	// Batch 2 pushes accumulated runes over the trigger; input must contain
	// messages from BOTH batches (跨次累积).
	mC := insertSpeech(t, st, "th-1", "human", "u", strings.Repeat("丙", 80))
	mD := insertSpeech(t, st, "th-1", "agent", "executor", strings.Repeat("丁", 80))
	got = sched.refreshSessionSummary(ctx, th, summarySession(mD.ID), summaryAgentNames, []int64{mD.ID}, cfg)
	if got != "fake-summary" || sum.calls() != 1 {
		t.Fatalf("batch2 should trigger: got=%q calls=%d", got, sum.calls())
	}
	in := sum.lastInput()
	if !strings.Contains(in, "第一批-甲") || !strings.Contains(in, "第一批-乙") {
		t.Fatalf("accumulated input lost batch1: %q", in)
	}
	row, _ := st.GetSessionSummary(ctx, "executor", "th-1")
	if row.CoveredUpto != mC.ID {
		t.Fatalf("coverage=%d want %d", row.CoveredUpto, mC.ID)
	}
}

func TestSessionSummaryFailureDegradesAndRetries(t *testing.T) {
	st, sched, sum := setupSummaryTest(t)
	ctx := context.Background()
	th, _ := st.GetThread(ctx, "th-1")
	cfg := summaryTestConfig()

	m1 := insertSpeech(t, st, "th-1", "human", "u", strings.Repeat("失败", 60))
	sum.handler = func(string) (string, error) { return "", errors.New("boom") }

	got := sched.refreshSessionSummary(ctx, th, summarySession(m1.ID), summaryAgentNames, nil, cfg)
	if got != "" {
		t.Fatalf("failure should yield no summary, got %q", got)
	}
	if _, err := st.GetSessionSummary(ctx, "executor", "th-1"); err != store.ErrNotFound {
		t.Fatalf("cursor advanced despite failure: %v", err)
	}

	// Retry reuses the same accumulated input and succeeds.
	sum.handler = nil
	got = sched.refreshSessionSummary(ctx, th, summarySession(m1.ID), summaryAgentNames, nil, cfg)
	if got != "fake-summary" {
		t.Fatalf("retry should succeed, got %q", got)
	}
	row, _ := st.GetSessionSummary(ctx, "executor", "th-1")
	if row.CoveredUpto != m1.ID {
		t.Fatalf("coverage=%d want %d", row.CoveredUpto, m1.ID)
	}
}

func TestSessionSummaryWindowBoundaryAndUnreadFidelity(t *testing.T) {
	st, sched, sum := setupSummaryTest(t)
	ctx := context.Background()
	th, _ := st.GetThread(ctx, "th-1")
	cfg := summaryTestConfig()

	old1 := insertSpeech(t, st, "th-1", "human", "u", strings.Repeat("旧", 80))
	keptMsg := insertSpeech(t, st, "th-1", "agent", "executor", strings.Repeat("窗", 80))
	newer := insertSpeech(t, st, "th-1", "human", "u", strings.Repeat("新", 80))

	// old1 exited the window; keptMsg+newer still inside. Summarize must
	// cover exactly old1 and stop before the in-window message.
	got := sched.refreshSessionSummary(ctx, th, summarySession(newer.ID), summaryAgentNames, []int64{keptMsg.ID, newer.ID}, cfg)
	if got != "fake-summary" {
		t.Fatalf("expected summary, got %q", got)
	}
	row, _ := st.GetSessionSummary(ctx, "executor", "th-1")
	if row.CoveredUpto != old1.ID {
		t.Fatalf("coverage=%d want %d (must stop at window boundary)", row.CoveredUpto, old1.ID)
	}
	in := sum.lastInput()
	if strings.Contains(in, "窗") {
		t.Fatalf("in-window message leaked into summary input")
	}

	// Window slides: keptMsg+newer are now ex-window read history and get
	// summarized; the unread human beyond LastSeenMsgID never does.
	unread := insertSpeech(t, st, "th-1", "human", "u", strings.Repeat("未读", 100))
	got = sched.refreshSessionSummary(ctx, th, summarySession(newer.ID), summaryAgentNames, nil, cfg)
	if got != "fake-summary" || sum.calls() != 2 {
		t.Fatalf("expected second summarize, got %q calls=%d", got, sum.calls())
	}
	in = sum.lastInput()
	if strings.Contains(in, "未读") {
		t.Fatalf("unread human instruction leaked into summary input")
	}
	row, _ = st.GetSessionSummary(ctx, "executor", "th-1")
	// Both ex-window messages fit one summary input, so coverage advances
	// across both — but must stop before the unread message.
	if row.CoveredUpto != newer.ID {
		t.Fatalf("coverage=%d want %d (must stop before unread %d)", row.CoveredUpto, newer.ID, unread.ID)
	}
}

func TestSessionSummaryIsolationAndReset(t *testing.T) {
	st, sched, sum := setupSummaryTest(t)
	ctx := context.Background()
	th, _ := st.GetThread(ctx, "th-1")
	cfg := summaryTestConfig()

	m1 := insertSpeech(t, st, "th-1", "human", "u", strings.Repeat("隔离", 60))
	sess := summarySession(m1.ID)

	// Different agent → independent row, no coverage carried over.
	got := sched.refreshSessionSummary(ctx, th, sess, summaryAgentNames, nil, cfg)
	if got != "fake-summary" {
		t.Fatalf("executor summary failed: %q", got)
	}
	other := store.Session{AgentID: "reviewer", ThreadID: "th-1", LastSeenMsgID: m1.ID}
	got = sched.refreshSessionSummary(ctx, th, other, map[string]string{"reviewer": "审查者"}, nil, cfg)
	if got != "fake-summary" || sum.calls() != 2 {
		t.Fatalf("reviewer should summarize independently: got=%q calls=%d", got, sum.calls())
	}

	// Real !reset deletes summary rows and advances reset_seq.
	if _, err := st.ResetThreadSeq(ctx, "th-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetSessionSummary(ctx, "executor", "th-1"); err != store.ErrNotFound {
		t.Fatalf("summary survived !reset: %v", err)
	}
	if _, err := st.GetSessionSummary(ctx, "reviewer", "th-1"); err != store.ErrNotFound {
		t.Fatalf("summary survived !reset: %v", err)
	}
	th2, _ := st.GetThread(ctx, "th-1")

	// A late Summarize result written with the pre-reset epoch must not
	// pollute the new epoch: it is ignored on read, and the next legit
	// write (new epoch) overwrites it.
	if err := st.PutSessionSummary(ctx, store.SessionSummary{
		AgentID: "executor", ThreadID: "th-1", Text: "stale", CoveredUpto: m1.ID, Epoch: 0,
	}); err != nil {
		t.Fatal(err)
	}
	m3 := insertSpeech(t, st, "th-1", "human", "u", strings.Repeat("新段", 80))
	got = sched.refreshSessionSummary(ctx, th2, store.Session{AgentID: "executor", ThreadID: "th-1", LastSeenMsgID: m3.ID}, summaryAgentNames, nil, cfg)
	if got != "fake-summary" {
		t.Fatalf("post-reset summary failed: got %q", got)
	}
	row, err := st.GetSessionSummary(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if row.Epoch != th2.ResetSeq || row.Text != "fake-summary" || row.CoveredUpto != m3.ID {
		t.Fatalf("stale epoch polluted new summary: %+v (resetSeq=%d)", row, th2.ResetSeq)
	}
}

func TestSessionSummarySurvivesRestart(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db", "test.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{ID: "th-1", ChannelID: "ch-1"}); err != nil {
		t.Fatal(err)
	}
	if err := st.PutSessionSummary(ctx, store.SessionSummary{
		AgentID: "executor", ThreadID: "th-1", Text: "持久化摘要", CoveredUpto: 42, Epoch: 7,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}

	st2, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })
	row, err := st2.GetSessionSummary(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if row.Text != "持久化摘要" || row.CoveredUpto != 42 || row.Epoch != 7 {
		t.Fatalf("summary lost across restart: %+v", row)
	}
}

func TestSessionSummaryInjectedOnRebuild(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults: config.Defaults{
			MaxConcurrentRuns:  1,
			MaxIdleACPProcs:    1,
			TurnBudget:         12,
			TurnTimeoutMin:     15,
			ApprovalTimeoutMin: 5,
			ACPIdleTimeoutMin:  10,
		},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1",
		Title: "task", WorkspacePath: t.TempDir(), WorkspaceType: "empty", Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}
	for _, kv := range [][2]string{
		{"session_summary_enabled", "1"},
		{"session_summary_provider", "openai"},
		{"session_summary_model", "sum-model"},
		{"session_summary_trigger_chars", "40"},
		{"session_summary_max_chars", "120"},
		{"session_max_turns", "1"}, // rebuild every turn
		{"session_rebuild_history_msgs", "2"},
		{"session_rebuild_history_chars", "120"},
	} {
		if err := st.SetSetting(ctx, kv[0], kv[1]); err != nil {
			t.Fatal(err)
		}
	}

	var mu sync.Mutex
	var prompts []string
	handler := func(_ context.Context, _ store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		prompts = append(prompts, prompt)
		mu.Unlock()
		return "已收到。\n\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	}
	mockRT := runtime.NewMockRuntime(handler)
	sum := newFakeSummarizer(handler)
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": mockRT, "openai": sum}, coord, fm, t.TempDir())
	t.Cleanup(func() { sched.Shutdown(context.Background()) })

	for i := 0; i < 6; i++ {
		if err := sched.HandleHumanMessage(ctx, "th-1", fmt.Sprintf("任务-%d-%s", i, strings.Repeat("史", 30)), fmt.Sprintf("m-%d", i)); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-1")
	}

	if sum.calls() == 0 {
		t.Fatal("Summarize was never called during rebuilds")
	}
	mu.Lock()
	defer mu.Unlock()
	found := false
	for _, p := range prompts {
		if strings.Contains(p, "AI 摘要") && strings.Contains(p, "以最新原文和当前任务为准") {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("no rebuild prompt contained the bounded summary injection")
	}
	agents, _ := st.ListAgents(ctx, true)
	foundRow := false
	for _, a := range agents {
		if row, err := st.GetSessionSummary(ctx, a.ID, "th-1"); err == nil && row.Text != "" {
			foundRow = true
		}
	}
	if !foundRow {
		t.Fatal("no session summary persisted")
	}
}

func TestSessionSummaryScanBeyondPageStaysBelowThreshold(t *testing.T) {
	st, sched, sum := setupSummaryTest(t)
	ctx := context.Background()
	th, _ := st.GetThread(ctx, "th-1")

	// 250 short messages exceed the old single-page scan bound but their
	// accumulated runes stay below the configured trigger: no paid call.
	var last store.Message
	for i := 0; i < 250; i++ {
		last = insertSpeech(t, st, "th-1", "human", "u", fmt.Sprintf("短-%d", i))
	}
	cfg := summaryTestConfig()
	cfg.trigger = 20000
	got := sched.refreshSessionSummary(ctx, th, summarySession(last.ID), summaryAgentNames, nil, cfg)
	if got != "" {
		t.Fatalf("expected no summary below threshold, got %q", got)
	}
	if n := sum.calls(); n != 0 {
		t.Fatalf("Summarize called %d times below threshold across pages", n)
	}
	if _, err := st.GetSessionSummary(ctx, "executor", "th-1"); err != store.ErrNotFound {
		t.Fatalf("unexpected summary row: %v", err)
	}
}

func TestSessionSummaryCrossPageReachesThreshold(t *testing.T) {
	st, sched, sum := setupSummaryTest(t)
	ctx := context.Background()
	th, _ := st.GetThread(ctx, "th-1")
	cfg := summaryTestConfig() // trigger 60

	// Threshold is only reached on a later page (>200 messages scanned).
	var last store.Message
	for i := 0; i < 210; i++ {
		last = insertSpeech(t, st, "th-1", "human", "u", "x")
	}
	got := sched.refreshSessionSummary(ctx, th, summarySession(last.ID), summaryAgentNames, nil, cfg)
	if got != "fake-summary" || sum.calls() != 1 {
		t.Fatalf("cross-page threshold should trigger once: got=%q calls=%d", got, sum.calls())
	}
	row, err := st.GetSessionSummary(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if row.CoveredUpto != last.ID {
		t.Fatalf("coverage=%d want %d", row.CoveredUpto, last.ID)
	}
}

func TestSessionSummaryBatchesByRuntimeBudget(t *testing.T) {
	st, sched, sum := setupSummaryTest(t)
	ctx := context.Background()
	th, _ := st.GetThread(ctx, "th-1")
	cfg := summaryTestConfig()
	sum.budget = 3000 // tiny runtime budget forces batching without huge inserts

	var ids []int64
	for i := 0; i < 10; i++ {
		m := insertSpeech(t, st, "th-1", "human", "u", strings.Repeat("批", 400))
		ids = append(ids, m.ID)
	}
	lastID := ids[9]

	got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, nil, cfg)
	if got != "fake-summary" || sum.calls() != 1 {
		t.Fatalf("expected one batched call, got=%q calls=%d", got, sum.calls())
	}
	in := sum.lastInput()
	if n := len([]rune(in)); n > 3000 {
		t.Fatalf("summary input %d runes exceeds runtime budget 3000", n)
	}
	row, _ := st.GetSessionSummary(ctx, "executor", "th-1")
	if row.CoveredUpto <= ids[0] || row.CoveredUpto >= lastID {
		t.Fatalf("coverage=%d should cover a strict prefix below %d", row.CoveredUpto, lastID)
	}
	firstCovered := row.CoveredUpto

	// Second rebuild digests the remaining backlog; prev summary is reused.
	got = sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, nil, cfg)
	if got != "fake-summary" || sum.calls() != 2 {
		t.Fatalf("expected follow-up call, got=%q calls=%d", got, sum.calls())
	}
	if !strings.Contains(sum.lastInput(), "此前摘要：\nfake-summary") {
		t.Fatalf("follow-up input missing previous summary")
	}
	row, _ = st.GetSessionSummary(ctx, "executor", "th-1")
	if row.CoveredUpto != lastID {
		t.Fatalf("final coverage=%d want %d", row.CoveredUpto, lastID)
	}
	if firstCovered >= row.CoveredUpto {
		t.Fatal("coverage did not advance across batches")
	}
}

func TestSessionSummaryOversizedHistoryBatchesWithChinese(t *testing.T) {
	st, sched, sum := setupSummaryTest(t)
	ctx := context.Background()
	th, _ := st.GetThread(ctx, "th-1")
	cfg := summaryTestConfig()

	// ~120k runes of Chinese history across many messages — beyond the
	// 100k runtime input budget — plus a persisted previous summary.
	var ids []int64
	for i := 0; i < 60; i++ {
		m := insertSpeech(t, st, "th-1", "human", "u", fmt.Sprintf("任务-%d-%s", i, strings.Repeat("中", 1800)))
		ids = append(ids, m.ID)
	}
	lastID := ids[59]

	got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, nil, cfg)
	if got != "fake-summary" || sum.calls() != 1 {
		t.Fatalf("expected first batch call, got=%q calls=%d", got, sum.calls())
	}
	in := sum.lastInput()
	if n := len([]rune(in)); n > runtime.SummarizeMaxInputRunes {
		t.Fatalf("summary input %d runes exceeds runtime budget %d", n, runtime.SummarizeMaxInputRunes)
	}
	if !strings.Contains(in, "中") {
		t.Fatal("summary input missing Chinese history")
	}
	row, _ := st.GetSessionSummary(ctx, "executor", "th-1")
	if row.CoveredUpto <= ids[0] || row.CoveredUpto >= lastID {
		t.Fatalf("coverage=%d should be a strict prefix below %d", row.CoveredUpto, lastID)
	}

	// A failing call must not advance the cursor past the failed batch.
	sum.handler = func(string) (string, error) { return "", errors.New("boom") }
	before := row.CoveredUpto
	got = sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, nil, cfg)
	if got != "fake-summary" {
		t.Fatalf("failure should keep previous summary, got %q", got)
	}
	row, _ = st.GetSessionSummary(ctx, "executor", "th-1")
	if row.CoveredUpto != before {
		t.Fatalf("coverage advanced on failure: %d -> %d", before, row.CoveredUpto)
	}

	// Recovery drains the remaining backlog over follow-up rebuilds.
	sum.handler = nil
	for i := 0; i < 10 && row.CoveredUpto < lastID; i++ {
		got = sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, nil, cfg)
		if got != "fake-summary" {
			t.Fatalf("drain returned %q", got)
		}
		row, _ = st.GetSessionSummary(ctx, "executor", "th-1")
	}
	if row.CoveredUpto != lastID {
		t.Fatalf("backlog not drained: coverage=%d want %d", row.CoveredUpto, lastID)
	}
	// Later calls carried the previous summary forward (旧摘要复用).
	if !strings.Contains(sum.lastInput(), "此前摘要：") {
		t.Fatal("drain input missing previous summary")
	}
}
