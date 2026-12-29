package scheduler

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// summaryExecCall records one node.SummaryExecutor invocation.
type summaryExecCall struct {
	rtID     string
	model    string
	input    string
	maxRunes int
}

// fakeSummaryNodeExecutor is a node.Executor test double that implements
// SummaryExecutor; everything else panics via the embedded nil interface
// and is never reached by the summary path.
type fakeSummaryNodeExecutor struct {
	node.Executor
	mu      sync.Mutex
	info    node.NodeInfo
	calls   []summaryExecCall
	handler func(ctx context.Context, rtID, model, input string, maxRunes int) (string, error)
	err     error
}

func (f *fakeSummaryNodeExecutor) Info() node.NodeInfo { return f.info }

func (f *fakeSummaryNodeExecutor) Summarize(ctx context.Context, rtID, model, input string, maxRunes int) (string, error) {
	f.mu.Lock()
	f.calls = append(f.calls, summaryExecCall{rtID: rtID, model: model, input: input, maxRunes: maxRunes})
	h := f.handler
	err := f.err
	f.mu.Unlock()
	if err != nil {
		return "", err
	}
	if h != nil {
		return h(ctx, rtID, model, input, maxRunes)
	}
	return "node-summary", nil
}

func (f *fakeSummaryNodeExecutor) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeSummaryNodeExecutor) lastCall() summaryExecCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[len(f.calls)-1]
}

// setupSummaryRoutingTest builds a scheduler whose runtimes map is empty
// (no API summarizer configured) and whose node executor is supplied via
// nodeExecOverride.
func setupSummaryRoutingTest(t *testing.T, nodeID string) (*store.Store, *Scheduler, *fakeSummaryNodeExecutor) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1",
		Title: "task", WorkspacePath: t.TempDir(), WorkspaceType: "empty",
		Status: "open", NodeID: nodeID,
	}); err != nil {
		t.Fatal(err)
	}
	exec := &fakeSummaryNodeExecutor{
		info: node.NodeInfo{
			ID:              "w-1",
			Online:          true,
			SummaryRuntimes: map[string]int{"claude": 5000},
		},
	}
	sched := New(st, map[string]runtime.Runtime{}, nil, nil, t.TempDir())
	sched.nodeExecOverride = func(string) (node.Executor, error) { return exec, nil }
	t.Cleanup(func() { sched.Shutdown(context.Background()) })
	return st, sched, exec
}

func enableRuntimeSummary(t *testing.T, st *store.Store, nodeSel string) {
	t.Helper()
	ctx := context.Background()
	for _, kv := range [][2]string{
		{"session_summary_enabled", "1"},
		{"session_summary_source", "runtime"},
		{"session_summary_runtime", "claude"},
		{"session_summary_model", "sum-rt"},
		{"session_summary_trigger_chars", "40"},
		{"session_summary_max_chars", "120"},
	} {
		if err := st.SetSetting(ctx, kv[0], kv[1]); err != nil {
			t.Fatal(err)
		}
	}
	if nodeSel != "" {
		if err := st.SetSetting(ctx, "session_summary_node", nodeSel); err != nil {
			t.Fatal(err)
		}
	}
}

// seedSummaryHistory inserts read speech messages and returns the last id;
// keptLast marks the newest message as still inside the raw rebuild window.
func seedSummaryHistory(t *testing.T, st *store.Store, n int, keptLast bool) (int64, []int64) {
	t.Helper()
	var lastID int64
	var ids []int64
	for i := 0; i < n; i++ {
		m := insertSpeech(t, st, "th-1", "human", "u", fmt.Sprintf("路由历史-%d-%s", i, strings.Repeat("史", 30)))
		ids = append(ids, m.ID)
		lastID = m.ID
	}
	if keptLast {
		return lastID, []int64{lastID}
	}
	return lastID, nil
}

func TestSessionSummarySourceConfigMatrix(t *testing.T) {
	ctx := context.Background()
	st, sched, _ := setupSummaryTest(t)

	set := func(kv ...string) {
		for i := 0; i+1 < len(kv); i += 2 {
			_ = st.SetSetting(ctx, kv[i], kv[i+1])
		}
	}
	runtimeCfg := func() sessionSummaryConfig {
		set("session_summary_enabled", "1", "session_summary_source", "runtime",
			"session_summary_runtime", "claude", "session_summary_provider", "")
		return sched.sessionSummaryConfig(ctx)
	}

	// Missing source → api; api still requires a valid provider.
	set("session_summary_enabled", "1", "session_summary_source", "",
		"session_summary_provider", "openai", "session_summary_runtime", "")
	if cfg := sched.sessionSummaryConfig(ctx); !cfg.enabled || cfg.source != sessionSummarySourceAPI {
		t.Fatalf("empty source should default to api: %+v", cfg)
	}
	set("session_summary_provider", "")
	if cfg := sched.sessionSummaryConfig(ctx); cfg.enabled {
		t.Fatal("api source without provider should be disabled")
	}

	// Unknown source → disabled.
	set("session_summary_source", "bogus", "session_summary_provider", "openai")
	if cfg := sched.sessionSummaryConfig(ctx); cfg.enabled {
		t.Fatal("unknown source should disable summary")
	}

	// Runtime source: missing/invalid runtime disables; valid enables with
	// explicit node selection.
	_ = runtimeCfg()
	set("session_summary_runtime", "")
	if cfg := sched.sessionSummaryConfig(ctx); cfg.enabled {
		t.Fatal("runtime source without session_summary_runtime should be disabled")
	}
	set("session_summary_runtime", "not-a-cli")
	if cfg := sched.sessionSummaryConfig(ctx); cfg.enabled {
		t.Fatal("invalid session_summary_runtime should be disabled")
	}
	set("session_summary_runtime", "Claude", "session_summary_node", "w-9")
	cfg := sched.sessionSummaryConfig(ctx)
	if !cfg.enabled || cfg.source != sessionSummarySourceRuntime || cfg.rtID != "claude" || cfg.nodeSel != "w-9" {
		t.Fatalf("unexpected runtime config: %+v", cfg)
	}
	// api ignores runtime-mode keys but still parses common fields.
	set("session_summary_source", "api", "session_summary_provider", "gemini")
	cfg = sched.sessionSummaryConfig(ctx)
	if !cfg.enabled || cfg.source != sessionSummarySourceAPI || cfg.provider != "gemini" || cfg.rtID != "" {
		t.Fatalf("unexpected api config: %+v", cfg)
	}
}

func TestSessionSummaryRuntimeFollowsThreadNode(t *testing.T) {
	st, sched, exec := setupSummaryRoutingTest(t, "w-bound")
	ctx := context.Background()
	enableRuntimeSummary(t, st, "")

	var requested []string
	sched.nodeExecOverride = func(id string) (node.Executor, error) {
		requested = append(requested, id)
		return exec, nil
	}

	lastID, kept := seedSummaryHistory(t, st, 3, true)
	th, _ := st.GetThread(ctx, "th-1")
	cfg := sched.sessionSummaryConfig(ctx)
	got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg)
	if got != "node-summary" {
		t.Fatalf("expected node-summary, got %q", got)
	}
	if len(requested) != 1 || requested[0] != "w-bound" {
		t.Fatalf("thread-bound node not followed: %v", requested)
	}
	call := exec.lastCall()
	if call.rtID != "claude" || call.model != "sum-rt" || call.maxRunes != 120 {
		t.Fatalf("unexpected summarize call: %+v", call)
	}
	if !strings.Contains(call.input, "路由历史-0") {
		t.Fatalf("summary input missing history: %q", call.input[:200])
	}
	row, err := st.GetSessionSummary(ctx, "executor", "th-1")
	if err != nil || row.Text != "node-summary" {
		t.Fatalf("summary not persisted via runtime route: %+v err=%v", row, err)
	}
}

func TestSessionSummaryRuntimeExplicitNode(t *testing.T) {
	st, sched, exec := setupSummaryRoutingTest(t, "w-bound")
	ctx := context.Background()

	var requested []string
	sched.nodeExecOverride = func(id string) (node.Executor, error) {
		requested = append(requested, id)
		return exec, nil
	}

	for _, sel := range []string{"local", "w-explicit"} {
		enableRuntimeSummary(t, st, sel)
		lastID, kept := seedSummaryHistory(t, st, 3, true)
		th, _ := st.GetThread(ctx, "th-1")
		cfg := sched.sessionSummaryConfig(ctx)
		if got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg); got != "node-summary" {
			t.Fatalf("node=%s: expected node-summary, got %q", sel, got)
		}
		if requested[len(requested)-1] != node.NormalizeNodeID(sel) {
			t.Fatalf("node=%s routed to %q", sel, requested[len(requested)-1])
		}
	}
}

func TestSessionSummaryRuntimeNodeHeldOfflineUnsupported(t *testing.T) {
	st, sched, exec := setupSummaryRoutingTest(t, "w-bound")
	ctx := context.Background()
	enableRuntimeSummary(t, st, "")

	lastID, kept := seedSummaryHistory(t, st, 3, true)
	th, _ := st.GetThread(ctx, "th-1")
	cfg := sched.sessionSummaryConfig(ctx)

	// Paused node (coordinated upgrade): skip, no call, cursor untouched.
	sched.PauseNode("w-bound", "test upgrade")
	if got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg); got != "" {
		t.Fatalf("paused node should yield no summary, got %q", got)
	}
	if n := exec.callCount(); n != 0 {
		t.Fatalf("paused node still received %d summarize calls", n)
	}
	sched.UnpauseNode("w-bound")

	// Offline node: executor lookup fails → degrade, never reroute.
	sched.nodeExecOverride = func(string) (node.Executor, error) {
		return nil, fmt.Errorf("%w: w-bound", node.ErrNodeOffline)
	}
	if got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg); got != "" {
		t.Fatalf("offline node should yield no summary, got %q", got)
	}
	sched.nodeExecOverride = func(string) (node.Executor, error) { return exec, nil }

	// Executor without SummaryExecutor capability → unsupported.
	sched.nodeExecOverride = func(string) (node.Executor, error) {
		return struct{ node.Executor }{}, nil
	}
	if got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg); got != "" {
		t.Fatalf("non-summary executor should yield no summary, got %q", got)
	}

	// Runtime not advertised in SummaryRuntimes (old worker) → unsupported.
	exec2 := &fakeSummaryNodeExecutor{info: node.NodeInfo{ID: "w-old", Online: true}}
	sched.nodeExecOverride = func(string) (node.Executor, error) { return exec2, nil }
	if got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg); got != "" {
		t.Fatalf("unadvertised runtime should yield no summary, got %q", got)
	}
	if n := exec2.callCount(); n != 0 {
		t.Fatalf("unadvertised runtime received %d calls", n)
	}

	// No fallback happened anywhere: still no persisted row.
	if _, err := st.GetSessionSummary(ctx, "executor", "th-1"); err != store.ErrNotFound {
		t.Fatalf("degraded paths must not persist a summary: %v", err)
	}

	// Recovery on the bound node works and covers the same history.
	sched.nodeExecOverride = func(string) (node.Executor, error) { return exec, nil }
	if got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg); got != "node-summary" {
		t.Fatalf("recovery should summarize, got %q", got)
	}
	row, _ := st.GetSessionSummary(ctx, "executor", "th-1")
	if row.CoveredUpto < lastID-2 {
		t.Fatalf("coverage did not advance after recovery: %+v", row)
	}
}

func TestSessionSummaryRuntimeBusyAndFailureKeepCursor(t *testing.T) {
	st, sched, exec := setupSummaryRoutingTest(t, "w-bound")
	ctx := context.Background()
	enableRuntimeSummary(t, st, "")

	lastID, kept := seedSummaryHistory(t, st, 3, true)
	th, _ := st.GetThread(ctx, "th-1")
	cfg := sched.sessionSummaryConfig(ctx)

	// Node busy (single summary slot occupied) → fail fast, cursor stays.
	exec.err = node.ErrSummaryBusy
	if got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg); got != "" {
		t.Fatalf("busy node should yield no summary, got %q", got)
	}
	if _, err := st.GetSessionSummary(ctx, "executor", "th-1"); err != store.ErrNotFound {
		t.Fatalf("busy failure advanced cursor: %v", err)
	}

	// Generic failure → same degradation.
	exec.err = errors.New("summarize boom")
	if got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg); got != "" {
		t.Fatalf("failure should yield no summary, got %q", got)
	}
	if _, err := st.GetSessionSummary(ctx, "executor", "th-1"); err != store.ErrNotFound {
		t.Fatalf("failed call advanced cursor: %v", err)
	}

	// Empty response → treated as failure, cursor stays.
	exec.err = nil
	exec.handler = func(context.Context, string, string, string, int) (string, error) { return "   ", nil }
	if got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg); got != "" {
		t.Fatalf("empty summary should yield previous (empty), got %q", got)
	}
	if _, err := st.GetSessionSummary(ctx, "executor", "th-1"); err != store.ErrNotFound {
		t.Fatalf("empty response advanced cursor: %v", err)
	}

	// Retry succeeds and covers the accumulated history.
	exec.handler = nil
	if got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg); got != "node-summary" {
		t.Fatalf("retry should succeed, got %q", got)
	}
	row, _ := st.GetSessionSummary(ctx, "executor", "th-1")
	if row.CoveredUpto < lastID-2 {
		t.Fatalf("coverage did not advance on retry: %+v", row)
	}
}

func TestSessionSummaryRuntimeSemaphoreSaturatedSkips(t *testing.T) {
	st, sched, exec := setupSummaryRoutingTest(t, "w-bound")
	ctx := context.Background()
	enableRuntimeSummary(t, st, "")

	lastID, kept := seedSummaryHistory(t, st, 3, true)
	th, _ := st.GetThread(ctx, "th-1")
	cfg := sched.sessionSummaryConfig(ctx)

	// Fill the independent summary pool: the rebuild must not block and
	// must not call the node.
	for i := 0; i < cap(sched.summarySem); i++ {
		sched.summarySem <- struct{}{}
	}
	if got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg); got != "" {
		t.Fatalf("saturated pool should yield no summary, got %q", got)
	}
	if n := exec.callCount(); n != 0 {
		t.Fatalf("saturated pool still issued %d calls", n)
	}
	for i := 0; i < cap(sched.summarySem); i++ {
		<-sched.summarySem
	}
	if got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg); got != "node-summary" {
		t.Fatalf("freed pool should summarize, got %q", got)
	}
}

func TestSessionSummaryRuntimeResetRace(t *testing.T) {
	st, sched, exec := setupSummaryRoutingTest(t, "w-bound")
	ctx := context.Background()
	enableRuntimeSummary(t, st, "")

	lastID, kept := seedSummaryHistory(t, st, 3, true)
	th, _ := st.GetThread(ctx, "th-1")
	cfg := sched.sessionSummaryConfig(ctx)

	// A !reset landing while Summarize is in flight deletes summary rows
	// and bumps reset_seq; the late write keeps the OLD epoch and must be
	// ignored by subsequent reads (epoch guard).
	exec.handler = func(context.Context, string, string, string, int) (string, error) {
		if _, err := st.ResetThreadSeq(ctx, "th-1"); err != nil {
			return "", err
		}
		return "stale-node-summary", nil
	}
	if got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg); got != "stale-node-summary" {
		t.Fatalf("in-flight summary should return its text, got %q", got)
	}
	row, err := st.GetSessionSummary(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	th2, _ := st.GetThread(ctx, "th-1")
	if row.Epoch != th.ResetSeq || row.Epoch == th2.ResetSeq {
		t.Fatalf("late write should carry pre-reset epoch: row=%+v old=%d new=%d", row, th.ResetSeq, th2.ResetSeq)
	}

	// Next rebuild reads th2: the stale row is discarded and fresh history
	// summarizes under the new epoch.
	exec.handler = nil
	m := insertSpeech(t, st, "th-1", "human", "u", strings.Repeat("重置后", 80))
	got := sched.refreshSessionSummary(ctx, th2, store.Session{AgentID: "executor", ThreadID: "th-1", LastSeenMsgID: m.ID}, summaryAgentNames, nil, cfg)
	if got != "node-summary" {
		t.Fatalf("post-reset summary failed: %q", got)
	}
	row, _ = st.GetSessionSummary(ctx, "executor", "th-1")
	if row.Epoch != th2.ResetSeq || row.Text != "node-summary" {
		t.Fatalf("new-epoch summary wrong: %+v", row)
	}
}

func TestSessionSummaryRuntimeLocalWithoutNodeManager(t *testing.T) {
	// Hub-local environment with no node manager and no workspace manager:
	// nodeExecutorFor has nothing to wrap, so runtime mode degrades
	// cleanly instead of panicking.
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-1", ChannelID: "ch-1", Title: "t", WorkspacePath: t.TempDir(),
		WorkspaceType: "empty", Status: "open", NodeID: "local",
	}); err != nil {
		t.Fatal(err)
	}
	sched := New(st, map[string]runtime.Runtime{}, nil, nil, t.TempDir())
	t.Cleanup(func() { sched.Shutdown(context.Background()) })
	enableRuntimeSummary(t, st, "local")

	lastID, kept := seedSummaryHistory(t, st, 3, true)
	th, _ := st.GetThread(ctx, "th-1")
	cfg := sched.sessionSummaryConfig(ctx)
	if got := sched.refreshSessionSummary(ctx, th, summarySession(lastID), summaryAgentNames, kept, cfg); got != "" {
		t.Fatalf("expected clean degrade without node manager, got %q", got)
	}
}
