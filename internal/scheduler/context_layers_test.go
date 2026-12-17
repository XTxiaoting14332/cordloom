package scheduler

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// recRuntime wraps MockRuntime and records session lifecycle calls plus the
// exact prompt/initPrompt bytes delivered to the runtime — the ground truth
// for context-layer assertions.
type recRuntime struct {
	*runtime.MockRuntime
	mu        sync.Mutex
	ensured   int
	resumed   int
	resumeErr int
	turns     []recTurnCall
	initBySID map[string]string
}

type recTurnCall struct {
	sid    string
	prompt string
}

func newRecRuntime(handler runtime.MockHandler) *recRuntime {
	return &recRuntime{MockRuntime: runtime.NewMockRuntime(handler), initBySID: map[string]string{}}
}

func (r *recRuntime) EnsureSession(ctx context.Context, a store.Agent, th store.Thread, init string) (string, error) {
	sid, err := r.MockRuntime.EnsureSession(ctx, a, th, init)
	r.mu.Lock()
	r.ensured++
	if err == nil {
		r.initBySID[sid] = init
	}
	r.mu.Unlock()
	return sid, err
}

func (r *recRuntime) ResumeSession(ctx context.Context, sid string, a store.Agent, th store.Thread, init string) (string, error) {
	id, err := r.MockRuntime.ResumeSession(ctx, sid, a, th, init)
	r.mu.Lock()
	if err == nil {
		r.resumed++
	} else {
		r.resumeErr++
	}
	r.mu.Unlock()
	return id, err
}

func (r *recRuntime) RunTurn(ctx context.Context, sid, prompt string, onEvent func(runtime.Event)) (string, error) {
	r.mu.Lock()
	r.turns = append(r.turns, recTurnCall{sid: sid, prompt: prompt})
	r.mu.Unlock()
	return r.MockRuntime.RunTurn(ctx, sid, prompt, onEvent)
}

func (r *recRuntime) snapshot() (ensured, resumed, resumeErr int, turns []recTurnCall) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.ensured, r.resumed, r.resumeErr, append([]recTurnCall(nil), r.turns...)
}

func setupContextLayerTest(t *testing.T, rt *recRuntime) (*store.Store, *Scheduler, *workspace.Manager) {
	t.Helper()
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
		ID:              "th-1",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-1",
		Title:           "ctx",
		WorkspacePath:   t.TempDir(),
		WorkspaceType:   "empty",
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": rt}, coord, fm, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	wsMgr := workspace.NewManager(t.TempDir())
	sched.SetWorkspaceManager(wsMgr)
	return st, sched, wsMgr
}

func TestMemoryDynamicInjectionNoRebuild(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	_, sched, wsMgr := setupContextLayerTest(t, rt)

	send := func(text string) {
		t.Helper()
		if err := sched.HandleHumanMessage(ctx, "th-1", text, fmt.Sprintf("m-%d", time.Now().UnixNano())); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-1")
	}

	// Turn 1: fresh session (rebuild). No memory yet -> no injection.
	send("@执行者 任务一")
	ensured, resumed, _, turns := rt.snapshot()
	if ensured != 1 || len(turns) != 1 {
		t.Fatalf("expected 1 ensure + 1 turn, got ensured=%d turns=%d", ensured, len(turns))
	}
	if strings.Contains(turns[0].prompt, "频道长期记忆") {
		t.Fatal("unexpected memory injection with empty memory")
	}

	// Write memory, then turn 2: SAME session resumes; memory arrives as a
	// dynamic injection in the turn prompt, not the system prompt.
	if err := wsMgr.WriteChannelMemory("ch-1", "- 提交前运行 go test -race"); err != nil {
		t.Fatal(err)
	}
	send("@执行者 任务二")
	ensured, resumed, _, turns = rt.snapshot()
	if ensured != 1 {
		t.Fatalf("memory update must not rebuild the session, ensured=%d", ensured)
	}
	if resumed < 1 {
		t.Fatal("expected session resume")
	}
	last := turns[len(turns)-1]
	if !strings.Contains(last.prompt, "频道长期记忆") || !strings.Contains(last.prompt, "go test -race") {
		t.Fatalf("memory injection missing from turn prompt:\n%s", last.prompt)
	}
	if strings.Contains(rt.initBySID[last.sid], "go test -race") {
		t.Fatalf("memory leaked into stable system prompt: %s", rt.initBySID[last.sid])
	}

	// Turn 3: memory unchanged -> no re-injection.
	send("@执行者 任务三")
	_, _, _, turns = rt.snapshot()
	if strings.Contains(turns[len(turns)-1].prompt, "频道长期记忆") {
		t.Fatal("unchanged memory must not re-inject")
	}

	// Memory edit -> inject again with new content.
	if err := wsMgr.WriteChannelMemory("ch-1", "- 提交前运行 go test -race\n- 禁止改 db schema"); err != nil {
		t.Fatal(err)
	}
	send("@执行者 任务四")
	_, _, _, turns = rt.snapshot()
	p4 := turns[len(turns)-1].prompt
	if !strings.Contains(p4, "禁止改 db schema") {
		t.Fatalf("edited memory not injected:\n%s", p4)
	}

	// Memory deletion -> explicit cleared notice, still same session.
	if err := wsMgr.WriteChannelMemory("ch-1", ""); err != nil {
		t.Fatal(err)
	}
	send("@执行者 任务五")
	ensured, _, _, turns = rt.snapshot()
	if ensured != 1 {
		t.Fatalf("memory delete must not rebuild, ensured=%d", ensured)
	}
	p5 := turns[len(turns)-1].prompt
	if !strings.Contains(p5, "已清空") {
		t.Fatalf("memory deletion must inject cleared notice:\n%s", p5)
	}
}

func TestStableLayerChangeStillRebuilds(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	st, sched, _ := setupContextLayerTest(t, rt)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务一", "m-s1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	// Channel background is a stable layer: changing it must rebuild.
	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.ChannelPrompt = "新频道规则：所有提交需签名"
	if err := st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务二", "m-s2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	ensured, _, _, _ := rt.snapshot()
	if ensured != 2 {
		t.Fatalf("stable layer change must rebuild session, ensured=%d", ensured)
	}
}

func TestBatchCrossAgentInjection(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	prompts := map[string][]string{}
	st, sched, _ := setupContextLayerTest(t, newRecRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, turnPrompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		prompts[agent.ID] = append(prompts[agent.ID], turnPrompt)
		mu.Unlock()
		switch agent.ID {
		case "planner":
			return "下发批次。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"批次\",\"batch\":{\"goal\":\"跨Agent批次\",\"scope\":\"internal/\",\"acceptance\":\"go test\",\"progress\":\"步骤1完成\"}}\n```", nil
		case "executor":
			return "继续。\n```action\n{\"action\":\"continue\",\"summary\":\"wip\",\"batch\":{\"progress\":\"步骤2完成\"}}\n```", nil
		default:
			return reportAction("ok"), nil
		}
	}))

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开始", "m-b1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	mu.Lock()
	execPrompts := append([]string(nil), prompts["executor"]...)
	mu.Unlock()
	if len(execPrompts) < 2 {
		t.Fatalf("expected >=2 executor turns, got %d", len(execPrompts))
	}
	// First executor turn: brand-new session -> full batch block.
	if !strings.Contains(execPrompts[0], "当前批次「跨Agent批次」") || !strings.Contains(execPrompts[0], "验收：go test") {
		t.Fatalf("first executor turn missing full batch context:\n%s", execPrompts[0])
	}
	// Second executor turn: stable unchanged, progress updated -> compact note.
	if !strings.Contains(execPrompts[1], "进度更新：步骤2完成") {
		t.Fatalf("second executor turn missing progress note:\n%s", execPrompts[1])
	}
	if strings.Contains(execPrompts[1], "当前批次「跨Agent批次」") {
		t.Fatalf("unchanged batch stable block re-injected:\n%s", execPrompts[1])
	}
	_ = st
}

func TestHistoryBudgetAndActionCleanup(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var lastPrompt string
	rt := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, turnPrompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		lastPrompt = turnPrompt
		mu.Unlock()
		return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"ok\"}\n```", nil
	})
	st, sched, _ := setupContextLayerTest(t, rt)

	// Seed history as planner speech (executor's own messages are excluded
	// from its prompt): agent speech carrying action JSON, a silent
	// action-only turn, human instructions, and one oversized machine log.
	mk := func(authorType, authorID, kind, content string) {
		t.Helper()
		if _, _, err := st.InsertMessage(ctx, store.Message{
			ThreadID: "th-1", AuthorType: authorType, AuthorID: authorID,
			Kind: kind, Content: content,
		}); err != nil {
			t.Fatal(err)
		}
	}
	mk("agent", "planner", "speech", "已完成第一步。\n\n```action\n{\"action\":\"handoff\",\"to\":\"规划者\",\"summary\":\"交接\"}\n```")
	mk("agent", "planner", "speech", "```action\n{\"action\":\"silent\"}\n```")
	mk("human", "", "speech", "请优先处理登录模块")
	mk("agent", "planner", "speech", "日志输出："+strings.Repeat("x", 9000))
	mk("agent", "planner", "speech", "第二步完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```")

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 继续", "m-h1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	mu.Lock()
	p := lastPrompt
	mu.Unlock()
	if strings.Contains(p, "```action") {
		t.Fatalf("agent action blocks leaked into prompt context:\n%.400s", p)
	}
	if !strings.Contains(p, "请优先处理登录模块") {
		t.Fatal("human instruction missing from prompt")
	}
	if !strings.Contains(p, "已完成第一步") || !strings.Contains(p, "第二步完成") {
		t.Fatal("agent speech content lost")
	}
	// The 9000-char machine log is per-message capped.
	if strings.Contains(p, strings.Repeat("x", 4500)) {
		t.Fatal("oversized message not truncated")
	}
}

func TestFailedTurnReinjectsDynamicLayers(t *testing.T) {
	ctx := context.Background()
	var failOnce atomic.Int32
	rt := newRecRuntime(func(_ context.Context, agent store.Agent, th store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		if failOnce.Add(1) == 1 {
			return "", errors.New("simulated runtime failure")
		}
		return reportHandler(ctx, agent, th, "", prompt, nil)
	})
	st, sched, wsMgr := setupContextLayerTest(t, rt)
	_ = st

	if err := wsMgr.WriteChannelMemory("ch-1", "- 失败重试规则"); err != nil {
		t.Fatal(err)
	}
	// Turn 1 fails AFTER the injection was assembled: hashes must NOT be
	// persisted, so the retry re-injects.
	_ = sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务", "m-f1")
	waitIdle(t, sched, "th-1")
	// Turn 2 (retry via new human message or scheduler retry) succeeds.
	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 再试", "m-f2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	_, _, _, turns := rt.snapshot()
	if len(turns) < 2 {
		t.Fatalf("expected >=2 turns, got %d", len(turns))
	}
	found := false
	for _, tc := range turns[1:] {
		if strings.Contains(tc.prompt, "失败重试规则") {
			found = true
		}
	}
	if !found {
		t.Fatal("memory injection missing after failed-then-retried turn")
	}
}

func TestResetClearsContextLayers(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	st, sched, wsMgr := setupContextLayerTest(t, rt)
	_ = st

	if err := wsMgr.WriteChannelMemory("ch-1", "- 重置前规则"); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务一", "m-r1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	if err := sched.HandleHumanMessage(ctx, "th-1", "!reset", "m-r2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	ensuredBefore, _, _, _ := rt.snapshot()
	if ensuredBefore != 1 {
		t.Fatalf("expected 1 ensure before reset, got %d", ensuredBefore)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务二", "m-r3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	ensured, _, _, turns := rt.snapshot()
	if ensured != 2 {
		t.Fatalf("!reset must force a fresh session, ensured=%d", ensured)
	}
	last := turns[len(turns)-1]
	if !strings.Contains(last.prompt, "重置前规则") {
		t.Fatal("memory must be re-injected into the post-reset session")
	}
}

func TestContextMetricsRecorded(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	st, sched, _ := setupContextLayerTest(t, rt)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务一", "m-m1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务二", "m-m2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	var sawRebuild, sawIncremental bool
	for _, r := range runs {
		if r.IsRepair || r.Metrics == nil {
			continue
		}
		m := r.Metrics
		if m.ContextChars <= 0 || m.SystemChars <= 0 {
			t.Fatalf("context metrics missing: %+v", m)
		}
		switch m.ContextPath {
		case "rebuild":
			sawRebuild = true
			if m.RebuildReason != "new_session" {
				t.Fatalf("expected new_session reason, got %q", m.RebuildReason)
			}
		case "incremental":
			sawIncremental = true
			if m.RebuildReason != "" {
				t.Fatalf("incremental turn must not carry rebuild reason, got %q", m.RebuildReason)
			}
		default:
			t.Fatalf("unexpected context path %q", m.ContextPath)
		}
	}
	if !sawRebuild || !sawIncremental {
		t.Fatalf("expected both rebuild and incremental runs, rebuild=%v inc=%v", sawRebuild, sawIncremental)
	}
}
