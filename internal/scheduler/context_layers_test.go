package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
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

func setupContextLayerTest(t *testing.T, rt runtime.Runtime) (*store.Store, *Scheduler, *workspace.Manager) {
	t.Helper()
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": rt})
	return st, sched, wsMgr
}

func setupContextLayerTestRuntimes(t *testing.T, rts map[string]runtime.Runtime) (*store.Store, *Scheduler, *workspace.Manager, string) {
	t.Helper()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db", "test.db")
	st, err := store.Open(dbPath)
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
	sched := New(st, rts, coord, fm, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	wsMgr := workspace.NewManager(t.TempDir())
	sched.SetWorkspaceManager(wsMgr)
	return st, sched, wsMgr, dbPath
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

// trimRuntime marks the wrapped runtime as internally trimming its message
// history, exercising the every-turn dynamic re-injection path.
type trimRuntime struct{ *recRuntime }

func (trimRuntime) TrimsMessageHistory() bool { return true }

// noResumeRuntime implements runtime.Runtime but deliberately lacks
// SessionResumer, exercising the resume_unsupported rebuild path.
type noResumeRuntime struct {
	inner *runtime.MockRuntime
}

func (r *noResumeRuntime) EnsureSession(ctx context.Context, a store.Agent, th store.Thread, init string) (string, error) {
	return r.inner.EnsureSession(ctx, a, th, init)
}
func (r *noResumeRuntime) RunTurn(ctx context.Context, sid, prompt string, onEvent func(runtime.Event)) (string, error) {
	return r.inner.RunTurn(ctx, sid, prompt, onEvent)
}
func (r *noResumeRuntime) Cancel(sessionID string) error { return r.inner.Cancel(sessionID) }

// failResumeRuntime resumes always fail, exercising resume_failed.
type failResumeRuntime struct{ *recRuntime }

func (r *failResumeRuntime) ResumeSession(context.Context, string, store.Agent, store.Thread, string) (string, error) {
	return "", errors.New("simulated resume failure")
}

func TestMemoryReadErrorDoesNotInjectCleared(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	st, sched, wsMgr := setupContextLayerTest(t, rt)

	send := func(text string) {
		t.Helper()
		if err := sched.HandleHumanMessage(ctx, "th-1", text, fmt.Sprintf("m-%d", time.Now().UnixNano())); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-1")
	}

	if err := wsMgr.WriteChannelMemory("ch-1", "- 规则A"); err != nil {
		t.Fatal(err)
	}
	send("@执行者 任务一")

	// Corrupt the memory file into a directory: ReadChannelMemory must
	// surface a real error, not an empty read.
	memPath := wsMgr.MemoryPath("ch-1")
	if err := os.Remove(memPath); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(memPath, 0o755); err != nil {
		t.Fatal(err)
	}

	send("@执行者 任务二")
	_, _, _, turns := rt.snapshot()
	last := turns[len(turns)-1].prompt
	if strings.Contains(last, "频道长期记忆") {
		t.Fatalf("read error must not inject cleared notice:\n%s", last)
	}
	sess, err := st.GetSession(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if sess.MemHash == "" {
		t.Fatal("read error must not record an empty mem_hash")
	}

	// Recover: real content must inject on the next turn.
	if err := os.Remove(memPath); err != nil { // remove the directory
		t.Fatal(err)
	}
	if err := wsMgr.WriteChannelMemory("ch-1", "- 规则B"); err != nil {
		t.Fatal(err)
	}
	send("@执行者 任务三")
	_, _, _, turns = rt.snapshot()
	if !strings.Contains(turns[len(turns)-1].prompt, "规则B") {
		t.Fatal("memory injection missing after read recovery")
	}
}

func TestHistoryTrimmerReinjectsEveryTurn(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			return "下发批次。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"批次\",\"batch\":{\"goal\":\"常驻批次\",\"scope\":\"internal/\",\"acceptance\":\"tests\"}}\n```", nil
		}
		return reportAction("ok"), nil
	})
	trt := trimRuntime{rt}
	_, sched, wsMgr := setupContextLayerTest(t, trt)

	if err := wsMgr.WriteChannelMemory("ch-1", "- 常驻规则"); err != nil {
		t.Fatal(err)
	}
	send := func(text string) {
		t.Helper()
		if err := sched.HandleHumanMessage(ctx, "th-1", text, fmt.Sprintf("m-%d", time.Now().UnixNano())); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-1")
	}

	send("@执行者 任务一")
	send("@执行者 任务二")
	send("@规划者 下发批次")
	send("@执行者 批次一")
	send("@执行者 批次二")

	_, _, _, turns := rt.snapshot()
	if len(turns) < 5 {
		t.Fatalf("expected >=5 turns, got %d", len(turns))
	}
	// Executor turns are indices 0,1,3,4 (planner handoff is index 2).
	for _, i := range []int{0, 1, 3, 4} {
		p := turns[i].prompt
		if !strings.Contains(p, "常驻规则") {
			t.Fatalf("trimming runtime must re-inject memory every turn, turn %d missing it", i)
		}
	}
	for _, i := range []int{3, 4} {
		if !strings.Contains(turns[i].prompt, "当前批次「常驻批次」") {
			t.Fatalf("trimming runtime must re-inject batch every turn, turn %d missing it", i)
		}
	}
	// Planner turn (index 2) has no batch of its own creation yet visible?
	// It created the batch — its own next turn would see it; skip.
}

func TestBatchEndInvalidatesInjectedConstraints(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var execCalls int
	rt := newRecRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			return "下发批次。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"批次\",\"batch\":{\"goal\":\"待关闭批次\",\"scope\":\"internal/\",\"acceptance\":\"tests\"}}\n```", nil
		}
		mu.Lock()
		execCalls++
		n := execCalls
		mu.Unlock()
		switch n {
		case 1:
			return "开始。\n```action\n{\"action\":\"continue\",\"summary\":\"wip\"}\n```", nil
		case 2:
			return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\",\"batch\":{\"status\":\"done\"}}\n```", nil
		default:
			return reportAction("ok"), nil
		}
	})
	_, sched, _ := setupContextLayerTest(t, rt)

	send := func(text string) {
		t.Helper()
		if err := sched.HandleHumanMessage(ctx, "th-1", text, fmt.Sprintf("m-%d", time.Now().UnixNano())); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-1")
	}

	send("@规划者 下发")  // planner creates batch -> executor turn 1 (full inject)
	send("@执行者 继续")  // executor turn 2: continue, batch still active
	send("@执行者 收尾")  // executor turn 3: report done -> batch closes
	send("@执行者 之后")  // executor turn 4: expect invalidation notice
	send("@执行者 再之后") // executor turn 5: notice must not repeat

	_, _, _, turns := rt.snapshot()
	var execPrompts []string
	// recRuntime records all turns; filter executor prompts via session is
	// complex — instead assert on the last two executor-visible prompts by
	// checking the recorded sequence contains the notice exactly once.
	var noticeCount int
	for _, tc := range turns {
		if strings.Contains(tc.prompt, "已无活动批次") {
			noticeCount++
		}
	}
	if noticeCount != 1 {
		t.Fatalf("expected exactly one batch-end notice, got %d", noticeCount)
	}
	_ = execPrompts
}

func TestResumeFailureAndUnsupportedRebuild(t *testing.T) {
	ctx := context.Background()

	// resume_unsupported: runtime lacks SessionResumer entirely.
	nr := &noResumeRuntime{inner: runtime.NewMockRuntime(reportHandler)}
	st1, sched1, _ := setupContextLayerTest(t, nr)
	_ = st1
	if err := sched1.HandleHumanMessage(ctx, "th-1", "@执行者 任务一", "m-n1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched1, "th-1")
	if err := sched1.HandleHumanMessage(ctx, "th-1", "@执行者 任务二", "m-n2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched1, "th-1")
	runs, err := st1.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	seenUnsupported := false
	for i, r := range runs {
		if r.IsRepair || r.Metrics == nil {
			continue
		}
		if r.Metrics.ContextPath != "rebuild" {
			t.Fatalf("run %d: expected rebuild path, got %q", i, r.Metrics.ContextPath)
		}
		switch r.Metrics.RebuildReason {
		case "new_session": // first turn only
		case "resume_unsupported":
			seenUnsupported = true
		default:
			t.Fatalf("run %d: unexpected rebuild reason %q", i, r.Metrics.RebuildReason)
		}
	}
	if !seenUnsupported {
		t.Fatal("expected resume_unsupported rebuilds after the first turn")
	}

	// resume_failed: ResumeSession returns an error -> rebuild fallback.
	frt := newRecRuntime(reportHandler)
	fr := &failResumeRuntime{frt}
	st2, sched2, wsMgr := setupContextLayerTest(t, fr)
	if err := wsMgr.WriteChannelMemory("ch-1", "- resume失败规则"); err != nil {
		t.Fatal(err)
	}
	if err := sched2.HandleHumanMessage(ctx, "th-1", "@执行者 任务一", "m-f1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched2, "th-1")
	if err := sched2.HandleHumanMessage(ctx, "th-1", "@执行者 任务二", "m-f2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched2, "th-1")
	runs, err = st2.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	var sawFailed bool
	for _, r := range runs {
		if r.IsRepair || r.Metrics == nil {
			continue
		}
		if r.Metrics.RebuildReason == "resume_failed" {
			sawFailed = true
		}
	}
	if !sawFailed {
		t.Fatal("expected at least one resume_failed rebuild")
	}
	// Rebuilds re-inject memory: the second turn's prompt must carry it.
	_, _, _, turns := frt.snapshot()
	if len(turns) < 2 || !strings.Contains(turns[len(turns)-1].prompt, "resume失败规则") {
		t.Fatal("rebuild after resume failure must re-inject memory")
	}
}

func TestRebuildDeliversHumanBeyondWindow(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var lastPrompt string
	rt := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, turnPrompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		lastPrompt = turnPrompt
		mu.Unlock()
		return reportAction("ok"), nil
	})
	st, sched, _ := setupContextLayerTest(t, rt)

	// Seed: one old human instruction + 25 agent messages so the human
	// falls outside the rebuild recent-20 window.
	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "human", Kind: "speech",
		Content: "远古指令MARKER：永远不要修改 vendor/ 目录",
	}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 25; i++ {
		if _, _, err := st.InsertMessage(ctx, store.Message{
			ThreadID: "th-1", AuthorType: "agent", AuthorID: "planner", Kind: "speech",
			Content: fmt.Sprintf("规划者进度 %d", i),
		}); err != nil {
			t.Fatal(err)
		}
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 开始", "m-w1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	mu.Lock()
	p := lastPrompt
	mu.Unlock()
	if !strings.Contains(p, "永远不要修改 vendor/ 目录") {
		t.Fatalf("human instruction beyond rebuild window was not delivered:\n%.600s", p)
	}
}

func TestRuntimeSwitchForcesSessionRebuild(t *testing.T) {
	ctx := context.Background()
	rtA := newRecRuntime(reportHandler)
	rtB := newRecRuntime(reportHandler)
	st, sched, wsMgr, _ := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{
		"mock":  rtA,
		"mock2": rtB,
	})

	if err := wsMgr.WriteChannelMemory("ch-1", "- 切换后规则"); err != nil {
		t.Fatal(err)
	}
	send := func(text string) {
		t.Helper()
		if err := sched.HandleHumanMessage(ctx, "th-1", text, fmt.Sprintf("m-%d", time.Now().UnixNano())); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-1")
	}

	// Turn 1 on runtime "mock" (rtA): fresh session.
	send("@执行者 任务一")
	ensA, resA, _, turnsA := rtA.snapshot()
	if ensA != 1 || len(turnsA) != 1 {
		t.Fatalf("expected rtA ensure+turn, got ensured=%d turns=%d", ensA, len(turnsA))
	}

	// Switch the agent's runtime: the session fingerprint must change, so
	// the next turn rebuilds on rtB via EnsureSession — never ResumeSession
	// with rtA's session id.
	agent, err := st.GetAgent(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	agent.Runtime = "mock2"
	if err := st.UpdateAgent(ctx, agent); err != nil {
		t.Fatal(err)
	}

	send("@执行者 任务二")
	ensB, resB, _, turnsB := rtB.snapshot()
	if ensB != 1 || resB != 0 || len(turnsB) != 1 {
		t.Fatalf("runtime switch must EnsureSession on new runtime only, got ensured=%d resumed=%d turns=%d",
			ensB, resB, len(turnsB))
	}
	// Dynamic layers re-inject fully into the fresh session.
	if !strings.Contains(turnsB[0].prompt, "切换后规则") {
		t.Fatal("memory injection missing after runtime-switch rebuild")
	}
	// rtA was never asked to resume anything.
	_, resA2, _, _ := rtA.snapshot()
	if resA != resA2 {
		t.Fatal("rtA resume count changed unexpectedly")
	}

	// Same identity continues incrementally on rtB.
	send("@执行者 任务三")
	ensB2, resB2, _, turnsB2 := rtB.snapshot()
	if ensB2 != 1 || resB2 != 1 || len(turnsB2) != 2 {
		t.Fatalf("same runtime must resume incrementally, got ensured=%d resumed=%d turns=%d",
			ensB2, resB2, len(turnsB2))
	}
	// Unchanged memory is not re-injected on the reliable continuation.
	if strings.Contains(turnsB2[1].prompt, "频道长期记忆") {
		t.Fatal("unchanged memory must not re-inject on resume")
	}
}

// injectHistoryReadFault swaps the messages table for a view that fails
// every SELECT while an INSTEAD OF trigger keeps INSERT working — a real
// read failure that does not block the triggering human message.
func injectHistoryReadFault(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, q := range []string{
		"ALTER TABLE messages RENAME TO messages_real",
		"CREATE VIEW messages AS SELECT * FROM messages_real WHERE 1 = raise(ABORT, 'injected history read failure')",
		"CREATE TRIGGER messages_ins INSTEAD OF INSERT ON messages BEGIN INSERT INTO messages_real(thread_id, author_type, author_id, kind, content, discord_msg_id, created_at) VALUES (NEW.thread_id, NEW.author_type, NEW.author_id, NEW.kind, NEW.content, NEW.discord_msg_id, NEW.created_at); END",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("inject fault %q: %v", q, err)
		}
	}
}

func clearHistoryReadFault(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, q := range []string{
		"DROP VIEW IF EXISTS messages",
		"ALTER TABLE messages_real RENAME TO messages",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("clear fault %q: %v", q, err)
		}
	}
}

func TestHistoryReadFailureAbortsAndRedelivers(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	st, sched, wsMgr, dbPath := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": rt})
	_ = wsMgr

	send := func(text string) {
		t.Helper()
		if err := sched.HandleHumanMessage(ctx, "th-1", text, fmt.Sprintf("m-%d", time.Now().UnixNano())); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-1")
	}

	send("@执行者 任务一")
	_, _, _, turns := rt.snapshot()
	if len(turns) != 1 {
		t.Fatalf("expected 1 turn, got %d", len(turns))
	}
	sessBefore, err := st.GetSession(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}

	faultDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer faultDB.Close()
	injectHistoryReadFault(t, faultDB)

	// Incremental path: the trigger message inserts fine through the view's
	// INSTEAD OF trigger, but the turn must abort on the history read
	// failure — no RunTurn, cursor untouched.
	send("@执行者 任务二")
	_, _, _, turns = rt.snapshot()
	if len(turns) != 1 {
		t.Fatalf("turn ran on failed history read, turns=%d", len(turns))
	}
	sessAfter, err := st.GetSession(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if sessAfter.LastSeenMsgID != sessBefore.LastSeenMsgID {
		t.Fatalf("cursor advanced on aborted turn: %d -> %d", sessBefore.LastSeenMsgID, sessAfter.LastSeenMsgID)
	}

	// Rebuild path: force prompt_changed while the fault is active; the
	// recent-history read must abort before EnsureSession.
	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.ChannelPrompt = "故障注入期间的频道规则"
	if err := st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}
	ensBefore, _, _, _ := rt.snapshot()
	send("@执行者 任务三")
	ensAfter, _, _, turns := rt.snapshot()
	if ensAfter != ensBefore {
		t.Fatal("rebuild ran EnsureSession on failed history read")
	}
	if len(turns) != 1 {
		t.Fatalf("turn ran on failed rebuild history, turns=%d", len(turns))
	}

	// Recovery: the previously undelivered human messages must arrive.
	clearHistoryReadFault(t, faultDB)
	send("@执行者 任务四")
	_, _, _, turns = rt.snapshot()
	last := turns[len(turns)-1].prompt
	for _, want := range []string{"任务二", "任务三", "任务四"} {
		if !strings.Contains(last, want) {
			t.Fatalf("recovered turn missing undelivered message %q:\n%.800s", want, last)
		}
	}
}

func TestColdWakeRebuildsSessionWithWorkspaceContext(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	st, sched, _ := setupContextLayerTest(t, rt)

	repoDir := t.TempDir()
	runGitCmd := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Tester",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Tester",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, string(out))
		}
		return strings.TrimSpace(string(out))
	}
	runGitCmd(repoDir, "init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("init\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitCmd(repoDir, "add", "README.md")
	runGitCmd(repoDir, "commit", "-m", "initial")

	if err := os.WriteFile(filepath.Join(repoDir, "work.txt"), []byte("step1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGitCmd(repoDir, "add", "work.txt")
	runGitCmd(repoDir, "commit", "-m", "feat: cold wake checkpoint")
	if err := os.MkdirAll(filepath.Join(repoDir, workspace.InboxDirName), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, workspace.InboxDirName, "PLAN.md"), []byte("- [x] step1\n- [ ] step2\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-cw",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-cw",
		Title:           "cold-wake",
		WorkspacePath:   repoDir,
		WorkspaceType:   "worktree",
		BranchName:      "main",
		BaseRef:         "HEAD~1",
		NodeID:          "local",
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}

	curNow := time.Unix(1700000000, 0)
	sched.nowFn = func() time.Time { return curNow }

	send := func(text string) {
		t.Helper()
		if err := sched.HandleHumanMessage(ctx, "th-cw", text, fmt.Sprintf("cw-%d", time.Now().UnixNano())); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-cw")
	}

	send("@执行者 第一轮")
	curNow = curNow.Add(5 * time.Minute)
	send("@执行者 缓存内第二轮")
	curNow = curNow.Add(16 * time.Minute)
	send("@执行者 过窗后第三轮")

	runs, err := st.ListRuns(ctx, "th-cw", 10)
	if err != nil {
		t.Fatal(err)
	}
	sort.Slice(runs, func(i, j int) bool { return runs[i].TriggerMsgID < runs[j].TriggerMsgID })
	if len(runs) != 3 {
		t.Fatalf("expected 3 runs, got %d", len(runs))
	}
	if runs[0].Metrics.RebuildReason != "new_session" {
		t.Fatalf("run 0 rebuildReason=%q want new_session", runs[0].Metrics.RebuildReason)
	}
	if runs[1].Metrics.RebuildReason != "" {
		t.Fatalf("run 1 rebuildReason=%q want incremental", runs[1].Metrics.RebuildReason)
	}
	if runs[2].Metrics.RebuildReason != "cold_wake" {
		t.Fatalf("run 2 rebuildReason=%q want cold_wake", runs[2].Metrics.RebuildReason)
	}

	ensured, resumed, _, turns := rt.snapshot()
	if ensured != 2 || resumed != 1 {
		t.Fatalf("ensured=%d resumed=%d, want 2 / 1", ensured, resumed)
	}
	coldPrompt := turns[2].prompt
	for _, want := range []string{"工作区快照", "cold wake checkpoint", "work.txt", "PLAN.md", "[ ] step2", "缓存窗口"} {
		if !strings.Contains(coldPrompt, want) {
			t.Fatalf("cold_wake prompt missing %q:\n%s", want, coldPrompt)
		}
	}

	sess, err := st.GetSession(ctx, "executor", "th-cw")
	if err != nil {
		t.Fatal(err)
	}
	if sess.Turns != 1 {
		t.Fatalf("expected sess.Turns reset to 1 after cold_wake, got %d", sess.Turns)
	}

	// Setting session_cold_wake_min=0 disables time-based rebuilds.
	if err := st.SetSetting(ctx, "session_cold_wake_min", "0"); err != nil {
		t.Fatal(err)
	}
	curNow = curNow.Add(2 * time.Hour)
	send("@执行者 禁用后第四轮")
	runs, _ = st.ListRuns(ctx, "th-cw", 10)
	sort.Slice(runs, func(i, j int) bool { return runs[i].TriggerMsgID < runs[j].TriggerMsgID })
	if runs[3].Metrics.RebuildReason != "" {
		t.Fatalf("expected incremental after disabling cold_wake, got %q", runs[3].Metrics.RebuildReason)
	}
}

func TestTurnCapRebuildsSession(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "session_max_turns", "2"); err != nil {
		t.Fatal(err)
	}

	send := func(text string) {
		t.Helper()
		if err := sched.HandleHumanMessage(ctx, "th-1", text, fmt.Sprintf("tc-%d", time.Now().UnixNano())); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-1")
	}

	send("@执行者 第1轮")
	send("@执行者 第2轮")
	send("@执行者 第3轮")

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	sort.Slice(runs, func(i, j int) bool { return runs[i].TriggerMsgID < runs[j].TriggerMsgID })
	if len(runs) != 3 {
		t.Fatalf("expected 3 runs, got %d", len(runs))
	}
	if runs[0].Metrics.RebuildReason != "new_session" || runs[1].Metrics.RebuildReason != "" || runs[2].Metrics.RebuildReason != "turn_cap" {
		t.Fatalf("unexpected rebuild reasons: %q, %q, %q", runs[0].Metrics.RebuildReason, runs[1].Metrics.RebuildReason, runs[2].Metrics.RebuildReason)
	}
	sess, err := st.GetSession(ctx, "executor", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if sess.Turns != 1 {
		t.Fatalf("expected sess.Turns=1 after turn_cap rebuild, got %d", sess.Turns)
	}
}
