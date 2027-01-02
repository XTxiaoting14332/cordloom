package scheduler

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workflow"
	"cordloom/internal/workspace"
)

type recordedEvent struct {
	kind    string
	agent   string
	model   string
	content string
	badge   string
}

type fakeMessenger struct {
	mu     sync.Mutex
	events []recordedEvent
	seq    int
}

func (f *fakeMessenger) SendProgress(_ context.Context, _ store.Thread, a store.Agent, text string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	f.events = append(f.events, recordedEvent{kind: "progress", agent: a.Name, model: a.Model, content: text})
	return fmt.Sprintf("prog-%d", f.seq), nil
}
func (f *fakeMessenger) EditProgress(_ context.Context, _ store.Thread, _ store.Agent, _, _ string) error {
	return nil
}
func (f *fakeMessenger) DeleteProgress(_ context.Context, _ store.Thread, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, recordedEvent{kind: "delete_progress"})
	return nil
}
func (f *fakeMessenger) SendAgentSpeech(_ context.Context, _ store.Thread, a store.Agent, clean, badge string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seq++
	f.events = append(f.events, recordedEvent{kind: "speech", agent: a.Name, model: a.Model, content: clean, badge: badge})
	return fmt.Sprintf("speech-%d", f.seq), nil
}
func (f *fakeMessenger) SendSystemMessage(_ context.Context, _ store.Thread, text string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, recordedEvent{kind: "system", content: text})
	return nil
}
func (f *fakeMessenger) hasSystem(substr string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, e := range f.events {
		if e.kind == "system" && strings.Contains(e.content, substr) {
			return true
		}
	}
	return false
}

func (f *fakeMessenger) countSystem(substr string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, e := range f.events {
		if e.kind == "system" && strings.Contains(e.content, substr) {
			count++
		}
	}
	return count
}

// countSystemExcept counts system events containing substr but not except.
// Used to exclude the node-reconnect reminder, which legitimately mentions
// outcome_unknown without being a freeze notice.
func (f *fakeMessenger) countSystemExcept(substr, except string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, e := range f.events {
		if e.kind == "system" && strings.Contains(e.content, substr) && !strings.Contains(e.content, except) {
			count++
		}
	}
	return count
}
func (f *fakeMessenger) speeches() []recordedEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []recordedEvent
	for _, e := range f.events {
		if e.kind == "speech" {
			out = append(out, e)
		}
	}
	return out
}

func setupSchedulerTest(t *testing.T, handler runtime.MockHandler) (*store.Store, *Scheduler, *fakeMessenger, *runtime.MockRuntime) {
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
		SeedChannels: []config.SeedChannel{
			{DiscordChannelID: "dc-1", Name: "dev"},
		},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-1",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-1",
		Title:           "task",
		WorkspacePath:   t.TempDir(),
		WorkspaceType:   "empty",
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}

	mockRT := runtime.NewMockRuntime(handler)
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": mockRT}, coord, fm, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	return st, sched, fm, mockRT
}

func waitIdle(t *testing.T, sched *Scheduler, threadID string) {
	t.Helper()
	isBusy := func() bool {
		sched.mu.Lock()
		defer sched.mu.Unlock()
		tc := sched.threads[threadID]
		return tc != nil && (tc.running || tc.humanPending || tc.pendingChain != nil)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		for isBusy() {
			if !time.Now().Before(deadline) {
				t.Fatalf("thread %s did not become idle in time", threadID)
			}
			time.Sleep(15 * time.Millisecond)
		}
		// Progress cleanup runs asynchronously on send loops tracked by
		// progressWG; wait for it so messenger event assertions stay deterministic.
		progressDone := make(chan struct{})
		go func() {
			sched.progressWG.Wait()
			close(progressDone)
		}()
		rem := time.Until(deadline)
		if rem <= 0 {
			rem = time.Millisecond
		}
		select {
		case <-progressDone:
		case <-time.After(rem):
			t.Fatal("progress cleanup did not finish in time")
		}
		if !isBusy() {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("thread %s did not become idle in time", threadID)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestReviewLoopRepairSelfHandoffAndBudget(t *testing.T) {
	ctx := context.Background()
	var step int
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		if strings.Contains(prompt, "缺少合法动作块") {
			return "```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"repair\"}\n```", nil
		}
		step++
		switch {
		case agent.ID == "planner" && step == 1:
			// First reply misses action block -> triggers repair -> hands off to executor
			return "已拆解任务，交给执行者。", nil
		case agent.ID == "executor":
			return "代码已写完。\n```action\n{\"action\":\"handoff\",\"to\":\"审查者\",\"summary\":\"请审查\"}\n```", nil
		case agent.ID == "reviewer":
			return "测试通过。\n```action\n{\"action\":\"handoff\",\"to\":\"规划者\",\"summary\":\"审查通过\"}\n```", nil
		default:
			return "全部完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
		}
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "实现一个功能", "m-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" || th.TurnsUsed != 4 {
		t.Fatalf("expected thread done with 4 turns, got status=%s turns=%d", th.Status, th.TurnsUsed)
	}
	runs, _ := st.ListRuns(ctx, "th-1", 20)
	var repairFound bool
	for _, r := range runs {
		if r.IsRepair {
			repairFound = true
		}
	}
	if !repairFound {
		t.Fatalf("expected a repair run recorded")
	}
	if len(fm.speeches()) != 4 {
		t.Fatalf("expected 4 speeches (repair hidden), got %d", len(fm.speeches()))
	}
}

func TestHumanPreemptionMergesAndOverridesReport(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	release := make(chan struct{})

	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			close(started)
			<-release
			// Even though planner outputs report, human interruption must preempt it!
			return "我本来准备 report 了\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
		}
		return "执行者已按新指示完成。\n```action\n{\"action\":\"ask\",\"summary\":\"确认\"}\n```", nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "开始任务", "m-10"); err != nil {
		t.Fatal(err)
	}
	<-started

	// Send two consecutive human interruptions: first mentions @执行者, second has no mention
	_ = sched.HandleHumanMessage(ctx, "th-1", "@执行者 先改 A", "m-11")
	_ = sched.HandleHumanMessage(ctx, "th-1", "顺便加单测", "m-12")
	close(release)

	waitIdle(t, sched, "th-1")

	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "waiting_human" {
		t.Fatalf("expected executor ask -> waiting_human, got %s", th.Status)
	}
	if !fm.hasSystem("已收到，本回合结束后优先处理") {
		t.Fatalf("expected preemption notice")
	}
	sp := fm.speeches()
	if len(sp) != 2 || sp[1].agent != "执行者" {
		t.Fatalf("expected second speech from 执行者, got %+v", sp)
	}
}

func TestHumanPreemptionSameAgentPromptIncludesQueuedMessage(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	release := make(chan struct{})
	var mu sync.Mutex
	var calls int
	var followupPrompts []string

	_, sched, _, _ := setupSchedulerTest(t, func(tCtx context.Context, agent store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		if agent.ID != "planner" {
			return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
		}
		mu.Lock()
		calls++
		call := calls
		mu.Unlock()
		if call == 1 {
			close(started)
			select {
			case <-release:
			case <-tCtx.Done():
				return "", tCtx.Err()
			}
			return "先继续处理。\n```action\n{\"action\":\"continue\",\"summary\":\"continue\"}\n```", nil
		}
		mu.Lock()
		followupPrompts = append(followupPrompts, prompt)
		mu.Unlock()
		return "已按补充要求完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "开始任务", "m-same-1"); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := sched.HandleHumanMessage(ctx, "th-1", "补充：必须使用缓存", "m-same-2"); err != nil {
		t.Fatal(err)
	}
	close(release)
	waitIdle(t, sched, "th-1")

	mu.Lock()
	defer mu.Unlock()
	if len(followupPrompts) == 0 {
		t.Fatalf("expected a followup planner turn")
	}
	if !strings.Contains(followupPrompts[0], "补充：必须使用缓存") {
		t.Fatalf("expected queued human message in followup prompt, got %q", followupPrompts[0])
	}
}

func TestStopDoesNotStartPendingHumanFollowup(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	var mu sync.Mutex
	var calls int

	_, sched, _, _ := setupSchedulerTest(t, func(tCtx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			mu.Lock()
			calls++
			first := calls == 1
			mu.Unlock()
			if first {
				close(started)
			}
			<-tCtx.Done()
			return "", tCtx.Err()
		}
		return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "开始任务", "m-stop-1"); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := sched.HandleHumanMessage(ctx, "th-1", "停止前补发的指令", "m-stop-2"); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "!stop", "m-stop-3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if calls != 1 {
		t.Fatalf("expected !stop to suppress pending followup, got %d planner calls", calls)
	}
}

func TestStartPendingHumanFollowupDeliversPostCompletionMessage(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var calls int
	var followupPrompts []string

	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			mu.Lock()
			calls++
			if calls > 1 {
				followupPrompts = append(followupPrompts, prompt)
			}
			mu.Unlock()
		}
		return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "开始任务", "m-post-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID:   "th-1",
		AuthorType: "human",
		AuthorID:   "human",
		Kind:       "speech",
		Content:    "窗口期补发的指令",
	}); err != nil {
		t.Fatal(err)
	}
	sess, err := st.GetSession(ctx, "planner", "th-1")
	if err != nil {
		t.Fatal(err)
	}
	sched.startPendingHumanFollowup("th-1", sess.LastSeenMsgID)
	waitIdle(t, sched, "th-1")

	mu.Lock()
	defer mu.Unlock()
	if len(followupPrompts) == 0 {
		t.Fatalf("expected pending human followup to start a planner turn")
	}
	if !strings.Contains(followupPrompts[0], "窗口期补发的指令") {
		t.Fatalf("expected post-completion message in followup prompt, got %q", followupPrompts[0])
	}
}

func TestConsecutiveLimitAndPromptHashRebuild(t *testing.T) {
	ctx := context.Background()
	var seenSysPrompts []string
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, initPrompt, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "executor" {
			return "继续\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"self\"}\n```", nil
		}
		seenSysPrompts = append(seenSysPrompts, initPrompt)
		return "规划者收尾\n```action\n{\"action\":\"report\",\"summary\":\"ok\"}\n```", nil
	})

	// Trigger executor directly; self-handoff loop must stop at 4 and fall back to planner.
	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 自循环测试", "m-20"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if !fm.hasSystem("连续运行已达上限") {
		t.Fatalf("expected consecutive limit notice")
	}

	// Update planner role_prompt in DB -> next human message must rebuild session with new system prompt.
	p, _ := st.GetAgent(ctx, "planner")
	p.RolePrompt = "新版超级规划者"
	_ = st.UpdateAgent(ctx, p)
	_ = sched.HandleHumanMessage(ctx, "th-1", "@规划者 再来一次", "m-21")
	waitIdle(t, sched, "th-1")

	if len(seenSysPrompts) < 2 || !strings.Contains(seenSysPrompts[len(seenSysPrompts)-1], "新版超级规划者") {
		t.Fatalf("expected prompt_hash mismatch to rebuild session with updated prompt, got %+v", seenSysPrompts)
	}
}

func TestStopResetAndAuthCircuitBreaker(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	st, sched, fm, _ := setupSchedulerTest(t, func(tCtx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "executor" {
			return "", fmt.Errorf("%w: token expired", runtime.ErrAuthRequired)
		}
		close(started)
		<-tCtx.Done()
		return "", tCtx.Err()
	})

	_ = sched.HandleHumanMessage(ctx, "th-1", "阻塞运行", "m-30")
	<-started

	// !reset while running must stop first then advance reset_seq
	if err := sched.HandleHumanMessage(ctx, "th-1", "!reset", "m-31"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	th, _ := st.GetThread(ctx, "th-1")
	if th.ResetSeq == 0 {
		t.Fatalf("expected reset_seq > 0 after !reset")
	}

	// Auth error alert sent once, not spammed twice
	_ = sched.HandleHumanMessage(ctx, "th-1", "@执行者 触发认证错误1", "m-32")
	waitIdle(t, sched, "th-1")
	_ = sched.HandleHumanMessage(ctx, "th-1", "@执行者 触发认证错误2", "m-33")
	waitIdle(t, sched, "th-1")

	authAlerts := 0
	fm.mu.Lock()
	for _, e := range fm.events {
		if e.kind == "system" && strings.Contains(e.content, "登录已过期") {
			authAlerts++
		}
	}
	fm.mu.Unlock()
	if authAlerts != 1 {
		t.Fatalf("expected exactly 1 deduplicated auth alert, got %d", authAlerts)
	}
	if health := sched.AuthHealth(); health["mock"] == "" {
		t.Fatalf("expected AuthHealth to report mock auth error")
	}
}

func TestRememberHandoffDiffAndReportReview(t *testing.T) {
	ctx := context.Background()
	repo := t.TempDir()
	for _, c := range [][]string{
		{"git", "init", "-b", "main"},
		{"git", "config", "user.email", "t@example.com"},
		{"git", "config", "user.name", "Test"},
	} {
		cmd := exec.Command(c[0], c[1:]...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %v %s", c, err, out)
		}
	}
	_ = os.WriteFile(filepath.Join(repo, "main.go"), []byte("package main\n"), 0o644)
	for _, c := range [][]string{{"git", "add", "."}, {"git", "commit", "-m", "init"}} {
		cmd := exec.Command(c[0], c[1:]...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %v %s", c, err, out)
		}
	}

	wsRoot := t.TempDir()
	wsMgr := workspace.NewManager(wsRoot)
	prep, err := wsMgr.Prepare(ctx, "th-git", store.Channel{ID: "ch-1", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}

	var reviewerPrompt string
	var plannerInit string
	var plannerPrompt string
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, th store.Thread, initPrompt, prompt string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "main.go"), []byte("package main\n\nfunc Hello() {}\n"), 0o644)
			for _, c := range [][]string{{"git", "add", "main.go"}, {"git", "commit", "-m", "add hello"}} {
				cmd := exec.Command(c[0], c[1:]...)
				cmd.Dir = th.WorkspacePath
				if out, err := cmd.CombinedOutput(); err != nil {
					return "", fmt.Errorf("%v: %v %s", c, err, out)
				}
			}
			return "实现完毕。\n```action\n{\"action\":\"handoff\",\"to\":\"审查者\",\"summary\":\"请检查\"}\n```", nil
		case "reviewer":
			reviewerPrompt = prompt
			return "审查通过。\n```action\n{\"action\":\"handoff\",\"to\":\"规划者\",\"summary\":\"通过\"}\n```", nil
		default:
			plannerInit = initPrompt
			plannerPrompt = prompt
			return "已验收。\n```action\n{\"action\":\"report\",\"summary\":\"完成\"}\n```", nil
		}
	})
	sched.SetWorkspaceManager(wsMgr)
	sched.SetWebUIPublicURL("http://100.64.0.1:8787")

	_ = st.CreateThread(ctx, store.Thread{
		ID:              "th-git",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-git",
		Title:           "git task",
		WorkspacePath:   prep.WorkspacePath,
		WorkspaceType:   prep.WorkspaceType,
		BranchName:      prep.BranchName,
		BaseRef:         prep.BaseRef,
		Status:          "open",
		TurnBudget:      12,
	})

	// 1. Test !remember writes MEMORY.md
	if err := sched.HandleHumanMessage(ctx, "th-git", "!remember 提交前务必运行 go test -race", "m-100"); err != nil {
		t.Fatal(err)
	}
	if !fm.hasSystem("已写入频道长期记忆") {
		t.Fatalf("expected !remember confirmation")
	}

	// 2. Run executor -> reviewer -> planner(report)
	if err := sched.HandleHumanMessage(ctx, "th-git", "@执行者 新增 Hello 函数", "m-101"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-git")

	// Channel memory is a versioned dynamic layer: it must reach the turn
	// prompt as an injection, not the stable system prompt.
	if !strings.Contains(plannerPrompt, "提交前务必运行 go test -race") ||
		!strings.Contains(plannerPrompt, "频道长期记忆") {
		t.Fatalf("expected channel memory injected into turn prompt, got: %s", plannerPrompt)
	}
	if strings.Contains(plannerInit, "提交前务必运行 go test -race") {
		t.Fatalf("memory must not leak into the stable system prompt: %s", plannerInit)
	}
	if !strings.Contains(reviewerPrompt, "[系统交棒附注 - 工作区变更现状]") || !strings.Contains(reviewerPrompt, "main.go") {
		t.Fatalf("expected handoff git diff --stat injected into reviewer prompt, got: %s", reviewerPrompt)
	}
	if !fm.hasSystem("```diff") || !fm.hasSystem("http://100.64.0.1:8787/#diff/th-git") {
		t.Fatalf("expected inline diff block and WebUI diff URL on report")
	}
}

func TestBypassCommandToggleAndTurnMeta(t *testing.T) {
	ctx := context.Background()
	var sawBypass bool
	_, sched, fm, _ := setupSchedulerTest(t, func(runCtx context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		meta := runtime.TurnMetaFromContext(runCtx)
		if meta.IsBypass != nil {
			sawBypass = meta.IsBypass()
		}
		return "done\n```action\n{\"action\":\"report\",\"summary\":\"ok\"}\n```", nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "!bypass on", "m-b1"); err != nil {
		t.Fatal(err)
	}
	if !fm.hasSystem("已开启当前子区 **Bypass 免审批模式**") {
		t.Fatalf("expected bypass enabled system message")
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "!status", "m-b2"); err != nil {
		t.Fatal(err)
	}
	if !fm.hasSystem("Bypass: `开启`") {
		t.Fatalf("expected !status to show Bypass enabled")
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "run something", "m-b3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if !sawBypass {
		t.Fatalf("expected TurnMeta.IsBypass() to return true when !bypass on is active")
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "!bypass off", "m-b4"); err != nil {
		t.Fatal(err)
	}
	if !fm.hasSystem("已关闭当前子区 **Bypass 免审批模式**") {
		t.Fatalf("expected bypass disabled system message")
	}
}

func TestTurnBudgetResetAndDynamicSetting(t *testing.T) {
	ctx := context.Background()
	var calls int
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		calls++
		if calls <= 2 {
			if agent.ID == "planner" {
				return "转交执行者\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"step\"}\n```", nil
			}
			return "转交规划者\n```action\n{\"action\":\"handoff\",\"to\":\"规划者\",\"summary\":\"step\"}\n```", nil
		}
		return "继续完成\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	})

	// Lower global turn_budget to 2; existing thread th-1 (created with TurnBudget=12) should immediately use 2.
	if err := st.SetSettings(ctx, map[string]string{"turn_budget": "2"}); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "开始任务", "m-tb1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	if !fm.hasSystem("已达到轮次预算上限（2/2）") {
		t.Fatalf("expected budget limit message (2/2)")
	}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "waiting_human" || th.TurnsUsed != 2 {
		t.Fatalf("expected status=waiting_human turns=2, got status=%s turns=%d", th.Status, th.TurnsUsed)
	}

	// Simulate an older thread stuck in status='open' with turns_used == budget.
	if err := st.UpdateThreadStatus(ctx, "th-1", "open"); err != nil {
		t.Fatal(err)
	}
	// Raising global turn_budget should reflect immediately in !status.
	if err := st.SetSettings(ctx, map[string]string{"turn_budget": "24"}); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "!status", "m-tb2"); err != nil {
		t.Fatal(err)
	}
	if !fm.hasSystem("轮次: `2/24`") {
		t.Fatalf("expected !status to reflect updated global turn_budget 24")
	}

	// Lower back to 2 while status is still 'open' and turns_used is 2: sending human message must reset budget and run.
	if err := st.SetSettings(ctx, map[string]string{"turn_budget": "2"}); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "继续", "m-tb3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	if calls != 3 {
		t.Fatalf("expected human message to reset budget and execute turn 3, got calls=%d", calls)
	}
	th, _ = st.GetThread(ctx, "th-1")
	if th.Status != "done" || th.TurnsUsed != 1 {
		t.Fatalf("expected thread done with 1 turn after reset, got status=%s turns=%d", th.Status, th.TurnsUsed)
	}
}

func latestRunAgentID(t *testing.T, st *store.Store, threadID string) string {
	t.Helper()
	runs, err := st.ListRuns(context.Background(), threadID, 1)
	if err != nil || len(runs) == 0 {
		t.Fatalf("no runs for %s: %v", threadID, err)
	}
	return runs[0].AgentID
}

func reportHandler(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
	return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
}

func TestRoleMentionRoutesToMappedAgent(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, reportHandler)
	if err := st.UpsertAgentRole(ctx, store.AgentRole{RoleID: "111111111111111111", AgentID: "executor", GuildID: "g-1"}); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "<@&111111111111111111> 帮我实现一个功能", "m-role-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if got := latestRunAgentID(t, st, "th-1"); got != "executor" {
		t.Fatalf("expected executor run, got %s", got)
	}
}

func TestRoleMentionDisabledAgentFallsBackToDefault(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, reportHandler)
	ex, err := st.GetAgent(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	ex.Enabled = false
	if err := st.UpdateAgent(ctx, ex); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertAgentRole(ctx, store.AgentRole{RoleID: "222222222222222222", AgentID: "executor", GuildID: "g-1"}); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "<@&222222222222222222> 帮我实现一个功能", "m-role-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if got := latestRunAgentID(t, st, "th-1"); got != "planner" {
		t.Fatalf("expected fallback to default planner, got %s", got)
	}
}

func TestRoleMentionPrecedenceAndFallback(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, reportHandler)
	// Native role mention beats a text @mention in the same message.
	if err := st.UpsertAgentRole(ctx, store.AgentRole{RoleID: "333333333333333333", AgentID: "reviewer", GuildID: "g-1"}); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "<@&333333333333333333> @执行者 请审查", "m-role-3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if got := latestRunAgentID(t, st, "th-1"); got != "reviewer" {
		t.Fatalf("expected reviewer (role wins), got %s", got)
	}

	// Unmapped role falls back to text mention, then to channel default.
	if err := sched.HandleHumanMessage(ctx, "th-1", "<@&999999999999999999> @执行者 改一下", "m-role-4"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if got := latestRunAgentID(t, st, "th-1"); got != "executor" {
		t.Fatalf("expected executor via text mention fallback, got %s", got)
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "<@&999999999999999999> 普通任务", "m-role-5"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if got := latestRunAgentID(t, st, "th-1"); got != "planner" {
		t.Fatalf("expected default planner, got %s", got)
	}
}

func TestRoleMentionPreemptionPicksLastExplicit(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, reportHandler)
	if err := st.UpsertAgentRole(ctx, store.AgentRole{RoleID: "444444444444444444", AgentID: "executor", GuildID: "g-1"}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.InsertMessage(ctx, store.Message{ThreadID: "th-1", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "@规划者 先做 A", DiscordMsgID: "pm-1"}); err != nil {
		t.Fatal(err)
	}
	m2, _, err := st.InsertMessage(ctx, store.Message{ThreadID: "th-1", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "<@&444444444444444444> 改由执行者", DiscordMsgID: "pm-2"})
	if err != nil {
		t.Fatal(err)
	}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	enabled, err := st.ListAgents(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	agent, lastID, ok := sched.checkHumanPreemption(ctx, th, ch, enabled, enabled, 0)
	if !ok || agent.ID != "executor" {
		t.Fatalf("expected executor picked, got %q ok=%v", agent.ID, ok)
	}
	if lastID != m2.ID {
		t.Fatalf("expected last msg id %d, got %d", m2.ID, lastID)
	}
}

type stubModelReporter struct {
	runtime.Runtime
	model string
}

func (s stubModelReporter) ConfirmedModel(string) string { return s.model }

func TestAgentForDisplayPrefersConfirmedModel(t *testing.T) {
	ag := store.Agent{ID: "a1", Model: "cfg-model"}

	got := agentForDisplay(stubModelReporter{model: "confirmed-model"}, "sid", ag)
	if got.Model != "confirmed-model" {
		t.Fatalf("expected confirmed model, got %q", got.Model)
	}
	for _, placeholder := range []string{"", "  ", "default", "DEFAULT"} {
		got = agentForDisplay(stubModelReporter{model: placeholder}, "sid", ag)
		if got.Model != "cfg-model" {
			t.Fatalf("placeholder %q should keep configured model, got %q", placeholder, got.Model)
		}
	}
	got = agentForDisplay(runtime.NewMockRuntime(nil), "sid", ag)
	if got.Model != "cfg-model" {
		t.Fatalf("non-reporter runtime should keep configured model, got %q", got.Model)
	}
}

func TestSchedulerPassesConfirmedModelToMessenger(t *testing.T) {
	ctx := context.Background()
	_, sched, fm, mockRT := setupSchedulerTest(t, func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"ok\"}\n```", nil
	})
	sched.runtimes["mock"] = stubModelReporter{Runtime: mockRT, model: "confirmed-x"}

	if err := sched.HandleHumanMessage(ctx, "th-1", "做点事", "m-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	fm.mu.Lock()
	defer fm.mu.Unlock()
	var sawProgress, sawSpeech bool
	for _, e := range fm.events {
		if e.kind == "progress" && e.model == "confirmed-x" {
			sawProgress = true
		}
		if e.kind == "speech" && e.model == "confirmed-x" {
			sawSpeech = true
		}
		if (e.kind == "progress" || e.kind == "speech") && e.model != "confirmed-x" {
			t.Fatalf("unexpected model %q on %s event", e.model, e.kind)
		}
	}
	if !sawProgress || !sawSpeech {
		t.Fatalf("expected confirmed model on progress and speech events, events=%+v", fm.events)
	}
}

type switchingModelReporter struct {
	*runtime.MockRuntime
	mu     sync.Mutex
	models map[string]string
}

func (s *switchingModelReporter) EnsureSession(ctx context.Context, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	sid, err := s.MockRuntime.EnsureSession(ctx, agent, thread, initPrompt)
	if err == nil {
		s.mu.Lock()
		s.models[sid] = agent.Model
		s.mu.Unlock()
	}
	return sid, err
}

func (s *switchingModelReporter) ResumeSession(ctx context.Context, sessionID string, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	sid, err := s.MockRuntime.ResumeSession(ctx, sessionID, agent, thread, initPrompt)
	if err == nil {
		s.mu.Lock()
		s.models[sid] = agent.Model
		s.mu.Unlock()
	}
	return sid, err
}

func (s *switchingModelReporter) ConfirmedModel(sessionID string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.models[sessionID]
}

func TestSchedulerNextTurnReflectsSwitchedModel(t *testing.T) {
	ctx := context.Background()
	st, sched, fm, mockRT := setupSchedulerTest(t, func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return "回复。\n```action\n{\"action\":\"report\",\"summary\":\"ok\"}\n```", nil
	})
	sched.runtimes["mock"] = &switchingModelReporter{
		MockRuntime: mockRT,
		models:      make(map[string]string),
	}

	ag, err := st.GetAgent(ctx, "planner")
	if err != nil {
		t.Fatal(err)
	}
	ag.Model = "model-1"
	if err := st.UpdateAgent(ctx, ag); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "第一轮", "m-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	ag.Model = "model-2"
	if err := st.UpdateAgent(ctx, ag); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "第二轮", "m-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	fm.mu.Lock()
	defer fm.mu.Unlock()
	var turn1Prog, turn1Speech, turn2Prog, turn2Speech bool
	for _, e := range fm.events {
		switch {
		case e.kind == "progress" && e.model == "model-1":
			turn1Prog = true
		case e.kind == "speech" && e.model == "model-1":
			turn1Speech = true
		case e.kind == "progress" && e.model == "model-2":
			turn2Prog = true
		case e.kind == "speech" && e.model == "model-2":
			turn2Speech = true
		}
	}
	if !turn1Prog || !turn1Speech || !turn2Prog || !turn2Speech {
		t.Fatalf("expected turn1=model-1 and turn2=model-2 across progress/speech, events=%+v", fm.events)
	}
}

func setAgentRuntimeForTest(t *testing.T, st *store.Store, agentID, runtimeID string) {
	t.Helper()
	ag, err := st.GetAgent(context.Background(), agentID)
	if err != nil {
		t.Fatal(err)
	}
	ag.Runtime = runtimeID
	if err := st.UpdateAgent(context.Background(), ag); err != nil {
		t.Fatal(err)
	}
}

func TestNodeIsolationFiltersRosterAndBlocksExplicitMention(t *testing.T) {
	ctx := context.Background()
	var promptMu sync.Mutex
	var initPrompts []string
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, initPrompt, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			promptMu.Lock()
			initPrompts = append(initPrompts, initPrompt)
			promptMu.Unlock()
		}
		return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	})
	setAgentRuntimeForTest(t, st, "reviewer", "remote-only")

	if err := sched.HandleHumanMessage(ctx, "th-1", "普通任务", "m-iso-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	promptMu.Lock()
	gotPrompt := strings.Join(initPrompts, "\n")
	promptMu.Unlock()
	if strings.Contains(gotPrompt, "审查者（@reviewer") || !strings.Contains(gotPrompt, "执行者（@executor") {
		t.Fatalf("roster was not filtered by node runtime availability: %s", gotPrompt)
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "@审查者 请检查", "m-iso-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 {
		t.Fatalf("expected explicit node-external mention not to start a run, got %d runs", len(runs))
	}
	if !fm.hasSystem("无法参与本 Thread") {
		t.Fatalf("expected node isolation system message, events=%+v", fm.events)
	}

	if err := st.UpsertAgentRole(ctx, store.AgentRole{RoleID: "444444444444444444", AgentID: "reviewer", GuildID: "g-1"}); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "<@&444444444444444444> 请检查", "m-iso-3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	runs, err = st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 {
		t.Fatalf("expected node-external role mention not to start a run, got %d runs", len(runs))
	}
}

func TestNodeIsolationRejectsHandoffOutsideNode(t *testing.T) {
	ctx := context.Background()
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			return "请审查。\n```action\n{\"action\":\"handoff\",\"to\":\"审查者\",\"summary\":\"请检查\"}\n```", nil
		}
		return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	})
	setAgentRuntimeForTest(t, st, "reviewer", "remote-only")

	if err := sched.HandleHumanMessage(ctx, "th-1", "实现功能", "m-iso-h1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 || runs[0].AgentID != "planner" {
		t.Fatalf("expected only the planner run, got %+v", runs)
	}
	if !fm.hasSystem("不在当前执行节点") {
		t.Fatalf("expected node-external handoff warning, events=%+v", fm.events)
	}
}

func TestNodeIsolationDefaultAgentCannotBypassRuntimeFilter(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, reportHandler)
	setAgentRuntimeForTest(t, st, "reviewer", "remote-only")
	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.DefaultAgentID = "reviewer"
	if err := st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "默认路由任务", "m-iso-d1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if got := latestRunAgentID(t, st, "th-1"); got != "planner" {
		t.Fatalf("expected fallback to node-local planner instead of node-external default, got %s", got)
	}
}

func startRemoteWorkerForSchedulerTest(t *testing.T, sched *Scheduler, localRT runtime.Runtime) {
	t.Helper()
	startRemoteWorkerForSchedulerTestRuntimes(t, sched, localRT, map[string]runtime.Runtime{
		"remote-mock": runtime.NewMockRuntime(reportHandler),
	})
}

func startRemoteWorkerForSchedulerTestRuntimes(t *testing.T, sched *Scheduler, localRT runtime.Runtime, workerRTs map[string]runtime.Runtime) {
	t.Helper()
	local := node.NewLocalNode(workspace.NewManager(t.TempDir()), map[string]runtime.Runtime{"mock": localRT})
	mgr := node.NewManagerWithAuth(local, nil, "tok", nil, nil)
	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	w, err := node.NewWorker(node.WorkerConfig{
		HubURL:        wsURL,
		Token:         "tok",
		NodeID:        "worker-x",
		WorkspaceRoot: filepath.Join(t.TempDir(), "worker-ws"),
		Runtimes:      workerRTs,
	})
	if err != nil {
		srv.Close()
		mgr.Shutdown()
		t.Fatal(err)
	}
	workerCtx, workerCancel := context.WithCancel(context.Background())
	workerDone := make(chan error, 1)
	go func() { workerDone <- w.Run(workerCtx) }()
	t.Cleanup(func() {
		workerCancel()
		select {
		case <-workerDone:
		case <-time.After(3 * time.Second):
		}
		srv.Close()
		mgr.Shutdown()
		w.Shutdown()
	})

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := mgr.Get("worker-x"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("remote worker did not come online")
		}
		time.Sleep(20 * time.Millisecond)
	}
	sched.SetNodeManager(mgr)
}

func TestNodeIsolationRemoteThreadRejectsLocalAgent(t *testing.T) {
	ctx := context.Background()
	st, sched, fm, mockRT := setupSchedulerTest(t, reportHandler)
	startRemoteWorkerForSchedulerTest(t, sched, mockRT)

	if err := st.CreateAgent(ctx, store.Agent{ID: "remote-agent", Name: "远端代理", Runtime: "remote-mock", Mode: "accept-edits", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateChannel(ctx, store.Channel{ID: "ch-remote", DiscordChannelID: "dc-remote", Name: "remote", DefaultAgentID: "remote-agent", NodeID: "worker-x", TurnBudget: 12}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-remote",
		ChannelID:       "ch-remote",
		DiscordThreadID: "dth-remote",
		Title:           "remote task",
		WorkspacePath:   t.TempDir(),
		WorkspaceType:   "empty",
		NodeID:          "worker-x",
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-remote", "远端普通任务", "m-iso-r1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-remote")
	if got := latestRunAgentID(t, st, "th-remote"); got != "remote-agent" {
		t.Fatalf("expected remote default agent to run on worker-x, got %s", got)
	}

	runsBefore, err := st.ListRuns(ctx, "th-remote", 10)
	if err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-remote", "@规划者 请接手", "m-iso-r2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-remote")
	runsAfter, err := st.ListRuns(ctx, "th-remote", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runsAfter) != len(runsBefore) {
		t.Fatalf("expected local agent mention not to start a remote-thread run, before=%d after=%d", len(runsBefore), len(runsAfter))
	}
	if !fm.hasSystem("无法参与本 Thread") {
		t.Fatalf("expected node isolation system message, events=%+v", fm.events)
	}
}

// TestBypassMidTurnPropagatesToRemoteWorker reproduces the reported bug:
// !bypass toggled while a remote turn is in flight must reach the worker's
// live permission state — the run_turn snapshot alone left high-risk
// commands prompting for approval after bypass was enabled.
func TestBypassMidTurnPropagatesToRemoteWorker(t *testing.T) {
	ctx := context.Background()
	st, sched, _, mockRT := setupSchedulerTest(t, reportHandler)

	type turnCtl struct {
		started chan struct{}
		release chan struct{}
	}
	ctls := make(chan turnCtl, 4)
	var mu sync.Mutex
	var samples []bool
	probeHandler := func(runCtx context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		meta := runtime.TurnMetaFromContext(runCtx)
		mu.Lock()
		samples = append(samples, meta.IsBypass != nil && meta.IsBypass())
		mu.Unlock()
		ctl := <-ctls
		close(ctl.started)
		select {
		case <-ctl.release:
		case <-runCtx.Done():
			return "", runCtx.Err()
		}
		mu.Lock()
		samples = append(samples, meta.IsBypass != nil && meta.IsBypass())
		mu.Unlock()
		return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	}
	startRemoteWorkerForSchedulerTestRuntimes(t, sched, mockRT, map[string]runtime.Runtime{
		"remote-probe": runtime.NewMockRuntime(probeHandler),
	})

	if err := st.CreateAgent(ctx, store.Agent{ID: "remote-agent", Name: "远端代理", Runtime: "remote-probe", Mode: "accept-edits", Enabled: true}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateChannel(ctx, store.Channel{ID: "ch-remote", DiscordChannelID: "dc-remote", Name: "remote", DefaultAgentID: "remote-agent", NodeID: "worker-x", TurnBudget: 12}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-remote",
		ChannelID:       "ch-remote",
		DiscordThreadID: "dth-remote",
		Title:           "remote bypass",
		WorkspacePath:   t.TempDir(),
		WorkspaceType:   "empty",
		NodeID:          "worker-x",
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}

	exec, err := sched.getNodeMgr().Get("worker-x")
	if err != nil {
		t.Fatal(err)
	}
	// A synchronous worker RPC flushes the bypass_sync frame: the response
	// can only arrive after earlier envelopes were processed in order.
	flushBypass := func() {
		t.Helper()
		if _, err := exec.InspectLocalPath(ctx, t.TempDir()); err != nil {
			t.Fatalf("bypass flush failed: %v", err)
		}
	}
	gotSamples := func() []bool {
		mu.Lock()
		defer mu.Unlock()
		return append([]bool(nil), samples...)
	}

	// Turn 1: bypass off at start; !bypass on mid-turn must flip the live
	// lookup — samples [snapshot=false, live=true].
	ctl1 := turnCtl{started: make(chan struct{}), release: make(chan struct{})}
	ctls <- ctl1
	if err := sched.HandleHumanMessage(ctx, "th-remote", "执行任务", "m-rb1"); err != nil {
		t.Fatal(err)
	}
	<-ctl1.started
	if err := sched.HandleHumanMessage(ctx, "th-remote", "!bypass on", "m-rb2"); err != nil {
		t.Fatal(err)
	}
	flushBypass()
	close(ctl1.release)
	waitIdle(t, sched, "th-remote")
	if got := gotSamples(); len(got) != 2 || got[0] || !got[1] {
		t.Fatalf("expected remote mid-turn bypass on [false,true], got %v", got)
	}

	// Turn 2: bypass on seeds the run_turn snapshot true; !bypass off
	// mid-turn must restore approval checks — samples [true,false].
	ctl2 := turnCtl{started: make(chan struct{}), release: make(chan struct{})}
	ctls <- ctl2
	if err := sched.HandleHumanMessage(ctx, "th-remote", "再来一轮", "m-rb3"); err != nil {
		t.Fatal(err)
	}
	<-ctl2.started
	if err := sched.HandleHumanMessage(ctx, "th-remote", "!bypass off", "m-rb4"); err != nil {
		t.Fatal(err)
	}
	flushBypass()
	close(ctl2.release)
	waitIdle(t, sched, "th-remote")
	if got := gotSamples(); len(got) != 4 || !got[2] || got[3] {
		t.Fatalf("expected remote mid-turn bypass off [true,false], got %v", got)
	}
}

func TestNodeIsolationExplicitMentionDoesNotPreemptRunningTurn(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	st, sched, fm, _ := setupSchedulerTest(t, func(tCtx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			once.Do(func() { close(started) })
			select {
			case <-release:
			case <-tCtx.Done():
				return "", tCtx.Err()
			}
		}
		return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	})
	setAgentRuntimeForTest(t, st, "reviewer", "remote-only")

	if err := sched.HandleHumanMessage(ctx, "th-1", "开始任务", "m-iso-p1"); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := sched.HandleHumanMessage(ctx, "th-1", "@审查者 请接手", "m-iso-p2"); err != nil {
		t.Fatal(err)
	}
	if !fm.hasSystem("无法参与本 Thread") {
		t.Fatalf("expected node isolation system message, events=%+v", fm.events)
	}
	if fm.hasSystem("已收到，本回合结束后优先处理") {
		t.Fatalf("node-external mention must not be queued as a followup, events=%+v", fm.events)
	}
	close(release)
	waitIdle(t, sched, "th-1")

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 || runs[0].AgentID != "planner" {
		t.Fatalf("expected only the original planner run, got %+v", runs)
	}
}

func gitOutputForSchedulerTest(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

func commitReportFileForSchedulerTest(t *testing.T, wsPath, name, content, message string) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(wsPath, name), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	gitOutputForSchedulerTest(t, wsPath, "add", name)
	gitOutputForSchedulerTest(t, wsPath, "-c", "user.name=Test", "-c", "user.email=t@example.com", "commit", "-m", message)
	return gitOutputForSchedulerTest(t, wsPath, "rev-parse", "--short", "HEAD")
}

func setupGitReportFixture(t *testing.T) (workspace.PrepareResult, string) {
	t.Helper()
	ctx := context.Background()
	repo := t.TempDir()
	for _, args := range [][]string{
		{"init", "-b", "main"},
		{"config", "user.email", "t@example.com"},
		{"config", "user.name", "Test"},
	} {
		gitOutputForSchedulerTest(t, repo, args...)
	}
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitOutputForSchedulerTest(t, repo, "add", "README.md")
	gitOutputForSchedulerTest(t, repo, "commit", "-m", "init")

	wsMgr := workspace.NewManager(t.TempDir())
	prep, err := wsMgr.Prepare(ctx, "th-report", store.Channel{ID: "ch-1", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = wsMgr.Cleanup(context.Background(), prep.WorkspacePath, prep.WorkspaceType)
	})
	sha := commitReportFileForSchedulerTest(t, prep.WorkspacePath, "report.txt", "report\n", "add report commit")
	return prep, sha
}

func createGitReportThread(t *testing.T, st *store.Store, prep workspace.PrepareResult) {
	t.Helper()
	if err := st.CreateThread(context.Background(), store.Thread{
		ID:              "th-report",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-report",
		Title:           "git report",
		WorkspacePath:   prep.WorkspacePath,
		WorkspaceType:   prep.WorkspaceType,
		BranchName:      prep.BranchName,
		BaseRef:         prep.BaseRef,
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}
}

func reportAction(text string) string {
	return text + "\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```"
}

func TestGitReportSummaryDeduplicatesByHead(t *testing.T) {
	ctx := context.Background()
	prep, _ := setupGitReportFixture(t)
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return reportAction("完成。"), nil
	})
	createGitReportThread(t, st, prep)

	if err := sched.HandleHumanMessage(ctx, "th-report", "第一轮", "m-report-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-report")
	if got := fm.countSystem("**提交记录**"); got != 1 {
		t.Fatalf("expected one commit summary after first report, got %d", got)
	}

	if err := sched.HandleHumanMessage(ctx, "th-report", "第二轮", "m-report-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-report")
	if got := fm.countSystem("**提交记录**"); got != 1 {
		t.Fatalf("expected same HEAD report not to resend commit summary, got %d", got)
	}

	commitReportFileForSchedulerTest(t, prep.WorkspacePath, "report-2.txt", "more\n", "add second report commit")
	if err := sched.HandleHumanMessage(ctx, "th-report", "第三轮", "m-report-3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-report")
	if got := fm.countSystem("**提交记录**"); got != 2 {
		t.Fatalf("expected new HEAD to send commit summary again, got %d", got)
	}
}

func TestGitReportSkipsCommitsAlreadyInAgentReport(t *testing.T) {
	ctx := context.Background()
	prep, firstSHA := setupGitReportFixture(t)
	var callMu sync.Mutex
	calls := 0
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		callMu.Lock()
		calls++
		call := calls
		callMu.Unlock()
		if call == 1 {
			return reportAction(fmt.Sprintf("已提交 %s。", firstSHA)), nil
		}
		return reportAction("完成。"), nil
	})
	createGitReportThread(t, st, prep)

	if err := sched.HandleHumanMessage(ctx, "th-report", "第一轮", "m-cover-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-report")
	if got := fm.countSystem("**提交记录**"); got != 0 {
		t.Fatalf("expected agent-covered commits not to be repeated by system, got %d", got)
	}
	if got := fm.countSystem("**变更统计**"); got != 1 {
		t.Fatalf("expected non-commit diff summary to remain, got %d", got)
	}

	if err := sched.HandleHumanMessage(ctx, "th-report", "第二轮", "m-cover-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-report")
	if got := fm.countSystem("**变更统计**"); got != 1 {
		t.Fatalf("expected same HEAD not to resend any git summary, got %d", got)
	}

	commitReportFileForSchedulerTest(t, prep.WorkspacePath, "report-2.txt", "more\n", "add second report commit")
	if err := sched.HandleHumanMessage(ctx, "th-report", "第三轮", "m-cover-3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-report")
	if got := fm.countSystem("**提交记录**"); got != 1 {
		t.Fatalf("expected uncovered new HEAD to send commit summary, got %d", got)
	}
}

func TestTurnPromptsIncludeAgentIdentity(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	turnPrompts := map[string][]string{}
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, turnPrompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		turnPrompts[agent.ID] = append(turnPrompts[agent.ID], turnPrompt)
		mu.Unlock()
		if agent.ID == "planner" {
			return "交给执行者。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"实现\"}\n```", nil
		}
		return reportAction("完成。"), nil
	})
	_ = st

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开始", "m-id-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if err := sched.HandleHumanMessage(ctx, "th-1", "再来一轮", "m-id-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	mu.Lock()
	defer mu.Unlock()
	plannerPrompts := turnPrompts["planner"]
	if len(plannerPrompts) < 2 {
		t.Fatalf("expected rebuild and incremental planner prompts, got %d", len(plannerPrompts))
	}
	for i, p := range plannerPrompts {
		if !strings.Contains(p, "[系统: 你是「规划者」（@planner）。职责：负责理解人类需求") {
			t.Fatalf("planner prompt %d missing identity line: %s", i, p)
		}
	}
	executorPrompts := turnPrompts["executor"]
	if len(executorPrompts) == 0 || !strings.Contains(executorPrompts[0], "[系统: 你是「执行者」（@executor）。职责：负责按规划方案") {
		t.Fatalf("executor prompt missing identity line: %+v", executorPrompts)
	}
}

func TestRepairPromptIncludesAgentIdentity(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var repairPrompt string
	_, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, turnPrompt string, _ func(runtime.Event)) (string, error) {
		if strings.Contains(turnPrompt, "缺少合法动作块") {
			mu.Lock()
			repairPrompt = turnPrompt
			mu.Unlock()
			return reportAction("已补动作。"), nil
		}
		return "我先检查。", nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "检查一下", "m-id-repair"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(repairPrompt, "缺少合法动作块") {
		t.Fatalf("expected repair prompt to be captured, got %q", repairPrompt)
	}
	if !strings.Contains(repairPrompt, "[系统: 你是「规划者」（@planner）。职责：负责理解人类需求") {
		t.Fatalf("repair prompt missing identity line: %s", repairPrompt)
	}
}

func TestHandoffBatchLifecycleAndAcceptance(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	prompts := map[string][]string{}
	calls := map[string]int{}
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, turnPrompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		prompts[agent.ID] = append(prompts[agent.ID], turnPrompt)
		calls[agent.ID]++
		n := calls[agent.ID]
		mu.Unlock()
		switch {
		case agent.ID == "planner" && n == 1:
			return "下发批次一。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"做批次一\",\"batch\":{\"goal\":\"实现批次交接\",\"scope\":\"internal/scheduler\",\"acceptance\":\"go test ./internal/scheduler\",\"progress\":\"已拆解为两批\"}}\n```", nil
		case agent.ID == "executor":
			return "第一批完成。\n```action\n{\"action\":\"handoff\",\"to\":\"审查者\",\"summary\":\"请审查\",\"batch\":{\"progress\":\"步骤1完成，已提交abc123\"}}\n```", nil
		case agent.ID == "reviewer":
			return reportAction("审查通过。"), nil
		case agent.ID == "planner" && n == 2:
			return "验收通过。\n```action\n{\"action\":\"report\",\"summary\":\"批次一验收\",\"batch\":{\"status\":\"done\"}}\n```", nil
		default:
			return reportAction("ok"), nil
		}
	})
	_ = st

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开始批次一", "m-b1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	batch, err := st.ActiveThreadBatch(ctx, "th-1")
	if err != nil {
		t.Fatalf("expected active batch: %v", err)
	}
	if batch.Goal != "实现批次交接" || batch.Scope != "internal/scheduler" ||
		batch.Acceptance != "go test ./internal/scheduler" || batch.OwnerAgentID != "executor" ||
		batch.Progress != "步骤1完成，已提交abc123" {
		t.Fatalf("batch fields mismatch: %+v", batch)
	}

	mu.Lock()
	execPrompt := prompts["executor"][0]
	revPrompt := prompts["reviewer"][0]
	mu.Unlock()
	for _, want := range []string{"当前批次「实现批次交接」", "负责人：执行者", "范围：internal/scheduler", "验收：go test ./internal/scheduler", "最近进度：已拆解为两批"} {
		if !strings.Contains(execPrompt, want) {
			t.Fatalf("executor prompt missing %q:\n%s", want, execPrompt)
		}
	}
	if !strings.Contains(revPrompt, "最近进度：步骤1完成，已提交abc123") {
		t.Fatalf("reviewer prompt missing updated progress:\n%s", revPrompt)
	}

	// Runs started after batch creation carry batch_id; the planner run that
	// created the batch predates it and stays unbatched.
	runs, err := st.ListRunsByBatch(ctx, batch.ID, 20)
	if err != nil || len(runs) != 2 {
		t.Fatalf("expected 2 batched runs, got %+v err=%v", runs, err)
	}
	for _, r := range runs {
		if r.BatchID != batch.ID {
			t.Fatalf("run missing batch link: %+v", r)
		}
	}
	allRuns, err := st.ListRuns(ctx, "th-1", 20)
	if err != nil {
		t.Fatal(err)
	}
	var plannerRun *store.Run
	for i := range allRuns {
		if allRuns[i].AgentID == "planner" {
			plannerRun = &allRuns[i]
		}
	}
	if plannerRun == nil || plannerRun.BatchID != "" {
		t.Fatalf("planner run should predate batch, got %+v", plannerRun)
	}

	// Reviewer report without batch fields keeps the batch active.
	got, _ := st.GetThreadBatch(ctx, batch.ID)
	if got.Status != "active" {
		t.Fatalf("plain report must not close batch, got %q", got.Status)
	}

	// Planner accepts with explicit status=done.
	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 验收批次一", "m-b2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if _, err := st.ActiveThreadBatch(ctx, "th-1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected batch closed, got %v", err)
	}
	got, _ = st.GetThreadBatch(ctx, batch.ID)
	if got.Status != "done" {
		t.Fatalf("expected batch done, got %q", got.Status)
	}

	// Next turn: no batch context injected, new run unbatched.
	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 再来一轮", "m-b3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	mu.Lock()
	lastPlannerPrompt := prompts["planner"][len(prompts["planner"])-1]
	mu.Unlock()
	if strings.Contains(lastPlannerPrompt, "当前批次") {
		t.Fatalf("prompt should not contain closed batch:\n%s", lastPlannerPrompt)
	}
	allRuns, _ = st.ListRuns(ctx, "th-1", 5)
	if len(allRuns) == 0 || allRuns[0].BatchID != "" {
		t.Fatalf("expected newest run unbatched, got %+v", allRuns)
	}
}

func TestNewBatchCancelsPrevious(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			return "批次二。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"批次二\",\"batch\":{\"goal\":\"第二批\"}}\n```", nil
		}
		return reportAction("ok"), nil
	})

	// Seed an existing active batch, then let planner open a new one.
	if err := st.CreateThreadBatch(ctx, store.ThreadBatch{
		ID: "batch-old", ThreadID: "th-1", Goal: "旧批次", OwnerAgentID: "executor",
	}); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开批次二", "m-nb"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	old, err := st.GetThreadBatch(ctx, "batch-old")
	if err != nil || old.Status != "cancelled" {
		t.Fatalf("expected old batch cancelled, got %+v err=%v", old, err)
	}
	act, err := st.ActiveThreadBatch(ctx, "th-1")
	if err != nil || act.Goal != "第二批" || act.OwnerAgentID != "executor" {
		t.Fatalf("expected new active batch, got %+v err=%v", act, err)
	}
}

func TestResetCancelsActiveBatch(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	plannerCalls := 0
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID != "planner" {
			return reportAction("ok"), nil
		}
		mu.Lock()
		plannerCalls++
		n := plannerCalls
		mu.Unlock()
		if n == 1 {
			return "批次。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"批次\",\"batch\":{\"goal\":\"将被重置取消\"}}\n```", nil
		}
		return reportAction("ok"), nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 批次", "m-rb"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	batch, err := st.ActiveThreadBatch(ctx, "th-1")
	if err != nil {
		t.Fatalf("expected active batch before reset: %v", err)
	}

	if err := sched.ResetThread(ctx, "th-1"); err != nil {
		t.Fatalf("reset: %v", err)
	}
	if _, err := st.ActiveThreadBatch(ctx, "th-1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected no active batch after reset, got %v", err)
	}
	got, _ := st.GetThreadBatch(ctx, batch.ID)
	if got.Status != "cancelled" {
		t.Fatalf("expected batch cancelled after reset, got %q", got.Status)
	}

	// Post-reset run must not be tagged with the cancelled batch.
	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 重置后继续", "m-rb2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	runs, _ := st.ListRuns(ctx, "th-1", 5)
	if len(runs) == 0 || runs[0].BatchID != "" {
		t.Fatalf("expected post-reset run unbatched, got %+v", runs)
	}
}

func TestRunRecordWrittenBeforeRuntimeTurn(t *testing.T) {
	ctx := context.Background()
	var st *store.Store
	var sched *Scheduler
	var mu sync.Mutex
	calls := map[string]int{}
	type runObs struct {
		found   bool
		runID   string
		batchID string
	}
	var obs runObs
	st, sched, _, _ = setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		calls[agent.ID]++
		n := calls[agent.ID]
		mu.Unlock()
		if agent.ID == "planner" && n == 1 {
			return "批次。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"批次\",\"batch\":{\"goal\":\"运行记录先行\"}}\n```", nil
		}
		if agent.ID == "executor" && n == 2 {
			// Second executor turn: the in-flight run must already be recorded.
			runs, err := st.ListRuns(ctx, "th-1", 20)
			if err == nil {
				for _, r := range runs {
					if r.AgentID == "executor" && r.Status == "running" {
						mu.Lock()
						obs = runObs{found: true, runID: r.ID, batchID: r.BatchID}
						mu.Unlock()
					}
				}
			}
			return reportAction("完成。"), nil
		}
		if agent.ID == "executor" {
			return "继续。\n```action\n{\"action\":\"continue\",\"summary\":\"下一步\"}\n```", nil
		}
		return reportAction("ok"), nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开批次", "m-rr"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	mu.Lock()
	defer mu.Unlock()
	if !obs.found {
		t.Fatal("expected a running executor run visible inside its own turn")
	}
	batch, err := st.ActiveThreadBatch(ctx, "th-1")
	if err != nil {
		t.Fatalf("batch: %v", err)
	}
	if obs.batchID != batch.ID {
		t.Fatalf("in-flight run batch_id = %q, want %q", obs.batchID, batch.ID)
	}
	done, err := st.GetRun(ctx, obs.runID)
	if err != nil || done.Status != "done" || done.BatchID != batch.ID {
		t.Fatalf("completed run lost batch link: %+v err=%v", done, err)
	}
}

func TestRunRecordFailureAbortsBeforeRuntime(t *testing.T) {
	ctx := context.Background()
	turnCalled := false
	st, sched, _, mockRT := setupSchedulerTest(t, func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		turnCalled = true
		return "x", nil
	})

	agent := store.Agent{ID: "executor", Name: "执行者", Runtime: "mock"}
	th := store.Thread{ID: "th-1", ChannelID: "ch-1", NodeID: store.DefaultNodeID}
	sid, err := mockRT.EnsureSession(ctx, agent, th, "")
	if err != nil {
		t.Fatal(err)
	}
	// Close the DB so CreateRun fails; the runtime turn must never start.
	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}
	_, _, _, _, _, err = sched.runRuntimeWithProgress(ctx, &threadCtrl{}, th, agent, mockRT, sid, "prompt", 0, false, "", &turnMetrics{})
	if err == nil || !strings.Contains(err.Error(), "record run") {
		t.Fatalf("expected run-record failure, got %v", err)
	}
	if turnCalled {
		t.Fatal("runtime turn ran even though the run record could not be written")
	}
}

func TestContinueBatchProgressWrittenBeforeNextTurn(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	prompts := map[string][]string{}
	calls := map[string]int{}
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, turnPrompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		prompts[agent.ID] = append(prompts[agent.ID], turnPrompt)
		calls[agent.ID]++
		n := calls[agent.ID]
		mu.Unlock()
		switch {
		case agent.ID == "planner":
			return "下发批次。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"批次\",\"batch\":{\"goal\":\"两步任务\",\"progress\":\"步骤1已完成\"}}\n```", nil
		case agent.ID == "executor" && n == 1:
			return "继续步骤2。\n```action\n{\"action\":\"continue\",\"summary\":\"执行步骤2\",\"batch\":{\"progress\":\"步骤2进行中：写了一半\"}}\n```", nil
		default:
			return reportAction("ok"), nil
		}
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开始", "m-cp"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	batch, err := st.ActiveThreadBatch(ctx, "th-1")
	if err != nil {
		t.Fatalf("batch: %v", err)
	}
	if batch.Progress != "步骤2进行中：写了一半" {
		t.Fatalf("continue progress not persisted, got %q", batch.Progress)
	}
	mu.Lock()
	execPrompts := append([]string(nil), prompts["executor"]...)
	mu.Unlock()
	if len(execPrompts) != 2 {
		t.Fatalf("expected 2 executor turns, got %d", len(execPrompts))
	}
	// The second turn's prompt is assembled after continue wrote progress.
	// The batch stable block is unchanged, so only the compact progress
	// note is re-injected — the fresh progress text must still arrive.
	if !strings.Contains(execPrompts[1], "进度更新：步骤2进行中：写了一半") {
		t.Fatalf("second executor turn missing fresh progress:\n%s", execPrompts[1])
	}
	if strings.Contains(execPrompts[1], "当前批次「两步任务」") {
		t.Fatalf("unchanged batch stable block must not be re-injected:\n%s", execPrompts[1])
	}
	// Its run record must be tagged with the same batch.
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	var execRuns int
	for _, r := range runs {
		if r.AgentID == "executor" {
			execRuns++
			if r.BatchID != batch.ID {
				t.Fatalf("executor run missing batch link: %+v", r)
			}
		}
	}
	if execRuns != 2 {
		t.Fatalf("expected 2 executor runs, got %d", execRuns)
	}
}

func TestTimeoutContinuationContext(t *testing.T) {
	ctx := context.Background()
	prep, _ := setupGitReportFixture(t)
	var mu sync.Mutex
	prompts := map[string][]string{}
	calls := map[string]int{}
	st, sched, fm, _ := setupSchedulerTest(t, func(ctx context.Context, agent store.Agent, th store.Thread, _, turnPrompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		prompts[agent.ID] = append(prompts[agent.ID], turnPrompt)
		calls[agent.ID]++
		n := calls[agent.ID]
		mu.Unlock()
		switch {
		case agent.ID == "planner" && n == 1:
			return "下发批次。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"两步任务\",\"batch\":{\"goal\":\"两步任务\",\"scope\":\"workspace\",\"acceptance\":\"文件齐全\",\"progress\":\"步骤1已完成并提交abc123\"}}\n```", nil
		case agent.ID == "executor" && n == 1:
			return "继续步骤2。\n```action\n{\"action\":\"continue\",\"summary\":\"执行步骤2\",\"batch\":{\"progress\":\"步骤2进行中\"}}\n```", nil
		case agent.ID == "executor" && n == 2:
			// Half-done step 2: leave an uncommitted file, then hang until the
			// scheduler's turn timeout cancels the context.
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "step2-half-done.txt"), []byte("partial\n"), 0o644); err != nil {
				return "", err
			}
			<-ctx.Done()
			return "", ctx.Err()
		case agent.ID == "planner" && n == 2:
			return reportAction("已核对，继续。"), nil
		default:
			return reportAction("ok"), nil
		}
	})
	sched.turnTimeout = 80 * time.Millisecond
	createGitReportThread(t, st, prep)

	if err := sched.HandleHumanMessage(ctx, "th-report", "@规划者 开始两步任务", "m-to1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-report")

	batch, err := st.ActiveThreadBatch(ctx, "th-report")
	if err != nil {
		t.Fatalf("batch should survive timeout: %v", err)
	}
	if batch.Progress != "步骤2进行中" {
		t.Fatalf("batch progress lost after timeout: %q", batch.Progress)
	}
	runs, err := st.ListRuns(ctx, "th-report", 10)
	if err != nil {
		t.Fatal(err)
	}
	var timedOut *store.Run
	for i := range runs {
		if runs[i].ErrorMsg == "turn timeout" {
			timedOut = &runs[i]
		}
	}
	if timedOut == nil {
		t.Fatalf("expected a timed-out run, got %+v", runs)
	}
	if timedOut.BatchID != batch.ID || timedOut.Status != "failed" {
		t.Fatalf("timed-out run should be failed and batched: %+v", timedOut)
	}
	if !fm.hasSystem("超时") {
		t.Fatal("expected a timeout system message")
	}

	// Human continues in the same thread: the next agent must see the timed-out
	// run, the saved batch progress, and the uncommitted step-2 change.
	if err := sched.HandleHumanMessage(ctx, "th-report", "@规划者 继续", "m-to2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-report")

	mu.Lock()
	plannerPrompts := append([]string(nil), prompts["planner"]...)
	mu.Unlock()
	if len(plannerPrompts) != 2 {
		t.Fatalf("expected 2 planner turns, got %d", len(plannerPrompts))
	}
	cont := plannerPrompts[1]
	for _, want := range []string{
		"当前批次「两步任务」",
		"最近进度：步骤2进行中",
		"上一回合超时中断",
		timedOut.ID,
		"step2-half-done.txt",
	} {
		if !strings.Contains(cont, want) {
			t.Fatalf("continuation prompt missing %q:\n%s", want, cont)
		}
	}
}

func TestOutcomeUnknownAdjacentToTimeoutKeepsManualFlow(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	prompts := map[string][]string{}
	calls := map[string]int{}
	st, sched, fm, _ := setupSchedulerTest(t, func(ctx context.Context, agent store.Agent, _ store.Thread, _, turnPrompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		prompts[agent.ID] = append(prompts[agent.ID], turnPrompt)
		calls[agent.ID]++
		n := calls[agent.ID]
		mu.Unlock()
		switch {
		case agent.ID == "planner" && n == 1:
			return "下发批次。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"批次\",\"batch\":{\"goal\":\"批次\"}}\n```", nil
		case agent.ID == "executor" && n == 1:
			return "继续。\n```action\n{\"action\":\"continue\",\"summary\":\"继续\"}\n```", nil
		case agent.ID == "executor" && n == 2:
			<-ctx.Done()
			return "", ctx.Err()
		case agent.ID == "planner" && n == 2:
			return "", node.ErrTurnOutcomeUnknown
		default:
			return reportAction("ok"), nil
		}
	})
	sched.turnTimeout = 80 * time.Millisecond

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开始", "m-ou1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 继续", "m-ou2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "outcome_unknown" {
		t.Fatalf("expected outcome_unknown status, got %q", th.Status)
	}
	if !fm.hasSystem("!retry") || !fm.hasSystem("!confirm") {
		t.Fatal("expected manual verification instructions in system message")
	}
	// The batch survives both the timeout and the unknown outcome.
	batch, err := st.ActiveThreadBatch(ctx, "th-1")
	if err != nil {
		t.Fatalf("batch should survive unknown outcome: %v", err)
	}
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	var unknownRun *store.Run
	for i := range runs {
		if runs[i].Status == "outcome_unknown" {
			unknownRun = &runs[i]
		}
	}
	if unknownRun == nil || unknownRun.BatchID != batch.ID {
		t.Fatalf("unknown-outcome run should keep batch link: %+v", runs)
	}
	// The turn that hit the unknown outcome still saw the adjacent timeout.
	mu.Lock()
	plannerPrompts := append([]string(nil), prompts["planner"]...)
	mu.Unlock()
	if len(plannerPrompts) != 2 || !strings.Contains(plannerPrompts[1], "上一回合超时中断") {
		t.Fatalf("expected timeout context in post-timeout turn:\n%v", plannerPrompts)
	}
}

func TestReturnToPlannerPreservesBatchAndEvidence(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	prompts := map[string][]string{}
	calls := map[string]int{}
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, turnPrompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		prompts[agent.ID] = append(prompts[agent.ID], turnPrompt)
		calls[agent.ID]++
		n := calls[agent.ID]
		mu.Unlock()
		switch {
		case agent.ID == "planner" && n == 1:
			return "下发批次。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"修复验证\",\"batch\":{\"goal\":\"修复构建验证\",\"scope\":\"internal/scheduler\",\"acceptance\":\"go test ./internal/scheduler\",\"progress\":\"初始拆解\"}}\n```", nil
		case agent.ID == "executor":
			// Same verification failed twice for the same reason: return to the
			// planner with evidence, without goal so the batch is not recreated.
			return "遇阻退回。\n```action\n{\"action\":\"handoff\",\"to\":\"规划者\",\"summary\":\"验证连续两次同因失败\",\"batch\":{\"progress\":\"验证连续两次失败：go test -run TestX 挂在 nil pointer；当前改动：未提交 scheduler.go；待决策：是否调整接口\"}}\n```", nil
		case agent.ID == "planner" && n == 2:
			return reportAction("收到，重新规划。"), nil
		default:
			return reportAction("ok"), nil
		}
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开始", "m-rp"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	batch, err := st.ActiveThreadBatch(ctx, "th-1")
	if err != nil {
		t.Fatalf("batch should stay active: %v", err)
	}
	if batch.Goal != "修复构建验证" || batch.OwnerAgentID != "executor" || batch.Status != "active" {
		t.Fatalf("batch identity changed on return: %+v", batch)
	}
	if batch.Progress != "验证连续两次失败：go test -run TestX 挂在 nil pointer；当前改动：未提交 scheduler.go；待决策：是否调整接口" {
		t.Fatalf("blocking evidence not persisted: %q", batch.Progress)
	}

	mu.Lock()
	plannerPrompts := append([]string(nil), prompts["planner"]...)
	mu.Unlock()
	if len(plannerPrompts) != 2 {
		t.Fatalf("expected 2 planner turns, got %d", len(plannerPrompts))
	}
	for _, want := range []string{"当前批次「修复构建验证」", "负责人：执行者", "最近进度：验证连续两次失败"} {
		if !strings.Contains(plannerPrompts[1], want) {
			t.Fatalf("planner prompt missing %q:\n%s", want, plannerPrompts[1])
		}
	}
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	// ListRuns orders newest first: the first planner run is the replan turn.
	var plannerRun *store.Run
	for i := range runs {
		if runs[i].AgentID == "planner" {
			plannerRun = &runs[i]
			break
		}
	}
	if plannerRun == nil || plannerRun.BatchID != batch.ID {
		t.Fatalf("planner replan run should carry batch link: %+v", runs)
	}
}

func TestHandoffTargetUnavailableStillPersistsProgress(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	prompts := map[string][]string{}
	calls := map[string]int{}
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, turnPrompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		prompts[agent.ID] = append(prompts[agent.ID], turnPrompt)
		calls[agent.ID]++
		n := calls[agent.ID]
		mu.Unlock()
		switch {
		case agent.ID == "planner" && n == 1:
			return "下发批次。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"批次\",\"batch\":{\"goal\":\"批次\"}}\n```", nil
		case agent.ID == "executor":
			return "交棒失败目标。\n```action\n{\"action\":\"handoff\",\"to\":\"不存在的家伙\",\"summary\":\"退回\",\"batch\":{\"progress\":\"阻塞证据：接口缺失\",\"status\":\"done\"}}\n```", nil
		default:
			return reportAction("ok"), nil
		}
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开始", "m-hu"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	batch, err := st.ActiveThreadBatch(ctx, "th-1")
	if err != nil {
		t.Fatalf("batch should survive failed handoff: %v", err)
	}
	if batch.Progress != "阻塞证据：接口缺失" {
		t.Fatalf("progress lost on unavailable target: %q", batch.Progress)
	}
	if batch.Status != "active" {
		t.Fatalf("failed handoff must not close the batch, got status %q", batch.Status)
	}
	if !fm.hasSystem("handoff 目标") {
		t.Fatal("expected human-visible notice about unavailable handoff target")
	}
	// The fallback turn (channel default = planner) still sees batch context.
	mu.Lock()
	plannerPrompts := append([]string(nil), prompts["planner"]...)
	mu.Unlock()
	if len(plannerPrompts) != 2 || !strings.Contains(plannerPrompts[1], "最近进度：阻塞证据：接口缺失") {
		t.Fatalf("fallback turn missing batch context:\n%v", plannerPrompts)
	}
}

// A turn that times out and then loses the worker before the cancel is
// confirmed must land in outcome_unknown — not plain timeout — so the next
// message cannot auto-continue past possibly-executed work.
func TestTimeoutThenDisconnectRequiresManualVerification(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	calls := map[string]int{}
	st, sched, fm, _ := setupSchedulerTest(t, func(ctx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		calls[agent.ID]++
		n := calls[agent.ID]
		mu.Unlock()
		switch {
		case agent.ID == "planner" && n == 1:
			return "下发批次。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"批次\",\"batch\":{\"goal\":\"远端任务\",\"progress\":\"步骤1已完成\"}}\n```", nil
		case agent.ID == "executor" && n == 1:
			return "继续。\n```action\n{\"action\":\"continue\",\"summary\":\"继续\"}\n```", nil
		case agent.ID == "executor" && n == 2:
			// Simulates the fixed remote runtime: local ctx timed out, then the
			// worker dropped before the cancel was confirmed.
			<-ctx.Done()
			return "", fmt.Errorf("%w: %w", node.ErrTurnOutcomeUnknown, errors.New("node n1 disconnected while runtime.run_turn was in flight"))
		default:
			return reportAction("ok"), nil
		}
	})
	sched.turnTimeout = 80 * time.Millisecond

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开始", "m-td1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "outcome_unknown" {
		t.Fatalf("expected thread outcome_unknown, got %q", th.Status)
	}
	if !fm.hasSystem("!retry") || !fm.hasSystem("!confirm") {
		t.Fatal("expected manual verification instructions")
	}

	// The run records the unknown outcome (not "turn timeout") and keeps its
	// batch link; batch and progress remain queryable.
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	var unknownRun *store.Run
	for i := range runs {
		if runs[i].Status == "outcome_unknown" {
			unknownRun = &runs[i]
		}
	}
	if unknownRun == nil {
		t.Fatalf("expected an outcome_unknown run, got %+v", runs)
	}
	if unknownRun.ErrorMsg == "turn timeout" {
		t.Fatalf("timeout+disconnect must not be recorded as plain timeout: %+v", unknownRun)
	}
	batch, err := st.ActiveThreadBatch(ctx, "th-1")
	if err != nil {
		t.Fatalf("batch should survive: %v", err)
	}
	if unknownRun.BatchID != batch.ID || batch.Progress != "步骤1已完成" {
		t.Fatalf("batch link/progress lost: run=%+v batch=%+v", unknownRun, batch)
	}
}

func findRunByAgent(runs []store.Run, agentID string, isRepair bool) *store.Run {
	for i := range runs {
		if runs[i].AgentID == agentID && runs[i].IsRepair == isRepair {
			return &runs[i]
		}
	}
	return nil
}

func TestRunMetricsRecordedOnSuccess(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, onEvent func(runtime.Event)) (string, error) {
		if agent.ID == "executor" {
			// Sleep so first_event_ms is measurable (>1ms) rather than a
			// sub-millisecond offset that rounds to 0.
			time.Sleep(3 * time.Millisecond)
			onEvent(runtime.Event{Kind: "text", Text: "处理中"})
			return reportAction("完成。"), nil
		}
		return reportAction("ok"), nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 做任务", "m-m1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	run := findRunByAgent(runs, "executor", false)
	if run == nil {
		t.Fatalf("expected executor run, got %+v", runs)
	}
	if run.Status != "done" || run.DurationMs <= 0 {
		t.Fatalf("successful run must have positive duration_ms, got %+v", run)
	}
	m := run.Metrics
	if m == nil {
		t.Fatal("expected stage metrics on successful run")
	}
	if m.RuntimeMs != run.DurationMs {
		t.Fatalf("runtime_ms %d != duration_ms %d", m.RuntimeMs, run.DurationMs)
	}
	if m.FirstEventMs <= 0 || m.FirstEventMs > m.RuntimeMs {
		t.Fatalf("first_event_ms out of range: %+v (runtime %d)", m, m.RuntimeMs)
	}
	if !m.FirstEventSeen {
		t.Fatal("expected first_event_seen for a run that emitted a text event")
	}
	if m.QueueMs < 0 || m.PrepareMs < 0 || m.HandoffMs < 0 {
		t.Fatalf("negative stage timing: %+v", m)
	}
}

func TestRunMetricsRecordedOnRepair(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	calls := 0
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID != "executor" {
			return reportAction("ok"), nil
		}
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		time.Sleep(3 * time.Millisecond) // keep duration_ms measurable
		if n == 1 {
			return "忘了输出动作块", nil // triggers the repair turn
		}
		return reportAction("修复完成。"), nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务", "m-m2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	mainRun := findRunByAgent(runs, "executor", false)
	repairRun := findRunByAgent(runs, "executor", true)
	if mainRun == nil || repairRun == nil {
		t.Fatalf("expected main+repair executor runs, got %+v", runs)
	}
	for _, r := range []*store.Run{mainRun, repairRun} {
		if r.Status != "done" || r.DurationMs <= 0 {
			t.Fatalf("run %s not completed with duration: %+v", r.ID, r)
		}
		if r.Metrics == nil || r.Metrics.RuntimeMs != r.DurationMs {
			t.Fatalf("run %s missing/invalid metrics: %+v", r.ID, r.Metrics)
		}
	}
	// Repair run prepare_ms covers the gap since the main RunTurn returned.
	if repairRun.Metrics.PrepareMs < 0 || repairRun.Metrics.HandoffMs != 0 {
		t.Fatalf("unexpected repair metrics: %+v", repairRun.Metrics)
	}
	// Neither turn emitted a text event: seen=false must persist, distinct
	// from a measured 0ms first event.
	if mainRun.Metrics.FirstEventSeen || repairRun.Metrics.FirstEventSeen {
		t.Fatalf("expected first_event_seen=false without text events: %+v / %+v",
			mainRun.Metrics, repairRun.Metrics)
	}
}

func TestRunMetricsRecordedOnFailure(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "executor" {
			time.Sleep(3 * time.Millisecond) // keep duration_ms measurable
			return "", errors.New("runtime exploded")
		}
		return reportAction("ok"), nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务", "m-m3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	run := findRunByAgent(runs, "executor", false)
	if run == nil {
		t.Fatalf("expected executor run, got %+v", runs)
	}
	if run.Status != "failed" || run.DurationMs <= 0 {
		t.Fatalf("failed run must keep real duration_ms, got %+v", run)
	}
	if run.Metrics == nil || run.Metrics.RuntimeMs != run.DurationMs {
		t.Fatalf("failed run missing metrics: %+v", run.Metrics)
	}
	if run.Metrics.FirstEventSeen {
		t.Fatal("failed run emitted no text events; first_event_seen must be false")
	}
}

func TestRunMetricsPersistedWhenAllZero(t *testing.T) {
	ctx := context.Background()
	// The mock returns instantly with no events, so every stage can round to
	// 0ms. The collected breakdown must still persist — an all-zero metrics
	// blob is real data, not a historical row missing metrics.
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return reportAction("快。"), nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "跑一轮", "m-m4"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) == 0 {
		t.Fatal("expected at least one run")
	}
	for _, r := range runs {
		if r.Status != "done" {
			continue
		}
		if r.Metrics == nil {
			t.Fatalf("run %s lost collected all-zero metrics (duration_ms=%d)", r.ID, r.DurationMs)
		}
		if r.Metrics.RuntimeMs != r.DurationMs {
			t.Fatalf("run %s runtime_ms %d != duration_ms %d", r.ID, r.Metrics.RuntimeMs, r.DurationMs)
		}
	}
}

func TestLocalActionRepairSkipsModelTurn(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	calls := map[string]int{}
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		calls[agent.ID]++
		n := calls[agent.ID]
		mu.Unlock()
		if agent.ID == "executor" {
			if n > 1 {
				t.Errorf("executor invoked %d times; local repair must not spend a model turn", n)
			}
			// Wrong-case fence label: ParseAction fails, RepairAction fixes it.
			return "实现完成。\n```Action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
		}
		return reportAction("ok"), nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 做任务", "m-lr1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	mu.Lock()
	execCalls := calls["executor"]
	mu.Unlock()
	if execCalls != 1 {
		t.Fatalf("expected exactly 1 executor runtime call, got %d", execCalls)
	}

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	run := findRunByAgent(runs, "executor", false)
	if run == nil {
		t.Fatalf("expected executor run, got %+v", runs)
	}
	if run.Action != "report" || run.Status != "done" {
		t.Fatalf("locally repaired action not applied: %+v", run)
	}
	if run.Metrics == nil || run.Metrics.ActionParse != "local" {
		t.Fatalf("expected action_parse=local, got %+v", run.Metrics)
	}
	if findRunByAgent(runs, "executor", true) != nil {
		t.Fatal("local repair must not create a repair run")
	}

	// The spoken text must have the malformed block excised.
	for _, sp := range fm.speeches() {
		if strings.Contains(sp.content, "```") || strings.Contains(sp.content, "{\"action\"") {
			t.Fatalf("action source leaked into speech: %q", sp.content)
		}
	}
}

func TestModelRepairStillUsedWhenLocalFails(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	calls := 0
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID != "executor" {
			return reportAction("ok"), nil
		}
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			return "纯文本回复，没有任何动作块，也没有 JSON", nil
		}
		return reportAction("修复后完成。"), nil
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务", "m-lr2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	mu.Lock()
	execCalls := calls
	mu.Unlock()
	if execCalls != 2 {
		t.Fatalf("expected main+repair calls (2), got %d", execCalls)
	}

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	mainRun := findRunByAgent(runs, "executor", false)
	repairRun := findRunByAgent(runs, "executor", true)
	if mainRun == nil || repairRun == nil {
		t.Fatalf("expected main+repair runs, got %+v", runs)
	}
	if mainRun.Action != "report" {
		t.Fatalf("expected report after model repair, got %+v", mainRun)
	}
	if mainRun.Metrics == nil || mainRun.Metrics.ActionParse != "model" {
		t.Fatalf("expected action_parse=model, got %+v", mainRun.Metrics)
	}
	if repairRun.Action != "repair" {
		t.Fatalf("expected repair run action, got %+v", repairRun)
	}
}

func TestLocalRepairPreservesHandoffTargetAndBatch(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var reviewerPrompt string
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, turnPrompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		switch agent.ID {
		case "planner":
			return "批次。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"批次\",\"batch\":{\"goal\":\"本地修复批次\"}}\n```", nil
		case "executor":
			// Trailing standalone JSON: local repair must carry handoff target
			// and batch progress through intact.
			return "第一批完成。\n{\"action\":\"handoff\",\"to\":\"审查者\",\"summary\":\"请审查\",\"batch\":{\"progress\":\"本地修复进度X\"}}", nil
		case "reviewer":
			reviewerPrompt = turnPrompt
			return reportAction("审查通过。"), nil
		default:
			return reportAction("ok"), nil
		}
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开批次", "m-lr3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	runs, err := st.ListRuns(ctx, "th-1", 20)
	if err != nil {
		t.Fatal(err)
	}
	execRun := findRunByAgent(runs, "executor", false)
	if execRun == nil || execRun.Action != "handoff" {
		t.Fatalf("expected executor handoff via local repair, got %+v", execRun)
	}
	if execRun.Metrics == nil || execRun.Metrics.ActionParse != "local" {
		t.Fatalf("expected action_parse=local, got %+v", execRun.Metrics)
	}
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(reviewerPrompt, "本地修复进度X") {
		t.Fatalf("batch progress lost through local repair:\n%s", reviewerPrompt)
	}
}

func TestLocalRepairsCountedInBatchStats(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "executor" {
			return "完成。\n{\"action\":\"report\",\"summary\":\"done\"}", nil
		}
		return reportAction("ok"), nil
	})

	// Create a batch directly, then run a locally-repaired turn inside it.
	if err := st.CreateThreadBatch(ctx, store.ThreadBatch{
		ID: "batch-lr", ThreadID: "th-1", Goal: "统计批次", OwnerAgentID: "executor",
	}); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务", "m-lr4"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	// The run must be linked to the active batch to be counted.
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	var execRun *store.Run
	for i := range runs {
		if runs[i].AgentID == "executor" && !runs[i].IsRepair {
			execRun = &runs[i]
		}
	}
	if execRun == nil {
		t.Fatalf("expected executor run, got %+v", runs)
	}
	if execRun.BatchID != "batch-lr" {
		t.Fatalf("expected run linked to batch-lr, got batch_id=%q", execRun.BatchID)
	}
	stats, err := st.BatchRunStats(ctx, "batch-lr")
	if err != nil {
		t.Fatal(err)
	}
	if stats.LocalRepairs != 1 {
		t.Fatalf("expected local_repairs=1, got %+v", stats)
	}
}

func TestAmbiguousActionCandidatesUseModelRepair(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	calls := 0
	reviewerCalled := false
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		switch agent.ID {
		case "executor":
			calls++
			if calls == 1 {
				// Two standalone action JSONs at end of reply: ambiguous —
				// local repair must refuse and spend a model repair turn.
				return "{\"action\":\"report\",\"summary\":\"a\"}\n{\"action\":\"handoff\",\"to\":\"审查者\",\"summary\":\"b\"}", nil
			}
			return reportAction("修复后完成。"), nil
		case "reviewer":
			reviewerCalled = true
			return reportAction("ok"), nil
		default:
			return reportAction("ok"), nil
		}
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务", "m-amb1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	mu.Lock()
	execCalls := calls
	reviewerRan := reviewerCalled
	mu.Unlock()
	if execCalls != 2 {
		t.Fatalf("expected main+repair calls (2), got %d", execCalls)
	}
	if reviewerRan {
		t.Fatal("ambiguous handoff candidate must not be executed")
	}

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	mainRun := findRunByAgent(runs, "executor", false)
	if mainRun == nil {
		t.Fatalf("expected executor run, got %+v", runs)
	}
	if mainRun.Action != "report" {
		t.Fatalf("expected report from model repair, got %+v", mainRun)
	}
	if mainRun.Metrics == nil || mainRun.Metrics.ActionParse != "model" {
		t.Fatalf("expected action_parse=model, got %+v", mainRun.Metrics)
	}
	if findRunByAgent(runs, "executor", true) == nil {
		t.Fatal("expected a repair run for the ambiguous reply")
	}
}

func TestRepairFailedNotCountedAsLocalRepair(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "executor" {
			// Unrepairable on both the main turn and the repair turn.
			return "没有动作块的纯文本回复", nil
		}
		return reportAction("ok"), nil
	})

	if err := st.CreateThreadBatch(ctx, store.ThreadBatch{
		ID: "batch-rf", ThreadID: "th-1", Goal: "修复失败统计", OwnerAgentID: "executor",
	}); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务", "m-rf1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	mainRun := findRunByAgent(runs, "executor", false)
	if mainRun == nil {
		t.Fatalf("expected executor run, got %+v", runs)
	}
	if mainRun.Action != "repair_failed" {
		t.Fatalf("expected repair_failed, got %+v", mainRun)
	}
	if mainRun.Metrics == nil || mainRun.Metrics.ActionParse == "local" {
		t.Fatalf("repair failure must not be recorded as local repair: %+v", mainRun.Metrics)
	}

	stats, err := st.BatchRunStats(ctx, "batch-rf")
	if err != nil {
		t.Fatal(err)
	}
	if stats.LocalRepairs != 0 {
		t.Fatalf("expected local_repairs=0, got %+v", stats)
	}
}

// gatedMessenger emulates the asynchronous Discord client: SendAgentSpeech
// records the speech and returns immediately while a background goroutine
// stands in for the still-blocked lane delivery; the second SendProgress
// call (the next turn's first render) blocks until released, simulating a
// slow progress send. Everything else behaves like fakeMessenger.
type gatedMessenger struct {
	fakeMessenger
	execProgress    int32
	unblockProgress chan struct{}
	progressBlocked chan struct{}
	speechGate      chan struct{}
	blockOnce       sync.Once
	deleteSeen      int32
	unblockDelete   chan struct{}
	deleteInFlight  chan struct{}
}

func (g *gatedMessenger) SendProgress(ctx context.Context, th store.Thread, a store.Agent, text string) (string, error) {
	// Block only the executor turn's first progress create; instant turns may
	// legitimately skip progress entirely, so gating on call count is flaky.
	// Each gate is opt-in via its channel so tests can enable only what they need.
	if g.unblockProgress != nil && a.ID == "executor" && atomic.CompareAndSwapInt32(&g.execProgress, 0, 1) {
		g.blockOnce.Do(func() { close(g.progressBlocked) })
		<-g.unblockProgress
	}
	return g.fakeMessenger.SendProgress(ctx, th, a, text)
}

func (g *gatedMessenger) SendAgentSpeech(ctx context.Context, th store.Thread, a store.Agent, clean, badge string) (string, error) {
	id, err := g.fakeMessenger.SendAgentSpeech(ctx, th, a, clean, badge)
	if err == nil && g.speechGate != nil {
		go func() { <-g.speechGate }()
	}
	return id, err
}

// DeleteProgress blocks the first delete call until unblockDelete is closed,
// simulating a slow progress cleanup on the Discord side.
func (g *gatedMessenger) DeleteProgress(ctx context.Context, th store.Thread, discordMsgID string) error {
	if g.unblockDelete != nil && atomic.CompareAndSwapInt32(&g.deleteSeen, 0, 1) {
		close(g.deleteInFlight)
		<-g.unblockDelete
	}
	return g.fakeMessenger.DeleteProgress(ctx, th, discordMsgID)
}

// TestBlockedSpeechAndProgressDoNotDelayNextTurnStart reproduces the P0-3
// regression: the previous turn's agent speech is still blocked in Discord
// delivery and this turn's progress send is in flight, yet the next agent's
// Runtime must already be running — progress I/O lives on the turnProgress
// send loop and speech on the outbound lane, neither on the scheduling path.
func TestBlockedSpeechAndProgressDoNotDelayNextTurnStart(t *testing.T) {
	ctx := context.Background()
	executorStarted := make(chan struct{})
	allowFinish := make(chan struct{})
	var startOnce, finishOnce sync.Once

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
		Title: "task", WorkspacePath: t.TempDir(), WorkspaceType: "empty",
		Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}

	handler := func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "executor" {
			startOnce.Do(func() { close(executorStarted) })
			<-allowFinish // keep the turn open while we assert decoupling
			finishOnce.Do(func() { /* marker only */ })
			return "执行完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
		}
		return "已拆解。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"交给执行者\"}\n```", nil
	}
	mockRT := runtime.NewMockRuntime(handler)
	gm := &gatedMessenger{
		unblockProgress: make(chan struct{}),
		progressBlocked: make(chan struct{}),
		speechGate:      make(chan struct{}),
	}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": mockRT}, coord, gm, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})

	if err := sched.HandleHumanMessage(ctx, "th-1", "开始任务", "m-g1"); err != nil {
		t.Fatal(err)
	}

	// Both must happen while speechGate and unblockProgress are still closed:
	// executor's Runtime is already running even though the planner speech
	// has not finished "delivering" and executor's own progress send is
	// blocked inside the messenger.
	for name, ch := range map[string]<-chan struct{}{
		"executor runtime start":      executorStarted,
		"executor progress in-flight": gm.progressBlocked,
	} {
		select {
		case <-ch:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s did not happen while Discord sends were blocked", name)
		}
	}

	close(gm.speechGate)
	close(gm.unblockProgress)
	close(allowFinish)
	waitIdle(t, sched, "th-1")

	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "done" {
		t.Fatalf("expected thread done, got status=%s", th.Status)
	}
}

// TestProgressCleanupDoesNotBlockNextTurn covers P0-3 slot release: with
// max_concurrent_runs=1 the next turn must start as soon as the Runtime
// returns, even while the previous turn's progress delete is still blocked
// inside the messenger. After the gate opens, cleanup must still complete.
func TestProgressCleanupDoesNotBlockNextTurn(t *testing.T) {
	ctx := context.Background()
	executorStarted := make(chan struct{})
	var startOnce sync.Once

	_, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "executor" {
			startOnce.Do(func() { close(executorStarted) })
			return "执行完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
		}
		return "已拆解。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"交给执行\"}\n```", nil
	})

	// Gate the first progress delete: planner's cleanup stays in-flight
	// inside the messenger until unblockDelete closes.
	gm := &gatedMessenger{
		unblockDelete:  make(chan struct{}),
		deleteInFlight: make(chan struct{}),
	}
	sched.messenger = gm

	if err := sched.HandleHumanMessage(ctx, "th-1", "开始任务", "m-pc1"); err != nil {
		t.Fatal(err)
	}

	// Turn 1's Runtime returned and the thread advanced to the executor
	// while the planner's progress delete is still blocked.
	select {
	case <-gm.deleteInFlight:
	case <-time.After(10 * time.Second):
		t.Fatal("planner progress delete never reached the messenger")
	}
	select {
	case <-executorStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("executor Runtime did not start while progress delete was blocked")
	}

	close(gm.unblockDelete)
	waitIdle(t, sched, "th-1")

	// Both turns created and deleted their transient progress messages.
	gm.mu.Lock()
	deletes := 0
	for _, e := range gm.events {
		if e.kind == "delete_progress" {
			deletes++
		}
	}
	gm.mu.Unlock()
	if deletes != 2 {
		t.Fatalf("expected 2 progress deletes (planner+executor), got %d", deletes)
	}
}

// schedWfExec is a fake workflow.Executor for scheduler integration tests.
type schedWfExec struct {
	mu       sync.Mutex
	cmds     []string
	onStart  func(cmd string)
	runFn    func(ctx context.Context, cmd string) (workspace.CommandResult, error)
	version  string
	exitCode int
}

func (e *schedWfExec) WorkspaceVersion(context.Context, string) (string, error) {
	if e.version != "" {
		return e.version, nil
	}
	return "tree:v1", nil
}

func (e *schedWfExec) CollectDiffSummary(context.Context, string, string) (workspace.DiffSummary, error) {
	return workspace.DiffSummary{Stat: " 1 file changed", HeadSHA: "abc123"}, nil
}

func (e *schedWfExec) RunCommand(ctx context.Context, _, cmd string, _ int) (workspace.CommandResult, error) {
	e.mu.Lock()
	e.cmds = append(e.cmds, cmd)
	e.mu.Unlock()
	if e.onStart != nil {
		e.onStart(cmd)
	}
	if e.runFn != nil {
		return e.runFn(ctx, cmd)
	}
	return workspace.CommandResult{ExitCode: e.exitCode, DurationMs: 3, OutputTail: "ok"}, nil
}

func (e *schedWfExec) ranCommands() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.cmds...)
}

// installFakeWorkflow swaps the scheduler's workflow manager for one backed
// by the given executor, keeping the real batch-done Discord notification.
func installFakeWorkflow(sched *Scheduler, st *store.Store, exec *schedWfExec) {
	m := workflow.New(st, func(string) (workflow.Executor, error) { return exec, nil }, nil)
	m.SetBatchDoneHandler(sched.onWorkflowBatchDone)
	sched.workflow = m
}

func setChannelVerifyTasks(t *testing.T, st *store.Store, mutate func(*store.Channel)) {
	t.Helper()
	ch, err := st.GetChannel(context.Background(), "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	mutate(&ch)
	if err := st.UpdateChannel(context.Background(), ch); err != nil {
		t.Fatal(err)
	}
}

// TestWorkflowVerificationParallelWithReview proves executor→reviewer handoff
// triggers configured verification runs concurrently with the review turn:
// the review Runtime executes while verification commands are still blocked,
// results persist, reviewers see the status note, and the batch summary is
// posted without any agent turn being spent on it.
func TestWorkflowVerificationParallelWithReview(t *testing.T) {
	ctx := context.Background()
	runGate := make(chan struct{})
	verifyStarted := make(chan string, 4)

	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			return "实现完毕。\n```action\n{\"action\":\"handoff\",\"to\":\"审查者\",\"summary\":\"请审查\"}\n```", nil
		case "reviewer":
			// The review turn must observe verification already in-flight:
			// if verification were serial, this would time out.
			select {
			case cmd := <-verifyStarted:
				_ = cmd
			case <-time.After(4 * time.Second):
				t.Error("verification did not start while review turn was running")
			}
			if !strings.Contains(prompt, "自动化验证") {
				t.Errorf("reviewer prompt missing verification note, got: %.400s", prompt)
			}
			return "审查通过。\n```action\n{\"action\":\"handoff\",\"to\":\"规划者\",\"summary\":\"通过\"}\n```", nil
		default:
			// Planner must also see verification state via the handoff note.
			if !strings.Contains(prompt, "自动化验证") {
				t.Errorf("planner prompt missing verification note, got: %.400s", prompt)
			}
			return "已验收。\n```action\n{\"action\":\"report\",\"summary\":\"完成\"}\n```", nil
		}
	})

	setChannelVerifyTasks(t, st, func(ch *store.Channel) {
		ch.VerifyTasks = []store.VerifyTask{
			{Name: "tests", Command: "go test ./...", Enabled: true, TimeoutSec: 30},
			{Name: "vet", Command: "go vet ./...", Enabled: true, TimeoutSec: 30},
		}
	})

	wfExec := &schedWfExec{
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			select {
			case verifyStarted <- cmd:
			default:
			}
			select {
			case <-runGate:
			case <-ctx.Done():
				return workspace.CommandResult{}, ctx.Err()
			}
			return workspace.CommandResult{ExitCode: 0, DurationMs: 5, OutputTail: "ok"}, nil
		},
	}
	installFakeWorkflow(sched, st, wfExec)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 实现功能", "m-wf1"); err != nil {
		t.Fatal(err)
	}
	// Let the whole agent chain finish while verification is still blocked.
	waitIdle(t, sched, "th-1")
	close(runGate)

	// Wait for workflow runs to reach terminal state.
	deadline := time.Now().Add(5 * time.Second)
	var runs []store.WorkflowRun
	for time.Now().Before(deadline) {
		runs, _ = st.ListWorkflowRuns(ctx, "th-1", 20)
		terminal := 0
		for _, r := range runs {
			switch r.Status {
			case "success", "failed", "timeout", "cancelled", "interrupted", "error":
				terminal++
			}
		}
		if terminal == 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(runs) != 2 {
		t.Fatalf("expected 2 workflow runs, got %d", len(runs))
	}
	for _, r := range runs {
		if r.Status != "success" {
			t.Fatalf("run %s status = %s tail=%q", r.TaskName, r.Status, r.OutputTail)
		}
		if r.WorkspaceVersion != "tree:v1" || r.NodeID != "local" {
			t.Fatalf("run fields = %+v", r)
		}
	}
	if got := len(wfExec.ranCommands()); got != 2 {
		t.Fatalf("expected 2 verification commands, got %d", got)
	}
	// Batch-done summary posted to the thread without spending an agent turn.
	deadline = time.Now().Add(3 * time.Second)
	for !fm.hasSystem("自动化验证全部通过") && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !fm.hasSystem("自动化验证全部通过") {
		t.Fatal("expected batch-done system summary")
	}
}

// TestWorkflowDisabledByDefault verifies a channel without verify_tasks keeps
// the exact previous behavior: no runs, no notes, no system noise.
func TestWorkflowDisabledByDefault(t *testing.T) {
	ctx := context.Background()
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "executor" {
			return "done\n```action\n{\"action\":\"handoff\",\"to\":\"审查者\",\"summary\":\"r\"}\n```", nil
		}
		if agent.ID == "reviewer" {
			return "ok\n```action\n{\"action\":\"handoff\",\"to\":\"规划者\",\"summary\":\"ok\"}\n```", nil
		}
		return "done\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	})
	wfExec := &schedWfExec{}
	installFakeWorkflow(sched, st, wfExec)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 做事", "m-wf2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	// Drain any in-flight workflow bookkeeping.
	sched.workflow.Shutdown(ctx)

	if runs, _ := st.ListWorkflowRuns(ctx, "th-1", 10); len(runs) != 0 {
		t.Fatalf("unexpected workflow runs: %+v", runs)
	}
	if got := len(wfExec.ranCommands()); got != 0 {
		t.Fatalf("verification ran on unconfigured channel: %v", got)
	}
	if fm.hasSystem("自动化验证") {
		t.Fatal("unexpected verification system message on unconfigured channel")
	}
}

// TestWorkflowRequiredGateBlocksCompletion proves required verification
// gates final acceptance, not just push: while the required check is
// failed the report must not mark the thread/batch done, the reason is
// surfaced, and no push is attempted. The human keeps the final decision.
func TestWorkflowRequiredGateBlocksCompletion(t *testing.T) {
	ctx := context.Background()
	repo := t.TempDir()
	for _, c := range [][]string{
		{"git", "init", "-b", "main"},
		{"git", "config", "user.email", "t@example.com"},
		{"git", "config", "user.name", "Test"},
	} {
		cmd := exec.Command(c[0], c[1:]...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %v %s", c, err, out)
		}
	}
	_ = os.WriteFile(filepath.Join(repo, "main.go"), []byte("package main\n"), 0o644)
	for _, c := range [][]string{{"git", "add", "."}, {"git", "commit", "-m", "init"}} {
		cmd := exec.Command(c[0], c[1:]...)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v: %v %s", c, err, out)
		}
	}

	wsRoot := t.TempDir()
	wsMgr := workspace.NewManager(wsRoot)
	prep, err := wsMgr.Prepare(ctx, "th-wfgate", store.Channel{ID: "ch-1", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}

	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "main.go"), []byte("package main\n\nfunc Hello() {}\n"), 0o644)
			for _, c := range [][]string{{"git", "add", "main.go"}, {"git", "commit", "-m", "add hello"}} {
				cmd := exec.Command(c[0], c[1:]...)
				cmd.Dir = th.WorkspacePath
				if out, err := cmd.CombinedOutput(); err != nil {
					return "", fmt.Errorf("%v: %v %s", c, err, out)
				}
			}
			return "实现完毕。\n```action\n{\"action\":\"handoff\",\"to\":\"审查者\",\"summary\":\"请检查\"}\n```", nil
		case "reviewer":
			return "审查通过。\n```action\n{\"action\":\"handoff\",\"to\":\"规划者\",\"summary\":\"通过\"}\n```", nil
		default:
			return "已验收。\n```action\n{\"action\":\"report\",\"summary\":\"完成\"}\n```", nil
		}
	})
	sched.SetWorkspaceManager(wsMgr)

	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-wfgate",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-wfgate",
		Title:           "gate task",
		WorkspacePath:   prep.WorkspacePath,
		WorkspaceType:   prep.WorkspaceType,
		BranchName:      prep.BranchName,
		BaseRef:         prep.BaseRef,
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}

	// Required verification that always fails + auto-push enabled.
	setChannelVerifyTasks(t, st, func(ch *store.Channel) {
		ch.AutoPushBranch = true
		ch.RepoURL = "https://example.com/org/repo"
		ch.VerifyTasks = []store.VerifyTask{
			{Name: "tests", Command: "go test ./...", Enabled: true, Required: true, TimeoutSec: 30},
		}
	})
	wfExec := &schedWfExec{exitCode: 1}
	installFakeWorkflow(sched, st, wfExec)

	if err := sched.HandleHumanMessage(ctx, "th-wfgate", "@执行者 实现功能", "m-wfg1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-wfgate")

	// Wait for the failed run to persist, then the planner's report (which
	// runs after reviewer handoff inside the same chain) must hit the gate.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		runs, _ := st.ListWorkflowRuns(ctx, "th-wfgate", 10)
		if len(runs) == 1 && runs[0].Status == "failed" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	runs, _ := st.ListWorkflowRuns(ctx, "th-wfgate", 10)
	if len(runs) != 1 || runs[0].Status != "failed" {
		t.Fatalf("expected 1 failed workflow run, got %+v", runs)
	}

	// The planner's report hits the required-verification gate: the thread
	// and batch must not be marked done and the reason must be surfaced.
	deadline = time.Now().Add(5 * time.Second)
	for !fm.hasSystem("暂不标记") && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !fm.hasSystem("暂不标记") {
		t.Fatal("expected completion to be blocked by required-verification gate")
	}
	th, err := st.GetThread(ctx, "th-wfgate")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status == "done" {
		t.Fatal("thread marked done despite failed required verification")
	}
	if fm.hasSystem("已推送至远端") || fm.hasSystem("推送分支") {
		t.Fatal("push was attempted despite failed required verification")
	}
}

// wfChainHandler returns executor→reviewer→planner replies; batchJSON is
// embedded in the executor handoff (batch goal) and planner report (status).
func wfChainHandler(t *testing.T, plannerAction string) runtime.MockHandler {
	return func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			return "实现完毕。\n```action\n{\"action\":\"handoff\",\"to\":\"审查者\",\"summary\":\"请检查\",\"batch\":{\"goal\":\"实现功能\",\"scope\":\"th\",\"acceptance\":\"测试通过\"}}\n```", nil
		case "reviewer":
			return "审查通过。\n```action\n{\"action\":\"handoff\",\"to\":\"规划者\",\"summary\":\"通过\"}\n```", nil
		default:
			return plannerAction, nil
		}
	}
}

func createWorktreeThread(t *testing.T, st *store.Store, id string) {
	t.Helper()
	if err := st.CreateThread(context.Background(), store.Thread{
		ID:              id,
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-" + id,
		Title:           "wf gate",
		WorkspacePath:   t.TempDir(),
		WorkspaceType:   "worktree",
		BaseRef:         "main",
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}
}

// TestWorkflowGateBlocksDoneWhileVerificationRunning proves an in-flight
// required check blocks final acceptance: the report cannot mark the thread
// or batch done, progress is preserved, the reason is surfaced, and nothing
// auto-retries — the human/agent must report again after verification.
func TestWorkflowGateBlocksDoneWhileVerificationRunning(t *testing.T) {
	ctx := context.Background()
	runGate := make(chan struct{})
	st, sched, fm, _ := setupSchedulerTest(t, wfChainHandler(t,
		"已验收。\n```action\n{\"action\":\"report\",\"summary\":\"完成\",\"batch\":{\"status\":\"done\",\"progress\":\"全部完成\"}}\n```"))
	createWorktreeThread(t, st, "th-wfrun")

	setChannelVerifyTasks(t, st, func(ch *store.Channel) {
		ch.VerifyTasks = []store.VerifyTask{
			{Name: "tests", Command: "go test ./...", Enabled: true, Required: true, TimeoutSec: 30},
		}
	})
	wfExec := &schedWfExec{
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			select {
			case <-runGate:
			case <-ctx.Done():
				return workspace.CommandResult{}, ctx.Err()
			}
			return workspace.CommandResult{ExitCode: 0, DurationMs: 3}, nil
		},
	}
	installFakeWorkflow(sched, st, wfExec)

	if err := sched.HandleHumanMessage(ctx, "th-wfrun", "@执行者 实现功能", "m-wfrun"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-wfrun")

	// The whole agent chain finished while verification is still running:
	// neither thread nor batch may be marked done.
	th, err := st.GetThread(ctx, "th-wfrun")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status == "done" {
		t.Fatal("thread marked done while required verification still running")
	}
	batch, err := st.ActiveThreadBatch(ctx, "th-wfrun")
	if err != nil {
		t.Fatalf("expected an active batch from the executor handoff, got %v", err)
	}
	if batch.Status != "active" {
		t.Fatalf("batch status = %q, want active", batch.Status)
	}
	if batch.Progress != "全部完成" {
		t.Fatalf("batch progress lost: %q", batch.Progress)
	}
	deadline := time.Now().Add(3 * time.Second)
	for !fm.hasSystem("暂不标记") && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !fm.hasSystem("仍在执行中") && !fm.hasSystem("暂不标记") {
		t.Fatal("expected gate-block feedback message")
	}

	// Verification completes successfully afterwards — but nothing
	// auto-completes the thread: a fresh report is required (no retry loop).
	close(runGate)
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		runs, _ := st.ListWorkflowRuns(ctx, "th-wfrun", 10)
		if len(runs) == 1 && runs[0].Status == "success" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	th, _ = st.GetThread(ctx, "th-wfrun")
	if th.Status == "done" {
		t.Fatal("thread auto-completed after verification finished — unexpected retry loop")
	}
}

// TestStopThreadCancelsVerificationOnly proves !stop reaches background
// verification even when no agent turn is running.
func TestStopThreadCancelsVerificationOnly(t *testing.T) {
	ctx := context.Background()
	runGate := make(chan struct{})
	started := make(chan struct{}, 1)
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			return "实现完毕。\n```action\n{\"action\":\"handoff\",\"to\":\"审查者\",\"summary\":\"请检查\"}\n```", nil
		case "reviewer":
			return "审查通过。\n```action\n{\"action\":\"handoff\",\"to\":\"规划者\",\"summary\":\"通过\"}\n```", nil
		default:
			return "已验收。\n```action\n{\"action\":\"report\",\"summary\":\"完成\"}\n```", nil
		}
	})

	// Non-required task: the report completes normally while the check
	// is still blocked, leaving verification as the only active work.
	setChannelVerifyTasks(t, st, func(ch *store.Channel) {
		ch.VerifyTasks = []store.VerifyTask{
			{Name: "tests", Command: "go test ./...", Enabled: true, TimeoutSec: 30},
		}
	})
	wfExec := &schedWfExec{
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-runGate:
			case <-ctx.Done():
				return workspace.CommandResult{}, ctx.Err()
			}
			return workspace.CommandResult{ExitCode: 0, DurationMs: 3}, nil
		},
	}
	installFakeWorkflow(sched, st, wfExec)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 做事", "m-wfstop"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("verification did not start")
	}

	// No agent turn is running — only the blocked verification remains.
	if !sched.StopThread(ctx, "th-1") {
		t.Fatal("StopThread reported nothing to stop despite active verification")
	}
	close(runGate)

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		runs, _ := st.ListWorkflowRuns(ctx, "th-1", 10)
		if len(runs) == 1 && runs[0].Status == "cancelled" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	runs, _ := st.ListWorkflowRuns(ctx, "th-1", 10)
	t.Fatalf("expected verification run cancelled, got %+v", runs)
}

type autoApproveNotifier struct {
	coord *approval.Coordinator
	mu    sync.Mutex
	descs []string
}

func (n *autoApproveNotifier) SendApprovalPrompt(_ context.Context, _, approvalID, actionDesc string) (string, error) {
	n.mu.Lock()
	n.descs = append(n.descs, actionDesc)
	n.mu.Unlock()
	go func() {
		_, _ = n.coord.Decide(context.Background(), approvalID, "approved")
	}()
	return "dmsg-" + approvalID, nil
}

func (n *autoApproveNotifier) UpdateApprovalPrompt(_ context.Context, _, _, _, _ string) error {
	return nil
}

func (n *autoApproveNotifier) count(substr string) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	c := 0
	for _, d := range n.descs {
		if strings.Contains(d, substr) {
			c++
		}
	}
	return c
}

func setupPushDedupFixture(t *testing.T) (workspace.PrepareResult, string) {
	t.Helper()
	ctx := context.Background()
	repo := t.TempDir()
	for _, args := range [][]string{
		{"init", "-b", "main"},
		{"config", "user.email", "t@example.com"},
		{"config", "user.name", "Test"},
	} {
		gitOutputForSchedulerTest(t, repo, args...)
	}
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitOutputForSchedulerTest(t, repo, "add", "README.md")
	gitOutputForSchedulerTest(t, repo, "commit", "-m", "init")

	bare := filepath.Join(t.TempDir(), "origin.git")
	gitOutputForSchedulerTest(t, "", "clone", "--bare", repo, bare)
	gitOutputForSchedulerTest(t, repo, "remote", "add", "origin", bare)

	wsMgr := workspace.NewManager(t.TempDir())
	prep, err := wsMgr.Prepare(ctx, "th-push-dedup", store.Channel{ID: "ch-1", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = wsMgr.Cleanup(context.Background(), prep.WorkspacePath, prep.WorkspaceType)
	})
	return prep, bare
}

func configurePushChannel(t *testing.T, st *store.Store, repoURL string) {
	t.Helper()
	ctx := context.Background()
	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.RepoURL = repoURL
	ch.AutoPushBranch = false
	if err := st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}
}

func TestGitReportPushDeduplicationAndGuards(t *testing.T) {
	ctx := context.Background()
	prep, bare := setupPushDedupFixture(t)
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return reportAction("完成。"), nil
	})
	sched.SetWebUIPublicURL("http://127.0.0.1:8787")
	notifier := &autoApproveNotifier{coord: sched.coord}
	sched.coord.SetNotifier(notifier)
	configurePushChannel(t, st, "https://github.com/org/repo")

	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-push-dedup",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-push-dedup",
		Title:           "push dedup",
		WorkspacePath:   prep.WorkspacePath,
		WorkspaceType:   prep.WorkspaceType,
		BranchName:      prep.BranchName,
		BaseRef:         prep.BaseRef,
		NodeID:          store.DefaultNodeID,
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Clean worktree with zero commits ahead of base_ref: 0 approvals, 0 pushes, 0 WebUI diff links.
	if err := sched.HandleHumanMessage(ctx, "th-push-dedup", "问答一", "m-pd-0"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-push-dedup")
	if got := notifier.count("推送分支"); got != 0 {
		t.Fatalf("expected 0 push approvals with zero commits, got %d", got)
	}
	if got := fm.countSystem("已推送至远端"); got != 0 {
		t.Fatalf("expected 0 pushes with zero commits, got %d", got)
	}
	if got := fm.countSystem("WebUI Diff 审阅"); got != 0 {
		t.Fatalf("expected 0 WebUI diff links on clean zero-commit report, got %d", got)
	}

	// 2. First commit -> 1 approval, 1 push, persisted in thread_git_pushes.
	commitReportFileForSchedulerTest(t, prep.WorkspacePath, "a.txt", "a\n", "commit a")
	head1 := gitOutputForSchedulerTest(t, prep.WorkspacePath, "rev-parse", "HEAD")
	if err := sched.HandleHumanMessage(ctx, "th-push-dedup", "实现 A", "m-pd-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-push-dedup")
	if got := notifier.count("推送分支"); got != 1 {
		t.Fatalf("expected 1 push approval after first commit, got %d", got)
	}
	if got := fm.countSystem("已推送至远端"); got != 1 {
		t.Fatalf("expected 1 push after first commit, got %d", got)
	}
	if pushed, err := st.HasThreadGitPushHead(ctx, "th-push-dedup", head1); err != nil || !pushed {
		t.Fatalf("expected head1 %s recorded as pushed (pushed=%v err=%v)", head1, pushed, err)
	}
	if remoteSHA := gitOutputForSchedulerTest(t, bare, "rev-parse", "refs/heads/"+prep.BranchName); remoteSHA != head1 {
		t.Fatalf("remote branch %s = %s, want %s", prep.BranchName, remoteSHA, head1)
	}

	// 3. Second report at same HEAD -> 0 additional approvals, 0 additional pushes.
	if err := sched.HandleHumanMessage(ctx, "th-push-dedup", "纯问答", "m-pd-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-push-dedup")
	if got := notifier.count("推送分支"); got != 1 {
		t.Fatalf("expected same HEAD not to re-request push approval, got %d", got)
	}
	if got := fm.countSystem("已推送至远端"); got != 1 {
		t.Fatalf("expected same HEAD not to re-push, got %d", got)
	}

	// 4. New commit -> triggers 1 more approval and 1 more push (total 2).
	commitReportFileForSchedulerTest(t, prep.WorkspacePath, "b.txt", "b\n", "commit b")
	head2 := gitOutputForSchedulerTest(t, prep.WorkspacePath, "rev-parse", "HEAD")
	if err := sched.HandleHumanMessage(ctx, "th-push-dedup", "实现 B", "m-pd-3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-push-dedup")
	if got := notifier.count("推送分支"); got != 2 {
		t.Fatalf("expected new commit to trigger 2nd push approval, got %d", got)
	}
	if got := fm.countSystem("已推送至远端"); got != 2 {
		t.Fatalf("expected new commit to trigger 2nd push, got %d", got)
	}
	if remoteSHA := gitOutputForSchedulerTest(t, bare, "rev-parse", "refs/heads/"+prep.BranchName); remoteSHA != head2 {
		t.Fatalf("remote branch %s = %s, want %s", prep.BranchName, remoteSHA, head2)
	}
}

func TestGitReportSkipsPushWhenUpstreamMatchesHead(t *testing.T) {
	ctx := context.Background()
	prep, _ := setupPushDedupFixture(t)
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return reportAction("完成。"), nil
	})
	notifier := &autoApproveNotifier{coord: sched.coord}
	sched.coord.SetNotifier(notifier)
	configurePushChannel(t, st, "https://github.com/org/repo")

	commitReportFileForSchedulerTest(t, prep.WorkspacePath, "manual.txt", "m\n", "manual commit")
	// Simulate an agent/user pushing manually via shell before reporting (no thread_git_pushes row).
	gitOutputForSchedulerTest(t, prep.WorkspacePath, "push", "-u", "origin", prep.BranchName)

	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-push-upstream",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-push-upstream",
		Title:           "push upstream",
		WorkspacePath:   prep.WorkspacePath,
		WorkspaceType:   prep.WorkspaceType,
		BranchName:      prep.BranchName,
		BaseRef:         prep.BaseRef,
		NodeID:          store.DefaultNodeID,
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-push-upstream", "汇报", "m-up-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-push-upstream")

	if got := notifier.count("推送分支"); got != 0 {
		t.Fatalf("expected 0 push approvals when upstream matches HEAD, got %d", got)
	}
	if got := fm.countSystem("已推送至远端"); got != 0 {
		t.Fatalf("expected 0 pushes when upstream matches HEAD, got %d", got)
	}
}

func TestGitReportFailsClosedOnCollectDiffError(t *testing.T) {
	ctx := context.Background()
	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return reportAction("完成。"), nil
	})
	notifier := &autoApproveNotifier{coord: sched.coord}
	sched.coord.SetNotifier(notifier)
	configurePushChannel(t, st, "https://github.com/org/repo")

	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-push-err",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-push-err",
		Title:           "push err",
		WorkspacePath:   filepath.Join(t.TempDir(), "does-not-exist"),
		WorkspaceType:   "worktree",
		BranchName:      "agent-thread-th-push-err",
		BaseRef:         "main",
		NodeID:          store.DefaultNodeID,
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-push-err", "汇报", "m-err-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-push-err")

	if got := notifier.count("推送分支"); got != 0 {
		t.Fatalf("expected 0 push approvals on collectDiff error, got %d", got)
	}
	if got := fm.countSystem("已推送至远端"); got != 0 {
		t.Fatalf("expected 0 pushes on collectDiff error, got %d", got)
	}
}

func TestDynamicVerifyOnHandoffFromReviewer(t *testing.T) {
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "reviewer":
			return "请跑动态检查。\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"补测\",\"verify\":[\"echo ok\"]}\n```", nil
		default:
			return "完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
		}
	})
	// Ensure channel has NO configured VerifyTasks.
	setChannelVerifyTasks(t, st, func(ch *store.Channel) {
		ch.VerifyTasks = nil
	})
	wfExec := &schedWfExec{version: "v1"}
	installFakeWorkflow(sched, st, wfExec)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@审查者 检查", "m-dyn-ho"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		runs, _ := st.ListWorkflowRuns(ctx, "th-1", 10)
		if len(runs) == 1 && runs[0].Status == "success" && runs[0].TaskName == "verify-1" {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	runs, _ := st.ListWorkflowRuns(ctx, "th-1", 10)
	t.Fatalf("expected dynamic workflow run from reviewer handoff, got %+v", runs)
}

func TestDynamicVerifyOnReportBlocksFailureAndAllowsSuccess(t *testing.T) {
	ctx := context.Background()
	var turn atomic.Int32
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if turn.Add(1) == 1 {
			return "尝试结单。\n```action\n{\"action\":\"report\",\"summary\":\"done\",\"verify\":[{\"name\":\"smoke\",\"command\":\"false\"}]}\n```", nil
		}
		return "修复后结单。\n```action\n{\"action\":\"report\",\"summary\":\"done\",\"verify\":[{\"name\":\"smoke\",\"command\":\"true\"}]}\n```", nil
	})
	setChannelVerifyTasks(t, st, func(ch *store.Channel) {
		ch.VerifyTasks = nil
	})
	wfExec := &schedWfExec{
		version: "v1",
		runFn: func(_ context.Context, cmd string) (workspace.CommandResult, error) {
			if strings.TrimSpace(cmd) == "false" {
				return workspace.CommandResult{ExitCode: 1, DurationMs: 2, OutputTail: "fail"}, nil
			}
			return workspace.CommandResult{ExitCode: 0, DurationMs: 2, OutputTail: "ok"}, nil
		},
	}
	installFakeWorkflow(sched, st, wfExec)

	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-dyn-rep",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-dyn-rep",
		Title:           "dyn report",
		WorkspacePath:   t.TempDir(),
		WorkspaceType:   "worktree",
		BranchName:      "main",
		BaseRef:         "main",
		NodeID:          store.DefaultNodeID,
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-dyn-rep", "@执行者 结单", "m-dyn-rep-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-dyn-rep")
	th, _ := st.GetThread(ctx, "th-dyn-rep")
	if th.Status == "done" {
		t.Fatal("report with failing dynamic verify must not mark thread done")
	}

	if err := sched.HandleHumanMessage(ctx, "th-dyn-rep", "@执行者 重试结单", "m-dyn-rep-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-dyn-rep")
	th, _ = st.GetThread(ctx, "th-dyn-rep")
	if th.Status != "done" {
		t.Fatalf("report with passing dynamic verify should mark thread done, got %q", th.Status)
	}
}

func TestLateApprovalWaitDoesNotResurrectOutcomeUnknownRun(t *testing.T) {
	ctx := context.Background()
	var capturedMu sync.Mutex
	var capturedWait func(bool)
	st, sched, _, mockRT := setupSchedulerTest(t, func(runCtx context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		meta := runtime.TurnMetaFromContext(runCtx)
		if meta.OnApprovalWait == nil {
			return "", fmt.Errorf("missing OnApprovalWait callback")
		}
		capturedMu.Lock()
		capturedWait = meta.OnApprovalWait
		capturedMu.Unlock()
		meta.OnApprovalWait(true)
		return "", fmt.Errorf("turn execution outcome unknown after disconnect: %w: %w",
			node.ErrTurnOutcomeUnknown,
			&node.InFlightDisconnectError{
				NodeID: "nightwind",
				Method: "runtime.run_turn",
				Cause:  node.ErrNodeOffline,
			})
	})

	agent := store.Agent{ID: "executor", Name: "执行者", Runtime: "mock"}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	sid, err := mockRT.EnsureSession(ctx, agent, th, "")
	if err != nil {
		t.Fatal(err)
	}
	tc := &threadCtrl{}
	_, _, _, runID, _, err := sched.runRuntimeWithProgress(ctx, tc, th, agent, mockRT, sid, "prompt", 0, false, "", &turnMetrics{})
	if err == nil {
		t.Fatal("expected disconnect error from RunTurn")
	}

	sched.mu.Lock()
	waitingAfter := tc.waitingApproval
	reasonAfter := tc.waitReason
	sched.mu.Unlock()
	if waitingAfter || reasonAfter != "" {
		t.Fatalf("approval wait not cleared after RunTurn return: waiting=%v reason=%q", waitingAfter, reasonAfter)
	}

	run, err := st.GetRun(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "outcome_unknown" {
		t.Fatalf("run status after disconnect = %q, want outcome_unknown", run.Status)
	}

	capturedMu.Lock()
	late := capturedWait
	capturedMu.Unlock()
	if late == nil {
		t.Fatal("expected captured OnApprovalWait callback")
	}
	late(false)
	late(true)

	run, err = st.GetRun(ctx, runID)
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "outcome_unknown" {
		t.Fatalf("late OnApprovalWait resurrected run to %q, want outcome_unknown", run.Status)
	}
	counts, err := st.ActivityCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if counts.Runs != 0 {
		t.Fatalf("ActivityCounts.Runs = %d, want 0", counts.Runs)
	}
	sched.mu.Lock()
	waitingLate := tc.waitingApproval
	reasonLate := tc.waitReason
	sched.mu.Unlock()
	if waitingLate || reasonLate != "" {
		t.Fatalf("late OnApprovalWait mutated threadCtrl: waiting=%v reason=%q", waitingLate, reasonLate)
	}
}
