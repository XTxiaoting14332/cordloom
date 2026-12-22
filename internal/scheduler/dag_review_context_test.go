package scheduler

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

func TestDagReviewContextIsolatesCardFromWriteDeps(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	var mu sync.Mutex
	var reviewPrompts []string

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "planner":
			return "派发依赖链。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"依赖隔离审查\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"dep-a\",\"agent\":\"执行者\",\"goal\":\"新增 dep.txt\"},{\"id\":\"feat\",\"agent\":\"执行者\",\"goal\":\"新增 feat.txt 并补充边界\",\"deps\":[\"dep-a\"],\"review\":true,\"max_retries\":1}]}}\n```", nil
		case "reviewer":
			mu.Lock()
			reviewPrompts = append(reviewPrompts, p)
			mu.Unlock()
			return "审查通过，仅含 feat 变更。", nil
		default:
			if strings.Contains(p, "子任务「dep-a」") {
				if err := os.WriteFile(filepath.Join(th.WorkspacePath, "dep.txt"), []byte("from-dep-a-secret-token\n"), 0o644); err != nil {
					return "", err
				}
				return "已完成 dep-a。", nil
			}
			// Multi-commit inside feat + rework check: commit part 1 directly, leave part 2 for CommitTaskWorktree.
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "feat.txt"), []byte("feat-part-1\n"), 0o644); err != nil {
				return "", err
			}
			if _, err := workspace.RunCommand(ctx, th.WorkspacePath,
				`git -c user.name=t -c user.email=t@t add feat.txt && git -c user.name=t -c user.email=t@t commit -m "feat part 1"`, 10); err != nil {
				return "", err
			}
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "feat.txt"), []byte("feat-part-1\nfeat-part-2\n"), 0o644); err != nil {
				return "", err
			}
			return "已完成 feat（含两段提交）。", nil
		}
	}

	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	_ = st.SetSetting(ctx, "max_concurrent_runs", "4")
	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-rev-iso",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-rev-iso",
		Title:           "rev-iso",
		WorkspacePath:   repo,
		WorkspaceType:   "worktree",
		BranchName:      "main",
		BaseRef:         baseSHA,
		NodeID:          "local",
		Status:          "open",
		TurnBudget:      30,
	}); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-rev-iso", "@规划者 开始", "iso-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-rev-iso")
	graphs, _ := st.ListTaskGraphs(ctx, "th-rev-iso", 5)
	if len(graphs) != 1 {
		t.Fatalf("expected 1 graph, got %+v", graphs)
	}
	g := waitDagSettled(t, sched, st, "th-rev-iso", graphs[0].ID)
	if g.Status != "done" {
		t.Fatalf("graph status=%q summary=%s", g.Status, g.Summary)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(reviewPrompts) != 1 {
		t.Fatalf("expected 1 review prompt, got %d", len(reviewPrompts))
	}
	rp := reviewPrompts[0]
	if !strings.Contains(rp, "feat.txt") || !strings.Contains(rp, "feat-part-1") || !strings.Contains(rp, "feat-part-2") {
		t.Fatalf("expected full feat.txt diff across commits, got:\n%s", rp)
	}
	if strings.Contains(rp, "from-dep-a-secret-token") {
		t.Fatalf("review prompt must NOT leak dep-a diff content:\n%s", rp)
	}
	if !strings.Contains(rp, "已排除的前置写入任务：dep-a") {
		t.Fatalf("expected explicit excluded write dep note, got:\n%s", rp)
	}
	if !strings.Contains(rp, "不得仅凭执行者摘要判定通过") {
		t.Fatalf("expected full-coverage review guardrail, got:\n%s", rp)
	}
}

func TestDagReviewContextExcludesBuildArtifactsUnlessGoalRequests(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	artDir := filepath.Join(repo, "internal", "webui", "static", "assets")
	if err := os.MkdirAll(artDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "app.go"), []byte("package main\nfunc v() int { return 1 }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(artDir, "index-abc.js"), []byte("console.log('old');\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	git("add", "-A")
	git("commit", "-m", "seed source and asset")
	seededBase := git("rev-parse", "HEAD")

	// Create one commit touching both app.go and the bundled asset.
	if err := os.WriteFile(filepath.Join(repo, "app.go"), []byte("package main\nfunc v() int { return 2 }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	bigArt := "/*MINIFIED_MARKER*/" + strings.Repeat("a=1;", 500) + "\n"
	if err := os.WriteFile(filepath.Join(artDir, "index-abc.js"), []byte(bigArt), 0o644); err != nil {
		t.Fatal(err)
	}
	git("add", "-A")
	git("commit", "-m", "card change")
	cardSHA := git("rev-parse", "HEAD")
	_ = baseSHA

	st, sched, _ := setupContextLayerTest(t, newRecRuntime(nil))
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-art", ChannelID: "ch-1", DiscordThreadID: "dth-art", Title: "art",
		WorkspacePath: repo, WorkspaceType: "worktree", BranchName: "main", BaseRef: seededBase, NodeID: "local", Status: "open", TurnBudget: 10,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTaskGraph(ctx, store.TaskGraph{ID: "g-art", ThreadID: "th-art", CoordinatorAgentID: "planner", Status: "running", BaseSHA: seededBase}, nil); err != nil {
		t.Fatal(err)
	}
	eng := &dagEngine{sched: sched, ctx: ctx, threadID: "th-art", graphID: "g-art", nodeID: "local", baseSHA: seededBase, baseDone: true}
	th, _ := st.GetThread(ctx, "th-art")

	// Case 1: normal task goal omits artifact patch but lists omitted artifact and keeps app.go diff.
	p1 := eng.buildTaskReviewPrompt(ctx, th, store.DagTask{
		ID: "t1", Goal: "调整返回值为 2 并构建验证", AgentName: "执行者", ResultSHA: cardSHA, MaxRetries: 1,
	}, "已修改 app.go 并构建。", repo, "local", 1, 10)
	if !strings.Contains(p1, "return 2") {
		t.Fatalf("expected app.go source diff in review prompt:\n%s", p1)
	}
	if strings.Contains(p1, "MINIFIED_MARKER") {
		t.Fatalf("expected artifact patch omitted by default:\n%s", p1)
	}
	if !strings.Contains(p1, "internal/webui/static/assets/index-abc.js") || !strings.Contains(p1, "已省略的大型构建产物") {
		t.Fatalf("expected omitted artifact listed explicitly:\n%s", p1)
	}

	// Case 2: goal explicitly asks to review build artifacts -> included.
	p2 := eng.buildTaskReviewPrompt(ctx, th, store.DagTask{
		ID: "t2", Goal: "更新并审查 static/assets 构建产物", AgentName: "执行者", ResultSHA: cardSHA, MaxRetries: 1,
	}, "已更新构建产物。", repo, "local", 1, 10)
	if !strings.Contains(p2, "MINIFIED_MARKER") {
		t.Fatalf("expected artifact patch included when goal mentions build artifacts:\n%s", p2)
	}
}

func TestDagReviewContextTruncatesLargeDiffExplicitly(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	var big strings.Builder
	for i := 0; i < 900; i++ {
		big.WriteString("line content padding value for truncation test\n")
	}
	if err := os.WriteFile(filepath.Join(repo, "big.txt"), []byte(big.String()), 0o644); err != nil {
		t.Fatal(err)
	}
	git("add", "-A")
	git("commit", "-m", "huge source diff")
	cardSHA := git("rev-parse", "HEAD")

	st, sched, _ := setupContextLayerTest(t, newRecRuntime(nil))
	_ = st.CreateThread(ctx, store.Thread{
		ID: "th-big", ChannelID: "ch-1", DiscordThreadID: "dth-big", Title: "big",
		WorkspacePath: repo, WorkspaceType: "worktree", BranchName: "main", BaseRef: baseSHA, NodeID: "local", Status: "open", TurnBudget: 10,
	})
	_ = st.CreateTaskGraph(ctx, store.TaskGraph{ID: "g-big", ThreadID: "th-big", CoordinatorAgentID: "planner", Status: "running", BaseSHA: baseSHA}, nil)
	eng := &dagEngine{sched: sched, ctx: ctx, threadID: "th-big", graphID: "g-big", nodeID: "local", baseSHA: baseSHA, baseDone: true}
	th, _ := st.GetThread(ctx, "th-big")

	p := eng.buildTaskReviewPrompt(ctx, th, store.DagTask{
		ID: "t-big", Goal: "新增 big.txt", AgentName: "执行者", ResultSHA: cardSHA, MaxRetries: 1,
	}, "已写入。", repo, "local", 1, 10)
	if !strings.Contains(p, "已截断") || !strings.Contains(p, "git diff "+shortSHA(baseSHA)+".."+shortSHA(cardSHA)) {
		t.Fatalf("expected explicit truncation notice and follow-up git diff cmd:\n%s", p)
	}
	if len(p) > dagReviewDiffMaxBytes+4096 {
		t.Fatalf("review prompt too large: %d bytes", len(p))
	}
}

func TestDagReviewContextMatchesExactWorkspaceVersionVerifyRuns(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")
	if err := os.WriteFile(filepath.Join(repo, "ok.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	git("add", "-A")
	git("commit", "-m", "add ok.go")
	cardSHA := git("rev-parse", "HEAD")

	curVer, err := workspace.WorkspaceVersion(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}

	st, sched, _ := setupContextLayerTest(t, newRecRuntime(nil))
	_ = st.CreateThread(ctx, store.Thread{
		ID: "th-wf", ChannelID: "ch-1", DiscordThreadID: "dth-wf", Title: "wf",
		WorkspacePath: repo, WorkspaceType: "worktree", BranchName: "main", BaseRef: baseSHA, NodeID: "local", Status: "open", TurnBudget: 10,
	})
	_ = st.CreateTaskGraph(ctx, store.TaskGraph{ID: "g-wf", ThreadID: "th-wf", CoordinatorAgentID: "planner", Status: "running", BaseSHA: baseSHA}, nil)

	// Stale run on a different version must NOT appear.
	_ = st.CreateWorkflowRun(ctx, store.WorkflowRun{
		ID: "wf-stale", ThreadID: "th-wf", ChannelID: "ch-1", TaskName: "stale-lint",
		WorkspaceVersion: "tree:0000000000000000000000000000000000000000", Status: "success", ExitCode: 0, DurationMs: 500,
	})
	// Matching runs on curVer: one success, one failed with output tail.
	_ = st.CreateWorkflowRun(ctx, store.WorkflowRun{
		ID: "wf-ok", ThreadID: "th-wf", ChannelID: "ch-1", TaskName: "unit-test",
		WorkspaceVersion: curVer, Status: "success", ExitCode: 0, DurationMs: 1200,
	})
	_ = st.CreateWorkflowRun(ctx, store.WorkflowRun{
		ID: "wf-fail", ThreadID: "th-wf", ChannelID: "ch-1", TaskName: "vet-check",
		WorkspaceVersion: curVer, Status: "failed", ExitCode: 2, DurationMs: 3400, OutputTail: "unreachable code at ok.go:3",
	})

	eng := &dagEngine{sched: sched, ctx: ctx, threadID: "th-wf", graphID: "g-wf", nodeID: "local", baseSHA: baseSHA, baseDone: true}
	th, _ := st.GetThread(ctx, "th-wf")
	p := eng.buildTaskReviewPrompt(ctx, th, store.DagTask{
		ID: "t-wf", Goal: "新增 ok.go", AgentName: "执行者", ResultSHA: cardSHA, MaxRetries: 1,
	}, "已新增。", repo, "local", 1, 10)

	if strings.Contains(p, "stale-lint") {
		t.Fatalf("stale verification run leaked into review prompt:\n%s", p)
	}
	if !strings.Contains(p, "unit-test: success") || !strings.Contains(p, "vet-check: failed") || !strings.Contains(p, "unreachable code at ok.go:3") {
		t.Fatalf("expected matching verification runs in review prompt:\n%s", p)
	}
}

func TestDagReviewContextWarnsWhenWriteDepIsolationUnavailable(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")
	if err := os.WriteFile(filepath.Join(repo, "squashed.txt"), []byte("mixed changes\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	git("add", "-A")
	git("commit", "-m", "linear commit without dep merge")
	cardSHA := git("rev-parse", "HEAD")

	st, sched, _ := setupContextLayerTest(t, newRecRuntime(nil))
	_ = st.CreateThread(ctx, store.Thread{
		ID: "th-warn", ChannelID: "ch-1", DiscordThreadID: "dth-warn", Title: "warn",
		WorkspacePath: repo, WorkspaceType: "worktree", BranchName: "main", BaseRef: baseSHA, NodeID: "local", Status: "open", TurnBudget: 10,
	})
	_ = st.CreateTaskGraph(ctx, store.TaskGraph{ID: "g-warn", ThreadID: "th-warn", CoordinatorAgentID: "planner", Status: "running", BaseSHA: baseSHA}, []store.DagTask{
		{
			GraphID: "g-warn", ID: "dep-x", ThreadID: "th-warn", Access: "write", Status: "succeeded",
		},
		{
			GraphID: "g-warn", ID: "card-y", ThreadID: "th-warn", Access: "write", Deps: `["dep-x"]`,
			Status: "running",
		},
	})
	if err := st.SetDagTaskArtifacts(ctx, "g-warn", "dep-x", "deadbeefdeadbeefdeadbeefdeadbeefdeadbeef", "dep summary", "pending"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskArtifacts(ctx, "g-warn", "card-y", cardSHA, "fallback summary", "pending"); err != nil {
		t.Fatal(err)
	}

	eng := &dagEngine{sched: sched, ctx: ctx, threadID: "th-warn", graphID: "g-warn", nodeID: "local", baseSHA: baseSHA, baseDone: true}
	th, _ := st.GetThread(ctx, "th-warn")
	task, _ := st.GetDagTask(ctx, "g-warn", "card-y")
	p := eng.buildTaskReviewPrompt(ctx, th, task, "完成", repo, "local", 1, 10)

	if strings.Contains(p, "mixed changes") {
		t.Fatalf("must not dump unisolated diff when write dep merge commit is missing:\n%s", p)
	}
	if !strings.Contains(p, "未能从提交历史中精确剥离前置写入任务") || !strings.Contains(p, "fallback summary") {
		t.Fatalf("expected explicit isolation warning and fallback summary:\n%s", p)
	}
}

func TestBoundHeadAndTailPreservesConclusion(t *testing.T) {
	head := "OPENING_CONTEXT: " + strings.Repeat("过程日志", 400)
	tail := "\nFINAL_CONCLUSION: 全部 42 项测试通过，无遗留风险。"
	got := boundHeadAndTail(head+tail, 400)
	if !strings.Contains(got, "OPENING_CONTEXT:") {
		t.Fatalf("missing head context: %s", got)
	}
	if !strings.Contains(got, "FINAL_CONCLUSION: 全部 42 项测试通过") {
		t.Fatalf("missing tail conclusion: %s", got)
	}
	if !strings.Contains(got, "中间已省略") {
		t.Fatalf("missing omission marker: %s", got)
	}
	if len([]rune(got)) > 400 {
		t.Fatalf("exceeded maxRunes: %d", len([]rune(got)))
	}
}

func TestReviewContextHelpers(t *testing.T) {
	if !isBuildArtifactPath("internal/webui/static/assets/index-123.js") {
		t.Fatal("expected static/assets js to be artifact")
	}
	if !isBuildArtifactPath("web/dist/app.js") || !isBuildArtifactPath("bundle.min.css") || !isBuildArtifactPath("a.js.map") {
		t.Fatal("expected dist/min/map to be artifacts")
	}
	if isBuildArtifactPath("internal/build/runner.go") || isBuildArtifactPath("internal/scheduler/dag.go") {
		t.Fatal("source files must not be classified as artifacts")
	}
	if goalMentionsBuildArtifacts("修改逻辑并构建验证") {
		t.Fatal("plain build step must not disable artifact filtering")
	}
	if !goalMentionsBuildArtifacts("重新生成并检查构建产物") || !goalMentionsBuildArtifacts("check static/assets output") {
		t.Fatal("explicit artifact goal must opt in")
	}
	if isValidGitSHA("HEAD;rm -rf /") || isValidGitSHA("abc") || !isValidGitSHA("0123456789abcdef") {
		t.Fatal("unexpected isValidGitSHA verdict")
	}
	if got := shellQuote("a'b"); got != `'a'"'"'b'` {
		t.Fatalf("unexpected shellQuote: %q", got)
	}
	entries := parseNumstat("10\t2\tweb/src/App.tsx\n-\t-\timg.png\n")
	if len(entries) != 2 || entries[0].Path != "web/src/App.tsx" || !entries[1].isBinary() {
		t.Fatalf("unexpected parseNumstat: %+v", entries)
	}
}

func TestRenderReviewDiffSectionPatchFailed(t *testing.T) {
	rc := &reviewDiffContext{
		Isolated:    true,
		BaseSHA:     "111111111111222222222222",
		ResultSHA:   "333333333333444444444444",
		SourceFiles: []numstatEntry{{Added: "5", Deleted: "2", Path: "internal/scheduler/dag_review_context.go"}},
		PatchFailed: true,
		Warn:        "自动获取本卡源码 Diff 失败，请使用上方 git diff 命令按需查看。",
		DiffCmd:     "git diff 111111111111..333333333333",
	}
	var b strings.Builder
	renderReviewDiffSection(&b, store.DagTask{ID: "t-fail"}, rc)
	got := b.String()
	if strings.Contains(got, "无文本差异") || strings.Contains(got, "均为二进制") {
		t.Fatalf("patch failure must not claim binary/no-text diff:\n%s", got)
	}
	if !strings.Contains(got, "源码 Diff 获取失败") || !strings.Contains(got, rc.DiffCmd) || !strings.Contains(got, rc.Warn) {
		t.Fatalf("expected explicit diff failure guidance:\n%s", got)
	}
}

func TestRenderBackgroundVerifySectionIgnoresUnverifiedHistory(t *testing.T) {
	ctx := context.Background()
	st, _, _ := setupContextLayerTest(t, newRecRuntime(nil))
	const (
		threadID = "th-bg-hist"
		ver      = "tree:1111111111111111111111111111111111111111"
		sha      = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)
	if err := st.CreateThread(ctx, store.Thread{
		ID: threadID, ChannelID: "ch-1", DiscordThreadID: "dth-bg-hist", Title: "bg-hist",
		WorkspacePath: "", WorkspaceType: "empty", BranchName: "main", NodeID: "local", Status: "open", TurnBudget: 10,
	}); err != nil {
		t.Fatal(err)
	}

	seedRun := func(id, taskName, cfgHash, status string) {
		t.Helper()
		if err := st.CreateWorkflowRun(ctx, store.WorkflowRun{
			ID: id, ThreadID: threadID, ChannelID: "ch-1", TaskName: taskName,
			ConfigHash: cfgHash, WorkspaceVersion: ver, Status: status,
			Trigger: "dag_review", ExitCode: 0, DurationMs: 120,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Same version, same trigger ("dag_review"), same task name, different config/command.
	t.Run("DifferentCommandRunningDoesNotInheritHistoricalSuccess", func(t *testing.T) {
		seedRun("wf-diff-ok", "unit", "old-cmd-hash", "success")
		var b strings.Builder
		renderBackgroundVerifySection(&b, ctx, st, threadID, &dagReviewVerifyNotice{
			Tasks:     []store.VerifyTask{{Name: "unit", Command: "go test ./internal/scheduler", Enabled: true, Required: true}},
			ResultSHA: sha,
			Version:   ver,
			Snapshot:  func() (string, string) { return "running", "" },
		})
		got := b.String()
		if !strings.Contains(got, "unit（必需，状态：后台执行中）") {
			t.Fatalf("expected running status for current check, got:\n%s", got)
		}
		if strings.Contains(got, "已通过") {
			t.Fatalf("must not attribute historical success to current check:\n%s", got)
		}
		if !strings.Contains(got, "重复执行相同命令") {
			t.Fatalf("expected duplicate-execution avoidance hint:\n%s", got)
		}
	})

	t.Run("DifferentCommandRunningDoesNotInheritHistoricalFailure", func(t *testing.T) {
		seedRun("wf-diff-fail", "vet", "old-vet-hash", "failed")
		var b strings.Builder
		renderBackgroundVerifySection(&b, ctx, st, threadID, &dagReviewVerifyNotice{
			Tasks:     []store.VerifyTask{{Name: "vet", Command: "go vet ./internal/scheduler", Enabled: true, Required: true}},
			ResultSHA: sha,
			Version:   ver,
			Snapshot:  func() (string, string) { return "running", "" },
		})
		got := b.String()
		if !strings.Contains(got, "vet（必需，状态：后台执行中）") {
			t.Fatalf("expected running status for current check, got:\n%s", got)
		}
		if strings.Contains(got, "状态：失败") {
			t.Fatalf("must not attribute historical failure to current check:\n%s", got)
		}
	})

	t.Run("DifferentCommandCompletedUsesSnapshotNotHistoricalSuccess", func(t *testing.T) {
		seedRun("wf-diff-ok-2", "build", "old-build-hash", "success")
		var b strings.Builder
		renderBackgroundVerifySection(&b, ctx, st, threadID, &dagReviewVerifyNotice{
			Tasks:     []store.VerifyTask{{Name: "build", Command: "go build ./cmd/cordloom", Enabled: true, Required: true}},
			ResultSHA: sha,
			Version:   ver,
			Snapshot: func() (string, string) {
				return "failed", "- build：failed\n必需验证未通过：build(failed)"
			},
		})
		got := b.String()
		if !strings.Contains(got, "build（必需，状态：失败）") {
			t.Fatalf("expected failed status from current snapshot, got:\n%s", got)
		}
		if strings.Contains(got, "已通过") {
			t.Fatalf("must not leak historical success when current snapshot failed:\n%s", got)
		}
		if !strings.Contains(got, "后台验证摘要：") || !strings.Contains(got, "必需验证未通过：build(failed)") {
			t.Fatalf("expected background verify summary preserved:\n%s", got)
		}
	})

	t.Run("DifferentCommandCompletedUsesSnapshotNotHistoricalFailure", func(t *testing.T) {
		seedRun("wf-diff-fail-2", "lint", "old-lint-hash", "failed")
		var b strings.Builder
		renderBackgroundVerifySection(&b, ctx, st, threadID, &dagReviewVerifyNotice{
			Tasks:     []store.VerifyTask{{Name: "lint", Command: "go vet ./...", Enabled: true, Required: true}},
			ResultSHA: sha,
			Version:   ver,
			Snapshot: func() (string, string) {
				return "passed", "- lint：success"
			},
		})
		got := b.String()
		if !strings.Contains(got, "lint（必需，状态：已通过）") {
			t.Fatalf("expected passed status from current snapshot, got:\n%s", got)
		}
		if strings.Contains(got, "状态：失败") {
			t.Fatalf("must not leak historical failure when current snapshot passed:\n%s", got)
		}
		if !strings.Contains(got, "无需重复执行相同命令") {
			t.Fatalf("expected reuse/avoid-duplicate hint:\n%s", got)
		}
	})

	t.Run("MissingTaskInSnapshotShowsPendingNotHistory", func(t *testing.T) {
		seedRun("wf-miss-ok", "smoke", "same-or-old-hash", "success")
		var b strings.Builder
		renderBackgroundVerifySection(&b, ctx, st, threadID, &dagReviewVerifyNotice{
			Tasks: []store.VerifyTask{
				{Name: "lint", Command: "go vet ./...", Enabled: true, Required: true},
				{Name: "smoke", Command: "echo smoke", Enabled: true, Required: true},
			},
			ResultSHA: sha,
			Version:   ver,
			Snapshot: func() (string, string) {
				return "passed", "- lint：success"
			},
		})
		got := b.String()
		if !strings.Contains(got, "lint（必需，状态：已通过）") {
			t.Fatalf("expected lint passed from snapshot, got:\n%s", got)
		}
		if !strings.Contains(got, "smoke（必需，状态：待确认）") {
			t.Fatalf("expected unconfirmed smoke task to show 待确认 instead of historical success, got:\n%s", got)
		}
	})
}

func TestRenderBackgroundVerifySectionRoundStatesAndEdgeCases(t *testing.T) {
	const (
		sha = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		ver = "tree:2222222222222222222222222222222222222222"
	)

	t.Run("RoundCompletedReusedAndOptionalFailed", func(t *testing.T) {
		var b strings.Builder
		renderBackgroundVerifySection(&b, context.Background(), nil, "th-x", &dagReviewVerifyNotice{
			Tasks: []store.VerifyTask{
				{Name: "unit", Command: "go test ./...", Enabled: true, Required: true},
				{Name: "opt-lint", Command: "golangci-lint run", Enabled: true, Required: false},
			},
			ResultSHA: sha,
			Version:   ver,
			Snapshot: func() (string, string) {
				return "optional_failed", "- unit：复用已验证结果\n- opt-lint：failed\n可选验证未通过（不阻断审查）：opt-lint(failed)"
			},
		})
		got := b.String()
		if !strings.Contains(got, "unit（必需，状态：已通过（复用已验证结果））") {
			t.Fatalf("expected reused status, got:\n%s", got)
		}
		if !strings.Contains(got, "opt-lint（可选，状态：失败）") {
			t.Fatalf("expected optional failed status, got:\n%s", got)
		}
	})

	t.Run("InvalidatedAndUnverifiedNeverReportPassed", func(t *testing.T) {
		var b1 strings.Builder
		renderBackgroundVerifySection(&b1, context.Background(), nil, "th-x", &dagReviewVerifyNotice{
			Tasks:     []store.VerifyTask{{Name: "unit", Command: "go test ./...", Enabled: true, Required: true}},
			ResultSHA: sha,
			Version:   ver,
			Snapshot: func() (string, string) {
				return "failed", "- unit：success\n审查验证：验证命令改写了工作区内容，结果已作废"
			},
		})
		if got := b1.String(); !strings.Contains(got, "unit（必需，状态：已作废）") || strings.Contains(got, "状态：已通过") {
			t.Fatalf("invalidated result must not report passed:\n%s", got)
		}

		var b2 strings.Builder
		renderBackgroundVerifySection(&b2, context.Background(), nil, "th-x", &dagReviewVerifyNotice{
			Tasks:     []store.VerifyTask{{Name: "unit", Command: "go test ./...", Enabled: true, Required: true}},
			ResultSHA: sha,
			Version:   ver,
			Snapshot: func() (string, string) {
				return "failed", "- unit：success\n审查验证：无法复核工作区版本：timeout"
			},
		})
		if got := b2.String(); !strings.Contains(got, "unit（必需，状态：待确认）") || strings.Contains(got, "状态：已通过") {
			t.Fatalf("unverified version result must not report passed:\n%s", got)
		}
	})

	t.Run("CancelledEmptyStateAndColonInName", func(t *testing.T) {
		var b1 strings.Builder
		renderBackgroundVerifySection(&b1, context.Background(), nil, "th-x", &dagReviewVerifyNotice{
			Tasks: []store.VerifyTask{
				{Name: "unit", Command: "go test ./...", Enabled: true, Required: true},
				{Name: "later", Command: "echo later", Enabled: true, Required: true},
			},
			ResultSHA: sha,
			Version:   ver,
			Snapshot: func() (string, string) {
				return "cancelled", "- unit：cancelled\n审查验证：已取消"
			},
		})
		if got := b1.String(); !strings.Contains(got, "unit（必需，状态：已取消）") || !strings.Contains(got, "later（必需，状态：已取消）") {
			t.Fatalf("expected cancelled statuses, got:\n%s", got)
		}

		var b2 strings.Builder
		renderBackgroundVerifySection(&b2, context.Background(), nil, "th-x", &dagReviewVerifyNotice{
			Tasks:     []store.VerifyTask{{Name: "unit", Command: "go test ./...", Enabled: true, Required: true}},
			ResultSHA: sha,
			Version:   ver,
			Snapshot:  func() (string, string) { return "", "" },
		})
		if got := b2.String(); !strings.Contains(got, "当前状态：待确认") || !strings.Contains(got, "unit（必需，状态：待确认）") {
			t.Fatalf("expected empty snapshot state to show 待确认, got:\n%s", got)
		}

		var b3 strings.Builder
		renderBackgroundVerifySection(&b3, context.Background(), nil, "th-x", &dagReviewVerifyNotice{
			Tasks:     []store.VerifyTask{{Name: "check：unit", Command: "go test ./...", Enabled: true, Required: true}},
			ResultSHA: sha,
			Version:   ver,
			Snapshot: func() (string, string) {
				return "passed", "- check：unit：success"
			},
		})
		if got := b3.String(); !strings.Contains(got, "check：unit（必需，状态：已通过）") {
			t.Fatalf("expected name containing fullwidth colon to match snapshot, got:\n%s", got)
		}
	})

	t.Run("RedactsAndTruncatesFieldsAndSummary", func(t *testing.T) {
		secret := "ghp_1234567890abcdefghijklmnopqrstuvwxyz1234"
		longName := "task-" + strings.Repeat("n", 90)
		longCmd := "TOKEN=" + secret + " echo " + strings.Repeat("c", 200)
		longReport := "detail TOKEN=" + secret + " " + strings.Repeat("r", dagReviewVerifyNoticeReportRunes+150)

		var b strings.Builder
		renderBackgroundVerifySection(&b, context.Background(), nil, "th-x", &dagReviewVerifyNotice{
			Tasks:     []store.VerifyTask{{Name: longName, Command: longCmd, Enabled: true, Required: true}},
			ResultSHA: sha,
			Version:   ver,
			Snapshot:  func() (string, string) { return "passed", longReport },
		})
		got := b.String()
		if strings.Contains(got, secret) {
			t.Fatalf("secret leaked in background verify section:\n%s", got)
		}
		if strings.Contains(got, longName) {
			t.Fatalf("long task name was not truncated:\n%s", got)
		}
		if strings.Contains(got, strings.Repeat("c", 200)) {
			t.Fatalf("long command was not truncated:\n%s", got)
		}
		idx := strings.Index(got, "后台验证摘要：\n")
		if idx < 0 {
			t.Fatalf("missing summary header:\n%s", got)
		}
		summary := strings.TrimSpace(got[idx+len("后台验证摘要：\n"):])
		if utf8.RuneCountInString(summary) > dagReviewVerifyNoticeReportRunes {
			t.Fatalf("summary exceeded max runes: %d > %d", utf8.RuneCountInString(summary), dagReviewVerifyNoticeReportRunes)
		}
		if !strings.Contains(got, "无需重复执行相同命令") {
			t.Fatalf("missing avoid-duplicate hint:\n%s", got)
		}
	})
}

func TestDagReviewContextBackgroundVerifyRunningVsCompletedPrompt(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")
	if err := os.WriteFile(filepath.Join(repo, "item.go"), []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	git("add", "-A")
	git("commit", "-m", "add item.go")
	cardSHA := git("rev-parse", "HEAD")

	ver, err := workspace.WorkspaceVersion(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}

	st, sched, _ := setupContextLayerTest(t, newRecRuntime(nil))
	_ = st.CreateThread(ctx, store.Thread{
		ID: "th-bg-e2e", ChannelID: "ch-1", DiscordThreadID: "dth-bg-e2e", Title: "bg-e2e",
		WorkspacePath: repo, WorkspaceType: "worktree", BranchName: "main", BaseRef: baseSHA, NodeID: "local", Status: "open", TurnBudget: 10,
	})
	_ = st.CreateTaskGraph(ctx, store.TaskGraph{ID: "g-bg-e2e", ThreadID: "th-bg-e2e", CoordinatorAgentID: "planner", Status: "running", BaseSHA: baseSHA}, nil)

	// Seed a historical success for the exact same version, trigger, and task name.
	if err := st.CreateWorkflowRun(ctx, store.WorkflowRun{
		ID: "wf-hist-ok", ThreadID: "th-bg-e2e", ChannelID: "ch-1", TaskName: "unit",
		ConfigHash: "different-cfg", WorkspaceVersion: ver, Status: "success", Trigger: "dag_review", ExitCode: 0, DurationMs: 50,
	}); err != nil {
		t.Fatal(err)
	}

	eng := &dagEngine{sched: sched, ctx: ctx, threadID: "th-bg-e2e", graphID: "g-bg-e2e", nodeID: "local", baseSHA: baseSHA, baseDone: true}
	th, _ := st.GetThread(ctx, "th-bg-e2e")
	tasks := []store.VerifyTask{{Name: "unit", Command: "go test ./internal/scheduler", Enabled: true, Required: true}}

	// While current round is running, prompt must NOT show historical 已通过.
	pRunning := eng.buildTaskReviewPromptWithVerify(ctx, th, store.DagTask{
		ID: "t-bg", Goal: "新增 item.go", AgentName: "执行者", ResultSHA: cardSHA, MaxRetries: 1,
	}, "已新增。", repo, "local", 1, 10, &dagReviewVerifyNotice{
		Tasks:     tasks,
		ResultSHA: cardSHA,
		Version:   ver,
		Snapshot:  func() (string, string) { return "running", "" },
	})
	if !strings.Contains(pRunning, "unit（必需，状态：后台执行中）") || strings.Contains(pRunning, "unit（必需，状态：已通过）") {
		t.Fatalf("running prompt must not inherit historical success:\n%s", pRunning)
	}
	if !strings.Contains(pRunning, "不要无理由重复运行相同检查") {
		t.Fatalf("running prompt missing duplicate-execution hint:\n%s", pRunning)
	}

	// Once current round completes, prompt reflects the real round snapshot.
	pDone := eng.buildTaskReviewPromptWithVerify(ctx, th, store.DagTask{
		ID: "t-bg", Goal: "新增 item.go", AgentName: "执行者", ResultSHA: cardSHA, MaxRetries: 1,
	}, "已新增。", repo, "local", 1, 10, &dagReviewVerifyNotice{
		Tasks:     tasks,
		ResultSHA: cardSHA,
		Version:   ver,
		Snapshot:  func() (string, string) { return "passed", "- unit：success" },
	})
	if !strings.Contains(pDone, "当前状态：已通过") || !strings.Contains(pDone, "unit（必需，状态：已通过）") || !strings.Contains(pDone, "后台验证摘要：\n- unit：success") {
		t.Fatalf("completed prompt missing real snapshot outcome:\n%s", pDone)
	}
}
