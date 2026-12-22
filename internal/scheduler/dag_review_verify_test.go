package scheduler

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/prompt"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// spyVerifyExecutor wraps a local node.Executor to observe and synchronize
// isolated per-card review verification worktrees, commands, and versions.
type spyVerifyExecutor struct {
	node.Executor

	mu             sync.Mutex
	prepared       []workspace.TaskWorktree
	prepareReqs    []workspace.TaskWorktreeRequest
	released       []workspace.TaskWorktree
	inFlightByPath map[string]int
	releaseWhileOp []string
	cmdCalls       []spyCmdCall

	onPrepare          func(ctx context.Context, req workspace.TaskWorktreeRequest) (workspace.TaskWorktree, bool, error)
	onRunCommand       func(ctx context.Context, wsPath, command string, timeoutSec int) (workspace.CommandResult, bool, error)
	onWorkspaceVersion func(ctx context.Context, wsPath string) (string, bool, error)
	onRelease          func(tw workspace.TaskWorktree)
}

type spyCmdCall struct {
	wsPath  string
	command string
}

func newSpyVerifyExecutor(base node.Executor) *spyVerifyExecutor {
	return &spyVerifyExecutor{
		Executor:       base,
		inFlightByPath: make(map[string]int),
	}
}

func (s *spyVerifyExecutor) PrepareTaskWorktree(ctx context.Context, req workspace.TaskWorktreeRequest) (workspace.TaskWorktree, error) {
	if s.onPrepare != nil {
		if tw, override, err := s.onPrepare(ctx, req); override {
			if err == nil {
				s.mu.Lock()
				s.prepareReqs = append(s.prepareReqs, req)
				s.prepared = append(s.prepared, tw)
				s.mu.Unlock()
			}
			return tw, err
		}
	}
	tw, err := s.Executor.PrepareTaskWorktree(ctx, req)
	if err == nil {
		s.mu.Lock()
		s.prepareReqs = append(s.prepareReqs, req)
		s.prepared = append(s.prepared, tw)
		s.mu.Unlock()
	}
	return tw, err
}

func (s *spyVerifyExecutor) ReleaseTaskWorktree(ctx context.Context, tw workspace.TaskWorktree) (workspace.TaskWorktreeRelease, error) {
	s.mu.Lock()
	if s.inFlightByPath[filepath.Clean(tw.Path)] > 0 {
		s.releaseWhileOp = append(s.releaseWhileOp, tw.Path)
	}
	s.released = append(s.released, tw)
	onRel := s.onRelease
	s.mu.Unlock()
	if onRel != nil {
		onRel(tw)
	}
	return s.Executor.ReleaseTaskWorktree(ctx, tw)
}

func (s *spyVerifyExecutor) WorkspaceVersion(ctx context.Context, wsPath string) (string, error) {
	if s.onWorkspaceVersion != nil {
		if ver, override, err := s.onWorkspaceVersion(ctx, wsPath); override {
			return ver, err
		}
	}
	return s.Executor.WorkspaceVersion(ctx, wsPath)
}

func (s *spyVerifyExecutor) RunCommand(ctx context.Context, wsPath, command string, timeoutSec int) (workspace.CommandResult, error) {
	cleanPath := filepath.Clean(wsPath)
	s.mu.Lock()
	s.inFlightByPath[cleanPath]++
	s.cmdCalls = append(s.cmdCalls, spyCmdCall{wsPath: wsPath, command: command})
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.inFlightByPath[cleanPath]--
		s.mu.Unlock()
	}()

	if s.onRunCommand != nil {
		if res, override, err := s.onRunCommand(ctx, wsPath, command, timeoutSec); override {
			return res, err
		}
	}
	return s.Executor.RunCommand(ctx, wsPath, command, timeoutSec)
}

func (s *spyVerifyExecutor) snapshot() (reqs []workspace.TaskWorktreeRequest, prepared, released []workspace.TaskWorktree, releaseWhileOp []string, cmds []spyCmdCall) {
	s.mu.Lock()
	defer s.mu.Unlock()
	reqs = append([]workspace.TaskWorktreeRequest(nil), s.prepareReqs...)
	prepared = append([]workspace.TaskWorktree(nil), s.prepared...)
	released = append([]workspace.TaskWorktree(nil), s.released...)
	releaseWhileOp = append([]string(nil), s.releaseWhileOp...)
	cmds = append([]spyCmdCall(nil), s.cmdCalls...)
	return
}

func (s *spyVerifyExecutor) activeSlots(sched *Scheduler, nodeID string) int {
	sched.semMu.Lock()
	defer sched.semMu.Unlock()
	return sched.activeSlotsByNode[nodeID]
}

func setupDagReviewVerifyEnv(t *testing.T, rt runtime.Runtime) (*store.Store, *Scheduler, *workspace.Manager, *spyVerifyExecutor, string, func(...string) string) {
	t.Helper()
	st, sched, wsMgr, spy, repo, git, _ := setupDagReviewVerifyEnvWithDB(t, rt)
	return st, sched, wsMgr, spy, repo, git
}

func setupDagReviewVerifyEnvWithDB(t *testing.T, rt runtime.Runtime) (*store.Store, *Scheduler, *workspace.Manager, *spyVerifyExecutor, string, func(...string) string, string) {
	t.Helper()
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	st, sched, wsMgr, dbPath := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": rt})
	baseNode := node.NewLocalNode(wsMgr, map[string]runtime.Runtime{"mock": rt})
	spy := newSpyVerifyExecutor(baseNode)
	sched.nodeExecOverride = func(string) (node.Executor, error) { return spy, nil }

	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.VerifyTasks = nil
	if err := st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}
	_ = baseSHA
	return st, sched, wsMgr, spy, repo, git, dbPath
}

func seedDagReviewVerifyThread(t *testing.T, st *store.Store, thID, repo, baseSHA string) {
	t.Helper()
	if err := st.CreateThread(context.Background(), store.Thread{
		ID:              thID,
		ChannelID:       "ch-1",
		DiscordThreadID: "d" + thID,
		Title:           thID,
		WorkspacePath:   repo,
		WorkspaceType:   "worktree",
		BranchName:      "main",
		BaseRef:         baseSHA,
		NodeID:          "local",
		Status:          "open",
		TurnBudget:      40,
	}); err != nil {
		t.Fatal(err)
	}
}

func waitTaskInReview(t *testing.T, st *store.Store, graphID, taskID string) store.DagTask {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		tk, err := st.GetDagTask(context.Background(), graphID, taskID)
		if err == nil && tk.Status == "in_review" {
			return tk
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("task %s in graph %s never reached in_review", taskID, graphID)
	return store.DagTask{}
}

func boolPtr(v bool) *bool { return &v }

func isVerifyReq(req workspace.TaskWorktreeRequest) bool {
	return strings.Contains(req.TaskID, "-rv-")
}

func isReviewReq(req workspace.TaskWorktreeRequest) bool {
	return strings.Contains(req.TaskID, "-rev-")
}

func TestDagReviewVerifySubmissionValidationAndPersistence(t *testing.T) {
	ctx := context.Background()
	var plannerTurns atomic.Int32
	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			if plannerTurns.Add(1) == 1 {
				return "派发带单卡验证的任务图。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"单卡验证\",\"dispatch\":{\"auto_report\":true,\"verify\":[\"echo graph-gate\"],\"tasks\":[{\"id\":\"feat\",\"agent\":\"执行者\",\"goal\":\"写 app.txt\",\"review\":true,\"verify\":[\"echo unit\",{\"name\":\"lint\",\"command\":\"echo lint\",\"timeout_sec\":120,\"required\":false}]},{\"id\":\"plain\",\"agent\":\"执行者\",\"goal\":\"未配置验证\",\"review\":false}]}}\n```", nil
			}
			return "收到汇报。", nil
		}
		if agent.ID == "reviewer" {
			return "审查通过。", nil
		}
		_ = os.WriteFile(filepath.Join(th.WorkspacePath, "app.txt"), []byte("ok\n"), 0o644)
		return "done", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _, _, repo, git := setupDagReviewVerifyEnv(t, rt)
	baseSHA := git("rev-parse", "HEAD")
	_ = st.SetSetting(ctx, "max_concurrent_runs", "4")
	seedDagReviewVerifyThread(t, st, "th-rv-val", repo, baseSHA)

	// Add an explicit read-only pool test agent.
	if err := st.CreateAgent(ctx, store.Agent{
		ID: "reader2", Name: "只读2", Runtime: "mock", Mode: "plan", Enabled: true,
	}); err != nil {
		t.Fatal(err)
	}

	// 1. Dispatch action path converts and persists both graph-level and task-level verify independently.
	if err := sched.HandleHumanMessage(ctx, "th-rv-val", "@规划者 开始", "rv-val-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-rv-val")
	graphs, _ := st.ListTaskGraphs(ctx, "th-rv-val", 5)
	if len(graphs) != 1 {
		t.Fatalf("expected 1 graph, got %+v", graphs)
	}
	g := waitDagSettled(t, sched, st, "th-rv-val", graphs[0].ID)
	if g.Status != "done" {
		t.Fatalf("graph=%q summary=%s", g.Status, g.Summary)
	}
	if len(g.VerifyTasks) != 1 || g.VerifyTasks[0].Command != "echo graph-gate" {
		t.Fatalf("unexpected graph verify tasks: %+v", g.VerifyTasks)
	}
	tasks := graphTasks(t, st, g.ID)
	feat := tasks["feat"]
	if len(feat.VerifyTasks) != 2 {
		t.Fatalf("expected 2 persisted verify tasks on feat, got %+v", feat.VerifyTasks)
	}
	if feat.VerifyTasks[0].Command != "echo unit" || !feat.VerifyTasks[0].Required || !feat.VerifyTasks[0].Enabled || feat.VerifyTasks[0].Trigger != "always" {
		t.Fatalf("unexpected feat verify[0]: %+v", feat.VerifyTasks[0])
	}
	if feat.VerifyTasks[1].Name != "lint" || feat.VerifyTasks[1].Required || feat.VerifyTasks[1].TimeoutSec != 120 {
		t.Fatalf("unexpected feat verify[1]: %+v", feat.VerifyTasks[1])
	}
	if len(tasks["plain"].VerifyTasks) != 0 {
		t.Fatalf("unconfigured task should keep empty verify tasks, got %+v", tasks["plain"].VerifyTasks)
	}

	// 2. Direct SubmitBoardTasks rejects invalid configs.
	tooMany := make([]prompt.ActionVerifyTask, prompt.MaxDynamicVerifyTasks+1)
	for i := range tooMany {
		tooMany[i] = prompt.ActionVerifyTask{Name: fmt.Sprintf("v-%d", i), Command: "true"}
	}
	badCases := []struct {
		name string
		task BoardTaskInput
	}{
		{name: "no review", task: BoardTaskInput{ID: "bad-nr", Agent: "executor", Goal: "g", Verify: []prompt.ActionVerifyTask{{Command: "true"}}}},
		{name: "read agent", task: BoardTaskInput{ID: "bad-ro", Agent: "reviewer", Goal: "g", Review: true, Verify: []prompt.ActionVerifyTask{{Command: "true"}}}},
		{name: "read pool", task: BoardTaskInput{ID: "bad-rp", Pool: []string{"reviewer", "reader2"}, Goal: "g", Review: true, Verify: []prompt.ActionVerifyTask{{Command: "true"}}}},
		{name: "empty command", task: BoardTaskInput{ID: "bad-ec", Agent: "executor", Goal: "g", Review: true, Verify: []prompt.ActionVerifyTask{{Command: "   "}}}},
		{name: "duplicate name", task: BoardTaskInput{ID: "bad-dn", Agent: "executor", Goal: "g", Review: true, Verify: []prompt.ActionVerifyTask{{Name: "dup", Command: "true"}, {Name: "dup", Command: "echo ok"}}}},
		{name: "negative timeout", task: BoardTaskInput{ID: "bad-nt", Agent: "executor", Goal: "g", Review: true, Verify: []prompt.ActionVerifyTask{{Command: "true", TimeoutSec: -5}}}},
		{name: "too many", task: BoardTaskInput{ID: "bad-tm", Agent: "executor", Goal: "g", Review: true, Verify: tooMany}},
	}
	for _, tc := range badCases {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			if _, err := sched.SubmitBoardTasks(ctx, "th-rv-val", SubmitBoardRequest{Tasks: []BoardTaskInput{tc.task}}); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}

	// Empty slice verify is allowed on non-review/read tasks as unconfigured.
	resEmpty, err := sched.SubmitBoardTasks(ctx, "th-rv-val", SubmitBoardRequest{
		Tasks: []BoardTaskInput{{ID: "empty-ok", Agent: "reviewer", Goal: "read only", Verify: []prompt.ActionVerifyTask{}}},
	})
	if err != nil {
		t.Fatalf("empty verify slice should be allowed: %v", err)
	}
	waitDagSettled(t, sched, st, "th-rv-val", resEmpty.GraphID)
	if tk := graphTasks(t, st, resEmpty.GraphID)["empty-ok"]; len(tk.VerifyTasks) != 0 {
		t.Fatalf("expected empty verify tasks, got %+v", tk.VerifyTasks)
	}

	// 2b. Append path persists per-task verify config onto an active graph.
	appHold := make(chan struct{})
	appStarted := make(chan struct{})
	rtApp := newRecRuntime(func(_ context.Context, agent store.Agent, th store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "reviewer" {
			return "审查通过。", nil
		}
		if strings.Contains(p, "hold-card") {
			close(appStarted)
			<-appHold
			return "hold done", nil
		}
		_ = os.WriteFile(filepath.Join(th.WorkspacePath, "app-card.txt"), []byte("ok\n"), 0o644)
		return "app done", nil
	})
	stApp, schedApp, _, _, repoApp, gitApp := setupDagReviewVerifyEnv(t, rtApp)
	baseApp := gitApp("rev-parse", "HEAD")
	_ = stApp.SetSetting(ctx, "max_concurrent_runs", "4")
	seedDagReviewVerifyThread(t, stApp, "th-rv-app", repoApp, baseApp)
	resBase, err := schedApp.SubmitBoardTasks(ctx, "th-rv-app", SubmitBoardRequest{
		AutoReport: true,
		Tasks:      []BoardTaskInput{{ID: "hold", Agent: "executor", Goal: "hold-card"}},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks base: %v", err)
	}
	<-appStarted
	resApp, err := schedApp.SubmitBoardTasks(ctx, "th-rv-app", SubmitBoardRequest{
		Append: true,
		Tasks: []BoardTaskInput{{
			ID: "app-feat", Agent: "executor", Goal: "append write", Review: true, Reviewer: "reviewer",
			Verify: []prompt.ActionVerifyTask{{Name: "app-unit", Command: "true", Required: boolPtr(true)}},
		}},
	})
	close(appHold)
	if err != nil {
		t.Fatalf("SubmitBoardTasks append: %v", err)
	}
	if !resApp.Appended || resApp.GraphID != resBase.GraphID {
		t.Fatalf("expected append to %q, got %+v", resBase.GraphID, resApp)
	}
	gApp := waitDagSettled(t, schedApp, stApp, "th-rv-app", resBase.GraphID)
	if gApp.Status != "done" {
		t.Fatalf("append graph=%q summary=%s", gApp.Status, gApp.Summary)
	}
	if tk := graphTasks(t, stApp, resBase.GraphID)["app-feat"]; len(tk.VerifyTasks) != 1 || tk.VerifyTasks[0].Name != "app-unit" {
		t.Fatalf("expected appended verify task persisted, got %+v", tk.VerifyTasks)
	}

	// 3. Direct SubmitBoardTasks persists via ReplacePaused as well.
	seedDagGraph(t, st, "th-rv-val", "g-paused-rv", "planner", dagTask("old", "executor", "执行者", "write", "old"))
	_ = st.SetTaskGraphStatus(ctx, "g-paused-rv", []string{"active"}, "paused", "paused")
	resRep, err := sched.SubmitBoardTasks(ctx, "th-rv-val", SubmitBoardRequest{
		ReplacePaused: true,
		Tasks: []BoardTaskInput{
			{
				ID:       "rep-feat",
				Agent:    "executor",
				Goal:     "write replaced",
				Review:   true,
				Reviewer: "reviewer",
				Verify: []prompt.ActionVerifyTask{
					{Name: "unit", Command: "true", TimeoutSec: 60, Required: boolPtr(true)},
					{Name: "opt", Command: "true", Required: boolPtr(false)},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks replace_paused: %v", err)
	}
	waitDagSettled(t, sched, st, "th-rv-val", resRep.GraphID)
	repTask := graphTasks(t, st, resRep.GraphID)["rep-feat"]
	if len(repTask.VerifyTasks) != 2 || repTask.VerifyTasks[0].Name != "unit" || repTask.VerifyTasks[1].Required {
		t.Fatalf("unexpected replaced verify tasks: %+v", repTask.VerifyTasks)
	}
}

func TestDagReviewVerifyTrueOverlapAndIsolation(t *testing.T) {
	ctx := context.Background()
	verifyEntered := make(chan string, 1)
	reviewEntered := make(chan string, 1)
	releaseVerify := make(chan struct{})
	releaseReview := make(chan struct{})
	var mu sync.Mutex
	var reviewPrompt string
	var verifyWSPath string
	var reviewWSPath string
	var verifyHead string
	var reviewHead string

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "reviewer" {
			mu.Lock()
			reviewPrompt = p
			reviewWSPath = th.WorkspacePath
			mu.Unlock()
			if res, err := workspace.RunCommand(ctx, th.WorkspacePath, "git rev-parse HEAD", 10); err == nil {
				mu.Lock()
				reviewHead = strings.TrimSpace(res.OutputTail)
				mu.Unlock()
			}
			select {
			case reviewEntered <- th.WorkspacePath:
			default:
			}
			// Must NOT complete until verify is concurrently running.
			select {
			case <-releaseReview:
			case <-time.After(5 * time.Second):
				return "", errors.New("timed out waiting for overlap barrier in reviewer")
			}
			return "已完整审查全部 Diff，通过。", nil
		}
		_ = os.WriteFile(filepath.Join(th.WorkspacePath, "feat.txt"), []byte("hello-overlap\n"), 0o644)
		return "完成 feat.txt。", nil
	}

	rt := newRecRuntime(handler)
	st, sched, _, spy, repo, git := setupDagReviewVerifyEnv(t, rt)
	baseSHA := git("rev-parse", "HEAD")
	// Single agent slot proves background verify does NOT occupy an agent slot!
	if err := st.SetSetting(ctx, "max_concurrent_runs", "1"); err != nil {
		t.Fatal(err)
	}
	seedDagReviewVerifyThread(t, st, "th-rv-overlap", repo, baseSHA)

	spy.onRunCommand = func(rctx context.Context, wsPath, command string, _ int) (workspace.CommandResult, bool, error) {
		if !strings.Contains(command, "SENTINEL_OVERLAP") {
			return workspace.CommandResult{}, false, nil
		}
		mu.Lock()
		verifyWSPath = wsPath
		mu.Unlock()
		if res, err := spy.Executor.RunCommand(rctx, wsPath, "git rev-parse HEAD", 10); err == nil {
			mu.Lock()
			verifyHead = strings.TrimSpace(res.OutputTail)
			mu.Unlock()
		}
		select {
		case verifyEntered <- wsPath:
		default:
		}
		// Must NOT complete until reviewer is concurrently running.
		select {
		case <-releaseVerify:
			return workspace.CommandResult{ExitCode: 0, OutputTail: "overlap ok", DurationMs: 5}, true, nil
		case <-rctx.Done():
			return workspace.CommandResult{ExitCode: -1, OutputTail: rctx.Err().Error()}, true, rctx.Err()
		case <-time.After(5 * time.Second):
			return workspace.CommandResult{ExitCode: 1, OutputTail: "barrier timeout"}, true, nil
		}
	}

	res, err := sched.SubmitBoardTasks(ctx, "th-rv-overlap", SubmitBoardRequest{
		AutoReport: true,
		Tasks: []BoardTaskInput{
			{
				ID:       "feat",
				Agent:    "executor",
				Goal:     "编写 feat.txt",
				Review:   true,
				Reviewer: "reviewer",
				Verify:   []prompt.ActionVerifyTask{{Name: "unit-overlap", Command: "echo SENTINEL_OVERLAP"}},
			},
		},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks: %v", err)
	}

	// Wait for BOTH verify and review to be concurrently active at the same instant.
	select {
	case <-verifyEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("background verify never entered")
	}
	select {
	case <-reviewEntered:
	case <-time.After(5 * time.Second):
		close(releaseVerify)
		t.Fatal("reviewer never overlapped with running background verify")
	}

	// While both are blocked simultaneously, only 1 agent slot (the reviewer) is occupied.
	if slots := spy.activeSlots(sched, "local"); slots != 1 {
		close(releaseVerify)
		close(releaseReview)
		t.Fatalf("expected 1 occupied agent slot (reviewer only), got %d", slots)
	}

	// Release both sides only after overlap is proven.
	close(releaseVerify)
	close(releaseReview)

	g := waitDagSettled(t, sched, st, "th-rv-overlap", res.GraphID)
	if g.Status != "done" {
		t.Fatalf("graph=%q summary=%s", g.Status, g.Summary)
	}
	task := graphTasks(t, st, g.ID)["feat"]

	mu.Lock()
	defer mu.Unlock()
	if verifyWSPath == "" || reviewWSPath == "" {
		t.Fatalf("missing workspaces verify=%q review=%q", verifyWSPath, reviewWSPath)
	}
	if filepath.Clean(verifyWSPath) == filepath.Clean(repo) ||
		filepath.Clean(reviewWSPath) == filepath.Clean(repo) ||
		filepath.Clean(verifyWSPath) == filepath.Clean(reviewWSPath) {
		t.Fatalf("workspaces not mutually isolated: parent=%q review=%q verify=%q", repo, reviewWSPath, verifyWSPath)
	}
	if verifyHead == "" || reviewHead == "" || verifyHead != task.ResultSHA || reviewHead != task.ResultSHA {
		t.Fatalf("expected both worktrees pinned to ResultSHA=%q, got verify=%q review=%q", task.ResultSHA, verifyHead, reviewHead)
	}
	for _, want := range []string{"后台自动验证任务", "unit-overlap", "SENTINEL_OVERLAP", "后台执行中", "复用", "全部实际 Diff"} {
		if !strings.Contains(reviewPrompt, want) {
			t.Fatalf("review prompt missing %q:\n%s", want, reviewPrompt)
		}
	}
	_, _, _, releaseWhileOp, _ := spy.snapshot()
	if len(releaseWhileOp) > 0 {
		t.Fatalf("worktree released while command was still running: %v", releaseWhileOp)
	}
	if slots := spy.activeSlots(sched, "local"); slots != 0 {
		t.Fatalf("expected 0 occupied slots after completion, got %d", slots)
	}
}

func TestDagReviewVerifyResultOrder(t *testing.T) {
	t.Run("VerifyFinishesFirst", func(t *testing.T) {
		ctx := context.Background()
		verifyDone := make(chan struct{})
		releaseReview := make(chan struct{})
		reviewEntered := make(chan struct{})

		rt := newRecRuntime(func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "reviewer" {
				close(reviewEntered)
				<-releaseReview
				return "审查稍后通过。", nil
			}
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "a.txt"), []byte("a\n"), 0o644)
			return "write ok", nil
		})
		st, sched, _, spy, repo, git := setupDagReviewVerifyEnv(t, rt)
		baseSHA := git("rev-parse", "HEAD")
		_ = st.SetSetting(ctx, "max_concurrent_runs", "2")
		seedDagReviewVerifyThread(t, st, "th-rv-vf", repo, baseSHA)

		spy.onRunCommand = func(_ context.Context, _ string, command string, _ int) (workspace.CommandResult, bool, error) {
			if strings.Contains(command, "SENTINEL_VF") {
				close(verifyDone)
				return workspace.CommandResult{ExitCode: 0, OutputTail: "vf pass", DurationMs: 2}, true, nil
			}
			return workspace.CommandResult{}, false, nil
		}

		res, err := sched.SubmitBoardTasks(ctx, "th-rv-vf", SubmitBoardRequest{
			AutoReport: true,
			Tasks: []BoardTaskInput{{
				ID: "feat", Agent: "executor", Goal: "write a.txt", Review: true, Reviewer: "reviewer",
				Verify: []prompt.ActionVerifyTask{{Name: "fast-v", Command: "echo SENTINEL_VF"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		<-verifyDone
		<-reviewEntered
		// Even after verify succeeded, task must stay in_review until reviewer finishes.
		tk := waitTaskInReview(t, st, res.GraphID, "feat")
		if tk.Status != "in_review" {
			t.Fatalf("expected in_review while reviewer pending, got %q", tk.Status)
		}
		close(releaseReview)

		g := waitDagSettled(t, sched, st, "th-rv-vf", res.GraphID)
		if g.Status != "done" {
			t.Fatalf("graph=%q summary=%s", g.Status, g.Summary)
		}
		doneTk := graphTasks(t, st, g.ID)["feat"]
		if !strings.Contains(doneTk.Result, "[审查通过]") || !strings.Contains(doneTk.Result, "[后台验证通过]") {
			t.Fatalf("expected joined success result, got:\n%s", doneTk.Result)
		}
	})

	t.Run("ReviewFinishesFirst", func(t *testing.T) {
		ctx := context.Background()
		reviewDone := make(chan struct{})
		verifyEntered := make(chan struct{})
		releaseVerify := make(chan struct{})

		rt := newRecRuntime(func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "reviewer" {
				defer close(reviewDone)
				return "审查先行通过。", nil
			}
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "b.txt"), []byte("b\n"), 0o644)
			return "write ok", nil
		})
		st, sched, _, spy, repo, git := setupDagReviewVerifyEnv(t, rt)
		baseSHA := git("rev-parse", "HEAD")
		_ = st.SetSetting(ctx, "max_concurrent_runs", "1")
		seedDagReviewVerifyThread(t, st, "th-rv-rf", repo, baseSHA)

		spy.onRunCommand = func(rctx context.Context, _ string, command string, _ int) (workspace.CommandResult, bool, error) {
			if strings.Contains(command, "SENTINEL_RF") {
				close(verifyEntered)
				select {
				case <-releaseVerify:
					return workspace.CommandResult{ExitCode: 0, OutputTail: "rf pass", DurationMs: 5}, true, nil
				case <-rctx.Done():
					return workspace.CommandResult{ExitCode: -1}, true, rctx.Err()
				}
			}
			return workspace.CommandResult{}, false, nil
		}

		res, err := sched.SubmitBoardTasks(ctx, "th-rv-rf", SubmitBoardRequest{
			AutoReport: true,
			Tasks: []BoardTaskInput{{
				ID: "feat", Agent: "executor", Goal: "write b.txt", Review: true, Reviewer: "reviewer",
				Verify: []prompt.ActionVerifyTask{{Name: "slow-v", Command: "echo SENTINEL_RF"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		<-verifyEntered
		<-reviewDone
		// Wait briefly for reviewer slot release while verify is still running.
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if spy.activeSlots(sched, "local") == 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		if slots := spy.activeSlots(sched, "local"); slots != 0 {
			close(releaseVerify)
			t.Fatalf("expected reviewer agent slot released while waiting for slow verify, got %d", slots)
		}
		if tk := waitTaskInReview(t, st, res.GraphID, "feat"); tk.Status != "in_review" {
			close(releaseVerify)
			t.Fatalf("expected task to remain in_review until verify finishes, got %q", tk.Status)
		}
		close(releaseVerify)

		g := waitDagSettled(t, sched, st, "th-rv-rf", res.GraphID)
		if g.Status != "done" {
			t.Fatalf("graph=%q summary=%s", g.Status, g.Summary)
		}
		doneTk := graphTasks(t, st, g.ID)["feat"]
		if !strings.Contains(doneTk.Result, "[审查通过]") || !strings.Contains(doneTk.Result, "[后台验证通过]") {
			t.Fatalf("expected joined success result, got:\n%s", doneTk.Result)
		}
	})
}

func TestDagReviewVerifyRequiredFailureAndRework(t *testing.T) {
	t.Run("ReworkThenPass", func(t *testing.T) {
		ctx := context.Background()
		var writeCalls atomic.Int32
		var sawVerifyFeedback atomic.Bool

		rt := newRecRuntime(func(_ context.Context, agent store.Agent, th store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "reviewer" {
				return "审查通过。", nil
			}
			n := writeCalls.Add(1)
			if n == 2 && strings.Contains(p, "后台验证未通过") && strings.Contains(p, "req-check") {
				sawVerifyFeedback.Store(true)
			}
			content := "bad\n"
			if n >= 2 {
				content = "good\n"
			}
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "val.txt"), []byte(content), 0o644)
			return fmt.Sprintf("write v%d", n), nil
		})
		st, sched, _, _, repo, git := setupDagReviewVerifyEnv(t, rt)
		baseSHA := git("rev-parse", "HEAD")
		_ = st.SetSetting(ctx, "max_concurrent_runs", "2")
		seedDagReviewVerifyThread(t, st, "th-rv-rw", repo, baseSHA)

		res, err := sched.SubmitBoardTasks(ctx, "th-rv-rw", SubmitBoardRequest{
			AutoReport: true,
			Tasks: []BoardTaskInput{{
				ID: "feat", Agent: "executor", Goal: "ensure val.txt is good", Review: true, Reviewer: "reviewer", MaxRetries: 2,
				Verify: []prompt.ActionVerifyTask{{Name: "req-check", Command: "grep -q good val.txt"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		g := waitDagSettled(t, sched, st, "th-rv-rw", res.GraphID)
		if g.Status != "done" {
			t.Fatalf("graph=%q summary=%s", g.Status, g.Summary)
		}
		if writeCalls.Load() != 2 {
			t.Fatalf("expected 2 write attempts, got %d", writeCalls.Load())
		}
		if !sawVerifyFeedback.Load() {
			t.Fatal("rework prompt missing required verify failure feedback")
		}
		tk := graphTasks(t, st, g.ID)["feat"]
		if tk.RetryCount != 1 || tk.Status != "succeeded" {
			t.Fatalf("unexpected task: %+v", tk)
		}
	})

	t.Run("ExhaustedRetriesFails", func(t *testing.T) {
		ctx := context.Background()
		var writeCalls atomic.Int32
		rt := newRecRuntime(func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "planner" {
				return "收到失败通知。", nil
			}
			if agent.ID == "reviewer" {
				return "审查通过。", nil
			}
			writeCalls.Add(1)
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "fail.txt"), []byte("nope\n"), 0o644)
			return "write", nil
		})
		st, sched, _, _, repo, git := setupDagReviewVerifyEnv(t, rt)
		baseSHA := git("rev-parse", "HEAD")
		_ = st.SetSetting(ctx, "max_concurrent_runs", "2")
		seedDagReviewVerifyThread(t, st, "th-rv-ex", repo, baseSHA)

		res, err := sched.SubmitBoardTasks(ctx, "th-rv-ex", SubmitBoardRequest{
			AutoReport: true,
			Tasks: []BoardTaskInput{{
				ID: "feat", Agent: "executor", Goal: "fail check", Review: true, Reviewer: "reviewer", MaxRetries: 1,
				Verify: []prompt.ActionVerifyTask{{Name: "always-fail", Command: "false"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		g := waitDagSettled(t, sched, st, "th-rv-ex", res.GraphID)
		if g.Status != "failed" {
			t.Fatalf("expected failed graph, got %q summary=%s", g.Status, g.Summary)
		}
		if writeCalls.Load() != 2 {
			t.Fatalf("expected 2 write attempts (initial + 1 retry), got %d", writeCalls.Load())
		}
		tk := graphTasks(t, st, g.ID)["feat"]
		if tk.Status != "failed" || !strings.Contains(tk.Error, "always-fail") {
			t.Fatalf("unexpected failed task: %+v", tk)
		}
	})

	t.Run("BothFailCombinedFeedback", func(t *testing.T) {
		ctx := context.Background()
		var writeCalls atomic.Int32
		var sawBoth atomic.Bool
		rt := newRecRuntime(func(_ context.Context, agent store.Agent, th store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "reviewer" {
				if writeCalls.Load() == 1 {
					return "TASK_FAILED: 代码缺少边界判断 " + strings.Repeat("x", 900), nil
				}
				return "审查通过。", nil
			}
			n := writeCalls.Add(1)
			if n == 2 {
				if strings.Contains(p, "[审查未通过]") && strings.Contains(p, "[后台验证未通过]") && strings.Contains(p, "both-check") {
					sawBoth.Store(true)
				}
				_ = os.WriteFile(filepath.Join(th.WorkspacePath, "both.txt"), []byte("ok\n"), 0o644)
			} else {
				_ = os.WriteFile(filepath.Join(th.WorkspacePath, "both.txt"), []byte("bad\n"), 0o644)
			}
			return "write", nil
		})
		st, sched, _, _, repo, git := setupDagReviewVerifyEnv(t, rt)
		baseSHA := git("rev-parse", "HEAD")
		_ = st.SetSetting(ctx, "max_concurrent_runs", "2")
		seedDagReviewVerifyThread(t, st, "th-rv-both", repo, baseSHA)

		res, err := sched.SubmitBoardTasks(ctx, "th-rv-both", SubmitBoardRequest{
			AutoReport: true,
			Tasks: []BoardTaskInput{{
				ID: "feat", Agent: "executor", Goal: "fix both", Review: true, Reviewer: "reviewer", MaxRetries: 1,
				Verify: []prompt.ActionVerifyTask{{Name: "both-check", Command: "grep -q ok both.txt"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		g := waitDagSettled(t, sched, st, "th-rv-both", res.GraphID)
		if g.Status != "done" {
			t.Fatalf("graph=%q summary=%s", g.Status, g.Summary)
		}
		if !sawBoth.Load() {
			t.Fatal("rework prompt missing combined review + verify feedback")
		}
		tk := graphTasks(t, st, g.ID)["feat"]
		if len([]rune(tk.ReviewFeedback)) > 1000 {
			t.Fatalf("feedback exceeded 1000 rune bound: %d", len([]rune(tk.ReviewFeedback)))
		}
	})
}

func TestDagReviewVerifyOptionalFailureDoesNotBlock(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "reviewer" {
			return "审查通过。", nil
		}
		_ = os.WriteFile(filepath.Join(th.WorkspacePath, "opt.txt"), []byte("ok\n"), 0o644)
		return "done", nil
	})
	st, sched, _, _, repo, git := setupDagReviewVerifyEnv(t, rt)
	baseSHA := git("rev-parse", "HEAD")
	_ = st.SetSetting(ctx, "max_concurrent_runs", "2")
	seedDagReviewVerifyThread(t, st, "th-rv-opt", repo, baseSHA)

	res, err := sched.SubmitBoardTasks(ctx, "th-rv-opt", SubmitBoardRequest{
		AutoReport: true,
		Tasks: []BoardTaskInput{{
			ID: "feat", Agent: "executor", Goal: "write opt.txt", Review: true, Reviewer: "reviewer",
			Verify: []prompt.ActionVerifyTask{
				{Name: "req-ok", Command: "grep -q ok opt.txt", Required: boolPtr(true)},
				{Name: "opt-lint", Command: "false", Required: boolPtr(false)},
			},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	g := waitDagSettled(t, sched, st, "th-rv-opt", res.GraphID)
	if g.Status != "done" {
		t.Fatalf("optional verify failure must not block success: graph=%q summary=%s", g.Status, g.Summary)
	}
	tk := graphTasks(t, st, g.ID)["feat"]
	if tk.Status != "succeeded" || tk.RetryCount != 0 {
		t.Fatalf("unexpected task: %+v", tk)
	}
	if !strings.Contains(tk.Result, "可选失败") || !strings.Contains(tk.Result, "opt-lint") {
		t.Fatalf("expected optional failure displayed in result, got:\n%s", tk.Result)
	}
}

func TestDagReviewVerifyVersionChangeAndStaleResult(t *testing.T) {
	t.Run("VerifyMutatesWorkspace", func(t *testing.T) {
		ctx := context.Background()
		rt := newRecRuntime(func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "reviewer" {
				return "审查通过。", nil
			}
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "m.txt"), []byte("clean\n"), 0o644)
			return "done", nil
		})
		st, sched, _, _, repo, git := setupDagReviewVerifyEnv(t, rt)
		baseSHA := git("rev-parse", "HEAD")
		_ = st.SetSetting(ctx, "max_concurrent_runs", "2")
		seedDagReviewVerifyThread(t, st, "th-rv-mut", repo, baseSHA)

		res, err := sched.SubmitBoardTasks(ctx, "th-rv-mut", SubmitBoardRequest{
			AutoReport: true,
			Tasks: []BoardTaskInput{{
				ID: "feat", Agent: "executor", Goal: "write m.txt", Review: true, Reviewer: "reviewer", MaxRetries: 2,
				Verify: []prompt.ActionVerifyTask{{Name: "mutator", Command: "echo dirty >> m.txt"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		g := waitDagSettled(t, sched, st, "th-rv-mut", res.GraphID)
		if g.Status != "failed" {
			t.Fatalf("mutated workspace must fail graph, got %q summary=%s", g.Status, g.Summary)
		}
		tk := graphTasks(t, st, g.ID)["feat"]
		if tk.Status != "failed" {
			t.Fatalf("expected failed task, got %+v", tk)
		}
		if git("rev-parse", "HEAD") != baseSHA {
			t.Fatal("parent HEAD must not move when verify mutated workspace")
		}
	})

	t.Run("StaleResultSHABlockedOnJoin", func(t *testing.T) {
		ctx := context.Background()
		reviewEntered := make(chan struct{})
		releaseReview := make(chan struct{})
		rt := newRecRuntime(func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "planner" {
				return "收到失败通知。", nil
			}
			if agent.ID == "reviewer" {
				close(reviewEntered)
				<-releaseReview
				return "审查通过。", nil
			}
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "s.txt"), []byte("v1\n"), 0o644)
			return "done", nil
		})
		st, sched, _, _, repo, git, dbPath := setupDagReviewVerifyEnvWithDB(t, rt)
		baseSHA := git("rev-parse", "HEAD")
		_ = st.SetSetting(ctx, "max_concurrent_runs", "2")
		seedDagReviewVerifyThread(t, st, "th-rv-stale", repo, baseSHA)

		res, err := sched.SubmitBoardTasks(ctx, "th-rv-stale", SubmitBoardRequest{
			AutoReport: true,
			Tasks: []BoardTaskInput{{
				ID: "feat", Agent: "executor", Goal: "write s.txt", Review: true, Reviewer: "reviewer", MaxRetries: 1,
				Verify: []prompt.ActionVerifyTask{{Name: "ok-v", Command: "true"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		<-reviewEntered
		// Simulate ResultSHA changing under the running review/verify pair.
		db := faultDB(t, dbPath)
		if _, err := db.Exec(`UPDATE dag_tasks SET result_sha = ? WHERE graph_id = ? AND id = ?`,
			"deadbeefdeadbeefdeadbeefdeadbeefdeadbeef", res.GraphID, "feat"); err != nil {
			close(releaseReview)
			t.Fatal(err)
		}
		close(releaseReview)

		g := waitDagSettled(t, sched, st, "th-rv-stale", res.GraphID)
		if g.Status != "failed" {
			t.Fatalf("stale ResultSHA must never pass, got %q summary=%s", g.Status, g.Summary)
		}
		tk := graphTasks(t, st, g.ID)["feat"]
		if tk.Status != "failed" || !strings.Contains(tk.Error, "stale") {
			t.Fatalf("expected stale failure, got %+v", tk)
		}
	})
}

func TestDagReviewVerifyInfraFailure(t *testing.T) {
	t.Run("NonWorktreeThreadFailsClosed", func(t *testing.T) {
		ctx := context.Background()
		var verifyCmdRan atomic.Bool
		rt := newRecRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "reviewer" {
				return "审查通过。", nil
			}
			return "write", nil
		})
		st, sched, _, spy, _, _ := setupDagReviewVerifyEnv(t, rt)
		_ = st.SetSetting(ctx, "max_concurrent_runs", "2")
		spy.onRunCommand = func(_ context.Context, _ string, command string, _ int) (workspace.CommandResult, bool, error) {
			if strings.Contains(command, "SENTINEL_NO_FALLBACK") {
				verifyCmdRan.Store(true)
			}
			return workspace.CommandResult{}, false, nil
		}

		// th-1 has WorkspaceType "empty" in setupContextLayerTest.
		res, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
			AutoReport: true,
			Tasks: []BoardTaskInput{{
				ID: "feat", Agent: "executor", Goal: "non-wt", Review: true, Reviewer: "reviewer", MaxRetries: 2,
				Verify: []prompt.ActionVerifyTask{{Name: "chk", Command: "echo SENTINEL_NO_FALLBACK"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		g := waitDagSettled(t, sched, st, "th-1", res.GraphID)
		if g.Status != "failed" {
			t.Fatalf("expected infra failure, got %q summary=%s", g.Status, g.Summary)
		}
		if verifyCmdRan.Load() {
			t.Fatal("must not fall back to parent directory when worktree unavailable")
		}
		tk := graphTasks(t, st, g.ID)["feat"]
		if tk.RetryCount != 0 || !strings.Contains(tk.Error, "review verify infra") {
			t.Fatalf("expected immediate infra failure without rework, got %+v", tk)
		}
	})

	t.Run("VerifyWorktreePrepareFailure", func(t *testing.T) {
		ctx := context.Background()
		var verifyCmdRan atomic.Bool
		rt := newRecRuntime(func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "reviewer" {
				return "审查通过。", nil
			}
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "p.txt"), []byte("x\n"), 0o644)
			return "write", nil
		})
		st, sched, _, spy, repo, git := setupDagReviewVerifyEnv(t, rt)
		baseSHA := git("rev-parse", "HEAD")
		_ = st.SetSetting(ctx, "max_concurrent_runs", "2")
		seedDagReviewVerifyThread(t, st, "th-rv-wtfail", repo, baseSHA)

		spy.onPrepare = func(_ context.Context, req workspace.TaskWorktreeRequest) (workspace.TaskWorktree, bool, error) {
			if isVerifyReq(req) {
				return workspace.TaskWorktree{}, true, errors.New("disk full")
			}
			return workspace.TaskWorktree{}, false, nil
		}
		spy.onRunCommand = func(_ context.Context, _ string, command string, _ int) (workspace.CommandResult, bool, error) {
			if strings.Contains(command, "SENTINEL_WT_FAIL") {
				verifyCmdRan.Store(true)
			}
			return workspace.CommandResult{}, false, nil
		}

		res, err := sched.SubmitBoardTasks(ctx, "th-rv-wtfail", SubmitBoardRequest{
			AutoReport: true,
			Tasks: []BoardTaskInput{{
				ID: "feat", Agent: "executor", Goal: "wt fail", Review: true, Reviewer: "reviewer", MaxRetries: 2,
				Verify: []prompt.ActionVerifyTask{{Name: "chk", Command: "echo SENTINEL_WT_FAIL"}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		g := waitDagSettled(t, sched, st, "th-rv-wtfail", res.GraphID)
		if g.Status != "failed" {
			t.Fatalf("expected failed graph on verify worktree prepare error, got %q", g.Status)
		}
		if verifyCmdRan.Load() {
			t.Fatal("must not fall back to parent dir after verify worktree prepare failure")
		}
		tk := graphTasks(t, st, g.ID)["feat"]
		if !strings.Contains(tk.Error, "disk full") {
			t.Fatalf("expected disk full infra error, got %+v", tk)
		}
	})
}

func TestDagReviewVerifyCancelCleansUp(t *testing.T) {
	ctx := context.Background()
	verifyEntered := make(chan struct{})
	reviewEntered := make(chan struct{})
	verifyExited := make(chan struct{})

	rt := newRecRuntime(func(tctx context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "reviewer" {
			close(reviewEntered)
			<-tctx.Done()
			return "", tctx.Err()
		}
		_ = os.WriteFile(filepath.Join(th.WorkspacePath, "c.txt"), []byte("c\n"), 0o644)
		return "done", nil
	})
	st, sched, _, spy, repo, git := setupDagReviewVerifyEnv(t, rt)
	baseSHA := git("rev-parse", "HEAD")
	_ = st.SetSetting(ctx, "max_concurrent_runs", "2")
	seedDagReviewVerifyThread(t, st, "th-rv-cancel", repo, baseSHA)

	spy.onRunCommand = func(rctx context.Context, _ string, command string, _ int) (workspace.CommandResult, bool, error) {
		if strings.Contains(command, "SENTINEL_CANCEL") {
			close(verifyEntered)
			defer close(verifyExited)
			<-rctx.Done()
			// Small pause to ensure ReleaseTaskWorktree waits for us.
			time.Sleep(30 * time.Millisecond)
			return workspace.CommandResult{ExitCode: -1, OutputTail: "cancelled"}, true, rctx.Err()
		}
		return workspace.CommandResult{}, false, nil
	}

	res, err := sched.SubmitBoardTasks(ctx, "th-rv-cancel", SubmitBoardRequest{
		AutoReport: true,
		Tasks: []BoardTaskInput{{
			ID: "feat", Agent: "executor", Goal: "cancel test", Review: true, Reviewer: "reviewer",
			Verify: []prompt.ActionVerifyTask{{Name: "long-v", Command: "echo SENTINEL_CANCEL"}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	<-verifyEntered
	<-reviewEntered

	sched.StopThread(ctx, "th-rv-cancel")

	g := waitDagTerminal(t, st, res.GraphID)
	deadline := time.Now().Add(5 * time.Second)
	for sched.dagEngineFor("th-rv-cancel") != nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if sched.dagEngineFor("th-rv-cancel") != nil {
		t.Fatal("dag engine still registered after cancel")
	}
	if g.Status != "cancelled" {
		t.Fatalf("expected cancelled graph, got %q", g.Status)
	}
	select {
	case <-verifyExited:
	case <-time.After(3 * time.Second):
		t.Fatal("verify command goroutine did not exit after cancel")
	}
	reqs, prepared, released, releaseWhileOp, _ := spy.snapshot()
	if len(releaseWhileOp) > 0 {
		t.Fatalf("worktree released while command still running: %v", releaseWhileOp)
	}
	if len(released) != len(prepared) {
		t.Fatalf("expected all prepared worktrees released: prepared=%d released=%d", len(prepared), len(released))
	}
	var sawVerify, sawReview bool
	for _, r := range reqs {
		if isVerifyReq(r) {
			sawVerify = true
		}
		if isReviewReq(r) {
			sawReview = true
		}
	}
	if !sawVerify || !sawReview {
		t.Fatalf("expected both verify and review worktrees prepared: verify=%v review=%v", sawVerify, sawReview)
	}
	if slots := spy.activeSlots(sched, "local"); slots != 0 {
		t.Fatalf("expected 0 active slots after cancel, got %d", slots)
	}
}

func TestDagReviewVerifyPauseAndResume(t *testing.T) {
	ctx := context.Background()
	var writeCalls atomic.Int32
	var reviewCalls atomic.Int32
	var verifyCalls atomic.Int32
	verifyEntered1 := make(chan struct{})
	reviewEntered1 := make(chan struct{})

	rt := newRecRuntime(func(tctx context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "reviewer" {
			if reviewCalls.Add(1) == 1 {
				close(reviewEntered1)
				<-tctx.Done()
				return "", tctx.Err()
			}
			return "恢复后审查通过。", nil
		}
		writeCalls.Add(1)
		_ = os.WriteFile(filepath.Join(th.WorkspacePath, "pr.txt"), []byte("pr\n"), 0o644)
		return "WRITE-PR-RESULT", nil
	})
	st, sched, _, spy, repo, git := setupDagReviewVerifyEnv(t, rt)
	baseSHA := git("rev-parse", "HEAD")
	_ = st.SetSetting(ctx, "max_concurrent_runs", "2")
	seedDagReviewVerifyThread(t, st, "th-rv-pr", repo, baseSHA)

	spy.onRunCommand = func(rctx context.Context, _ string, command string, _ int) (workspace.CommandResult, bool, error) {
		if strings.Contains(command, "SENTINEL_PR") {
			if verifyCalls.Add(1) == 1 {
				close(verifyEntered1)
				<-rctx.Done()
				time.Sleep(25 * time.Millisecond)
				return workspace.CommandResult{ExitCode: -1, OutputTail: "paused"}, true, rctx.Err()
			}
			return workspace.CommandResult{ExitCode: 0, OutputTail: "resumed ok", DurationMs: 5}, true, nil
		}
		return workspace.CommandResult{}, false, nil
	}

	res, err := sched.SubmitBoardTasks(ctx, "th-rv-pr", SubmitBoardRequest{
		AutoReport: true,
		Tasks: []BoardTaskInput{{
			ID: "feat", Agent: "executor", Goal: "pause resume test", Review: true, Reviewer: "reviewer", MaxRetries: 1,
			Verify: []prompt.ActionVerifyTask{{Name: "pr-check", Command: "echo SENTINEL_PR"}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	<-verifyEntered1
	<-reviewEntered1

	if _, err := sched.PauseTaskGraph(ctx, "th-rv-pr", "测试暂停"); err != nil {
		t.Fatalf("PauseTaskGraph: %v", err)
	}
	tkPaused := graphTasks(t, st, res.GraphID)["feat"]
	cp := parseDagTaskCheckpoint(tkPaused.PauseCheckpoint)
	if cp.Phase != "in_review" || cp.WriteResult != "WRITE-PR-RESULT" || !isValidGitSHA(tkPaused.ResultSHA) {
		t.Fatalf("unexpected pause checkpoint=%+v task=%+v", cp, tkPaused)
	}
	if len(tkPaused.VerifyTasks) != 1 || tkPaused.VerifyTasks[0].Name != "pr-check" {
		t.Fatalf("verify tasks lost across pause: %+v", tkPaused.VerifyTasks)
	}
	_, prepared1, released1, releaseWhileOp1, _ := spy.snapshot()
	if len(releaseWhileOp1) > 0 {
		t.Fatalf("worktree released while command running during pause: %v", releaseWhileOp1)
	}
	if len(released1) != len(prepared1) {
		t.Fatalf("expected all worktrees released on pause: prepared=%d released=%d", len(prepared1), len(released1))
	}
	if slots := spy.activeSlots(sched, "local"); slots != 0 {
		t.Fatalf("expected 0 active slots while paused, got %d", slots)
	}

	if _, err := sched.ResumeTaskGraph(ctx, "th-rv-pr"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	g := waitDagSettled(t, sched, st, "th-rv-pr", res.GraphID)
	if g.Status != "done" {
		t.Fatalf("graph=%q summary=%s", g.Status, g.Summary)
	}
	if writeCalls.Load() != 1 {
		t.Fatalf("resume from in_review must skip write turn, got writeCalls=%d", writeCalls.Load())
	}
	if reviewCalls.Load() != 2 || verifyCalls.Load() != 2 {
		t.Fatalf("expected review=2 verify=2, got review=%d verify=%d", reviewCalls.Load(), verifyCalls.Load())
	}
	reqs, _, _, releaseWhileOp, _ := spy.snapshot()
	if len(releaseWhileOp) > 0 {
		t.Fatalf("worktree released while command running: %v", releaseWhileOp)
	}
	verifyReqs := 0
	for _, r := range reqs {
		if isVerifyReq(r) {
			verifyReqs++
			if r.BaseSHA != tkPaused.ResultSHA {
				t.Fatalf("verify worktree drifted BaseSHA=%q want=%q", r.BaseSHA, tkPaused.ResultSHA)
			}
		}
	}
	if verifyReqs != 2 {
		t.Fatalf("expected 2 isolated verify worktrees across pause/resume, got %d", verifyReqs)
	}
}

func TestDagReviewVerifyUnconfiguredAndIntegrationGate(t *testing.T) {
	t.Run("UnconfiguredSkipsVerifyWorktree", func(t *testing.T) {
		ctx := context.Background()
		rt := newRecRuntime(func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "reviewer" {
				return "审查通过。", nil
			}
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "u.txt"), []byte("u\n"), 0o644)
			return "done", nil
		})
		st, sched, _, spy, repo, git := setupDagReviewVerifyEnv(t, rt)
		baseSHA := git("rev-parse", "HEAD")
		_ = st.SetSetting(ctx, "max_concurrent_runs", "2")
		seedDagReviewVerifyThread(t, st, "th-rv-unconf", repo, baseSHA)

		res, err := sched.SubmitBoardTasks(ctx, "th-rv-unconf", SubmitBoardRequest{
			AutoReport: true,
			Tasks: []BoardTaskInput{{
				ID: "feat", Agent: "executor", Goal: "no verify", Review: true, Reviewer: "reviewer",
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		g := waitDagSettled(t, sched, st, "th-rv-unconf", res.GraphID)
		if g.Status != "done" {
			t.Fatalf("graph=%q summary=%s", g.Status, g.Summary)
		}
		reqs, _, _, _, _ := spy.snapshot()
		for _, r := range reqs {
			if isVerifyReq(r) {
				t.Fatalf("unconfigured task must not create verify worktree: %+v", r)
			}
		}
	})

	t.Run("GraphVerifyAndChannelGatePreserved", func(t *testing.T) {
		ctx := context.Background()
		rt := newRecRuntime(func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "reviewer" {
				return "审查通过。", nil
			}
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "g.txt"), []byte("g\n"), 0o644)
			return "done", nil
		})
		st, sched, _, _, repo, git := setupDagReviewVerifyEnv(t, rt)
		baseSHA := git("rev-parse", "HEAD")
		_ = st.SetSetting(ctx, "max_concurrent_runs", "2")
		seedDagReviewVerifyThread(t, st, "th-rv-gate", repo, baseSHA)

		// Channel gate fails even though per-task dag_review verify passes.
		ch, _ := st.GetChannel(ctx, "ch-1")
		ch.VerifyTasks = []store.VerifyTask{{
			Name: "ch-gate", Command: "false", Enabled: true, Required: true, Trigger: "always",
		}}
		if err := st.UpdateChannel(ctx, ch); err != nil {
			t.Fatal(err)
		}

		res, err := sched.SubmitBoardTasks(ctx, "th-rv-gate", SubmitBoardRequest{
			AutoReport: true,
			Tasks: []BoardTaskInput{{
				ID: "feat", Agent: "executor", Goal: "write g.txt", Review: true, Reviewer: "reviewer",
				Verify: []prompt.ActionVerifyTask{{Name: "card-ok", Command: "true"}},
			}},
			Verify: []store.VerifyTask{{
				Name: "graph-ok", Command: "true", Enabled: true, Required: true, Trigger: "always",
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		g := waitDagSettled(t, sched, st, "th-rv-gate", res.GraphID)
		if g.Status != "failed" {
			t.Fatalf("channel integration gate must still block even when card verify passed: graph=%q summary=%s", g.Status, g.Summary)
		}
		tk := graphTasks(t, st, g.ID)["feat"]
		if tk.Status != "succeeded" || tk.IntegrationStatus != "verify_failed" {
			t.Fatalf("expected card succeeded and integration verify_failed, got %+v", tk)
		}
		if git("rev-parse", "HEAD") != baseSHA {
			t.Fatal("parent HEAD must not move when channel integration gate failed")
		}
	})
}
