package scheduler

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

func TestPauseAndResumeHardInterruptWithCheckpoint(t *testing.T) {
	ctx := context.Background()
	var (
		aCalls   atomic.Int32
		bCalls   atomic.Int32
		cCalls   atomic.Int32
		mu       sync.Mutex
		bPrompts []string
	)
	bStarted := make(chan struct{}, 1)
	bCancelled := make(chan struct{}, 1)

	handler := func(tctx context.Context, _ store.Agent, _ store.Thread, sid, p string, _ func(runtime.Event)) (string, error) {
		switch {
		case strings.Contains(p, "任务A"):
			aCalls.Add(1)
			return "A-DONE", nil
		case strings.Contains(p, "任务B"):
			call := bCalls.Add(1)
			mu.Lock()
			bPrompts = append(bPrompts, p)
			mu.Unlock()
			if call == 1 {
				select {
				case bStarted <- struct{}{}:
				default:
				}
				<-tctx.Done()
				select {
				case bCancelled <- struct{}{}:
				default:
				}
				return "B-PARTIAL-OUTPUT", tctx.Err()
			}
			return "B-DONE", nil
		case strings.Contains(p, "任务C"):
			cCalls.Add(1)
			if !strings.Contains(p, "B-DONE") {
				return "", fmt.Errorf("task C missing B-DONE result: %s", p)
			}
			return "C-DONE", nil
		default:
			return "OK", nil
		}
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	fm := sched.getMessenger().(*fakeMessenger)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}

	res, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		AutoReport: true,
		Tasks: []BoardTaskInput{
			{ID: "a", Agent: "executor", Goal: "任务A"},
			{ID: "b", Agent: "executor", Goal: "任务B", Deps: []string{"a"}},
			{ID: "c", Agent: "executor", Goal: "任务C", Deps: []string{"b"}},
		},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks: %v", err)
	}

	select {
	case <-bStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("task B never started")
	}

	// Hard pause via !pause command.
	if err := sched.HandleHumanMessage(ctx, "th-1", "!pause", ""); err != nil {
		t.Fatalf("!pause failed: %v", err)
	}
	select {
	case <-bCancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("task B context was not cancelled by hard pause")
	}

	g, err := st.GetTaskGraph(ctx, res.GraphID)
	if err != nil || g.Status != "paused" {
		t.Fatalf("graph = %+v err=%v, want paused", g, err)
	}
	tasks := graphTasks(t, st, res.GraphID)
	if tasks["a"].Status != "succeeded" || tasks["b"].Status != "pending" || tasks["c"].Status != "pending" {
		t.Fatalf("unexpected task states after pause: a=%s b=%s c=%s", tasks["a"].Status, tasks["b"].Status, tasks["c"].Status)
	}
	cp := parseDagTaskCheckpoint(tasks["b"].PauseCheckpoint)
	if cp.Phase != "running" || cp.PauseCount != 1 || cp.SessionID == "" || !strings.Contains(cp.PartialResult, "B-PARTIAL-OUTPUT") {
		t.Fatalf("unexpected task B checkpoint: %+v", cp)
	}
	if !fm.hasSystem("已暂停") {
		t.Fatalf("expected pause confirmation message")
	}

	// Duplicate !pause reports already paused.
	if err := sched.HandleHumanMessage(ctx, "th-1", "!pause", ""); err != nil {
		t.Fatalf("duplicate !pause failed: %v", err)
	}
	if !fm.hasSystem("已处于暂停状态") {
		t.Fatalf("expected already-paused notice")
	}

	// Default new dispatch & append must be rejected while paused.
	if _, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		Tasks: []BoardTaskInput{{ID: "x", Agent: "executor", Goal: "新任务"}},
	}); !errors.Is(err, store.ErrGraphPaused) {
		t.Fatalf("new dispatch while paused = %v, want ErrGraphPaused", err)
	}
	if _, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		Append: true,
		Tasks:  []BoardTaskInput{{ID: "d", Agent: "executor", Goal: "追加任务"}},
	}); !errors.Is(err, store.ErrGraphPaused) {
		t.Fatalf("append while paused = %v, want ErrGraphPaused", err)
	}

	// Resume must actively wake engine (well under the 30s poll interval).
	resumeStart := time.Now()
	if err := sched.HandleHumanMessage(ctx, "th-1", "!resume", ""); err != nil {
		t.Fatalf("!resume failed: %v", err)
	}
	finalG := waitDagSettled(t, sched, st, "th-1", res.GraphID)
	if finalG.Status != "done" {
		t.Fatalf("final graph = %+v, want done", finalG)
	}
	if elapsed := time.Since(resumeStart); elapsed > 5*time.Second {
		t.Fatalf("resume took too long (%v); expected immediate wake", elapsed)
	}
	if aCalls.Load() != 1 || bCalls.Load() != 2 || cCalls.Load() != 1 {
		t.Fatalf("calls a=%d b=%d c=%d, want 1/2/1", aCalls.Load(), bCalls.Load(), cCalls.Load())
	}
	_, resumedCount, _, _ := rt.snapshot()
	if resumedCount < 1 {
		t.Fatalf("expected ResumeSession called on resumed task B, got resumed=%d", resumedCount)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bPrompts) != 2 || !strings.Contains(bPrompts[1], "【断点恢复】") || !strings.Contains(bPrompts[1], "B-PARTIAL-OUTPUT") {
		t.Fatalf("resumed task B prompt missing checkpoint context: %q", bPrompts)
	}
}

func TestPausePreservesOutcomeUnknownAndBlocksAutoResume(t *testing.T) {
	ctx := context.Background()
	var (
		uCalls atomic.Int32
		iCalls atomic.Int32
	)
	uStarted := make(chan struct{}, 1)

	handler := func(tctx context.Context, _ store.Agent, _ store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		switch {
		case strings.Contains(p, "远端不确定任务"):
			uCalls.Add(1)
			select {
			case uStarted <- struct{}{}:
			default:
			}
			<-tctx.Done()
			return "", runtime.ErrOutcomeUnknown
		case strings.Contains(p, "独立安全任务"):
			iCalls.Add(1)
			return "SAFE-OK", nil
		default:
			return "OK", nil
		}
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	fm := sched.getMessenger().(*fakeMessenger)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}

	seedDagGraph(t, st, "th-1", "g-unk-pause2", "planner",
		dagTask("u", "executor", "执行者", "write", "远端不确定任务"),
		dagTask("dep", "executor", "执行者", "write", "依赖不确定任务", "u"),
		dagTask("ind", "executor", "执行者", "write", "独立安全任务"),
	)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "1"); err != nil {
		t.Fatal(err)
	}
	sched.launchTaskGraph(ctx, "th-1", "g-unk-pause2")
	select {
	case <-uStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("task u never started")
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "!pause", ""); err != nil {
		t.Fatalf("!pause failed: %v", err)
	}
	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread = %q, want outcome_unknown", th.Status)
	}
	tasks := graphTasks(t, st, "g-unk-pause2")
	if tasks["u"].Status != "outcome_unknown" {
		t.Fatalf("task u = %q, want outcome_unknown", tasks["u"].Status)
	}
	if !fm.hasSystem("outcome_unknown") {
		t.Fatalf("expected outcome_unknown warning on pause")
	}

	// !resume must be blocked while outcome_unknown guard is active.
	if err := sched.HandleHumanMessage(ctx, "th-1", "!resume", ""); err != nil {
		t.Fatalf("!resume failed: %v", err)
	}
	if g, _ := st.GetTaskGraph(ctx, "g-unk-pause2"); g.Status != "paused" {
		t.Fatalf("graph must stay paused while outcome_unknown, got %q", g.Status)
	}
	if uCalls.Load() != 1 {
		t.Fatalf("task u must not be re-run before confirm, calls=%d", uCalls.Load())
	}

	// After !confirm, !resume proceeds safely: u stays outcome_unknown, dep skips, ind runs.
	if err := sched.HandleHumanMessage(ctx, "th-1", "!confirm", ""); err != nil {
		t.Fatalf("!confirm failed: %v", err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "!resume", ""); err != nil {
		t.Fatalf("!resume after confirm failed: %v", err)
	}
	finalG := waitDagSettled(t, sched, st, "th-1", "g-unk-pause2")
	if finalG.Status != "failed" {
		t.Fatalf("final graph = %q, want failed (u was outcome_unknown)", finalG.Status)
	}
	finalTasks := graphTasks(t, st, "g-unk-pause2")
	if finalTasks["u"].Status != "outcome_unknown" || uCalls.Load() != 1 {
		t.Fatalf("task u must remain outcome_unknown with 1 call, got status=%s calls=%d", finalTasks["u"].Status, uCalls.Load())
	}
	if finalTasks["dep"].Status != "skipped" {
		t.Fatalf("task dep = %q, want skipped", finalTasks["dep"].Status)
	}
	if finalTasks["ind"].Status != "succeeded" || iCalls.Load() != 1 {
		t.Fatalf("task ind = %q calls=%d, want succeeded/1", finalTasks["ind"].Status, iCalls.Load())
	}
}

func TestStopCancelsPausedGraphWithoutEngine(t *testing.T) {
	ctx := context.Background()
	st, sched, _ := setupContextLayerTest(t, newRecRuntime(nil))
	fm := sched.getMessenger().(*fakeMessenger)

	seedDagGraph(t, st, "th-1", "g-restart-paused", "planner",
		dagTask("a", "executor", "执行者", "write", "done"),
		dagTask("b", "executor", "执行者", "write", "pending"),
	)
	if err := st.FinishDagTask(ctx, "g-restart-paused", "a", "succeeded", "ok", ""); err != nil {
		// FinishDagTask requires ready/assigned/running/in_review
		if err := st.MarkDagTaskReady(ctx, "g-restart-paused", "a"); err != nil {
			t.Fatal(err)
		}
		if err := st.FinishDagTask(ctx, "g-restart-paused", "a", "succeeded", "ok", ""); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.SetTaskGraphStatus(ctx, "g-restart-paused", []string{"active"}, "paused", "paused before restart"); err != nil {
		t.Fatal(err)
	}
	// No dagEngine in memory, simulating daemon restart.
	if err := sched.HandleHumanMessage(ctx, "th-1", "!stop", ""); err != nil {
		t.Fatalf("!stop failed: %v", err)
	}
	g, _ := st.GetTaskGraph(ctx, "g-restart-paused")
	if g.Status != "cancelled" {
		t.Fatalf("graph = %q, want cancelled", g.Status)
	}
	tasks := graphTasks(t, st, "g-restart-paused")
	if tasks["a"].Status != "succeeded" || tasks["b"].Status != "cancelled" {
		t.Fatalf("tasks after !stop = a:%s b:%s", tasks["a"].Status, tasks["b"].Status)
	}
	if !fm.hasSystem("已触发 `!stop`") {
		t.Fatalf("expected !stop acknowledgement")
	}
}

func TestReplacePausedGraphAndCommandConflicts(t *testing.T) {
	ctx := context.Background()
	st, sched, _ := setupContextLayerTest(t, newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return "OK", nil
	}))
	fm := sched.getMessenger().(*fakeMessenger)

	// No active or paused graphs yet.
	_ = sched.HandleHumanMessage(ctx, "th-1", "!pause", "")
	if !fm.hasSystem("没有运行中的任务图") {
		t.Fatalf("expected no-active-graph message for !pause")
	}
	_ = sched.HandleHumanMessage(ctx, "th-1", "!resume", "")
	if !fm.hasSystem("没有已暂停的任务图") {
		t.Fatalf("expected no-paused-graph message for !resume")
	}

	seedDagGraph(t, st, "th-1", "g-paused-rep", "planner",
		dagTask("a", "executor", "执行者", "write", "paused work"),
	)
	if err := st.SetTaskGraphStatus(ctx, "g-paused-rep", []string{"active"}, "paused", "paused"); err != nil {
		t.Fatal(err)
	}

	// Default rejected.
	if _, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		Tasks: []BoardTaskInput{{ID: "n1", Agent: "executor", Goal: "replacement"}},
	}); !errors.Is(err, store.ErrGraphPaused) {
		t.Fatalf("expected ErrGraphPaused, got %v", err)
	}

	// Explicit replace_paused succeeds and cancels old paused graph.
	res, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		ReplacePaused: true,
		AutoReport:    true,
		Tasks:         []BoardTaskInput{{ID: "n1", Agent: "executor", Goal: "replacement"}},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks replace_paused: %v", err)
	}
	oldG, _ := st.GetTaskGraph(ctx, "g-paused-rep")
	if oldG.Status != "cancelled" {
		t.Fatalf("old paused graph = %q, want cancelled", oldG.Status)
	}
	oldTasks := graphTasks(t, st, "g-paused-rep")
	if oldTasks["a"].Status != "cancelled" {
		t.Fatalf("old paused task = %q, want cancelled", oldTasks["a"].Status)
	}
	newG := waitDagSettled(t, sched, st, "th-1", res.GraphID)
	if newG.Status != "done" {
		t.Fatalf("new graph = %q, want done", newG.Status)
	}
}

func TestReplacePausedValidationFailurePreservesPausedGraph(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{}, 1)
	var firstRun atomic.Bool
	handler := func(tctx context.Context, _ store.Agent, _ store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		if strings.Contains(p, "original-work") {
			if firstRun.CompareAndSwap(false, true) {
				started <- struct{}{}
				<-tctx.Done()
				return "partial-orig", tctx.Err()
			}
			return "orig-done", nil
		}
		return "ok", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)

	orig, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		AutoReport: true,
		Tasks:      []BoardTaskInput{{ID: "a", Agent: "executor", Goal: "original-work"}},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks orig: %v", err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("original task never started")
	}
	if _, err := sched.PauseTaskGraph(ctx, "th-1", "save checkpoint"); err != nil {
		t.Fatalf("PauseTaskGraph: %v", err)
	}
	origTasks := graphTasks(t, st, orig.GraphID)
	savedCP := origTasks["a"].PauseCheckpoint
	if parseDagTaskCheckpoint(savedCP).Phase != "running" {
		t.Fatalf("expected running checkpoint, got %q", savedCP)
	}

	invalidCases := []struct {
		name string
		req  SubmitBoardRequest
	}{
		{
			name: "cycle",
			req: SubmitBoardRequest{
				ReplacePaused: true,
				Tasks: []BoardTaskInput{
					{ID: "x", Agent: "executor", Goal: "x", Deps: []string{"y"}},
					{ID: "y", Agent: "executor", Goal: "y", Deps: []string{"x"}},
				},
			},
		},
		{
			name: "unknown agent",
			req: SubmitBoardRequest{
				ReplacePaused: true,
				Tasks:         []BoardTaskInput{{ID: "n1", Agent: "missing-agent", Goal: "bad"}},
			},
		},
		{
			name: "invalid verify",
			req: SubmitBoardRequest{
				ReplacePaused: true,
				Tasks:         []BoardTaskInput{{ID: "n1", Agent: "executor", Goal: "ok"}},
				Verify:        []store.VerifyTask{{Name: "", Command: "echo hi"}},
			},
		},
	}
	for _, tc := range invalidCases {
		if _, err := sched.SubmitBoardTasks(ctx, "th-1", tc.req); err == nil {
			t.Fatalf("%s: expected validation error", tc.name)
		}
		g, gerr := st.GetTaskGraph(ctx, orig.GraphID)
		if gerr != nil || g.Status != "paused" {
			t.Fatalf("%s: old graph = %+v err=%v, want paused", tc.name, g, gerr)
		}
		tks := graphTasks(t, st, orig.GraphID)
		if tks["a"].Status != "pending" || tks["a"].PauseCheckpoint != savedCP {
			t.Fatalf("%s: old task checkpoint altered: %+v", tc.name, tks["a"])
		}
	}

	if _, err := sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph after invalid replace: %v", err)
	}
	finalG := waitDagSettled(t, sched, st, "th-1", orig.GraphID)
	if finalG.Status != "done" {
		t.Fatalf("resumed graph = %+v, want done", finalG)
	}
}

func TestReplacePausedConcurrentResumeDoesNotCancelResumed(t *testing.T) {
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		started := make(chan struct{}, 1)
		releaseOrig := make(chan struct{})
		var firstRun atomic.Bool
		handler := func(tctx context.Context, _ store.Agent, _ store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
			if strings.Contains(p, "orig-race") {
				if firstRun.CompareAndSwap(false, true) {
					started <- struct{}{}
					<-tctx.Done()
					return "partial", tctx.Err()
				}
				select {
				case <-releaseOrig:
				case <-tctx.Done():
					return "cancelled-unexpectedly", tctx.Err()
				}
				return "orig-finished", nil
			}
			return "rep-finished", nil
		}
		rt := newRecRuntime(handler)
		st, sched, _ := setupContextLayerTest(t, rt)

		orig, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
			AutoReport: true,
			Tasks:      []BoardTaskInput{{ID: "a", Agent: "executor", Goal: "orig-race"}},
		})
		if err != nil {
			t.Fatalf("iter %d SubmitBoardTasks: %v", i, err)
		}
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatalf("iter %d orig task never started", i)
		}
		if _, err := sched.PauseTaskGraph(ctx, "th-1", "pause for race"); err != nil {
			t.Fatalf("iter %d PauseTaskGraph: %v", i, err)
		}

		var (
			wg      sync.WaitGroup
			resErr  error
			repRes  SubmitBoardResult
			repErr  error
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, resErr = sched.ResumeTaskGraph(ctx, "th-1")
		}()
		go func() {
			defer wg.Done()
			repRes, repErr = sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
				ReplacePaused: true,
				AutoReport:    true,
				Tasks:         []BoardTaskInput{{ID: "n1", Agent: "executor", Goal: "rep-race"}},
			})
		}()
		wg.Wait()
		close(releaseOrig)

		switch {
		case resErr == nil && repErr != nil:
			if !errors.Is(repErr, ErrTaskGraphConflict) {
				t.Fatalf("iter %d expected ErrTaskGraphConflict when resume won, got %v", i, repErr)
			}
			finalG := waitDagSettled(t, sched, st, "th-1", orig.GraphID)
			if finalG.Status != "done" {
				t.Fatalf("iter %d resumed graph was cancelled or failed: %+v", i, finalG)
			}
		case repErr == nil && resErr != nil:
			oldG, _ := st.GetTaskGraph(ctx, orig.GraphID)
			if oldG.Status != "cancelled" {
				t.Fatalf("iter %d replaced old graph = %q, want cancelled", i, oldG.Status)
			}
			newG := waitDagSettled(t, sched, st, "th-1", repRes.GraphID)
			if newG.Status != "done" {
				t.Fatalf("iter %d replacement graph = %+v, want done", i, newG)
			}
		default:
			t.Fatalf("iter %d invalid race outcome: resErr=%v repErr=%v", i, resErr, repErr)
		}
	}
}

func TestPauseWriteTaskSavesWorktreeWIPCheckpoint(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	repo := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test", "GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test", "GIT_COMMITTER_EMAIL=test@example.com",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-b", "main")
	if err := os.WriteFile(filepath.Join(repo, "base.txt"), []byte("base\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	git("add", "-A")
	git("commit", "-m", "initial")
	baseSHA := git("rev-parse", "HEAD")

	started := make(chan struct{}, 1)
	var calls atomic.Int32
	var sawWIP atomic.Bool
	var sawCheckpointPrompt atomic.Bool

	handler := func(tctx context.Context, _ store.Agent, th store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		n := calls.Add(1)
		if n == 1 {
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "wip.txt"), []byte("half-done\n"), 0o644); err != nil {
				return "", err
			}
			select {
			case started <- struct{}{}:
			default:
			}
			<-tctx.Done()
			return "wrote wip.txt", tctx.Err()
		}
		if data, err := os.ReadFile(filepath.Join(th.WorkspacePath, "wip.txt")); err == nil && string(data) == "half-done\n" {
			sawWIP.Store(true)
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "wip.txt"), []byte("completed\n"), 0o644); err != nil {
				return "", err
			}
		}
		if strings.Contains(p, "【断点恢复】") && strings.Contains(p, "已保存至提交") {
			sawCheckpointPrompt.Store(true)
		}
		return "done", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	sched.SetWorkspaceManager(workspace.NewManager(filepath.Join(tmp, "ws")))
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-wt", ChannelID: "ch-1", DiscordThreadID: "dth-wt", Title: "wt pause",
		WorkspacePath: repo, WorkspaceType: "worktree", BranchName: "main", BaseRef: baseSHA,
		NodeID: "local", Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}

	res, err := sched.SubmitBoardTasks(ctx, "th-wt", SubmitBoardRequest{
		AutoReport: true,
		Tasks:      []BoardTaskInput{{ID: "w1", Agent: "executor", Goal: "write wip"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("write task never started")
	}

	pres, err := sched.PauseTaskGraph(ctx, "th-wt", "暂停保存WIP")
	if err != nil {
		t.Fatalf("PauseTaskGraph: %v", err)
	}
	if pres.Checkpointed != 1 || pres.Pending != 1 {
		t.Fatalf("PauseGraphResult = %+v", pres)
	}
	tasks := graphTasks(t, st, res.GraphID)
	if tasks["w1"].ResultSHA == "" || tasks["w1"].IntegrationStatus != "paused" {
		t.Fatalf("expected WIP commit saved on pause, got %+v", tasks["w1"])
	}

	if _, err := sched.ResumeTaskGraph(ctx, "th-wt"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	finalG := waitDagSettled(t, sched, st, "th-wt", res.GraphID)
	if finalG.Status != "done" {
		t.Fatalf("final graph = %+v, want done", finalG)
	}
	if !sawWIP.Load() || !sawCheckpointPrompt.Load() {
		t.Fatalf("sawWIP=%v sawCheckpointPrompt=%v", sawWIP.Load(), sawCheckpointPrompt.Load())
	}
	data, err := os.ReadFile(filepath.Join(repo, "wip.txt"))
	if err != nil || string(data) != "completed\n" {
		t.Fatalf("parent repo wip.txt = %q err=%v", string(data), err)
	}
}

func TestPauseInReviewSkipsWriteTurnOnResume(t *testing.T) {
	ctx := context.Background()
	var writeCalls atomic.Int32
	var reviewCalls atomic.Int32
	revStarted := make(chan struct{}, 1)

	handler := func(tctx context.Context, _ store.Agent, _ store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		if strings.Contains(p, "进行单卡审查") {
			n := reviewCalls.Add(1)
			if n == 1 {
				select {
				case revStarted <- struct{}{}:
				default:
				}
				<-tctx.Done()
				return "", tctx.Err()
			}
			return "审查通过", nil
		}
		writeCalls.Add(1)
		return "WRITE-OUTPUT", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "2"); err != nil {
		t.Fatal(err)
	}

	res, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		AutoReport: true,
		Tasks: []BoardTaskInput{
			{ID: "t1", Agent: "executor", Goal: "实现功能", Review: true, Reviewer: "reviewer", MaxRetries: 1},
		},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks: %v", err)
	}
	select {
	case <-revStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("review never started")
	}

	if _, err := sched.PauseTaskGraph(ctx, "th-1", "审查中暂停"); err != nil {
		t.Fatalf("PauseTaskGraph: %v", err)
	}
	tasks := graphTasks(t, st, res.GraphID)
	cp := parseDagTaskCheckpoint(tasks["t1"].PauseCheckpoint)
	if cp.Phase != "in_review" || cp.WriteResult != "WRITE-OUTPUT" {
		t.Fatalf("expected in_review checkpoint with write result, got %+v", cp)
	}

	if _, err := sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	finalG := waitDagSettled(t, sched, st, "th-1", res.GraphID)
	if finalG.Status != "done" {
		t.Fatalf("final graph = %+v, want done", finalG)
	}
	if writeCalls.Load() != 1 || reviewCalls.Load() != 2 {
		t.Fatalf("expected write=1 review=2, got write=%d review=%d", writeCalls.Load(), reviewCalls.Load())
	}
}

func TestPauseRacingStop(t *testing.T) {
	ctx := context.Background()
	started := make(chan struct{}, 1)
	handler := func(tctx context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		<-tctx.Done()
		return "partial", tctx.Err()
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	res, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		Tasks: []BoardTaskInput{
			{ID: "t1", Agent: "executor", Goal: "long task"},
			{ID: "t2", Agent: "executor", Goal: "dep task", Deps: []string{"t1"}},
		},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks: %v", err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("task never started")
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		_, _ = sched.PauseTaskGraph(ctx, "th-1", "pause race")
	}()
	go func() {
		defer wg.Done()
		time.Sleep(2 * time.Millisecond)
		sched.StopThread(ctx, "th-1")
	}()
	wg.Wait()

	finalG := waitDagTerminal(t, st, res.GraphID)
	if finalG.Status != "cancelled" {
		t.Fatalf("stop racing pause must converge to cancelled, got %q", finalG.Status)
	}
	for id, tk := range graphTasks(t, st, res.GraphID) {
		if tk.Status != "cancelled" {
			t.Fatalf("task %s = %q, want cancelled", id, tk.Status)
		}
	}
}

func TestPauseInReviewResumeRejectReworkRunsWriteAgain(t *testing.T) {
	ctx := context.Background()
	var (
		writeCalls  atomic.Int32
		reviewCalls atomic.Int32
		mu          sync.Mutex
		writePrompt []string
		revPrompt   []string
	)
	revStarted := make(chan struct{}, 1)

	handler := func(tctx context.Context, _ store.Agent, _ store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		if strings.Contains(p, "进行单卡审查") {
			mu.Lock()
			revPrompt = append(revPrompt, p)
			mu.Unlock()
			switch reviewCalls.Add(1) {
			case 1:
				select {
				case revStarted <- struct{}{}:
				default:
				}
				<-tctx.Done()
				return "", tctx.Err()
			case 2:
				return "TASK_FAILED: 请修复边界条件", nil
			default:
				return "审查通过", nil
			}
		}
		n := writeCalls.Add(1)
		mu.Lock()
		writePrompt = append(writePrompt, p)
		mu.Unlock()
		return fmt.Sprintf("WRITE-V%d", n), nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "2"); err != nil {
		t.Fatal(err)
	}

	res, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		AutoReport: true,
		Tasks: []BoardTaskInput{
			{ID: "t1", Agent: "executor", Goal: "实现功能", Review: true, Reviewer: "reviewer", MaxRetries: 1},
		},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks: %v", err)
	}
	select {
	case <-revStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("review never started")
	}

	if _, err := sched.PauseTaskGraph(ctx, "th-1", "审查中暂停"); err != nil {
		t.Fatalf("PauseTaskGraph: %v", err)
	}
	if _, err := sched.ResumeTaskGraph(ctx, "th-1"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	finalG := waitDagSettled(t, sched, st, "th-1", res.GraphID)
	if finalG.Status != "done" {
		t.Fatalf("final graph = %+v, want done", finalG)
	}
	if writeCalls.Load() != 2 || reviewCalls.Load() != 3 {
		t.Fatalf("expected write=2 review=3, got write=%d review=%d", writeCalls.Load(), reviewCalls.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(writePrompt[1], "请修复边界条件") {
		t.Fatalf("rework prompt missing review feedback: %q", writePrompt[1])
	}
	if !strings.Contains(revPrompt[2], "WRITE-V2") {
		t.Fatalf("final review prompt should inspect WRITE-V2, got: %q", revPrompt[2])
	}
}

func TestPauseRacingOutcomeUnknownPreservesCheckpoints(t *testing.T) {
	ctx := context.Background()
	t1Started := make(chan struct{}, 1)
	t2Started := make(chan struct{}, 1)
	t2Release := make(chan struct{})

	handler := func(tctx context.Context, _ store.Agent, _ store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		switch {
		case strings.Contains(p, "task-unknown"):
			select {
			case t1Started <- struct{}{}:
			default:
			}
			<-tctx.Done()
			return "", runtime.ErrOutcomeUnknown
		case strings.Contains(p, "task-checkpoint"):
			select {
			case t2Started <- struct{}{}:
			default:
			}
			<-tctx.Done()
			<-t2Release
			return "partial-t2", tctx.Err()
		default:
			return "ok", nil
		}
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "2"); err != nil {
		t.Fatal(err)
	}

	res, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		Tasks: []BoardTaskInput{
			{ID: "t1", Agent: "reviewer", Goal: "task-unknown"},
			{ID: "t2", Agent: "reviewer", Goal: "task-checkpoint"},
			{ID: "t3", Agent: "executor", Goal: "downstream", Deps: []string{"t1"}},
		},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks: %v", err)
	}
	for _, ch := range []chan struct{}{t1Started, t2Started} {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("parallel tasks never started")
		}
	}

	pauseDone := make(chan error, 1)
	go func() {
		_, perr := sched.PauseTaskGraph(ctx, "th-1", "pause race outcome_unknown")
		pauseDone <- perr
	}()
	// Wait until t1 has reported outcome_unknown and flipped the thread status
	// while t2 is still draining, exercising the exact race window.
	deadline := time.Now().Add(5 * time.Second)
	for {
		th, _ := st.GetThread(ctx, "th-1")
		if th.Status == "outcome_unknown" {
			break
		}
		if time.Now().After(deadline) {
			close(t2Release)
			t.Fatal("thread never entered outcome_unknown during drain")
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(t2Release)
	if err := <-pauseDone; err != nil {
		t.Fatalf("PauseTaskGraph: %v", err)
	}

	g, err := st.GetTaskGraph(ctx, res.GraphID)
	if err != nil {
		t.Fatal(err)
	}
	if g.Status != "paused" {
		t.Fatalf("graph = %q, want paused", g.Status)
	}
	tasks := graphTasks(t, st, res.GraphID)
	if tasks["t1"].Status != "outcome_unknown" {
		t.Fatalf("t1 = %q, want outcome_unknown", tasks["t1"].Status)
	}
	if tasks["t2"].Status != "pending" || parseDagTaskCheckpoint(tasks["t2"].PauseCheckpoint).Phase != "running" {
		t.Fatalf("t2 should preserve pause checkpoint, got %+v", tasks["t2"])
	}
	if tasks["t3"].Status != "pending" {
		t.Fatalf("t3 = %q, want pending", tasks["t3"].Status)
	}
	if _, err := sched.ResumeTaskGraph(ctx, "th-1"); err == nil || !strings.Contains(err.Error(), "outcome_unknown") {
		t.Fatalf("ResumeTaskGraph err = %v, want outcome_unknown guard", err)
	}
}
