package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

type ensureSessionFailRuntime struct {
	runtime.Runtime
	err error
}

func (r ensureSessionFailRuntime) EnsureSession(_ context.Context, _ store.Agent, _ store.Thread, _ string) (string, error) {
	return "", r.err
}

func readLogFile(t *testing.T, logDir string, r store.Run) string {
	t.Helper()
	wantPath := filepath.Join(logDir, r.ID+".log")
	if r.LogPath != wantPath {
		t.Fatalf("run %s LogPath = %q, want %q", r.ID, r.LogPath, wantPath)
	}
	data, err := os.ReadFile(r.LogPath)
	if err != nil {
		t.Fatalf("read log file %s: %v", r.LogPath, err)
	}
	return string(data)
}

func dagRunsOnly(runs []store.Run) []store.Run {
	var out []store.Run
	for _, r := range runs {
		if r.Action == "dag_task" || r.Action == "dag_review" {
			out = append(out, r)
		}
	}
	return out
}

func waitForRunLog(t *testing.T, st *store.Store, runID string, check func(store.Run, string) bool) (store.Run, string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		r, err := st.GetRun(context.Background(), runID)
		if err == nil && r.LogPath != "" {
			if data, rerr := os.ReadFile(r.LogPath); rerr == nil && check(r, string(data)) {
				return r, string(data)
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for live run log %s", runID)
	return store.Run{}, ""
}

func TestDagRunLogsSuccessLiveEventsRedactionAndReviewIsolation(t *testing.T) {
	ctx := context.Background()
	const writeSecret = "sk-write1234567890abcdef"
	const revSecret = "sk-rev0987654321fedcba"

	writeLive := make(chan string, 1)
	releaseWrite := make(chan struct{})
	revLive := make(chan string, 1)
	releaseRev := make(chan struct{})

	var mu sync.Mutex
	seenRunIDs := map[string]string{}

	handler := func(tctx context.Context, agent store.Agent, th store.Thread, _, p string, onEvent func(runtime.Event)) (string, error) {
		meta := runtime.TurnMetaFromContext(tctx)
		if strings.Contains(p, "进行单卡审查") {
			mu.Lock()
			seenRunIDs["rev"] = meta.RunID
			mu.Unlock()
			onEvent(runtime.Event{Kind: "tool", Text: "git diff review-only"})
			onEvent(runtime.Event{Kind: "text", Text: "REV-LIVE token=" + revSecret})
			revLive <- meta.RunID
			<-releaseRev
			return "审查通过", nil
		}
		if strings.Contains(p, "READ_TASK_GOAL") {
			mu.Lock()
			seenRunIDs["read"] = meta.RunID
			mu.Unlock()
			onEvent(runtime.Event{Kind: "tool", Text: "read_file README"})
			onEvent(runtime.Event{Kind: "text", Text: "READ-OUTPUT"})
			return "READ-OUTPUT", nil
		}
		mu.Lock()
		seenRunIDs["write"] = meta.RunID
		mu.Unlock()
		_ = os.WriteFile(filepath.Join(th.WorkspacePath, "w.txt"), []byte("ok\n"), 0o644)
		onEvent(runtime.Event{Kind: "tool", Text: "write_file w.txt"})
		onEvent(runtime.Event{Kind: "text", Text: "WRITE-LIVE token=" + writeSecret})
		writeLive <- meta.RunID
		<-releaseWrite
		return "WRITE-OUTPUT", nil
	}

	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "2"); err != nil {
		t.Fatal(err)
	}
	newDagMetricsGitThread(t, st, "th-logs")

	res, err := sched.SubmitBoardTasks(ctx, "th-logs", SubmitBoardRequest{
		AutoReport: true,
		Tasks: []BoardTaskInput{
			{ID: "r1", Agent: "reviewer", Goal: "READ_TASK_GOAL"},
			{ID: "w1", Agent: "executor", Goal: "WRITE_TASK_GOAL", Review: true, Reviewer: "reviewer", MaxRetries: 1},
		},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks: %v", err)
	}

	// Verify live write-task log before the turn returns.
	var wRunID string
	select {
	case wRunID = <-writeLive:
	case <-time.After(5 * time.Second):
		t.Fatal("write task never reached live event point")
	}
	wLiveRun, wLiveText := waitForRunLog(t, st, wRunID, func(r store.Run, text string) bool {
		return r.Status == "running" && strings.Contains(text, "WRITE-LIVE token=***")
	})
	if strings.Contains(wLiveText, writeSecret) {
		t.Fatalf("secret leaked in live write log:\n%s", wLiveText)
	}
	if strings.Contains(wLiveText, "=== finished:") {
		t.Fatalf("finish marker appeared while write run was still running:\n%s", wLiveText)
	}
	if wLiveRun.LogPath != filepath.Join(sched.logDir, wRunID+".log") {
		t.Fatalf("unexpected live write LogPath: %q", wLiveRun.LogPath)
	}
	if task, gerr := st.GetDagTask(ctx, res.GraphID, "w1"); gerr != nil || task.RunID != wRunID {
		t.Fatalf("during write, task.RunID = %q (err=%v), want %q", task.RunID, gerr, wRunID)
	}
	close(releaseWrite)

	// Verify live reviewer log before the review turn returns.
	var revRunID string
	select {
	case revRunID = <-revLive:
	case <-time.After(5 * time.Second):
		t.Fatal("review never reached live event point")
	}
	revLiveRun, revLiveText := waitForRunLog(t, st, revRunID, func(r store.Run, text string) bool {
		return r.Status == "running" && strings.Contains(text, "REV-LIVE token=***")
	})
	if strings.Contains(revLiveText, revSecret) {
		t.Fatalf("secret leaked in live review log:\n%s", revLiveText)
	}
	if strings.Contains(revLiveText, "=== finished:") {
		t.Fatalf("finish marker appeared while review run was still running:\n%s", revLiveText)
	}
	if revLiveRun.LogPath != filepath.Join(sched.logDir, revRunID+".log") {
		t.Fatalf("unexpected live review LogPath: %q", revLiveRun.LogPath)
	}
	if task, gerr := st.GetDagTask(ctx, res.GraphID, "w1"); gerr != nil || task.RunID != revRunID {
		t.Fatalf("during review, task.RunID = %q (err=%v), want %q", task.RunID, gerr, revRunID)
	}
	close(releaseRev)

	finalG := waitDagSettled(t, sched, st, "th-logs", res.GraphID)
	if finalG.Status != "done" {
		t.Fatalf("graph status = %q, want done", finalG.Status)
	}

	runs, err := st.ListRuns(ctx, "th-logs", 20)
	if err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	rRunID := seenRunIDs["read"]
	mu.Unlock()
	if rRunID == "" || wRunID == "" || revRunID == "" {
		t.Fatalf("missing run IDs: read=%q write=%q rev=%q", rRunID, wRunID, revRunID)
	}
	if rRunID == wRunID || wRunID == revRunID || rRunID == revRunID {
		t.Fatalf("expected distinct run IDs, got read=%q write=%q rev=%q", rRunID, wRunID, revRunID)
	}

	rRun := findRunByID(runs, rRunID)
	wRun := findRunByID(runs, wRunID)
	revRun := findRunByID(runs, revRunID)
	if rRun == nil || wRun == nil || revRun == nil {
		t.Fatalf("missing runs in DB: read=%v write=%v rev=%v", rRun, wRun, revRun)
	}
	if rRun.Action != "dag_task" || wRun.Action != "dag_task" || revRun.Action != "dag_review" {
		t.Fatalf("unexpected run actions: read=%q write=%q rev=%q", rRun.Action, wRun.Action, revRun.Action)
	}

	rText := readLogFile(t, sched.logDir, *rRun)
	wText := readLogFile(t, sched.logDir, *wRun)
	revText := readLogFile(t, sched.logDir, *revRun)

	if !strings.Contains(rText, "run_id: "+rRunID) || !strings.Contains(rText, "READ-OUTPUT") || !strings.Contains(rText, "[tool] read_file README") {
		t.Fatalf("unexpected read log:\n%s", rText)
	}
	if !strings.Contains(wText, "run_id: "+wRunID) || !strings.Contains(wText, "(executor)") || !strings.Contains(wText, "WRITE-LIVE token=***") || strings.Contains(wText, "REV-LIVE") {
		t.Fatalf("unexpected write log (check isolation):\n%s", wText)
	}
	if !strings.Contains(revText, "run_id: "+revRunID) || !strings.Contains(revText, "(reviewer)") || !strings.Contains(revText, "REV-LIVE token=***") || strings.Contains(revText, "WRITE-LIVE") {
		t.Fatalf("unexpected review log (check isolation):\n%s", revText)
	}
	for name, txt := range map[string]string{"read": rText, "write": wText, "review": revText} {
		if strings.Contains(txt, writeSecret) || strings.Contains(txt, revSecret) {
			t.Fatalf("secret leaked in %s log:\n%s", name, txt)
		}
		if n := strings.Count(txt, "=== finished: status=done duration_ms="); n != 1 {
			t.Fatalf("%s log expected 1 done marker, got %d:\n%s", name, n, txt)
		}
	}

	tasks := graphTasks(t, st, res.GraphID)
	if tasks["r1"].Access != "read" || tasks["w1"].Access != "write" {
		t.Fatalf("unexpected task access: r1=%q w1=%q", tasks["r1"].Access, tasks["w1"].Access)
	}
	if tasks["r1"].RunID != rRunID {
		t.Fatalf("r1.RunID = %q, want %q", tasks["r1"].RunID, rRunID)
	}
	if tasks["w1"].RunID != revRunID {
		t.Fatalf("w1.RunID = %q, want %q", tasks["w1"].RunID, revRunID)
	}
}

func TestDagRunLogsFailureCancelAndTimeout(t *testing.T) {
	t.Run("task_failure_redacts_event_and_error", func(t *testing.T) {
		ctx := context.Background()
		const secret = "sk-fail1234567890abcdef"
		rt := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, onEvent func(runtime.Event)) (string, error) {
			onEvent(runtime.Event{Kind: "text", Text: "before boom key=" + secret})
			return "", errors.New("boom token=" + secret)
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		newDagMetricsGitThread(t, st, "th-lf")

		res, err := sched.SubmitBoardTasks(ctx, "th-lf", SubmitBoardRequest{
			AutoReport: true,
			Tasks:      []BoardTaskInput{{ID: "f1", Agent: "executor", Goal: "fail"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		waitDagSettled(t, sched, st, "th-lf", res.GraphID)

		runsAll, _ := st.ListRuns(ctx, "th-lf", 10)
		runs := dagRunsOnly(runsAll)
		if len(runs) != 1 || runs[0].Status != "failed" {
			t.Fatalf("expected 1 failed run, got %+v", runs)
		}
		txt := readLogFile(t, sched.logDir, runs[0])
		if strings.Contains(txt, secret) {
			t.Fatalf("secret leaked in failure log:\n%s", txt)
		}
		if !strings.Contains(txt, "before boom key=***") || !strings.Contains(txt, "=== finished: status=failed duration_ms=") || !strings.Contains(txt, "error=\"boom token=***\"") {
			t.Fatalf("unexpected failure log:\n%s", txt)
		}
	})

	t.Run("task_reported_failure_marker", func(t *testing.T) {
		ctx := context.Background()
		const secret = "sk-marker1234567890abcd"
		rt := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, onEvent func(runtime.Event)) (string, error) {
			onEvent(runtime.Event{Kind: "text", Text: "checking"})
			return "TASK_FAILED: key=" + secret, nil
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		newDagMetricsGitThread(t, st, "th-lm")

		res, err := sched.SubmitBoardTasks(ctx, "th-lm", SubmitBoardRequest{
			AutoReport: true,
			Tasks:      []BoardTaskInput{{ID: "m1", Agent: "executor", Goal: "self fail"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		waitDagSettled(t, sched, st, "th-lm", res.GraphID)

		runsAll, _ := st.ListRuns(ctx, "th-lm", 10)
		runs := dagRunsOnly(runsAll)
		if len(runs) != 1 || runs[0].Status != "failed" {
			t.Fatalf("expected 1 failed run, got %+v", runs)
		}
		txt := readLogFile(t, sched.logDir, runs[0])
		if strings.Contains(txt, secret) {
			t.Fatalf("secret leaked in TASK_FAILED log:\n%s", txt)
		}
		if !strings.Contains(txt, "error=\"TASK_FAILED: key=***\"") {
			t.Fatalf("unexpected TASK_FAILED log:\n%s", txt)
		}
	})

	t.Run("task_cancelled", func(t *testing.T) {
		ctx := context.Background()
		started := make(chan struct{}, 1)
		rt := newRecRuntime(func(tctx context.Context, _ store.Agent, _ store.Thread, _, _ string, onEvent func(runtime.Event)) (string, error) {
			onEvent(runtime.Event{Kind: "tool", Text: "long_op"})
			started <- struct{}{}
			<-tctx.Done()
			return "", tctx.Err()
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		newDagMetricsGitThread(t, st, "th-lc")

		res, err := sched.SubmitBoardTasks(ctx, "th-lc", SubmitBoardRequest{
			AutoReport: true,
			Tasks:      []BoardTaskInput{{ID: "c1", Agent: "executor", Goal: "cancel me"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("cancel task did not start")
		}
		if !sched.StopThread(ctx, "th-lc") {
			t.Fatal("StopThread returned false")
		}
		waitIdle(t, sched, "th-lc")

		runsAll, _ := st.ListRuns(ctx, "th-lc", 10)
		runs := dagRunsOnly(runsAll)
		if len(runs) != 1 || runs[0].Status != "failed" {
			t.Fatalf("expected 1 failed (cancelled) run, got %+v", runs)
		}
		txt := readLogFile(t, sched.logDir, runs[0])
		if !strings.Contains(txt, "[tool] long_op") || !strings.Contains(txt, "=== finished: status=failed duration_ms=") || !strings.Contains(txt, "context canceled") {
			t.Fatalf("unexpected cancelled log:\n%s", txt)
		}
		tasks := graphTasks(t, st, res.GraphID)
		if tasks["c1"].Status != "cancelled" || tasks["c1"].RunID != runs[0].ID {
			t.Fatalf("unexpected cancelled task: %+v", tasks["c1"])
		}
	})

	t.Run("task_timeout", func(t *testing.T) {
		ctx := context.Background()
		rt := newRecRuntime(func(tctx context.Context, _ store.Agent, _ store.Thread, _, _ string, onEvent func(runtime.Event)) (string, error) {
			onEvent(runtime.Event{Kind: "text", Text: "WORKING-BEFORE-TIMEOUT"})
			<-tctx.Done()
			return "", tctx.Err()
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		sched.turnTimeout = 80 * time.Millisecond
		newDagMetricsGitThread(t, st, "th-lt")

		res, err := sched.SubmitBoardTasks(ctx, "th-lt", SubmitBoardRequest{
			AutoReport: true,
			Tasks:      []BoardTaskInput{{ID: "t1", Agent: "executor", Goal: "timeout me"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		waitDagSettled(t, sched, st, "th-lt", res.GraphID)

		runsAll, _ := st.ListRuns(ctx, "th-lt", 10)
		runs := dagRunsOnly(runsAll)
		if len(runs) != 1 || runs[0].Status != "failed" {
			t.Fatalf("expected 1 failed (timeout) run, got %+v", runs)
		}
		txt := readLogFile(t, sched.logDir, runs[0])
		if !strings.Contains(txt, "WORKING-BEFORE-TIMEOUT") || !strings.Contains(txt, "=== finished: status=failed duration_ms=") || !strings.Contains(txt, "context deadline exceeded") {
			t.Fatalf("unexpected timeout log:\n%s", txt)
		}
	})

	t.Run("review_timeout_keeps_write_log_intact", func(t *testing.T) {
		ctx := context.Background()
		rt := newRecRuntime(func(tctx context.Context, _ store.Agent, th store.Thread, _, p string, onEvent func(runtime.Event)) (string, error) {
			if strings.Contains(p, "进行单卡审查") {
				onEvent(runtime.Event{Kind: "text", Text: "REV-TIMEOUT-PROGRESS"})
				<-tctx.Done()
				return "", tctx.Err()
			}
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "rt.txt"), []byte("ok\n"), 0o644)
			onEvent(runtime.Event{Kind: "text", Text: "WRITE-DONE-TEXT"})
			return "write ok", nil
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		sched.turnTimeout = 150 * time.Millisecond
		newDagMetricsGitThread(t, st, "th-lrt")

		res, err := sched.SubmitBoardTasks(ctx, "th-lrt", SubmitBoardRequest{
			AutoReport: true,
			Tasks:      []BoardTaskInput{{ID: "rt1", Agent: "executor", Goal: "write", Review: true, Reviewer: "reviewer"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		waitDagSettled(t, sched, st, "th-lrt", res.GraphID)

		runs, _ := st.ListRuns(ctx, "th-lrt", 10)
		var writeRun, revRun *store.Run
		for i := range runs {
			switch runs[i].Action {
			case "dag_task":
				writeRun = &runs[i]
			case "dag_review":
				revRun = &runs[i]
			}
		}
		if writeRun == nil || revRun == nil {
			t.Fatalf("expected write and review runs, got %+v", runs)
		}
		wTxt := readLogFile(t, sched.logDir, *writeRun)
		rTxt := readLogFile(t, sched.logDir, *revRun)
		if !strings.Contains(wTxt, "WRITE-DONE-TEXT") || !strings.Contains(wTxt, "=== finished: status=done duration_ms=") {
			t.Fatalf("write log corrupted:\n%s", wTxt)
		}
		if !strings.Contains(rTxt, "REV-TIMEOUT-PROGRESS") || !strings.Contains(rTxt, "context deadline exceeded") || !strings.Contains(rTxt, "=== finished: status=failed duration_ms=") {
			t.Fatalf("unexpected review timeout log:\n%s", rTxt)
		}
	})

	t.Run("pre_create_run_failure_leaves_empty_run_id", func(t *testing.T) {
		ctx := context.Background()
		base := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			return "unreachable", nil
		})
		rt := ensureSessionFailRuntime{Runtime: base, err: errors.New("ensure session boom")}
		st, sched, _ := setupContextLayerTest(t, rt)
		newDagMetricsGitThread(t, st, "th-lpcr")

		res, err := sched.SubmitBoardTasks(ctx, "th-lpcr", SubmitBoardRequest{
			AutoReport: true,
			Tasks:      []BoardTaskInput{{ID: "pcr1", Agent: "executor", Goal: "fail early"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		waitDagSettled(t, sched, st, "th-lpcr", res.GraphID)

		tasks := graphTasks(t, st, res.GraphID)
		if tasks["pcr1"].Status != "failed" {
			t.Fatalf("expected failed task, got %+v", tasks["pcr1"])
		}
		if tasks["pcr1"].RunID != "" {
			t.Fatalf("expected empty RunID when CreateRun never ran, got %q", tasks["pcr1"].RunID)
		}
		runsAll, _ := st.ListRuns(ctx, "th-lpcr", 10)
		runs := dagRunsOnly(runsAll)
		if len(runs) != 0 {
			t.Fatalf("expected 0 run rows, got %+v", runs)
		}
	})
}

func TestDagRunLogsPauseResumeReworkAndDirectReviewResume(t *testing.T) {
	t.Run("pause_mid_write_and_resume_preserves_old_log", func(t *testing.T) {
		ctx := context.Background()
		var calls atomic.Int32
		started := make(chan struct{}, 1)
		rt := newRecRuntime(func(tctx context.Context, _ store.Agent, _ store.Thread, _, _ string, onEvent func(runtime.Event)) (string, error) {
			n := calls.Add(1)
			if n == 1 {
				onEvent(runtime.Event{Kind: "text", Text: "ATTEMPT-1-INTERRUPTED"})
				started <- struct{}{}
				<-tctx.Done()
				return "", tctx.Err()
			}
			onEvent(runtime.Event{Kind: "text", Text: "ATTEMPT-2-DONE"})
			return "ok", nil
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		newDagMetricsGitThread(t, st, "th-lpr")

		res, err := sched.SubmitBoardTasks(ctx, "th-lpr", SubmitBoardRequest{
			AutoReport: true,
			Tasks:      []BoardTaskInput{{ID: "pw1", Agent: "executor", Goal: "pause me"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		<-started
		if _, err := sched.PauseTaskGraph(ctx, "th-lpr", "pause write"); err != nil {
			t.Fatal(err)
		}
		runsAllPaused, _ := st.ListRuns(ctx, "th-lpr", 10)
		runsPaused := dagRunsOnly(runsAllPaused)
		if len(runsPaused) != 1 || runsPaused[0].Status != "interrupted" {
			t.Fatalf("expected 1 interrupted run after pause, got %+v", runsPaused)
		}
		firstRun := runsPaused[0]
		tasksPaused := graphTasks(t, st, res.GraphID)
		cp := parseDagTaskCheckpoint(tasksPaused["pw1"].PauseCheckpoint)
		if cp.RunID != firstRun.ID {
			t.Fatalf("checkpoint RunID = %q, want %q", cp.RunID, firstRun.ID)
		}
		if tasksPaused["pw1"].RunID != "" {
			t.Fatalf("paused task RunID should be cleared, got %q", tasksPaused["pw1"].RunID)
		}
		firstText := readLogFile(t, sched.logDir, firstRun)
		if !strings.Contains(firstText, "ATTEMPT-1-INTERRUPTED") || !strings.Contains(firstText, "=== finished: status=interrupted duration_ms=") {
			t.Fatalf("unexpected paused run log:\n%s", firstText)
		}

		if _, err := sched.ResumeTaskGraph(ctx, "th-lpr"); err != nil {
			t.Fatal(err)
		}
		finalG := waitDagSettled(t, sched, st, "th-lpr", res.GraphID)
		if finalG.Status != "done" {
			t.Fatalf("graph status = %q, want done", finalG.Status)
		}
		runsAllDone, _ := st.ListRuns(ctx, "th-lpr", 10)
		runsDone := dagRunsOnly(runsAllDone)
		if len(runsDone) != 2 {
			t.Fatalf("expected 2 runs after resume, got %d", len(runsDone))
		}
		tasksDone := graphTasks(t, st, res.GraphID)
		secondRun := findRunByID(runsDone, tasksDone["pw1"].RunID)
		if secondRun == nil || secondRun.ID == firstRun.ID || secondRun.Status != "done" {
			t.Fatalf("unexpected resumed run: %+v (first=%s)", secondRun, firstRun.ID)
		}
		// Old log file must remain untouched; new run has its own log.
		if after := readLogFile(t, sched.logDir, firstRun); after != firstText {
			t.Fatalf("first run log was mutated after resume:\nbefore:\n%s\nafter:\n%s", firstText, after)
		}
		secondText := readLogFile(t, sched.logDir, *secondRun)
		if !strings.Contains(secondText, "ATTEMPT-2-DONE") || strings.Contains(secondText, "ATTEMPT-1-INTERRUPTED") || !strings.Contains(secondText, "=== finished: status=done duration_ms=") {
			t.Fatalf("unexpected second run log:\n%s", secondText)
		}
	})

	t.Run("rework_creates_distinct_write_and_review_logs", func(t *testing.T) {
		ctx := context.Background()
		var wCalls, rCalls atomic.Int32
		rt := newRecRuntime(func(_ context.Context, _ store.Agent, th store.Thread, _, p string, onEvent func(runtime.Event)) (string, error) {
			if strings.Contains(p, "进行单卡审查") {
				n := rCalls.Add(1)
				if n == 1 {
					onEvent(runtime.Event{Kind: "text", Text: "REV-1-REJECT"})
					return "TASK_FAILED: needs fix", nil
				}
				onEvent(runtime.Event{Kind: "text", Text: "REV-2-PASS"})
				return "审查通过", nil
			}
			n := wCalls.Add(1)
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "rw.txt"), []byte(strings.Repeat("x", int(n))), 0o644)
			if n == 1 {
				onEvent(runtime.Event{Kind: "text", Text: "WRITE-1-EVENT"})
				return "write 1", nil
			}
			onEvent(runtime.Event{Kind: "text", Text: "WRITE-2-EVENT"})
			return "write 2", nil
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		newDagMetricsGitThread(t, st, "th-lrw")

		res, err := sched.SubmitBoardTasks(ctx, "th-lrw", SubmitBoardRequest{
			AutoReport: true,
			Tasks:      []BoardTaskInput{{ID: "rw1", Agent: "executor", Goal: "rework", Review: true, Reviewer: "reviewer", MaxRetries: 1}},
		})
		if err != nil {
			t.Fatal(err)
		}
		finalG := waitDagSettled(t, sched, st, "th-lrw", res.GraphID)
		if finalG.Status != "done" {
			t.Fatalf("graph status = %q, want done", finalG.Status)
		}
		runsAll, _ := st.ListRuns(ctx, "th-lrw", 20)
		runs := dagRunsOnly(runsAll)
		if len(runs) != 4 {
			t.Fatalf("expected 4 distinct runs (2 write + 2 review), got %d", len(runs))
		}
		paths := map[string]bool{}
		joined := ""
		for _, r := range runs {
			txt := readLogFile(t, sched.logDir, r)
			if paths[r.LogPath] {
				t.Fatalf("duplicate LogPath %q", r.LogPath)
			}
			paths[r.LogPath] = true
			joined += txt + "\n"
		}
		for _, want := range []string{"WRITE-1-EVENT", "REV-1-REJECT", "WRITE-2-EVENT", "REV-2-PASS"} {
			if n := strings.Count(joined, want); n != 1 {
				t.Fatalf("expected %q exactly once across 4 logs, got %d", want, n)
			}
		}
		task := graphTasks(t, st, res.GraphID)["rw1"]
		if linked := findRunByID(runs, task.RunID); linked == nil || linked.Action != "dag_review" || linked.Status != "done" {
			t.Fatalf("task.RunID = %q should link to completed review run, got %+v", task.RunID, linked)
		}
	})

	t.Run("direct_resume_review_links_real_review_run", func(t *testing.T) {
		ctx := context.Background()
		var wCalls, rCalls atomic.Int32
		revStarted := make(chan struct{}, 1)
		rt := newRecRuntime(func(tctx context.Context, agent store.Agent, th store.Thread, _, p string, onEvent func(runtime.Event)) (string, error) {
			if agent.ID == "planner" {
				return "done", nil
			}
			if strings.Contains(p, "进行单卡审查") {
				n := rCalls.Add(1)
				if n == 1 {
					onEvent(runtime.Event{Kind: "text", Text: "REV-PAUSED"})
					revStarted <- struct{}{}
					<-tctx.Done()
					return "", tctx.Err()
				}
				onEvent(runtime.Event{Kind: "text", Text: "REV-RESUMED-OK"})
				return "审查通过", nil
			}
			wCalls.Add(1)
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "dr.txt"), []byte("ok\n"), 0o644)
			onEvent(runtime.Event{Kind: "text", Text: "WRITE-ONCE"})
			return "WRITE-OUTPUT", nil
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		newDagMetricsGitThread(t, st, "th-ldr")

		res, err := sched.SubmitBoardTasks(ctx, "th-ldr", SubmitBoardRequest{
			AutoReport: true,
			Tasks:      []BoardTaskInput{{ID: "dr1", Agent: "executor", Goal: "direct rev", Review: true, Reviewer: "reviewer", MaxRetries: 1}},
		})
		if err != nil {
			t.Fatal(err)
		}
		<-revStarted
		if _, err := sched.PauseTaskGraph(ctx, "th-ldr", "pause in review"); err != nil {
			t.Fatal(err)
		}
		runsPaused, _ := st.ListRuns(ctx, "th-ldr", 10)
		var pausedRev *store.Run
		for i := range runsPaused {
			if runsPaused[i].Action == "dag_review" {
				pausedRev = &runsPaused[i]
			}
		}
		if pausedRev == nil || pausedRev.Status != "interrupted" {
			t.Fatalf("expected interrupted review run, got %+v", runsPaused)
		}
		pausedRevLog := readLogFile(t, sched.logDir, *pausedRev)
		if !strings.Contains(pausedRevLog, "REV-PAUSED") || !strings.Contains(pausedRevLog, "=== finished: status=interrupted duration_ms=") {
			t.Fatalf("unexpected paused review log:\n%s", pausedRevLog)
		}

		if _, err := sched.ResumeTaskGraph(ctx, "th-ldr"); err != nil {
			t.Fatal(err)
		}
		finalG := waitDagSettled(t, sched, st, "th-ldr", res.GraphID)
		if finalG.Status != "done" {
			t.Fatalf("graph status = %q, want done", finalG.Status)
		}
		if wCalls.Load() != 1 || rCalls.Load() != 2 {
			t.Fatalf("expected write=1 review=2, got write=%d review=%d", wCalls.Load(), rCalls.Load())
		}
		runsAllDone, _ := st.ListRuns(ctx, "th-ldr", 10)
		runsDone := dagRunsOnly(runsAllDone)
		if len(runsDone) != 3 {
			t.Fatalf("expected 3 runs (1 write + 2 review), got %d", len(runsDone))
		}
		task := graphTasks(t, st, res.GraphID)["dr1"]
		resumedRev := findRunByID(runsDone, task.RunID)
		if resumedRev == nil {
			t.Fatalf("task.RunID %q does not exist in runs!", task.RunID)
		}
		if resumedRev.Action != "dag_review" || resumedRev.Status != "done" || resumedRev.ID == pausedRev.ID {
			t.Fatalf("unexpected linked review run: %+v (paused=%s)", resumedRev, pausedRev.ID)
		}
		if after := readLogFile(t, sched.logDir, *pausedRev); after != pausedRevLog {
			t.Fatalf("paused review log was modified after direct resume")
		}
		resumedRevLog := readLogFile(t, sched.logDir, *resumedRev)
		if !strings.Contains(resumedRevLog, "REV-RESUMED-OK") || strings.Contains(resumedRevLog, "REV-PAUSED") {
			t.Fatalf("unexpected resumed review log:\n%s", resumedRevLog)
		}
	})
}

func TestDagRunLogsDisabledAndOpenFailureDoNotAffectTask(t *testing.T) {
	t.Run("log_dir_disabled", func(t *testing.T) {
		ctx := context.Background()
		var logBuf syncLogBuffer
		rt := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, onEvent func(runtime.Event)) (string, error) {
			onEvent(runtime.Event{Kind: "text", Text: "ok"})
			return "ok", nil
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		sched.logDir = ""
		sched.SetLogger(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		newDagMetricsGitThread(t, st, "th-ldis")

		res, err := sched.SubmitBoardTasks(ctx, "th-ldis", SubmitBoardRequest{
			AutoReport: true,
			Tasks:      []BoardTaskInput{{ID: "d1", Agent: "executor", Goal: "no log dir"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		finalG := waitDagSettled(t, sched, st, "th-ldis", res.GraphID)
		if finalG.Status != "done" {
			t.Fatalf("graph status = %q, want done", finalG.Status)
		}
		runsAll, _ := st.ListRuns(ctx, "th-ldis", 10)
		runs := dagRunsOnly(runsAll)
		if len(runs) != 1 || runs[0].LogPath != "" || runs[0].Status != "done" || runs[0].Metrics == nil {
			t.Fatalf("unexpected run with disabled logDir: %+v", runs)
		}
		if strings.Contains(logBuf.String(), "run log ") {
			t.Fatalf("unexpected run log warnings when disabled: %s", logBuf.String())
		}
	})

	t.Run("log_dir_unwritable", func(t *testing.T) {
		ctx := context.Background()
		var logBuf syncLogBuffer
		rt := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, onEvent func(runtime.Event)) (string, error) {
			onEvent(runtime.Event{Kind: "text", Text: "still ok"})
			return "ok", nil
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		blocker := filepath.Join(t.TempDir(), "not-a-dir")
		if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		sched.logDir = blocker
		sched.SetLogger(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		newDagMetricsGitThread(t, st, "th-lbad")

		res, err := sched.SubmitBoardTasks(ctx, "th-lbad", SubmitBoardRequest{
			AutoReport: true,
			Tasks:      []BoardTaskInput{{ID: "b1", Agent: "executor", Goal: "bad log dir"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		finalG := waitDagSettled(t, sched, st, "th-lbad", res.GraphID)
		if finalG.Status != "done" {
			t.Fatalf("graph status = %q, want done", finalG.Status)
		}
		runsAll, _ := st.ListRuns(ctx, "th-lbad", 10)
		runs := dagRunsOnly(runsAll)
		if len(runs) != 1 || runs[0].LogPath != "" || runs[0].Status != "done" || runs[0].Metrics == nil {
			t.Fatalf("unexpected run with unwritable logDir: %+v", runs)
		}
		if !strings.Contains(logBuf.String(), "run log dir create failed") {
			t.Fatalf("expected run log dir warning, got: %s", logBuf.String())
		}
	})
}
