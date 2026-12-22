package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func parseJSONLogRecords(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("non-json log line: %q", line)
		}
		out = append(out, rec)
	}
	return out
}

func findDagRunLogByRunID(recs []map[string]any, runID string) map[string]any {
	for _, r := range recs {
		if r["msg"] == "dag run finished" && r["run_id"] == runID {
			return r
		}
	}
	return nil
}

func findRunByID(runs []store.Run, runID string) *store.Run {
	for i := range runs {
		if runs[i].ID == runID {
			return &runs[i]
		}
	}
	return nil
}

func newDagMetricsGitThread(t *testing.T, st *store.Store, threadID string) (string, func(args ...string) string) {
	t.Helper()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")
	if err := st.CreateThread(context.Background(), store.Thread{
		ID:              threadID,
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-" + threadID,
		Title:           threadID,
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
	return repo, git
}

func TestDagTurnEventsMilestonesAndRedaction(t *testing.T) {
	t.Run("no_events_omits_unobserved_timings", func(t *testing.T) {
		var ev dagTurnEvents
		base := time.Now()
		ev.record(runtime.Event{Kind: "session_id", Text: "sid-secret"}, base.Add(time.Millisecond), base)
		ev.record(runtime.Event{Kind: "usage", Text: `{"tokens":42}`}, base.Add(2*time.Millisecond), base)

		snap := ev.snapshot()
		if snap.firstAnySeen || snap.firstTextSeen || snap.firstToolSeen {
			t.Fatalf("metadata-only events must not count as stream events: %+v", snap)
		}
		m := fieldsToMap(snap.logFields())
		for _, omitted := range []string{"first_stream_event_kind", "first_stream_event_ms", "first_text_ms", "first_tool_ms", "last_tool_ms"} {
			if _, ok := m[omitted]; ok {
				t.Fatalf("expected unobserved field %q to be omitted, got %v", omitted, m)
			}
		}
		if m["first_stream_event_seen"] != false || m["first_text_seen"] != false || m["first_tool_seen"] != false {
			t.Fatalf("unexpected seen flags: %v", m)
		}
	})

	t.Run("distinguishes_tool_and_text_without_content", func(t *testing.T) {
		var ev dagTurnEvents
		base := time.Now()
		ev.record(runtime.Event{Kind: "tool", Text: "SECRET_TOOL_PAYLOAD_1"}, base.Add(10*time.Millisecond), base)
		ev.record(runtime.Event{Kind: "plan", Text: "SECRET_PLAN"}, base.Add(15*time.Millisecond), base)
		ev.record(runtime.Event{Kind: "tool", Text: "SECRET_TOOL_PAYLOAD_2"}, base.Add(30*time.Millisecond), base)
		ev.record(runtime.Event{Kind: "notice", Text: "SECRET_NOTICE"}, base.Add(35*time.Millisecond), base)
		ev.record(runtime.Event{Kind: "text", Text: "SECRET_TEXT"}, base.Add(45*time.Millisecond), base)

		fields := ev.snapshot().logFields()
		m := fieldsToMap(fields)
		if m["first_stream_event_seen"] != true || m["first_stream_event_kind"] != "tool" || m["first_stream_event_ms"] != int64(10) {
			t.Fatalf("unexpected first stream event: %v", m)
		}
		if m["first_tool_seen"] != true || m["first_tool_ms"] != int64(10) || m["last_tool_ms"] != int64(30) {
			t.Fatalf("unexpected tool offsets: %v", m)
		}
		if m["first_text_seen"] != true || m["first_text_ms"] != int64(45) {
			t.Fatalf("unexpected text offsets: %v", m)
		}
		if m["tool_events"] != 2 || m["text_events"] != 1 || m["plan_events"] != 1 || m["notice_events"] != 1 {
			t.Fatalf("unexpected counts: %v", m)
		}
		joined := fmt.Sprint(fields)
		for _, secret := range []string{"SECRET_TOOL_PAYLOAD", "SECRET_PLAN", "SECRET_NOTICE", "SECRET_TEXT"} {
			if strings.Contains(joined, secret) {
				t.Fatalf("log fields leaked payload %q: %s", secret, joined)
			}
		}
	})
}

func fieldsToMap(fields []any) map[string]any {
	out := make(map[string]any, len(fields)/2)
	for i := 0; i+1 < len(fields); i += 2 {
		k, _ := fields[i].(string)
		out[k] = fields[i+1]
	}
	return out
}

func TestDagTaskAndReviewMetricsOnSuccessAndRework(t *testing.T) {
	ctx := context.Background()
	var writeAttempts atomic.Int32
	var reviewAttempts atomic.Int32
	var logBuf syncLogBuffer

	const (
		secretGoal = "SECRET_TASK_GOAL_9911"
		secretTool = "SECRET_TOOL_ARGS_8822"
		secretDiff = "SECRET_DIFF_LINE_7733"
	)

	handler := func(runCtx context.Context, agent store.Agent, th store.Thread, _, p string, onEvent func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "planner":
			return fmt.Sprintf("派发。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"metrics\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"feat\",\"agent\":\"执行者\",\"goal\":\"%s\",\"review\":true,\"max_retries\":1}]}}\n```", secretGoal), nil
		case "executor":
			n := writeAttempts.Add(1)
			meta := runtime.TurnMetaFromContext(runCtx)
			if n == 1 {
				if meta.OnMCPPrepare != nil {
					meta.OnMCPPrepare(runtime.MCPPrepareStats{
						Servers:      2,
						ColdConnects: 1,
						ReuseHits:    1,
						Failures:     0,
						InitDuration: 4 * time.Millisecond,
					})
				}
				time.Sleep(5 * time.Millisecond)
				onEvent(runtime.Event{Kind: "tool", Text: secretTool + "-w1"})
				time.Sleep(8 * time.Millisecond)
				onEvent(runtime.Event{Kind: "tool", Text: secretTool + "-w2"})
				if meta.OnApprovalWait != nil {
					meta.OnApprovalWait(true)
					time.Sleep(15 * time.Millisecond)
					meta.OnApprovalWait(false)
				}
				time.Sleep(5 * time.Millisecond)
				onEvent(runtime.Event{Kind: "text", Text: "正在写入"})
				if err := os.WriteFile(filepath.Join(th.WorkspacePath, "feat.txt"), []byte(secretDiff+"-v1\n"), 0o644); err != nil {
					return "", err
				}
				return "初版完成", nil
			}
			// Rework attempt: emit NO events at all to verify zero-event persistence on rework.
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "feat.txt"), []byte(secretDiff+"-v2\n"), 0o644); err != nil {
				return "", err
			}
			return "返工完成", nil
		case "reviewer":
			r := reviewAttempts.Add(1)
			meta := runtime.TurnMetaFromContext(runCtx)
			if r == 1 {
				// Rework rejection with tool-only event (no text event).
				time.Sleep(4 * time.Millisecond)
				onEvent(runtime.Event{Kind: "tool", Text: secretTool + "-rev1"})
				return "TASK_FAILED: missing guard", nil
			}
			if meta.OnMCPPrepare != nil {
				meta.OnMCPPrepare(runtime.MCPPrepareStats{
					Servers:      1,
					ColdConnects: 0,
					ReuseHits:    1,
					Failures:     1,
					InitDuration: 2 * time.Millisecond,
				})
			}
			time.Sleep(4 * time.Millisecond)
			onEvent(runtime.Event{Kind: "tool", Text: secretTool + "-rev2"})
			if meta.OnApprovalWait != nil {
				meta.OnApprovalWait(true)
				time.Sleep(12 * time.Millisecond)
				meta.OnApprovalWait(false)
			}
			time.Sleep(6 * time.Millisecond)
			onEvent(runtime.Event{Kind: "text", Text: "审查OK"})
			return "审查通过", nil
		default:
			return "", fmt.Errorf("unexpected agent %s", agent.ID)
		}
	}

	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	sched.SetLogger(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	newDagMetricsGitThread(t, st, "th-dm")

	if err := sched.HandleHumanMessage(ctx, "th-dm", "@规划者 开始", "dm-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-dm")

	runs, err := st.ListRuns(ctx, "th-dm", 20)
	if err != nil {
		t.Fatal(err)
	}
	var taskRuns, revRuns []store.Run
	for _, r := range runs {
		switch r.Action {
		case "dag_task":
			taskRuns = append(taskRuns, r)
		case "dag_review":
			revRuns = append(revRuns, r)
		}
	}
	if len(taskRuns) != 2 || len(revRuns) != 2 {
		t.Fatalf("expected 2 dag_task and 2 dag_review runs, got %d / %d", len(taskRuns), len(revRuns))
	}
	// ListRuns returns newest first; reverse for attempt order.
	firstTask, secondTask := taskRuns[1], taskRuns[0]
	firstRev, secondRev := revRuns[1], revRuns[0]

	recs := parseJSONLogRecords(t, logBuf.String())

	// 1. First dag_task attempt: tool before text + approval wait + MCP + isolated worktree.
	m1 := firstTask.Metrics
	if m1 == nil {
		t.Fatal("first dag_task missing RunMetrics")
	}
	if m1.RuntimeMs != firstTask.DurationMs || m1.HandoffMs != 0 || m1.ActionParse != "" {
		t.Fatalf("unexpected first dag_task summary metrics: %+v (dur=%d)", m1, firstTask.DurationMs)
	}
	if !m1.FirstEventSeen || m1.FirstEventMs <= 0 || m1.FirstEventMs > m1.RuntimeMs {
		t.Fatalf("unexpected first_event on first dag_task: %+v", m1)
	}
	if m1.ApprovalWaitMs < 10 || m1.ApprovalWaitMs > m1.RuntimeMs {
		t.Fatalf("unexpected approval_wait_ms on first dag_task: %+v", m1)
	}
	if m1.MCPColdConnects != 1 || m1.MCPReuseHits != 1 || m1.MCPFailures != 0 || m1.MCPInitMs != 4 {
		t.Fatalf("unexpected MCP stats on first dag_task: %+v", m1)
	}
	if m1.ContextPath != "rebuild" || m1.RebuildReason != "new_session" || m1.SystemChars <= 0 || m1.ContextChars <= m1.SystemChars {
		t.Fatalf("unexpected context metrics on first dag_task: %+v", m1)
	}
	log1 := findDagRunLogByRunID(recs, firstTask.ID)
	if log1 == nil {
		t.Fatalf("missing dag run finished log for %s", firstTask.ID)
	}
	if log1["run_kind"] != "dag_task" || log1["status"] != "done" || log1["cancelled"] != false || log1["ws_isolated"] != true {
		t.Fatalf("unexpected log fields for first dag_task: %v", log1)
	}
	if _, hasLock := log1["ws_lock_wait_ms"]; hasLock {
		t.Fatalf("isolated worktree run must omit ws_lock_wait_ms: %v", log1)
	}
	if log1["first_stream_event_kind"] != "tool" || log1["first_tool_seen"] != true || log1["first_text_seen"] != true {
		t.Fatalf("expected tool-before-text milestones: %v", log1)
	}
	if int64(log1["first_tool_ms"].(float64)) >= int64(log1["first_text_ms"].(float64)) {
		t.Fatalf("expected first_tool_ms < first_text_ms: %v", log1)
	}
	if int64(log1["first_text_ms"].(float64)) != m1.FirstEventMs {
		t.Fatalf("log first_text_ms %v != metrics FirstEventMs %d", log1["first_text_ms"], m1.FirstEventMs)
	}
	if int64(log1["tool_events"].(float64)) != 2 || int64(log1["text_events"].(float64)) != 1 {
		t.Fatalf("unexpected event counts: %v", log1)
	}

	// 2. First dag_review attempt: TASK_FAILED rework with tool-only event (no text).
	mr1 := firstRev.Metrics
	if mr1 == nil || firstRev.Status != "failed" {
		t.Fatalf("expected failed first dag_review with metrics, got %+v", firstRev)
	}
	if mr1.FirstEventSeen || mr1.FirstEventMs != 0 {
		t.Fatalf("tool-only review must keep FirstEventSeen=false: %+v", mr1)
	}
	if mr1.ContextPath != "rebuild" || mr1.RebuildReason != "new_session" || mr1.ContextChars <= mr1.SystemChars {
		t.Fatalf("unexpected context metrics on first dag_review: %+v", mr1)
	}
	logR1 := findDagRunLogByRunID(recs, firstRev.ID)
	if logR1 == nil {
		t.Fatalf("missing log for first dag_review %s", firstRev.ID)
	}
	if logR1["run_kind"] != "dag_review" || logR1["first_stream_event_kind"] != "tool" || logR1["first_text_seen"] != false {
		t.Fatalf("unexpected first dag_review log: %v", logR1)
	}
	if _, has := logR1["first_text_ms"]; has {
		t.Fatalf("first_text_ms must be omitted when no text event occurred: %v", logR1)
	}
	if _, has := logR1["first_event_ms"]; has {
		t.Fatalf("first_event_ms must be omitted when no text event occurred: %v", logR1)
	}
	if _, hasErr := logR1["error"]; hasErr {
		t.Fatalf("free-text error field must be omitted from dag run finished log: %v", logR1)
	}
	if logR1["error_kind"] != "task_failed" {
		t.Fatalf("expected error_kind=task_failed on TASK_FAILED review log, got %v", logR1)
	}
	if firstRev.ErrorMsg != "TASK_FAILED: missing guard" {
		t.Fatalf("expected raw DB failure reason preserved, got %q", firstRev.ErrorMsg)
	}

	// 3. Second dag_task attempt (rework): no events at all.
	m2 := secondTask.Metrics
	if m2 == nil || m2.FirstEventSeen || m2.FirstEventMs != 0 || m2.RuntimeMs != secondTask.DurationMs {
		t.Fatalf("unexpected rework dag_task metrics: %+v", m2)
	}
	log2 := findDagRunLogByRunID(recs, secondTask.ID)
	if log2 == nil || log2["first_stream_event_seen"] != false || log2["first_tool_seen"] != false || log2["first_text_seen"] != false {
		t.Fatalf("expected no-event flags on rework dag_task log: %v", log2)
	}
	for _, omitted := range []string{"first_stream_event_ms", "first_text_ms", "first_tool_ms", "last_tool_ms"} {
		if _, has := log2[omitted]; has {
			t.Fatalf("expected %q omitted on no-event dag_task log: %v", omitted, log2)
		}
	}

	// 4. Second dag_review attempt: pass with tool + approval + text + MCP.
	mr2 := secondRev.Metrics
	if mr2 == nil || secondRev.Status != "done" {
		t.Fatalf("expected done second dag_review with metrics, got %+v", secondRev)
	}
	if mr2.RuntimeMs != secondRev.DurationMs || !mr2.FirstEventSeen || mr2.ApprovalWaitMs < 8 || mr2.ApprovalWaitMs > mr2.RuntimeMs {
		t.Fatalf("unexpected second dag_review metrics: %+v (dur=%d)", mr2, secondRev.DurationMs)
	}
	if mr2.MCPReuseHits != 1 || mr2.MCPFailures != 1 || mr2.MCPInitMs != 2 {
		t.Fatalf("unexpected second dag_review MCP stats: %+v", mr2)
	}
	logR2 := findDagRunLogByRunID(recs, secondRev.ID)
	if logR2 == nil || logR2["run_kind"] != "dag_review" || logR2["status"] != "done" || logR2["prompt_build_ms"] == nil || logR2["session_ensure_ms"] == nil {
		t.Fatalf("unexpected second dag_review log: %v", logR2)
	}

	// Verify no prompt, diff, or tool payload leaked into any structured log record.
	fullLog := logBuf.String()
	for _, secret := range []string{secretGoal, secretTool, secretDiff} {
		if strings.Contains(fullLog, secret) {
			t.Fatalf("structured log leaked sensitive content %q", secret)
		}
	}
}

func TestDagTaskQueueWaitAndSharedWorkspaceLockMetrics(t *testing.T) {
	ctx := context.Background()
	var logBuf syncLogBuffer
	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	var firstOnce, releaseOnce sync.Once
	var firstTaskID string
	release := func() { releaseOnce.Do(func() { close(releaseFirst) }) }
	t.Cleanup(release)

	handler := func(_ context.Context, agent store.Agent, _ store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			return "派发。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"queue\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"r1\",\"agent\":\"审查者\",\"goal\":\"first\"},{\"id\":\"r2\",\"agent\":\"审查者\",\"goal\":\"second\"}]}}\n```", nil
		}
		var taskID string
		switch {
		case strings.Contains(p, "「r1」"):
			taskID = "r1"
		case strings.Contains(p, "「r2」"):
			taskID = "r2"
		default:
			return "", fmt.Errorf("unexpected task prompt: %q", p)
		}
		isFirst := false
		firstOnce.Do(func() {
			firstTaskID = taskID
			isFirst = true
			close(firstStarted)
		})
		if isFirst {
			<-releaseFirst
		}
		return taskID + " done", nil
	}

	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	sched.SetLogger(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	if err := st.SetSetting(ctx, "max_concurrent_runs", "1"); err != nil {
		t.Fatal(err)
	}

	// th-1 uses a plain directory (no git worktree), exercising shared workspace lock metrics.
	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开始", "q-1"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-firstStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first task to start")
	}
	// Wait until the sibling task actually enters acquireSlot waiting state
	// before measuring hold duration, avoiding goroutine arrival races.
	waitDeadline := time.Now().Add(5 * time.Second)
	for !strings.Contains(logBuf.String(), `"msg":"run waiting for execution slot"`) {
		if time.Now().After(waitDeadline) {
			t.Fatal("timed out waiting for queued task to block on execution slot")
		}
		time.Sleep(1 * time.Millisecond)
	}
	time.Sleep(35 * time.Millisecond)
	release()
	waitIdle(t, sched, "th-1")

	graphs, err := st.ListTaskGraphs(ctx, "th-1", 5)
	if err != nil || len(graphs) == 0 {
		t.Fatalf("expected task graph, got %v (err=%v)", graphs, err)
	}
	tasks := graphTasks(t, st, graphs[0].ID)
	queuedID := "r2"
	if firstTaskID == "r2" {
		queuedID = "r1"
	}
	queuedRunID := tasks[queuedID].RunID
	if queuedRunID == "" {
		t.Fatalf("expected run ID for queued task %s, got %+v", queuedID, tasks[queuedID])
	}

	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	var taskRuns []store.Run
	for _, r := range runs {
		if r.Action == "dag_task" {
			taskRuns = append(taskRuns, r)
		}
	}
	if len(taskRuns) != 2 {
		t.Fatalf("expected 2 dag_task runs, got %d", len(taskRuns))
	}
	queuedRun := findRunByID(runs, queuedRunID)
	if queuedRun == nil {
		t.Fatalf("missing run %s for queued task %s", queuedRunID, queuedID)
	}
	if queuedRun.Metrics == nil || queuedRun.Metrics.QueueMs < 15 {
		t.Fatalf("expected queued task to record QueueMs >= 15, got %+v", queuedRun.Metrics)
	}

	recs := parseJSONLogRecords(t, logBuf.String())
	logRec := findDagRunLogByRunID(recs, queuedRun.ID)
	if logRec == nil {
		t.Fatalf("missing log for %s", queuedRun.ID)
	}
	if logRec["ws_isolated"] != false {
		t.Fatalf("expected ws_isolated=false for shared workspace, got %v", logRec)
	}
	if _, hasLock := logRec["ws_lock_wait_ms"]; !hasLock {
		t.Fatalf("expected ws_lock_wait_ms on shared workspace run: %v", logRec)
	}
	if int64(logRec["queue_ms"].(float64)) != queuedRun.Metrics.QueueMs {
		t.Fatalf("log queue_ms %v != metrics QueueMs %d", logRec["queue_ms"], queuedRun.Metrics.QueueMs)
	}
}

func TestDagTaskAndReviewFailureAndCancelMetrics(t *testing.T) {
	t.Run("task_failure_no_events", func(t *testing.T) {
		ctx := context.Background()
		var logBuf syncLogBuffer
		handler := func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "planner" {
				return "派发。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"fail\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"boom\",\"agent\":\"执行者\",\"goal\":\"fail\"}]}}\n```", nil
			}
			time.Sleep(5 * time.Millisecond)
			return "", errors.New("boom token=abcdef123456")
		}
		rt := newRecRuntime(handler)
		st, sched, _ := setupContextLayerTest(t, rt)
		sched.SetLogger(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		newDagMetricsGitThread(t, st, "th-fail")

		if err := sched.HandleHumanMessage(ctx, "th-fail", "@规划者 开始", "f-1"); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-fail")

		runs, _ := st.ListRuns(ctx, "th-fail", 10)
		var r *store.Run
		for i := range runs {
			if runs[i].Action == "dag_task" {
				r = &runs[i]
				break
			}
		}
		if r == nil || r.Status != "failed" || r.Metrics == nil {
			t.Fatalf("expected failed dag_task with metrics, got %+v", r)
		}
		if r.Metrics.RuntimeMs != r.DurationMs || r.Metrics.FirstEventSeen || r.Metrics.FirstEventMs != 0 {
			t.Fatalf("unexpected failed task metrics: %+v (dur=%d)", r.Metrics, r.DurationMs)
		}
		rec := findDagRunLogByRunID(parseJSONLogRecords(t, logBuf.String()), r.ID)
		if rec == nil || rec["status"] != "failed" || rec["cancelled"] != false || rec["first_stream_event_seen"] != false {
			t.Fatalf("unexpected failure log: %v", rec)
		}
		if _, hasErr := rec["error"]; hasErr {
			t.Fatalf("free-text error field must be omitted, got %v", rec["error"])
		}
		if rec["error_kind"] != "runtime_error" || rec["pausing"] != false || rec["duration_ms"] == nil {
			t.Fatalf("unexpected error classification or metadata: %v", rec)
		}
		if strings.Contains(logBuf.String(), "abcdef123456") || strings.Contains(logBuf.String(), "boom token=") {
			t.Fatalf("expected free-text error omitted from logs, got %s", logBuf.String())
		}
		if r.ErrorMsg != "boom token=abcdef123456" {
			t.Fatalf("expected raw DB error preserved, got %q", r.ErrorMsg)
		}
	})

	t.Run("task_cancelled_mid_approval", func(t *testing.T) {
		ctx := context.Background()
		var logBuf syncLogBuffer
		waiting := make(chan struct{})
		var waitOnce sync.Once
		handler := func(runCtx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "planner" {
				return "派发。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"cancel\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"hold\",\"agent\":\"执行者\",\"goal\":\"wait\"}]}}\n```", nil
			}
			meta := runtime.TurnMetaFromContext(runCtx)
			if meta.OnApprovalWait != nil {
				meta.OnApprovalWait(true)
			}
			waitOnce.Do(func() { close(waiting) })
			<-runCtx.Done()
			return "", runCtx.Err()
		}
		rt := newRecRuntime(handler)
		st, sched, _ := setupContextLayerTest(t, rt)
		sched.SetLogger(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		newDagMetricsGitThread(t, st, "th-cancel")

		if err := sched.HandleHumanMessage(ctx, "th-cancel", "@规划者 开始", "c-1"); err != nil {
			t.Fatal(err)
		}
		select {
		case <-waiting:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for approval wait")
		}
		time.Sleep(25 * time.Millisecond)
		if !sched.StopThread(ctx, "th-cancel") {
			t.Fatal("expected StopThread to stop cancelled DAG")
		}
		waitIdle(t, sched, "th-cancel")

		runs, _ := st.ListRuns(ctx, "th-cancel", 10)
		var r *store.Run
		for i := range runs {
			if runs[i].Action == "dag_task" {
				r = &runs[i]
				break
			}
		}
		if r == nil || r.Metrics == nil {
			t.Fatalf("expected cancelled dag_task run with metrics, got %+v", r)
		}
		if r.Status != "failed" {
			t.Fatalf("expected unchanged run status 'failed' on cancel, got %q", r.Status)
		}
		if r.Metrics.RuntimeMs != r.DurationMs || r.Metrics.ApprovalWaitMs < 15 || r.Metrics.ApprovalWaitMs > r.Metrics.RuntimeMs {
			t.Fatalf("expected closed approval wait within runtime: %+v (dur=%d)", r.Metrics, r.DurationMs)
		}
		if r.Metrics.FirstEventSeen {
			t.Fatalf("expected FirstEventSeen=false on cancelled no-event run: %+v", r.Metrics)
		}
		rec := findDagRunLogByRunID(parseJSONLogRecords(t, logBuf.String()), r.ID)
		if rec == nil || rec["cancelled"] != true || rec["status"] != "failed" {
			t.Fatalf("unexpected cancelled log: %v", rec)
		}
		if _, hasErr := rec["error"]; hasErr {
			t.Fatalf("free-text error field must be omitted on cancel: %v", rec)
		}
		if rec["error_kind"] != "cancelled" || rec["pausing"] != false || rec["duration_ms"] == nil {
			t.Fatalf("unexpected cancelled error_kind or metadata: %v", rec)
		}
		graphs, _ := st.ListTaskGraphs(ctx, "th-cancel", 5)
		tasks := graphTasks(t, st, graphs[0].ID)
		if tasks["hold"].Status != "cancelled" {
			t.Fatalf("expected task status cancelled, got %q", tasks["hold"].Status)
		}
	})

	t.Run("review_failure_no_events", func(t *testing.T) {
		ctx := context.Background()
		var logBuf syncLogBuffer
		handler := func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			switch agent.ID {
			case "planner":
				return "派发。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"rfail\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"rf\",\"agent\":\"执行者\",\"goal\":\"write\",\"review\":true}]}}\n```", nil
			case "executor":
				_ = os.WriteFile(filepath.Join(th.WorkspacePath, "rf.txt"), []byte("ok\n"), 0o644)
				return "done", nil
			case "reviewer":
				time.Sleep(5 * time.Millisecond)
				return "", errors.New("reviewer crashed")
			default:
				return "", nil
			}
		}
		rt := newRecRuntime(handler)
		st, sched, _ := setupContextLayerTest(t, rt)
		sched.SetLogger(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		newDagMetricsGitThread(t, st, "th-rfail")

		if err := sched.HandleHumanMessage(ctx, "th-rfail", "@规划者 开始", "rf-1"); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-rfail")

		runs, _ := st.ListRuns(ctx, "th-rfail", 10)
		var r *store.Run
		for i := range runs {
			if runs[i].Action == "dag_review" {
				r = &runs[i]
				break
			}
		}
		if r == nil || r.Status != "failed" || r.Metrics == nil {
			t.Fatalf("expected failed dag_review with metrics, got %+v", r)
		}
		if r.Metrics.RuntimeMs != r.DurationMs || r.Metrics.FirstEventSeen || r.Metrics.ContextPath != "rebuild" {
			t.Fatalf("unexpected failed review metrics: %+v", r.Metrics)
		}
		rec := findDagRunLogByRunID(parseJSONLogRecords(t, logBuf.String()), r.ID)
		if rec == nil || rec["run_kind"] != "dag_review" || rec["status"] != "failed" || rec["first_stream_event_seen"] != false {
			t.Fatalf("unexpected failed review log: %v", rec)
		}
		if _, hasErr := rec["error"]; hasErr {
			t.Fatalf("free-text error field must be omitted on review failure: %v", rec)
		}
		if rec["error_kind"] != "runtime_error" || rec["cancelled"] != false || rec["pausing"] != false || rec["duration_ms"] == nil {
			t.Fatalf("unexpected failed review error_kind or metadata: %v", rec)
		}
		if r.ErrorMsg != "reviewer crashed" {
			t.Fatalf("expected raw review DB error preserved, got %q", r.ErrorMsg)
		}
	})

	t.Run("review_cancelled_mid_approval", func(t *testing.T) {
		ctx := context.Background()
		var logBuf syncLogBuffer
		waiting := make(chan struct{})
		var waitOnce sync.Once
		handler := func(runCtx context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			switch agent.ID {
			case "planner":
				return "派发。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"rcancel\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"rc\",\"agent\":\"执行者\",\"goal\":\"write\",\"review\":true}]}}\n```", nil
			case "executor":
				_ = os.WriteFile(filepath.Join(th.WorkspacePath, "rc.txt"), []byte("ok\n"), 0o644)
				return "done", nil
			case "reviewer":
				meta := runtime.TurnMetaFromContext(runCtx)
				if meta.OnApprovalWait != nil {
					meta.OnApprovalWait(true)
				}
				waitOnce.Do(func() { close(waiting) })
				<-runCtx.Done()
				return "", runCtx.Err()
			default:
				return "", nil
			}
		}
		rt := newRecRuntime(handler)
		st, sched, _ := setupContextLayerTest(t, rt)
		sched.SetLogger(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		newDagMetricsGitThread(t, st, "th-rcancel")

		if err := sched.HandleHumanMessage(ctx, "th-rcancel", "@规划者 开始", "rc-1"); err != nil {
			t.Fatal(err)
		}
		select {
		case <-waiting:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for review approval wait")
		}
		time.Sleep(25 * time.Millisecond)
		if !sched.StopThread(ctx, "th-rcancel") {
			t.Fatal("expected StopThread to stop cancelled DAG review")
		}
		waitIdle(t, sched, "th-rcancel")

		runs, _ := st.ListRuns(ctx, "th-rcancel", 10)
		var r *store.Run
		for i := range runs {
			if runs[i].Action == "dag_review" {
				r = &runs[i]
				break
			}
		}
		if r == nil || r.Metrics == nil {
			t.Fatalf("expected cancelled dag_review run with metrics, got %+v", r)
		}
		if r.Status != "failed" {
			t.Fatalf("expected unchanged run status 'failed' on review cancel, got %q", r.Status)
		}
		if r.Metrics.RuntimeMs != r.DurationMs || r.Metrics.ApprovalWaitMs < 15 || r.Metrics.ApprovalWaitMs > r.Metrics.RuntimeMs {
			t.Fatalf("expected closed review approval wait within runtime: %+v (dur=%d)", r.Metrics, r.DurationMs)
		}
		if r.Metrics.FirstEventSeen {
			t.Fatalf("expected FirstEventSeen=false on cancelled no-event review: %+v", r.Metrics)
		}
		rec := findDagRunLogByRunID(parseJSONLogRecords(t, logBuf.String()), r.ID)
		if rec == nil || rec["run_kind"] != "dag_review" || rec["cancelled"] != true || rec["status"] != "failed" {
			t.Fatalf("unexpected cancelled review log: %v", rec)
		}
		if _, hasErr := rec["error"]; hasErr {
			t.Fatalf("free-text error field must be omitted on cancelled review: %v", rec)
		}
		if rec["error_kind"] != "cancelled" || rec["pausing"] != false || rec["duration_ms"] == nil {
			t.Fatalf("unexpected cancelled review error_kind or metadata: %v", rec)
		}
	})
}

type nonResumingRuntime struct {
	rt runtime.Runtime
}

func (n nonResumingRuntime) EnsureSession(ctx context.Context, a store.Agent, th store.Thread, init string) (string, error) {
	return n.rt.EnsureSession(ctx, a, th, init)
}
func (n nonResumingRuntime) RunTurn(ctx context.Context, sid, prompt string, onEvent func(runtime.Event)) (string, error) {
	return n.rt.RunTurn(ctx, sid, prompt, onEvent)
}
func (n nonResumingRuntime) Cancel(sid string) error { return n.rt.Cancel(sid) }

func TestDagTaskContextResumePaths(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return "ok", nil
	})
	st, sched, _ := setupContextLayerTest(t, rt)

	sysPrompt := "系统提示词"
	turnPrompt := "任务输入"
	sysLen := int64(utf8.RuneCountInString(sysPrompt))
	turnLen := int64(utf8.RuneCountInString(turnPrompt))

	mtRebuild := &turnMetrics{}
	setDagContextMetrics(mtRebuild, sysPrompt, turnPrompt, "rebuild", "resume_failed")
	sr := mtRebuild.snapshot()
	if sr.ContextPath != "rebuild" || sr.RebuildReason != "resume_failed" || sr.SystemChars != sysLen || sr.ContextChars != sysLen+turnLen {
		t.Fatalf("unexpected rebuild context metrics: %+v", sr)
	}

	mtInc := &turnMetrics{}
	setDagContextMetrics(mtInc, sysPrompt, turnPrompt, "incremental", "")
	si := mtInc.snapshot()
	if si.ContextPath != "incremental" || si.RebuildReason != "" || si.SystemChars != sysLen || si.ContextChars != turnLen {
		t.Fatalf("unexpected incremental context metrics: %+v", si)
	}

	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateTaskGraph(ctx, store.TaskGraph{
		ID:       "g-res",
		ThreadID: th.ID,
		Status:   "active",
	}, []store.DagTask{
		{ID: "t-inc", GraphID: "g-res", AgentID: "executor", AgentName: "执行者", Goal: "resume inc", Access: "read", Status: "running"},
		{ID: "t-fail", GraphID: "g-res", AgentID: "executor", AgentName: "执行者", Goal: "resume fail", Access: "read", Status: "running"},
		{ID: "t-unsup", GraphID: "g-res", AgentID: "executor", AgentName: "执行者", Goal: "resume unsup", Access: "read", Status: "running"},
	}); err != nil {
		t.Fatal(err)
	}
	e := &dagEngine{
		sched:    sched,
		threadID: th.ID,
		graphID:  "g-res",
		nodeID:   "local",
		ctx:      ctx,
		cancel:   func() {},
		finished: make(chan struct{}, 1),
	}

	// 1. First execute creates session; second execute resumes it ("incremental").
	tInc, _ := st.GetDagTask(ctx, "g-res", "t-inc")
	if _, _, err := e.executeTask(tInc, "run-res-first", "", "local", store.DagTaskCheckpoint{}, dagTurnTiming{}); err != nil {
		t.Fatalf("executeTask initial failed: %v", err)
	}
	if _, _, err := e.executeTask(tInc, "run-res-inc", "", "local", store.DagTaskCheckpoint{}, dagTurnTiming{}); err != nil {
		t.Fatalf("executeTask resume failed: %v", err)
	}
	runInc, err := st.GetRun(ctx, "run-res-inc")
	if err != nil {
		t.Fatal(err)
	}
	if runInc.Metrics == nil || runInc.Metrics.ContextPath != "incremental" || runInc.Metrics.RebuildReason != "" {
		t.Fatalf("expected incremental context metrics on resumed dag_task, got %+v", runInc.Metrics)
	}
	if runInc.Metrics.ContextChars <= 0 || runInc.Metrics.SystemChars <= 0 || runInc.Metrics.ContextChars >= runInc.Metrics.SystemChars {
		t.Fatalf("expected incremental context_chars to exclude system_chars: %+v", runInc.Metrics)
	}

	// 2. Unknown persisted session ID fails resume -> rebuild / resume_failed.
	tFail, _ := st.GetDagTask(ctx, "g-res", "t-fail")
	if err := st.UpsertSession(ctx, store.Session{
		AgentID:          "executor",
		ThreadID:         dagSessionScope(th.ID, "g-res", "t-fail"),
		RuntimeSessionID: "sid-missing",
		PromptHash:       "old",
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.executeTask(tFail, "run-res-fail", "", "local", store.DagTaskCheckpoint{}, dagTurnTiming{}); err != nil {
		t.Fatalf("executeTask resume_failed failed: %v", err)
	}
	runFail, err := st.GetRun(ctx, "run-res-fail")
	if err != nil {
		t.Fatal(err)
	}
	if runFail.Metrics == nil || runFail.Metrics.ContextPath != "rebuild" || runFail.Metrics.RebuildReason != "resume_failed" {
		t.Fatalf("expected rebuild/resume_failed metrics, got %+v", runFail.Metrics)
	}

	// 3. Runtime without SessionResumer -> rebuild / resume_unsupported.
	sched.runtimes["mock"] = nonResumingRuntime{rt: rt}
	tUnsup, _ := st.GetDagTask(ctx, "g-res", "t-unsup")
	if err := st.UpsertSession(ctx, store.Session{
		AgentID:          "executor",
		ThreadID:         dagSessionScope(th.ID, "g-res", "t-unsup"),
		RuntimeSessionID: "sid-any",
		PromptHash:       "old",
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := e.executeTask(tUnsup, "run-res-unsup", "", "local", store.DagTaskCheckpoint{}, dagTurnTiming{}); err != nil {
		t.Fatalf("executeTask resume_unsupported failed: %v", err)
	}
	runUnsup, err := st.GetRun(ctx, "run-res-unsup")
	if err != nil {
		t.Fatal(err)
	}
	if runUnsup.Metrics == nil || runUnsup.Metrics.ContextPath != "rebuild" || runUnsup.Metrics.RebuildReason != "resume_unsupported" {
		t.Fatalf("expected rebuild/resume_unsupported metrics, got %+v", runUnsup.Metrics)
	}
}

func TestClassifyDagRunError(t *testing.T) {
	cases := []struct {
		name      string
		status    string
		cancelled bool
		pausing   bool
		errMsg    string
		want      string
	}{
		{name: "empty", status: "done", errMsg: "", want: ""},
		{name: "task_failed", status: "failed", errMsg: "TASK_FAILED: missing nil guard", want: "task_failed"},
		{name: "task_failed_even_if_cancelled_late", status: "failed", cancelled: true, errMsg: "TASK_FAILED: review rejected", want: "task_failed"},
		{name: "outcome_unknown", status: "outcome_unknown", pausing: true, errMsg: "stream lost", want: "outcome_unknown"},
		{name: "interrupted_status", status: "interrupted", errMsg: "context canceled", want: "interrupted"},
		{name: "pausing_flag", status: "failed", pausing: true, errMsg: "context canceled", want: "interrupted"},
		{name: "cancelled", status: "failed", cancelled: true, errMsg: "context canceled", want: "cancelled"},
		{name: "runtime_error", status: "failed", errMsg: "func handleOrder() failed", want: "runtime_error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := classifyDagRunError(tc.status, tc.cancelled, tc.pausing, tc.errMsg); got != tc.want {
				t.Fatalf("classifyDagRunError(%q, %v, %v, %q) = %q, want %q", tc.status, tc.cancelled, tc.pausing, tc.errMsg, got, tc.want)
			}
		})
	}
}

func TestDagRunFinishedLogOmitsFreeTextError(t *testing.T) {
	const (
		codeSnippet    = "func calculateInvoiceTotal(items []LineItem) int64 { return sum }"
		promptFragment = "请保留原有用户协议文案并在结算页校验库存余额"
		reviewDetail   = "需要补充空切片边界检查并保持现有返回格式"
	)
	markers := []string{codeSnippet, promptFragment, reviewDetail}

	assertNoFreeTextLeak := func(t *testing.T, rec map[string]any, fullLog string) {
		t.Helper()
		if _, hasErr := rec["error"]; hasErr {
			t.Fatalf("expected free-text error field to be omitted, got %v", rec)
		}
		rawRec, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		for _, marker := range markers {
			if strings.Contains(string(rawRec), marker) {
				t.Fatalf("dag run finished log leaked marker %q: %s", marker, string(rawRec))
			}
			if strings.Contains(fullLog, marker) {
				t.Fatalf("scheduler log leaked marker %q: %s", marker, fullLog)
			}
		}
	}

	t.Run("dag_task_runtime_error", func(t *testing.T) {
		ctx := context.Background()
		var logBuf syncLogBuffer
		rawErr := fmt.Sprintf("executor panic near %s while handling %s", codeSnippet, promptFragment)
		handler := func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "planner" {
				return "派发。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"privacy\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"p-task-err\",\"agent\":\"执行者\",\"goal\":\"check\"}]}}\n```", nil
			}
			time.Sleep(5 * time.Millisecond)
			return "", errors.New(rawErr)
		}
		rt := newRecRuntime(handler)
		st, sched, _ := setupContextLayerTest(t, rt)
		sched.SetLogger(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		newDagMetricsGitThread(t, st, "th-priv-task-err")

		if err := sched.HandleHumanMessage(ctx, "th-priv-task-err", "@规划者 开始", "priv-te-1"); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-priv-task-err")

		runs, err := st.ListRuns(ctx, "th-priv-task-err", 10)
		if err != nil {
			t.Fatal(err)
		}
		var r *store.Run
		for i := range runs {
			if runs[i].Action == "dag_task" {
				r = &runs[i]
				break
			}
		}
		if r == nil || r.Status != "failed" || r.Metrics == nil {
			t.Fatalf("expected failed dag_task with metrics, got %+v", r)
		}
		if r.ErrorMsg != rawErr {
			t.Fatalf("expected raw DB error preserved, got %q", r.ErrorMsg)
		}
		rec := findDagRunLogByRunID(parseJSONLogRecords(t, logBuf.String()), r.ID)
		if rec == nil {
			t.Fatalf("missing dag run finished log for %s", r.ID)
		}
		if rec["run_kind"] != "dag_task" || rec["status"] != "failed" || rec["cancelled"] != false || rec["pausing"] != false || rec["duration_ms"] == nil {
			t.Fatalf("unexpected log metadata: %v", rec)
		}
		if rec["error_kind"] != "runtime_error" {
			t.Fatalf("expected error_kind=runtime_error, got %v", rec)
		}
		assertNoFreeTextLeak(t, rec, logBuf.String())
	})

	t.Run("dag_task_task_failed", func(t *testing.T) {
		ctx := context.Background()
		var logBuf syncLogBuffer
		reason := fmt.Sprintf("%s; %s", codeSnippet, promptFragment)
		handler := func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			if agent.ID == "planner" {
				return "派发。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"privacy\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"p-task-tf\",\"agent\":\"执行者\",\"goal\":\"check\"}]}}\n```", nil
			}
			time.Sleep(5 * time.Millisecond)
			return "TASK_FAILED: " + reason, nil
		}
		rt := newRecRuntime(handler)
		st, sched, _ := setupContextLayerTest(t, rt)
		sched.SetLogger(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		newDagMetricsGitThread(t, st, "th-priv-task-tf")

		if err := sched.HandleHumanMessage(ctx, "th-priv-task-tf", "@规划者 开始", "priv-tt-1"); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-priv-task-tf")

		runs, err := st.ListRuns(ctx, "th-priv-task-tf", 10)
		if err != nil {
			t.Fatal(err)
		}
		var r *store.Run
		for i := range runs {
			if runs[i].Action == "dag_task" {
				r = &runs[i]
				break
			}
		}
		if r == nil || r.Status != "failed" || r.Metrics == nil {
			t.Fatalf("expected failed dag_task with metrics, got %+v", r)
		}
		if r.ErrorMsg != "TASK_FAILED: "+reason {
			t.Fatalf("expected raw TASK_FAILED reason preserved in DB, got %q", r.ErrorMsg)
		}
		graphs, _ := st.ListTaskGraphs(ctx, "th-priv-task-tf", 5)
		tasks := graphTasks(t, st, graphs[0].ID)
		if tasks["p-task-tf"].Status != "failed" {
			t.Fatalf("expected task status failed, got %q", tasks["p-task-tf"].Status)
		}
		rec := findDagRunLogByRunID(parseJSONLogRecords(t, logBuf.String()), r.ID)
		if rec == nil {
			t.Fatalf("missing dag run finished log for %s", r.ID)
		}
		if rec["run_kind"] != "dag_task" || rec["status"] != "failed" || rec["cancelled"] != false || rec["pausing"] != false || rec["duration_ms"] == nil {
			t.Fatalf("unexpected log metadata: %v", rec)
		}
		if rec["error_kind"] != "task_failed" {
			t.Fatalf("expected error_kind=task_failed, got %v", rec)
		}
		assertNoFreeTextLeak(t, rec, logBuf.String())
	})

	t.Run("dag_review_runtime_error", func(t *testing.T) {
		ctx := context.Background()
		var logBuf syncLogBuffer
		rawErr := fmt.Sprintf("review runtime failed on %s with prompt %s", codeSnippet, promptFragment)
		handler := func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			switch agent.ID {
			case "planner":
				return "派发。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"privacy\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"p-rev-err\",\"agent\":\"执行者\",\"goal\":\"write\",\"review\":true}]}}\n```", nil
			case "executor":
				_ = os.WriteFile(filepath.Join(th.WorkspacePath, "order.go"), []byte("package order\n"), 0o644)
				return "done", nil
			case "reviewer":
				time.Sleep(5 * time.Millisecond)
				return "", errors.New(rawErr)
			default:
				return "", nil
			}
		}
		rt := newRecRuntime(handler)
		st, sched, _ := setupContextLayerTest(t, rt)
		sched.SetLogger(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		newDagMetricsGitThread(t, st, "th-priv-rev-err")

		if err := sched.HandleHumanMessage(ctx, "th-priv-rev-err", "@规划者 开始", "priv-re-1"); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-priv-rev-err")

		runs, err := st.ListRuns(ctx, "th-priv-rev-err", 10)
		if err != nil {
			t.Fatal(err)
		}
		var r *store.Run
		for i := range runs {
			if runs[i].Action == "dag_review" {
				r = &runs[i]
				break
			}
		}
		if r == nil || r.Status != "failed" || r.Metrics == nil {
			t.Fatalf("expected failed dag_review with metrics, got %+v", r)
		}
		if r.ErrorMsg != rawErr {
			t.Fatalf("expected raw review DB error preserved, got %q", r.ErrorMsg)
		}
		rec := findDagRunLogByRunID(parseJSONLogRecords(t, logBuf.String()), r.ID)
		if rec == nil {
			t.Fatalf("missing dag run finished log for %s", r.ID)
		}
		if rec["run_kind"] != "dag_review" || rec["status"] != "failed" || rec["cancelled"] != false || rec["pausing"] != false || rec["duration_ms"] == nil {
			t.Fatalf("unexpected log metadata: %v", rec)
		}
		if rec["error_kind"] != "runtime_error" {
			t.Fatalf("expected error_kind=runtime_error, got %v", rec)
		}
		assertNoFreeTextLeak(t, rec, logBuf.String())
	})

	t.Run("dag_review_task_failed", func(t *testing.T) {
		ctx := context.Background()
		var logBuf syncLogBuffer
		var writeAttempts, revAttempts atomic.Int32
		var sawReworkFeedback atomic.Bool
		feedback := fmt.Sprintf("%s; %s; %s", reviewDetail, codeSnippet, promptFragment)
		handler := func(_ context.Context, agent store.Agent, th store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
			switch agent.ID {
			case "planner":
				return "派发。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"privacy\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"p-rev-tf\",\"agent\":\"执行者\",\"goal\":\"write\",\"review\":true,\"max_retries\":1}]}}\n```", nil
			case "executor":
				n := writeAttempts.Add(1)
				if n == 2 && strings.Contains(p, reviewDetail) && strings.Contains(p, codeSnippet) {
					sawReworkFeedback.Store(true)
				}
				_ = os.WriteFile(filepath.Join(th.WorkspacePath, "order.go"), []byte(fmt.Sprintf("package order // v%d\n", n)), 0o644)
				return "done", nil
			case "reviewer":
				if revAttempts.Add(1) == 1 {
					time.Sleep(5 * time.Millisecond)
					return "TASK_FAILED: " + feedback, nil
				}
				return "审查通过", nil
			default:
				return "", nil
			}
		}
		rt := newRecRuntime(handler)
		st, sched, _ := setupContextLayerTest(t, rt)
		sched.SetLogger(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		newDagMetricsGitThread(t, st, "th-priv-rev-tf")

		if err := sched.HandleHumanMessage(ctx, "th-priv-rev-tf", "@规划者 开始", "priv-rt-1"); err != nil {
			t.Fatal(err)
		}
		waitIdle(t, sched, "th-priv-rev-tf")

		if !sawReworkFeedback.Load() {
			t.Fatal("expected rework feedback with original markers to reach executor retry")
		}
		runs, err := st.ListRuns(ctx, "th-priv-rev-tf", 20)
		if err != nil {
			t.Fatal(err)
		}
		var revRuns []store.Run
		for _, r := range runs {
			if r.Action == "dag_review" {
				revRuns = append(revRuns, r)
			}
		}
		if len(revRuns) != 2 {
			t.Fatalf("expected 2 dag_review runs, got %d", len(revRuns))
		}
		firstRev := revRuns[1]
		if firstRev.Status != "failed" || firstRev.Metrics == nil {
			t.Fatalf("expected failed first dag_review with metrics, got %+v", firstRev)
		}
		if firstRev.ErrorMsg != "TASK_FAILED: "+feedback {
			t.Fatalf("expected raw review TASK_FAILED feedback preserved in DB, got %q", firstRev.ErrorMsg)
		}
		rec := findDagRunLogByRunID(parseJSONLogRecords(t, logBuf.String()), firstRev.ID)
		if rec == nil {
			t.Fatalf("missing dag run finished log for %s", firstRev.ID)
		}
		if rec["run_kind"] != "dag_review" || rec["status"] != "failed" || rec["cancelled"] != false || rec["pausing"] != false || rec["duration_ms"] == nil {
			t.Fatalf("unexpected log metadata: %v", rec)
		}
		if rec["error_kind"] != "task_failed" {
			t.Fatalf("expected error_kind=task_failed, got %v", rec)
		}
		assertNoFreeTextLeak(t, rec, logBuf.String())
	})
}
