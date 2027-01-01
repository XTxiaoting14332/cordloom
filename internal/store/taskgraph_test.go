package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

func dagTestGraph(id, threadID string, tasks ...DagTask) (TaskGraph, []DagTask) {
	g := TaskGraph{ID: id, ThreadID: threadID, CoordinatorAgentID: "planner", Status: "active"}
	for i := range tasks {
		tasks[i].GraphID = id
		tasks[i].ThreadID = threadID
	}
	return g, tasks
}

func TestTaskGraphRoundTrip(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-dag1")

	g, tasks := dagTestGraph("g1", "th-dag1",
		DagTask{ID: "a", Goal: "分析", AgentID: "executor", AgentName: "执行者", Access: "write", Deps: "[]", Status: "pending"},
		DagTask{ID: "b", Goal: "审查", AgentID: "reviewer", AgentName: "审查者", Access: "read", Deps: `["a"]`, Status: "pending"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("create: %v", err)
	}

	got, gotTasks, err := st.GetTaskGraphWithTasks(ctx, "g1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Status != "active" || got.ThreadID != "th-dag1" {
		t.Fatalf("graph = %+v", got)
	}
	if len(gotTasks) != 2 {
		t.Fatalf("tasks = %d", len(gotTasks))
	}
	// Declaration order preserved.
	if gotTasks[0].ID != "a" || gotTasks[1].ID != "b" {
		t.Fatalf("order = %v/%v", gotTasks[0].ID, gotTasks[1].ID)
	}
	deps, err := DagTaskDeps(gotTasks[1])
	if err != nil || len(deps) != 1 || deps[0] != "a" {
		t.Fatalf("deps = %v err=%v", deps, err)
	}

	act, err := st.ActiveTaskGraph(ctx, "th-dag1")
	if err != nil || act.ID != "g1" {
		t.Fatalf("active = %+v err=%v", act, err)
	}
}

func TestTaskGraphSupersedeCancelsPrior(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-dag2")

	g1, t1 := dagTestGraph("g1", "th-dag2",
		DagTask{ID: "a", Goal: "g", AgentID: "executor", Status: "running"},
		DagTask{ID: "b", Goal: "g", AgentID: "executor", Status: "ready"},
	)
	if err := st.CreateTaskGraph(ctx, g1, t1); err != nil {
		t.Fatalf("create g1: %v", err)
	}
	// Second active graph supersedes the first.
	g2, t2 := dagTestGraph("g2", "th-dag2",
		DagTask{ID: "x", Goal: "g", AgentID: "reviewer", Status: "pending"},
	)
	if err := st.CreateTaskGraph(ctx, g2, t2); err != nil {
		t.Fatalf("create g2: %v", err)
	}

	old, err := st.GetTaskGraph(ctx, "g1")
	if err != nil {
		t.Fatalf("get g1: %v", err)
	}
	if old.Status != "cancelled" {
		t.Fatalf("g1 status = %q", old.Status)
	}
	// Non-terminal tasks of the old graph were cancelled too.
	_, oldTasks, err := st.GetTaskGraphWithTasks(ctx, "g1")
	if err != nil {
		t.Fatalf("tasks g1: %v", err)
	}
	for _, task := range oldTasks {
		if task.Status != "cancelled" {
			t.Fatalf("task %s status = %q", task.ID, task.Status)
		}
	}
	act, err := st.ActiveTaskGraph(ctx, "th-dag2")
	if err != nil || act.ID != "g2" {
		t.Fatalf("active = %+v err=%v", act, err)
	}
}

func TestDagTaskGuardedTransitions(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-dag3")

	g, tasks := dagTestGraph("g1", "th-dag3",
		DagTask{ID: "a", Goal: "g", AgentID: "executor", Status: "pending"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("create: %v", err)
	}

	// pending -> ready
	if err := st.MarkDagTaskReady(ctx, "g1", "a"); err != nil {
		t.Fatalf("ready: %v", err)
	}
	// ready -> running with run id
	if err := st.StartDagTask(ctx, "g1", "a", "run-1"); err != nil {
		t.Fatalf("start: %v", err)
	}
	task, err := st.GetDagTask(ctx, "g1", "a")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if task.Status != "running" || task.RunID != "run-1" || task.StartedAt == 0 {
		t.Fatalf("task = %+v", task)
	}
	// Double-start rejected.
	if err := st.StartDagTask(ctx, "g1", "a", "run-2"); !errors.Is(err, ErrConflict) {
		t.Fatalf("double start err = %v", err)
	}
	// running -> succeeded with result.
	if err := st.FinishDagTask(ctx, "g1", "a", "succeeded", "done result", ""); err != nil {
		t.Fatalf("finish: %v", err)
	}
	task, _ = st.GetDagTask(ctx, "g1", "a")
	if task.Status != "succeeded" || task.Result != "done result" || task.FinishedAt == 0 {
		t.Fatalf("task = %+v", task)
	}
	// Terminal is immutable: finish again conflicts, ready conflicts.
	if err := st.FinishDagTask(ctx, "g1", "a", "failed", "x", "y"); !errors.Is(err, ErrConflict) {
		t.Fatalf("re-finish err = %v", err)
	}
	if err := st.MarkDagTaskReady(ctx, "g1", "a"); !errors.Is(err, ErrConflict) {
		t.Fatalf("ready-after-terminal err = %v", err)
	}
	// Missing task conflicts (guard rejects; existence checked separately).
	if err := st.MarkDagTaskReady(ctx, "g1", "ghost"); !errors.Is(err, ErrConflict) {
		t.Fatalf("missing task err = %v", err)
	}
}

func TestDagSkipAndCancel(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-dag4")

	g, tasks := dagTestGraph("g1", "th-dag4",
		DagTask{ID: "a", Goal: "g", AgentID: "executor", Status: "failed"},
		DagTask{ID: "b", Goal: "g", AgentID: "executor", Status: "pending"},
		DagTask{ID: "c", Goal: "g", AgentID: "executor", Status: "running"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("create: %v", err)
	}
	n, err := st.SkipDagTasks(ctx, "g1", []string{"b", "a"})
	if err != nil {
		t.Fatalf("skip: %v", err)
	}
	if n != 1 { // only pending 'b' skipped; 'a' already terminal
		t.Fatalf("skipped = %d", n)
	}
	m, err := st.CancelDagTasksBulk(ctx, "g1")
	if err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if m != 1 { // only running 'c'
		t.Fatalf("cancelled = %d", m)
	}
	_, all, err := st.GetTaskGraphWithTasks(ctx, "g1")
	if err != nil {
		t.Fatalf("tasks: %v", err)
	}
	for _, task := range all {
		if task.Status == "pending" || task.Status == "running" || task.Status == "ready" {
			t.Fatalf("task %s still %s", task.ID, task.Status)
		}
	}
}

func TestTaskGraphStatusGuard(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-dag5")

	g, tasks := dagTestGraph("g1", "th-dag5",
		DagTask{ID: "a", Goal: "g", AgentID: "executor", Status: "pending"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("create: %v", err)
	}
	// active -> done allowed once.
	if err := st.SetTaskGraphStatus(ctx, "g1", []string{"active"}, "done", "all good"); err != nil {
		t.Fatalf("done: %v", err)
	}
	gg, err := st.GetTaskGraph(ctx, "g1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if gg.Status != "done" || gg.Summary != "all good" || gg.AggregatedAt == 0 {
		t.Fatalf("graph = %+v", gg)
	}
	// Terminal graph cannot transition again (no double aggregation).
	if err := st.SetTaskGraphStatus(ctx, "g1", []string{"active"}, "failed", "again"); !errors.Is(err, ErrConflict) {
		t.Fatalf("re-aggregate err = %v", err)
	}
	if err := st.SetTaskGraphStatus(ctx, "ghost", []string{"active"}, "done", ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing graph err = %v", err)
	}
}

func TestDagTaskDepsJSONRoundTrip(t *testing.T) {
	deps, err := json.Marshal([]string{"a", "b"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := DagTaskDeps(DagTask{Deps: string(deps)})
	if err != nil || len(got) != 2 {
		t.Fatalf("deps = %v err=%v", got, err)
	}
	if _, err := DagTaskDeps(DagTask{Deps: "not-json"}); err == nil {
		t.Fatalf("expected decode error")
	}
}

func TestTaskGraphAutoReportRoundTrip(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-auto")

	g, tasks := dagTestGraph("g-auto", "th-auto",
		DagTask{ID: "a", Goal: "g", AgentID: "executor", Status: "pending"},
	)
	g.AutoReport = true
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("create: %v", err)
	}
	got, err := st.GetTaskGraph(ctx, "g-auto")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !got.AutoReport {
		t.Fatal("expected AutoReport=true after round trip")
	}
}

func TestTaskGraphVerifyTasksRoundTrip(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-vt")

	g, tasks := dagTestGraph("g-vt", "th-vt",
		DagTask{ID: "a", Goal: "g", AgentID: "executor", Status: "pending"},
	)
	g.VerifyTasks = []VerifyTask{
		{Name: "unit", Command: "go test ./...", Enabled: true, Required: true, Trigger: "always", TimeoutSec: 120},
	}
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("create: %v", err)
	}
	got, err := st.GetTaskGraph(ctx, "g-vt")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(got.VerifyTasks) != 1 || got.VerifyTasks[0].Name != "unit" || got.VerifyTasks[0].Command != "go test ./..." || !got.VerifyTasks[0].Required || got.VerifyTasks[0].TimeoutSec != 120 {
		t.Fatalf("verify tasks lost: %+v", got.VerifyTasks)
	}

	updated := append(got.VerifyTasks, VerifyTask{Name: "vet", Command: "go vet ./...", Enabled: true, Required: false, Trigger: "always"})
	if err := st.UpdateTaskGraphVerifyTasks(ctx, "g-vt", updated); err != nil {
		t.Fatalf("update verify tasks: %v", err)
	}
	got2, err := st.GetTaskGraph(ctx, "g-vt")
	if err != nil {
		t.Fatalf("get2: %v", err)
	}
	if len(got2.VerifyTasks) != 2 || got2.VerifyTasks[1].Name != "vet" || got2.VerifyTasks[1].Required {
		t.Fatalf("updated verify tasks mismatch: %+v", got2.VerifyTasks)
	}
}

func TestDagTaskPoolReviewAndAppendTransitions(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-pool")

	g, tasks := dagTestGraph("g-pool", "th-pool",
		DagTask{
			ID:              "c1",
			Goal:            "implement card",
			AgentPool:       `["exec-a","exec-b"]`,
			ReviewerAgentID: "reviewer",
			MaxRetries:      2,
			Status:          "pending",
		},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := st.MarkDagTaskReady(ctx, "g-pool", "c1"); err != nil {
		t.Fatalf("ready: %v", err)
	}
	if err := st.ClaimDagTaskAgent(ctx, "g-pool", "c1", "exec-b", "执行B", "write"); err != nil {
		t.Fatalf("claim agent: %v", err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-pool", "c1", "local", "pool", "{}"); err != nil {
		t.Fatalf("claim node: %v", err)
	}
	if err := st.StartDagTask(ctx, "g-pool", "c1", "run-1"); err != nil {
		t.Fatalf("start: %v", err)
	}
	if err := st.MarkDagTaskInReview(ctx, "g-pool", "c1"); err != nil {
		t.Fatalf("in_review: %v", err)
	}
	got, err := st.GetDagTask(ctx, "g-pool", "c1")
	if err != nil {
		t.Fatal(err)
	}
	pool, err := DagTaskAgentPool(got)
	if err != nil || len(pool) != 2 || pool[1] != "exec-b" {
		t.Fatalf("pool = %v err=%v", pool, err)
	}
	if got.Status != "in_review" || got.ReviewerAgentID != "reviewer" || got.MaxRetries != 2 {
		t.Fatalf("unexpected task in review: %+v", got)
	}

	if err := st.RequeueDagTaskForRework(ctx, "g-pool", "c1", "missing tests"); err != nil {
		t.Fatalf("requeue rework: %v", err)
	}
	reworked, err := st.GetDagTask(ctx, "g-pool", "c1")
	if err != nil {
		t.Fatal(err)
	}
	if reworked.Status != "pending" || reworked.RetryCount != 1 || reworked.ReviewFeedback != "missing tests" {
		t.Fatalf("unexpected reworked task: %+v", reworked)
	}

	if err := st.AppendDagTasks(ctx, "g-pool", []DagTask{
		{ID: "c2", Goal: "follow up", AgentID: "executor", Access: "write", Deps: `["c1"]`},
	}); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := st.AppendDagTasks(ctx, "g-pool", []DagTask{
		{ID: "c2", Goal: "dup", AgentID: "executor", Access: "write", Deps: `[]`},
	}); err == nil {
		t.Fatal("expected duplicate task id rejection on append")
	}
}

func TestTaskGraphPauseRejectsNewAndAppend(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-pause1")

	g1, t1 := dagTestGraph("g-p1", "th-pause1",
		DagTask{ID: "a", Goal: "done task", AgentID: "executor", Status: "succeeded"},
		DagTask{ID: "b", Goal: "pending task", AgentID: "executor", Status: "pending"},
		DagTask{ID: "u", Goal: "unknown task", AgentID: "executor", Status: "outcome_unknown"},
	)
	if err := st.CreateTaskGraph(ctx, g1, t1); err != nil {
		t.Fatalf("create g1: %v", err)
	}
	if err := st.SetTaskGraphStatus(ctx, "g-p1", []string{"active"}, "paused", "paused by user"); err != nil {
		t.Fatalf("pause g1: %v", err)
	}

	if _, err := st.ActiveTaskGraph(ctx, "th-pause1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ActiveTaskGraph = %v, want ErrNotFound", err)
	}
	pg, err := st.PausedTaskGraph(ctx, "th-pause1")
	if err != nil || pg.ID != "g-p1" || pg.AggregatedAt != 0 {
		t.Fatalf("PausedTaskGraph = %+v err=%v", pg, err)
	}

	// Default create must reject while paused.
	g2, t2 := dagTestGraph("g-p2", "th-pause1",
		DagTask{ID: "x", Goal: "new", AgentID: "executor", Status: "pending"},
	)
	if err := st.CreateTaskGraph(ctx, g2, t2); !errors.Is(err, ErrGraphPaused) {
		t.Fatalf("CreateTaskGraph while paused = %v, want ErrGraphPaused", err)
	}
	// Append must reject while paused.
	if err := st.AppendDagTasks(ctx, "g-p1", []DagTask{
		{ID: "c", Goal: "append", AgentID: "executor", Access: "write", Deps: "[]"},
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("AppendDagTasks while paused = %v, want ErrConflict", err)
	}

	// Storage cleanup guard protects paused graphs, while global idle probe does not block updates.
	thCounts, err := st.ThreadActivityCounts(ctx, "th-pause1")
	if err != nil {
		t.Fatalf("ThreadActivityCounts: %v", err)
	}
	if thCounts.TaskGraphs != 1 || thCounts.DagTasks != 1 {
		t.Fatalf("ThreadActivityCounts = %+v, want TaskGraphs=1 DagTasks=1", thCounts)
	}
	globalCounts, err := st.ActivityCounts(ctx)
	if err != nil {
		t.Fatalf("ActivityCounts: %v", err)
	}
	if globalCounts.TaskGraphs != 0 || globalCounts.DagTasks != 0 {
		t.Fatalf("ActivityCounts must exclude paused graphs, got %+v", globalCounts)
	}

	// CancelTaskGraphByID cancels paused graph and pending tasks while preserving succeeded/outcome_unknown.
	n, err := st.CancelTaskGraphByID(ctx, "g-p1", "cancelled by stop")
	if err != nil || n != 1 {
		t.Fatalf("CancelTaskGraphByID = (%d, %v), want (1, nil)", n, err)
	}
	after, err := st.GetTaskGraph(ctx, "g-p1")
	if err != nil || after.Status != "cancelled" || after.AggregatedAt == 0 {
		t.Fatalf("after cancel graph = %+v err=%v", after, err)
	}
	tasks, _ := st.ListDagTasks(ctx, "g-p1")
	byID := map[string]DagTask{}
	for _, tk := range tasks {
		byID[tk.ID] = tk
	}
	if byID["a"].Status != "succeeded" || byID["b"].Status != "cancelled" || byID["u"].Status != "outcome_unknown" {
		t.Fatalf("unexpected task statuses after cancel: %+v", byID)
	}
}

func TestTaskGraphPauseCheckpointAndRelease(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-pause2")

	g, tasks := dagTestGraph("g-p2", "th-pause2",
		DagTask{ID: "r", Goal: "ready task", AgentID: "executor", Status: "ready", AssignedNode: "local"},
		DagTask{ID: "a", Goal: "assigned task", AgentID: "executor", Status: "assigned", AssignedNode: "local", LeaseOwner: "o1", LeaseExpireAt: 999},
		DagTask{ID: "w", Goal: "running task", AgentID: "executor", Status: "running", RunID: "run-w", AssignedNode: "local", LeaseOwner: "o2"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("create: %v", err)
	}

	// ReleaseDagTaskAssigned does not bump migrate_attempts.
	if err := st.ReleaseDagTaskAssigned(ctx, "g-p2", "a"); err != nil {
		t.Fatalf("ReleaseDagTaskAssigned: %v", err)
	}
	ta, _ := st.GetDagTask(ctx, "g-p2", "a")
	if ta.Status != "pending" || ta.AssignedNode != "" || ta.LeaseOwner != "" || ta.MigrateTries != 0 {
		t.Fatalf("assigned task after release = %+v", ta)
	}

	n, err := st.ReleaseUnstartedDagTasks(ctx, "g-p2")
	if err != nil || n != 1 {
		t.Fatalf("ReleaseUnstartedDagTasks = (%d, %v), want (1, nil)", n, err)
	}
	tr, _ := st.GetDagTask(ctx, "g-p2", "r")
	if tr.Status != "pending" || tr.AssignedNode != "" {
		t.Fatalf("ready task after release = %+v", tr)
	}

	cpJSON := `{"phase":"running","session_id":"sid-1","pause_count":1,"paused_at":123,"reason":"pause"}`
	if err := st.PauseDagTaskCheckpoint(ctx, "g-p2", "w", []string{"running"}, cpJSON, "sha-wip", "1 file", "paused"); err != nil {
		t.Fatalf("PauseDagTaskCheckpoint: %v", err)
	}
	tw, _ := st.GetDagTask(ctx, "g-p2", "w")
	if tw.Status != "pending" || tw.PauseCheckpoint != cpJSON || tw.ResultSHA != "sha-wip" || tw.IntegrationStatus != "paused" || tw.RunID != "" {
		t.Fatalf("checkpointed task = %+v", tw)
	}
	// Passing empty artifact fields preserves previously saved result_sha.
	if err := st.MarkDagTaskReady(ctx, "g-p2", "w"); err != nil {
		t.Fatalf("MarkDagTaskReady: %v", err)
	}
	if err := st.StartDagTask(ctx, "g-p2", "w", "run-w2"); err != nil {
		t.Fatalf("StartDagTask: %v", err)
	}
	cpJSON2 := `{"phase":"in_review","write_result":"ok","pause_count":2,"paused_at":456}`
	if err := st.PauseDagTaskCheckpoint(ctx, "g-p2", "w", []string{"running"}, cpJSON2, "", "", ""); err != nil {
		t.Fatalf("PauseDagTaskCheckpoint 2: %v", err)
	}
	tw2, _ := st.GetDagTask(ctx, "g-p2", "w")
	if tw2.Status != "pending" || tw2.ResultSHA != "sha-wip" || tw2.ChangeSummary != "1 file" || tw2.PauseCheckpoint != cpJSON2 {
		t.Fatalf("checkpointed task 2 = %+v", tw2)
	}
}

func TestRecoverOnStartupPreservesPausedGraph(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-pause-rec")

	if err := st.CreateRun(ctx, Run{ID: "run-mid", ThreadID: "th-pause-rec", AgentID: "executor", Status: "running"}); err != nil {
		t.Fatal(err)
	}
	g, tasks := dagTestGraph("g-rec-p", "th-pause-rec",
		DagTask{ID: "s", Goal: "done", AgentID: "executor", Status: "succeeded"},
		DagTask{ID: "p", Goal: "pending", AgentID: "executor", Status: "pending"},
		DagTask{ID: "a", Goal: "assigned", AgentID: "executor", Status: "assigned", AssignedNode: "local", LeaseOwner: "l"},
		DagTask{ID: "r", Goal: "running", AgentID: "executor", Status: "running", RunID: "run-mid", AssignedNode: "local"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	if err := st.SetTaskGraphStatus(ctx, "g-rec-p", []string{"active"}, "paused", "paused"); err != nil {
		t.Fatal(err)
	}

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}

	gotG, gotTasks, err := st.GetTaskGraphWithTasks(ctx, "g-rec-p")
	if err != nil {
		t.Fatal(err)
	}
	if gotG.Status != "paused" {
		t.Fatalf("paused graph must survive restart, got %q", gotG.Status)
	}
	byID := map[string]DagTask{}
	for _, tk := range gotTasks {
		byID[tk.ID] = tk
	}
	if byID["s"].Status != "succeeded" || byID["p"].Status != "pending" || byID["a"].Status != "pending" || byID["a"].AssignedNode != "" {
		t.Fatalf("unexpected task states after restart: %+v", byID)
	}
	if byID["r"].Status != "outcome_unknown" {
		t.Fatalf("stray running task under paused graph = %q, want outcome_unknown", byID["r"].Status)
	}
	run, _ := st.GetRun(ctx, "run-mid")
	if run.Status != "outcome_unknown" {
		t.Fatalf("run = %q, want outcome_unknown", run.Status)
	}
	th, _ := st.GetThread(ctx, "th-pause-rec")
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread = %q, want outcome_unknown", th.Status)
	}
}

func TestRequeueForReworkClearsPauseCheckpoint(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-rework-cp")

	g, tasks := dagTestGraph("g-rw-cp", "th-rework-cp",
		DagTask{ID: "t1", Goal: "write", AgentID: "executor", Status: "running"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	cpJSON := `{"phase":"in_review","write_result":"OLD","pause_count":1,"paused_at":123}`
	if err := st.PauseDagTaskCheckpoint(ctx, "g-rw-cp", "t1", []string{"running"}, cpJSON, "sha-v1", "1 file", "paused"); err != nil {
		t.Fatalf("PauseDagTaskCheckpoint: %v", err)
	}
	if err := st.MarkDagTaskReady(ctx, "g-rw-cp", "t1"); err != nil {
		t.Fatalf("MarkDagTaskReady: %v", err)
	}
	if err := st.StartDagTask(ctx, "g-rw-cp", "t1", "run-rw-1"); err != nil {
		t.Fatalf("StartDagTask: %v", err)
	}
	if err := st.MarkDagTaskInReview(ctx, "g-rw-cp", "t1"); err != nil {
		t.Fatalf("MarkDagTaskInReview: %v", err)
	}
	before, err := st.GetDagTask(ctx, "g-rw-cp", "t1")
	if err != nil || before.PauseCheckpoint != cpJSON || before.ResultSHA != "sha-v1" {
		t.Fatalf("precondition failed: task=%+v err=%v", before, err)
	}
	if err := st.RequeueDagTaskForRework(ctx, "g-rw-cp", "t1", "please fix bug"); err != nil {
		t.Fatalf("RequeueDagTaskForRework: %v", err)
	}
	got, err := st.GetDagTask(ctx, "g-rw-cp", "t1")
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "pending" || got.RetryCount != 1 || got.ReviewFeedback != "please fix bug" {
		t.Fatalf("unexpected rework task state: %+v", got)
	}
	if got.PauseCheckpoint != "" {
		t.Fatalf("expected pause_checkpoint cleared on rework, got %q", got.PauseCheckpoint)
	}
	if got.ResultSHA != "sha-v1" || got.ChangeSummary != "1 file" {
		t.Fatalf("expected result_sha preserved for rework, got sha=%q summary=%q", got.ResultSHA, got.ChangeSummary)
	}
}

func TestCancelActiveTaskGraphByIDProtectsPausedGraph(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-cancel-active")

	g, tasks := dagTestGraph("g-ca", "th-cancel-active",
		DagTask{ID: "s", Goal: "done", AgentID: "executor", Status: "succeeded"},
		DagTask{ID: "p", Goal: "pending", AgentID: "executor", Status: "pending"},
		DagTask{ID: "u", Goal: "unknown", AgentID: "executor", Status: "outcome_unknown"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	if err := st.SetTaskGraphStatus(ctx, "g-ca", []string{"active"}, "paused", "paused"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CancelActiveTaskGraphByID(ctx, "g-ca", "stale cancel"); !errors.Is(err, ErrConflict) {
		t.Fatalf("CancelActiveTaskGraphByID on paused graph err=%v, want ErrConflict", err)
	}
	pg, _ := st.GetTaskGraph(ctx, "g-ca")
	tp, _ := st.GetDagTask(ctx, "g-ca", "p")
	if pg.Status != "paused" || tp.Status != "pending" {
		t.Fatalf("paused graph must stay intact: graph=%q task=%q", pg.Status, tp.Status)
	}

	if err := st.SetTaskGraphStatus(ctx, "g-ca", []string{"paused"}, "active", "resumed"); err != nil {
		t.Fatal(err)
	}
	n, err := st.CancelActiveTaskGraphByID(ctx, "g-ca", "cancelled")
	if err != nil || n != 1 {
		t.Fatalf("CancelActiveTaskGraphByID = (%d, %v), want (1, nil)", n, err)
	}
	cg, _ := st.GetTaskGraph(ctx, "g-ca")
	ts, _ := st.GetDagTask(ctx, "g-ca", "s")
	tp, _ = st.GetDagTask(ctx, "g-ca", "p")
	tu, _ := st.GetDagTask(ctx, "g-ca", "u")
	if cg.Status != "cancelled" || ts.Status != "succeeded" || tp.Status != "cancelled" || tu.Status != "outcome_unknown" {
		t.Fatalf("unexpected statuses after active cancel: graph=%q s=%q p=%q u=%q", cg.Status, ts.Status, tp.Status, tu.Status)
	}
}

func TestReplacePausedTaskGraphAtomicRollbackAndConflict(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-rep-paused")

	gOld, tOld := dagTestGraph("g-rep-old", "th-rep-paused",
		DagTask{ID: "a", Goal: "paused work", AgentID: "executor", Status: "running"},
	)
	if err := st.CreateTaskGraph(ctx, gOld, tOld); err != nil {
		t.Fatal(err)
	}
	cpJSON := `{"phase":"running","session_id":"sid-rep","pause_count":1,"paused_at":123}`
	if err := st.PauseDagTaskCheckpoint(ctx, "g-rep-old", "a", []string{"running"}, cpJSON, "sha-wip", "1 file", "paused"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetTaskGraphStatus(ctx, "g-rep-old", []string{"active"}, "paused", "paused"); err != nil {
		t.Fatal(err)
	}

	// Duplicate task ID forces insert failure; transaction must roll back completely.
	gBad, tBad := dagTestGraph("g-rep-bad", "th-rep-paused",
		DagTask{ID: "dup", Goal: "first", AgentID: "executor"},
		DagTask{ID: "dup", Goal: "second", AgentID: "executor"},
	)
	if err := st.ReplacePausedTaskGraph(ctx, "g-rep-old", gBad, tBad); err == nil {
		t.Fatal("expected duplicate task ID error")
	}
	gotOld, err := st.GetTaskGraph(ctx, "g-rep-old")
	if err != nil || gotOld.Status != "paused" {
		t.Fatalf("old graph after rollback = %+v err=%v, want paused", gotOld, err)
	}
	gotA, _ := st.GetDagTask(ctx, "g-rep-old", "a")
	if gotA.Status != "pending" || gotA.PauseCheckpoint != cpJSON || gotA.ResultSHA != "sha-wip" {
		t.Fatalf("old task checkpoint lost on rollback: %+v", gotA)
	}
	if _, err := st.GetTaskGraph(ctx, "g-rep-bad"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("failed replacement graph should not exist, got err=%v", err)
	}

	// Concurrent resume flips old graph to active; ReplacePausedTaskGraph must reject without cancelling it.
	if err := st.SetTaskGraphStatus(ctx, "g-rep-old", []string{"paused"}, "active", "resumed"); err != nil {
		t.Fatal(err)
	}
	gNew, tNew := dagTestGraph("g-rep-new", "th-rep-paused",
		DagTask{ID: "n1", Goal: "replacement", AgentID: "executor"},
	)
	if err := st.ReplacePausedTaskGraph(ctx, "g-rep-old", gNew, tNew); !errors.Is(err, ErrConflict) {
		t.Fatalf("replace resumed graph err=%v, want ErrConflict", err)
	}
	gotOld, _ = st.GetTaskGraph(ctx, "g-rep-old")
	gotA, _ = st.GetDagTask(ctx, "g-rep-old", "a")
	if gotOld.Status != "active" || gotA.Status != "pending" || gotA.PauseCheckpoint != cpJSON {
		t.Fatalf("resumed graph must stay intact: graph=%+v task=%+v", gotOld, gotA)
	}
	if _, err := st.GetTaskGraph(ctx, "g-rep-new"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("conflicting replacement graph should not exist, got err=%v", err)
	}

	// Normal atomic replacement succeeds once graph is paused again.
	if err := st.SetTaskGraphStatus(ctx, "g-rep-old", []string{"active"}, "paused", "paused again"); err != nil {
		t.Fatal(err)
	}
	if err := st.ReplacePausedTaskGraph(ctx, "g-rep-old", gNew, tNew); err != nil {
		t.Fatalf("ReplacePausedTaskGraph: %v", err)
	}
	gotOld, _ = st.GetTaskGraph(ctx, "g-rep-old")
	gotA, _ = st.GetDagTask(ctx, "g-rep-old", "a")
	gotNew, _ := st.GetTaskGraph(ctx, "g-rep-new")
	if gotOld.Status != "cancelled" || gotA.Status != "cancelled" || gotNew.Status != "active" {
		t.Fatalf("unexpected replace result: old=%q task=%q new=%q", gotOld.Status, gotA.Status, gotNew.Status)
	}
}

func TestDagTaskVerifyTasksJSONAndRoundTrip(t *testing.T) {
	// JSON tag must be verify_tasks,omitempty.
	emptyJSON, err := json.Marshal(DagTask{ID: "t0"})
	if err != nil {
		t.Fatalf("marshal empty: %v", err)
	}
	if strings.Contains(string(emptyJSON), `"verify_tasks"`) {
		t.Fatalf("expected verify_tasks omitted when nil, got %s", emptyJSON)
	}
	emptySliceJSON, err := json.Marshal(DagTask{ID: "t0", VerifyTasks: []VerifyTask{}})
	if err != nil {
		t.Fatalf("marshal empty slice: %v", err)
	}
	if strings.Contains(string(emptySliceJSON), `"verify_tasks"`) {
		t.Fatalf("expected verify_tasks omitted when empty slice, got %s", emptySliceJSON)
	}

	taskVT := []VerifyTask{
		{
			Name:          "task-unit",
			Command:       "go test ./internal/store/...",
			Enabled:       true,
			TimeoutSec:    90,
			Trigger:       "always",
			Required:      true,
			MaxConcurrent: 2,
		},
		{
			Name:          "task-vet",
			Command:       "go vet ./internal/store/...",
			Enabled:       false,
			TimeoutSec:    30,
			Trigger:       "handoff",
			Required:      false,
			MaxConcurrent: 1,
		},
	}
	populatedJSON, err := json.Marshal(DagTask{ID: "t1", VerifyTasks: taskVT})
	if err != nil {
		t.Fatalf("marshal populated: %v", err)
	}
	if !strings.Contains(string(populatedJSON), `"verify_tasks":[`) {
		t.Fatalf("expected verify_tasks in JSON, got %s", populatedJSON)
	}
	var decoded DagTask
	if err := json.Unmarshal(populatedJSON, &decoded); err != nil {
		t.Fatalf("unmarshal populated: %v", err)
	}
	if !reflect.DeepEqual(decoded.VerifyTasks, taskVT) {
		t.Fatalf("json round-trip mismatch: got %+v, want %+v", decoded.VerifyTasks, taskVT)
	}

	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-task-vt")

	graphVT := []VerifyTask{
		{Name: "graph-build", Command: "go build ./...", Enabled: true, Required: true, Trigger: "handoff", TimeoutSec: 180},
	}
	g, tasks := dagTestGraph("g-task-vt", "th-task-vt",
		DagTask{ID: "a", Goal: "with verify", AgentID: "executor", Status: "assigned", AssignedNode: "node-1", VerifyTasks: taskVT},
		DagTask{ID: "b", Goal: "without verify", AgentID: "executor", Status: "pending"},
	)
	g.VerifyTasks = graphVT
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("CreateTaskGraph: %v", err)
	}

	// GetDagTask
	gotA, err := st.GetDagTask(ctx, "g-task-vt", "a")
	if err != nil {
		t.Fatalf("GetDagTask a: %v", err)
	}
	if !reflect.DeepEqual(gotA.VerifyTasks, taskVT) {
		t.Fatalf("GetDagTask a verify_tasks = %+v, want %+v", gotA.VerifyTasks, taskVT)
	}
	gotB, err := st.GetDagTask(ctx, "g-task-vt", "b")
	if err != nil {
		t.Fatalf("GetDagTask b: %v", err)
	}
	if len(gotB.VerifyTasks) != 0 {
		t.Fatalf("GetDagTask b verify_tasks = %+v, want empty", gotB.VerifyTasks)
	}

	// GetTaskGraphWithTasks
	gotG, gotTasks, err := st.GetTaskGraphWithTasks(ctx, "g-task-vt")
	if err != nil {
		t.Fatalf("GetTaskGraphWithTasks: %v", err)
	}
	if !reflect.DeepEqual(gotG.VerifyTasks, graphVT) {
		t.Fatalf("graph verify_tasks = %+v, want %+v", gotG.VerifyTasks, graphVT)
	}
	if len(gotTasks) != 2 || !reflect.DeepEqual(gotTasks[0].VerifyTasks, taskVT) || len(gotTasks[1].VerifyTasks) != 0 {
		t.Fatalf("GetTaskGraphWithTasks tasks mismatch: %+v", gotTasks)
	}

	// ListDagTasksForNode & ListActiveDagTasks
	nodeTasks, err := st.ListDagTasksForNode(ctx, "node-1")
	if err != nil || len(nodeTasks) != 1 || !reflect.DeepEqual(nodeTasks[0].VerifyTasks, taskVT) {
		t.Fatalf("ListDagTasksForNode = %+v err=%v", nodeTasks, err)
	}
	activeTasks, err := st.ListActiveDagTasks(ctx, "th-task-vt")
	if err != nil || len(activeTasks) != 2 || !reflect.DeepEqual(activeTasks[0].VerifyTasks, taskVT) || len(activeTasks[1].VerifyTasks) != 0 {
		t.Fatalf("ListActiveDagTasks = %+v err=%v", activeTasks, err)
	}

	// Graph-level updates stay completely independent from task-level VerifyTasks.
	newGraphVT := []VerifyTask{
		{Name: "graph-lint", Command: "go vet ./...", Enabled: true, Required: false, Trigger: "always"},
	}
	if err := st.UpdateTaskGraphVerifyTasks(ctx, "g-task-vt", newGraphVT); err != nil {
		t.Fatalf("UpdateTaskGraphVerifyTasks: %v", err)
	}
	gotG2, _ := st.GetTaskGraph(ctx, "g-task-vt")
	gotA2, _ := st.GetDagTask(ctx, "g-task-vt", "a")
	gotB2, _ := st.GetDagTask(ctx, "g-task-vt", "b")
	if !reflect.DeepEqual(gotG2.VerifyTasks, newGraphVT) {
		t.Fatalf("updated graph verify_tasks = %+v, want %+v", gotG2.VerifyTasks, newGraphVT)
	}
	if !reflect.DeepEqual(gotA2.VerifyTasks, taskVT) || len(gotB2.VerifyTasks) != 0 {
		t.Fatalf("task verify_tasks affected by graph update: a=%+v b=%+v", gotA2.VerifyTasks, gotB2.VerifyTasks)
	}
}

func TestDagTaskVerifyTasksAppendReplaceRetryPauseAndRecover(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-vt-paths")

	graphVT := []VerifyTask{{Name: "g-check", Command: "echo graph", Enabled: true, Required: true}}
	vtA := []VerifyTask{{Name: "t-a", Command: "echo a", Enabled: true, Required: true, TimeoutSec: 45}}
	vtB := []VerifyTask{{Name: "t-b", Command: "echo b", Enabled: true, Required: true, TimeoutSec: 60}}
	vtC := []VerifyTask{{Name: "t-c", Command: "echo c", Enabled: true, Required: false, Trigger: "always"}}
	vtNew := []VerifyTask{{Name: "t-new", Command: "echo new", Enabled: true, Required: true, TimeoutSec: 120}}

	g, tasks := dagTestGraph("g-vt-p", "th-vt-paths",
		DagTask{ID: "a", Goal: "rework & pause", AgentID: "executor", Status: "running", VerifyTasks: vtA},
		DagTask{ID: "b", Goal: "assigned node requeue", AgentID: "executor", Status: "assigned", AssignedNode: "node-x", VerifyTasks: vtB},
	)
	g.VerifyTasks = graphVT
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("CreateTaskGraph: %v", err)
	}

	// Append preserves existing tasks & graph VerifyTasks and stores appended VerifyTasks.
	if err := st.AppendDagTasks(ctx, "g-vt-p", []DagTask{
		{ID: "c", Goal: "appended", AgentID: "executor", Access: "write", Deps: "[]", VerifyTasks: vtC},
	}); err != nil {
		t.Fatalf("AppendDagTasks: %v", err)
	}
	gotC, err := st.GetDagTask(ctx, "g-vt-p", "c")
	if err != nil || !reflect.DeepEqual(gotC.VerifyTasks, vtC) {
		t.Fatalf("appended task verify_tasks = %+v err=%v", gotC.VerifyTasks, err)
	}
	gotG, _ := st.GetTaskGraph(ctx, "g-vt-p")
	if !reflect.DeepEqual(gotG.VerifyTasks, graphVT) {
		t.Fatalf("graph verify_tasks changed after append: %+v", gotG.VerifyTasks)
	}

	// Pause checkpoint & resume cycle preserves VerifyTasks.
	cpJSON := `{"phase":"running","session_id":"s1","pause_count":1,"paused_at":100}`
	if err := st.PauseDagTaskCheckpoint(ctx, "g-vt-p", "a", []string{"running"}, cpJSON, "sha-1", "1 file", "paused"); err != nil {
		t.Fatalf("PauseDagTaskCheckpoint: %v", err)
	}
	if err := st.ReleaseDagTaskAssigned(ctx, "g-vt-p", "b"); err != nil {
		t.Fatalf("ReleaseDagTaskAssigned: %v", err)
	}
	if err := st.SetTaskGraphStatus(ctx, "g-vt-p", []string{"active"}, "paused", "paused"); err != nil {
		t.Fatalf("pause graph: %v", err)
	}
	gotA, _ := st.GetDagTask(ctx, "g-vt-p", "a")
	gotB, _ := st.GetDagTask(ctx, "g-vt-p", "b")
	if !reflect.DeepEqual(gotA.VerifyTasks, vtA) || !reflect.DeepEqual(gotB.VerifyTasks, vtB) {
		t.Fatalf("verify_tasks lost on pause: a=%+v b=%+v", gotA.VerifyTasks, gotB.VerifyTasks)
	}

	// RecoverOnStartup on paused graph preserves VerifyTasks.
	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	gotA, _ = st.GetDagTask(ctx, "g-vt-p", "a")
	gotB, _ = st.GetDagTask(ctx, "g-vt-p", "b")
	gotC, _ = st.GetDagTask(ctx, "g-vt-p", "c")
	if !reflect.DeepEqual(gotA.VerifyTasks, vtA) || !reflect.DeepEqual(gotB.VerifyTasks, vtB) || !reflect.DeepEqual(gotC.VerifyTasks, vtC) {
		t.Fatalf("verify_tasks lost on recover: a=%+v b=%+v c=%+v", gotA.VerifyTasks, gotB.VerifyTasks, gotC.VerifyTasks)
	}

	// Resume -> Ready -> ReleaseDagTaskReady / RequeueDagTaskNode / Rework preserve VerifyTasks.
	if err := st.SetTaskGraphStatus(ctx, "g-vt-p", []string{"paused"}, "active", "resumed"); err != nil {
		t.Fatalf("resume graph: %v", err)
	}
	if err := st.MarkDagTaskReady(ctx, "g-vt-p", "a"); err != nil {
		t.Fatalf("MarkDagTaskReady a: %v", err)
	}
	if err := st.ReleaseDagTaskReady(ctx, "g-vt-p", "a"); err != nil {
		t.Fatalf("ReleaseDagTaskReady a: %v", err)
	}
	if err := st.MarkDagTaskReady(ctx, "g-vt-p", "a"); err != nil {
		t.Fatalf("MarkDagTaskReady a2: %v", err)
	}
	if err := st.StartDagTask(ctx, "g-vt-p", "a", "run-a"); err != nil {
		t.Fatalf("StartDagTask a: %v", err)
	}
	if err := st.MarkDagTaskInReview(ctx, "g-vt-p", "a"); err != nil {
		t.Fatalf("MarkDagTaskInReview a: %v", err)
	}
	if err := st.RequeueDagTaskForRework(ctx, "g-vt-p", "a", "fix it"); err != nil {
		t.Fatalf("RequeueDagTaskForRework a: %v", err)
	}
	if err := st.MarkDagTaskReady(ctx, "g-vt-p", "b"); err != nil {
		t.Fatalf("MarkDagTaskReady b: %v", err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-vt-p", "b", "node-y", "assign", "{}"); err != nil {
		t.Fatalf("ClaimDagTaskNode b: %v", err)
	}
	if err := st.RequeueDagTaskNode(ctx, "g-vt-p", "b"); err != nil {
		t.Fatalf("RequeueDagTaskNode b: %v", err)
	}
	gotA, _ = st.GetDagTask(ctx, "g-vt-p", "a")
	gotB, _ = st.GetDagTask(ctx, "g-vt-p", "b")
	if !reflect.DeepEqual(gotA.VerifyTasks, vtA) || gotA.RetryCount != 1 {
		t.Fatalf("task a after rework = %+v", gotA)
	}
	if !reflect.DeepEqual(gotB.VerifyTasks, vtB) || gotB.MigrateTries != 1 {
		t.Fatalf("task b after node requeue = %+v", gotB)
	}

	// ReplacePausedTaskGraph rollback keeps old task VerifyTasks; commit persists new ones.
	if err := st.SetTaskGraphStatus(ctx, "g-vt-p", []string{"active"}, "paused", "paused again"); err != nil {
		t.Fatalf("pause again: %v", err)
	}
	gBad, tBad := dagTestGraph("g-vt-bad", "th-vt-paths",
		DagTask{ID: "dup", Goal: "1", AgentID: "executor", VerifyTasks: vtNew},
		DagTask{ID: "dup", Goal: "2", AgentID: "executor"},
	)
	if err := st.ReplacePausedTaskGraph(ctx, "g-vt-p", gBad, tBad); err == nil {
		t.Fatal("expected rollback error on duplicate task id")
	}
	gotA, _ = st.GetDagTask(ctx, "g-vt-p", "a")
	if !reflect.DeepEqual(gotA.VerifyTasks, vtA) {
		t.Fatalf("old task verify_tasks lost after rollback: %+v", gotA.VerifyTasks)
	}

	newGraphVT := []VerifyTask{{Name: "g-new", Command: "echo g-new", Enabled: true}}
	gNew, tNew := dagTestGraph("g-vt-new", "th-vt-paths",
		DagTask{ID: "n1", Goal: "replacement", AgentID: "executor", VerifyTasks: vtNew},
	)
	gNew.VerifyTasks = newGraphVT
	if err := st.ReplacePausedTaskGraph(ctx, "g-vt-p", gNew, tNew); err != nil {
		t.Fatalf("ReplacePausedTaskGraph: %v", err)
	}
	gotNewG, gotNewTasks, err := st.GetTaskGraphWithTasks(ctx, "g-vt-new")
	if err != nil {
		t.Fatalf("GetTaskGraphWithTasks g-vt-new: %v", err)
	}
	if !reflect.DeepEqual(gotNewG.VerifyTasks, newGraphVT) {
		t.Fatalf("replaced graph verify_tasks = %+v, want %+v", gotNewG.VerifyTasks, newGraphVT)
	}
	if len(gotNewTasks) != 1 || !reflect.DeepEqual(gotNewTasks[0].VerifyTasks, vtNew) {
		t.Fatalf("replaced task verify_tasks = %+v, want %+v", gotNewTasks, vtNew)
	}
	// Old cancelled task still retains its verify_tasks.
	gotOldA, _ := st.GetDagTask(ctx, "g-vt-p", "a")
	if !reflect.DeepEqual(gotOldA.VerifyTasks, vtA) {
		t.Fatalf("cancelled old task verify_tasks = %+v, want %+v", gotOldA.VerifyTasks, vtA)
	}
}

func TestDagTaskVerifyTasksCorruptedJSONFails(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-vt-bad")

	g, tasks := dagTestGraph("g-vt-corrupt", "th-vt-bad",
		DagTask{
			ID:           "t1",
			Goal:         "must verify",
			AgentID:      "executor",
			Status:       "assigned",
			AssignedNode: "node-bad",
			VerifyTasks:  []VerifyTask{{Name: "req", Command: "go test ./...", Enabled: true, Required: true}},
		},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("CreateTaskGraph: %v", err)
	}

	// Valid empty JSON array reads cleanly.
	if _, err := st.db.ExecContext(ctx, `UPDATE dag_tasks SET verify_tasks = '[]' WHERE graph_id = ? AND id = ?`, "g-vt-corrupt", "t1"); err != nil {
		t.Fatal(err)
	}
	emptyTask, err := st.GetDagTask(ctx, "g-vt-corrupt", "t1")
	if err != nil || len(emptyTask.VerifyTasks) != 0 {
		t.Fatalf("valid empty verify_tasks = (%+v, %v)", emptyTask.VerifyTasks, err)
	}

	badPayloads := []string{
		"not-json",
		"null",
		`{"name":"obj-not-array"}`,
		`[{"name":123}]`,
	}
	for _, raw := range badPayloads {
		if _, err := st.db.ExecContext(ctx, `UPDATE dag_tasks SET verify_tasks = ? WHERE graph_id = ? AND id = ?`, raw, "g-vt-corrupt", "t1"); err != nil {
			t.Fatalf("seed corrupt %q: %v", raw, err)
		}
		if _, err := st.GetDagTask(ctx, "g-vt-corrupt", "t1"); err == nil || !strings.Contains(err.Error(), "verify_tasks") {
			t.Fatalf("GetDagTask(%q) err = %v, want verify_tasks error", raw, err)
		}
		if _, err := st.ListDagTasks(ctx, "g-vt-corrupt"); err == nil || !strings.Contains(err.Error(), "verify_tasks") {
			t.Fatalf("ListDagTasks(%q) err = %v, want verify_tasks error", raw, err)
		}
		if _, _, err := st.GetTaskGraphWithTasks(ctx, "g-vt-corrupt"); err == nil || !strings.Contains(err.Error(), "verify_tasks") {
			t.Fatalf("GetTaskGraphWithTasks(%q) err = %v, want verify_tasks error", raw, err)
		}
		if _, err := st.ListDagTasksForNode(ctx, "node-bad"); err == nil || !strings.Contains(err.Error(), "verify_tasks") {
			t.Fatalf("ListDagTasksForNode(%q) err = %v, want verify_tasks error", raw, err)
		}
		if _, err := st.ListActiveDagTasks(ctx, "th-vt-bad"); err == nil || !strings.Contains(err.Error(), "verify_tasks") {
			t.Fatalf("ListActiveDagTasks(%q) err = %v, want verify_tasks error", raw, err)
		}
	}
}

func TestDagTaskVerifyTasksLegacyMigration(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy-dag.db")

	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	if _, err := raw.Exec(`
		CREATE TABLE task_graphs (
			id                   TEXT PRIMARY KEY,
			thread_id            TEXT NOT NULL,
			coordinator_agent_id TEXT NOT NULL DEFAULT '',
			status               TEXT NOT NULL DEFAULT 'active',
			summary              TEXT NOT NULL DEFAULT '',
			base_sha             TEXT NOT NULL DEFAULT '',
			auto_report          INTEGER NOT NULL DEFAULT 0,
			verify_tasks         TEXT NOT NULL DEFAULT '[]',
			created_at           INTEGER NOT NULL,
			updated_at           INTEGER NOT NULL,
			aggregated_at        INTEGER NOT NULL DEFAULT 0
		);
		CREATE TABLE dag_tasks (
			graph_id    TEXT NOT NULL,
			id          TEXT NOT NULL,
			thread_id   TEXT NOT NULL,
			goal        TEXT NOT NULL DEFAULT '',
			agent_id    TEXT NOT NULL DEFAULT '',
			agent_name  TEXT NOT NULL DEFAULT '',
			agent_pool  TEXT NOT NULL DEFAULT '[]',
			access      TEXT NOT NULL DEFAULT 'write',
			deps        TEXT NOT NULL DEFAULT '[]',
			status      TEXT NOT NULL DEFAULT 'pending',
			result      TEXT NOT NULL DEFAULT '',
			run_id      TEXT NOT NULL DEFAULT '',
			error       TEXT NOT NULL DEFAULT '',
			reviewer_agent_id TEXT NOT NULL DEFAULT '',
			max_retries       INTEGER NOT NULL DEFAULT 0,
			retry_count       INTEGER NOT NULL DEFAULT 0,
			review_feedback   TEXT NOT NULL DEFAULT '',
			pause_checkpoint  TEXT NOT NULL DEFAULT '',
			base_sha        TEXT NOT NULL DEFAULT '',
			task_branch     TEXT NOT NULL DEFAULT '',
			workspace_path  TEXT NOT NULL DEFAULT '',
			result_sha      TEXT NOT NULL DEFAULT '',
			change_summary  TEXT NOT NULL DEFAULT '',
			integration_status TEXT NOT NULL DEFAULT '',
			node_hint       TEXT NOT NULL DEFAULT '',
			assigned_node   TEXT NOT NULL DEFAULT '',
			assign_reason   TEXT NOT NULL DEFAULT '',
			node_snapshot   TEXT NOT NULL DEFAULT '',
			assigned_at     INTEGER NOT NULL DEFAULT 0,
			lease_owner     TEXT NOT NULL DEFAULT '',
			lease_expires_at INTEGER NOT NULL DEFAULT 0,
			migrate_attempts INTEGER NOT NULL DEFAULT 0,
			created_at  INTEGER NOT NULL,
			started_at  INTEGER NOT NULL DEFAULT 0,
			finished_at INTEGER NOT NULL DEFAULT 0,
			PRIMARY KEY (graph_id, id)
		);
		INSERT INTO task_graphs(id, thread_id, coordinator_agent_id, status, verify_tasks, created_at, updated_at)
		VALUES('g-legacy', 'th-legacy', 'planner', 'paused', '[{"name":"g-old","command":"echo old","enabled":true,"required":true}]', 1, 1);
		INSERT INTO dag_tasks(graph_id, id, thread_id, goal, agent_id, status, created_at)
		VALUES('g-legacy', 't-legacy', 'th-legacy', 'old task', 'executor', 'pending', 1);
	`); err != nil {
		_ = raw.Close()
		t.Fatalf("seed legacy schema: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close raw sqlite: %v", err)
	}

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("Open migrated db: %v", err)
	}
	defer func() { _ = st.CheckpointAndClose() }()

	// Existing row migrated cleanly with empty task-level VerifyTasks, graph-level untouched.
	oldG, oldTasks, err := st.GetTaskGraphWithTasks(ctx, "g-legacy")
	if err != nil {
		t.Fatalf("GetTaskGraphWithTasks legacy: %v", err)
	}
	if len(oldG.VerifyTasks) != 1 || oldG.VerifyTasks[0].Name != "g-old" {
		t.Fatalf("legacy graph verify_tasks mismatch: %+v", oldG.VerifyTasks)
	}
	if len(oldTasks) != 1 || len(oldTasks[0].VerifyTasks) != 0 {
		t.Fatalf("legacy task verify_tasks mismatch: %+v", oldTasks)
	}

	// Verify column default is '[]'.
	var rawVT string
	if err := st.db.QueryRowContext(ctx, `SELECT verify_tasks FROM dag_tasks WHERE graph_id = 'g-legacy' AND id = 't-legacy'`).Scan(&rawVT); err != nil {
		t.Fatalf("select raw verify_tasks: %v", err)
	}
	if rawVT != "[]" {
		t.Fatalf("migrated default verify_tasks = %q, want []", rawVT)
	}

	// New graph + replace + append round-trip on migrated DB.
	vt := []VerifyTask{{Name: "migrated-test", Command: "go test ./...", Enabled: true, Required: true, TimeoutSec: 75}}
	gNew, tNew := dagTestGraph("g-after-mig", "th-legacy",
		DagTask{ID: "t1", Goal: "new task", AgentID: "executor", VerifyTasks: vt},
	)
	if err := st.ReplacePausedTaskGraph(ctx, "g-legacy", gNew, tNew); err != nil {
		t.Fatalf("ReplacePausedTaskGraph on migrated db: %v", err)
	}
	got, err := st.GetDagTask(ctx, "g-after-mig", "t1")
	if err != nil || !reflect.DeepEqual(got.VerifyTasks, vt) {
		t.Fatalf("migrated db replaced task = %+v err=%v", got.VerifyTasks, err)
	}
	vt2 := []VerifyTask{{Name: "migrated-append", Command: "go vet ./...", Enabled: true}}
	if err := st.AppendDagTasks(ctx, "g-after-mig", []DagTask{
		{ID: "t2", Goal: "append task", AgentID: "executor", Access: "write", Deps: "[]", VerifyTasks: vt2},
	}); err != nil {
		t.Fatalf("AppendDagTasks on migrated db: %v", err)
	}
	got2, err := st.GetDagTask(ctx, "g-after-mig", "t2")
	if err != nil || !reflect.DeepEqual(got2.VerifyTasks, vt2) {
		t.Fatalf("migrated db appended task = %+v err=%v", got2.VerifyTasks, err)
	}
}

func TestSetDagTaskRunIDGuarded(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	g, tasks := dagTestGraph("g-runid", "th-runid",
		DagTask{ID: "t1", Goal: "runid", AgentID: "executor"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("CreateTaskGraph: %v", err)
	}

	if err := st.SetDagTaskRunID(ctx, "g-runid", "t1", "run-early"); !errors.Is(err, ErrConflict) {
		t.Fatalf("pending SetDagTaskRunID err = %v, want ErrConflict", err)
	}
	if err := st.MarkDagTaskReady(ctx, "g-runid", "t1"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskRunID(ctx, "g-runid", "t1", "run-ready"); !errors.Is(err, ErrConflict) {
		t.Fatalf("ready SetDagTaskRunID err = %v, want ErrConflict", err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-runid", "t1", "local", "ok", "{}"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskRunID(ctx, "g-runid", "t1", "run-assigned"); !errors.Is(err, ErrConflict) {
		t.Fatalf("assigned SetDagTaskRunID err = %v, want ErrConflict", err)
	}
	if err := st.StartDagTask(ctx, "g-runid", "t1", ""); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskRunID(ctx, "g-runid", "t1", "run-exec"); err != nil {
		t.Fatalf("running SetDagTaskRunID: %v", err)
	}
	got, err := st.GetDagTask(ctx, "g-runid", "t1")
	if err != nil || got.RunID != "run-exec" {
		t.Fatalf("running task = %+v err=%v, want run-exec", got, err)
	}
	if err := st.MarkDagTaskInReview(ctx, "g-runid", "t1"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskRunID(ctx, "g-runid", "t1", "run-rev"); err != nil {
		t.Fatalf("in_review SetDagTaskRunID: %v", err)
	}
	got, err = st.GetDagTask(ctx, "g-runid", "t1")
	if err != nil || got.RunID != "run-rev" {
		t.Fatalf("in_review task = %+v err=%v, want run-rev", got, err)
	}
	if err := st.FinishDagTask(ctx, "g-runid", "t1", "succeeded", "ok", ""); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskRunID(ctx, "g-runid", "t1", "run-late"); !errors.Is(err, ErrConflict) {
		t.Fatalf("succeeded SetDagTaskRunID err = %v, want ErrConflict", err)
	}
}

// claimTestTask drives a task to 'running' claimed by node-a on the
// conn-1 snapshot generation and returns the claim a node-loss scan
// would have observed.
func claimTestTask(t *testing.T, st *Store, ctx context.Context, graphID, taskID, runID string) DagTaskNodeClaim {
	t.Helper()
	if err := st.MarkDagTaskReady(ctx, graphID, taskID); err != nil {
		t.Fatalf("ready %s: %v", taskID, err)
	}
	snap := `{"id":"node-a","conn_id":"conn-1"}`
	if err := st.ClaimDagTaskNode(ctx, graphID, taskID, "node-a", "test", snap); err != nil {
		t.Fatalf("claim %s: %v", taskID, err)
	}
	if err := st.StartDagTask(ctx, graphID, taskID, runID); err != nil {
		t.Fatalf("start %s: %v", taskID, err)
	}
	return DagTaskNodeClaim{AssignedNode: "node-a", NodeSnapshot: snap}
}

func TestFreezeDagTaskNodeClaimGuardsClaim(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-claim")

	g, tasks := dagTestGraph("g-claim", "th-claim",
		DagTask{ID: "t1", Goal: "freeze me", AgentID: "executor", Access: "read"},
		DagTask{ID: "t2", Goal: "re-claimed", AgentID: "executor", Access: "read"},
		DagTask{ID: "t3", Goal: "finished", AgentID: "executor", Access: "read"},
		DagTask{ID: "t4", Goal: "rotated run", AgentID: "executor", Access: "read"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("create: %v", err)
	}
	for _, id := range []string{"t1", "t2", "t3", "t4"} {
		if err := st.CreateRun(ctx, Run{ID: "run-" + id, ThreadID: "th-claim", AgentID: "executor", Status: "running"}); err != nil {
			t.Fatalf("create run %s: %v", id, err)
		}
	}
	claim1 := claimTestTask(t, st, ctx, "g-claim", "t1", "run-t1")
	claim2 := claimTestTask(t, st, ctx, "g-claim", "t2", "run-t2")
	claim3 := claimTestTask(t, st, ctx, "g-claim", "t3", "run-t3")
	claim4 := claimTestTask(t, st, ctx, "g-claim", "t4", "run-t4")

	// t2 is re-claimed on a NEW connection generation before the stale
	// scan's update lands: pending -> ready -> assigned(conn-2) ->
	// running. Every guarded write must miss.
	if err := st.RequeueDagTaskNode(ctx, "g-claim", "t2"); !errors.Is(err, ErrConflict) {
		t.Fatalf("requeue running t2 err = %v, want ErrConflict", err)
	}
	// Drive the re-claim through the legal path: pause-checkpoint style
	// return to pending is not available for running tasks, so simulate
	// the observed sequence with the guarded writers themselves.
	if err := st.PauseDagTaskCheckpoint(ctx, "g-claim", "t2", []string{"running"}, `{"phase":"running"}`, "", "", ""); err != nil {
		t.Fatalf("pause t2: %v", err)
	}
	if err := st.MarkDagTaskReady(ctx, "g-claim", "t2"); err != nil {
		t.Fatalf("ready t2: %v", err)
	}
	snap2 := `{"id":"node-a","conn_id":"conn-2"}`
	if err := st.ClaimDagTaskNode(ctx, "g-claim", "t2", "node-a", "test", snap2); err != nil {
		t.Fatalf("re-claim t2: %v", err)
	}
	if err := st.StartDagTask(ctx, "g-claim", "t2", ""); err != nil {
		t.Fatalf("start t2: %v", err)
	}
	if err := st.CreateRun(ctx, Run{ID: "run-t2b", ThreadID: "th-claim", AgentID: "executor", Status: "running"}); err != nil {
		t.Fatalf("create run-t2b: %v", err)
	}
	if err := st.SetDagTaskRunID(ctx, "g-claim", "t2", "run-t2b"); err != nil {
		t.Fatalf("link t2 run: %v", err)
	}

	// t3 finishes before the stale update lands.
	if err := st.FinishDagTask(ctx, "g-claim", "t3", "succeeded", "done", ""); err != nil {
		t.Fatalf("finish t3: %v", err)
	}

	// t4's run link rotates (write run -> review run) while the claim
	// stays identical: the freeze must hit the CURRENT run, not the
	// scan-time one.
	if err := st.CreateRun(ctx, Run{ID: "run-t4-review", ThreadID: "th-claim", AgentID: "executor", Status: "running"}); err != nil {
		t.Fatalf("create review run: %v", err)
	}
	if err := st.SetDagTaskRunID(ctx, "g-claim", "t4", "run-t4-review"); err != nil {
		t.Fatalf("rotate t4 run: %v", err)
	}

	// Stale claim (wrong snapshot) misses outright.
	stale := DagTaskNodeClaim{AssignedNode: "node-a", NodeSnapshot: `{"id":"node-a","conn_id":"conn-0"}`}
	if _, err := st.FreezeDagTaskNodeClaim(ctx, "g-claim", "t1", "node lost", stale, "node", "node-a", "conn-1"); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale-claim freeze err = %v, want ErrConflict", err)
	}
	// Re-claimed t2: scanned conn-1 claim no longer matches.
	if _, err := st.FreezeDagTaskNodeClaim(ctx, "g-claim", "t2", "node lost", claim2, "node", "node-a", "conn-1"); !errors.Is(err, ErrConflict) {
		t.Fatalf("re-claimed freeze err = %v, want ErrConflict", err)
	}
	// Finished t3 misses on status.
	if _, err := st.FreezeDagTaskNodeClaim(ctx, "g-claim", "t3", "node lost", claim3, "node", "node-a", "conn-1"); !errors.Is(err, ErrConflict) {
		t.Fatalf("finished freeze err = %v, want ErrConflict", err)
	}

	// t4 freezes: same claim, run rotated — the REVIEW run is frozen,
	// the write run (already superseded) is untouched by this path.
	frozenRun, err := st.FreezeDagTaskNodeClaim(ctx, "g-claim", "t4", "node lost", claim4, "node", "node-a", "conn-1")
	if err != nil {
		t.Fatalf("freeze t4: %v", err)
	}
	if frozenRun != "run-t4-review" {
		t.Fatalf("frozen run = %q, want current run-t4-review", frozenRun)
	}
	rev, err := st.GetRun(ctx, "run-t4-review")
	if err != nil || rev.Status != "outcome_unknown" {
		t.Fatalf("review run = %+v err=%v, want outcome_unknown", rev, err)
	}

	// t1 freezes with its linked run.
	frozenRun, err = st.FreezeDagTaskNodeClaim(ctx, "g-claim", "t1", "node lost", claim1, "node", "node-a", "conn-1")
	if err != nil {
		t.Fatalf("freeze t1: %v", err)
	}
	if frozenRun != "run-t1" {
		t.Fatalf("frozen run = %q, want run-t1", frozenRun)
	}
	run1, err := st.GetRun(ctx, "run-t1")
	if err != nil || run1.Status != "outcome_unknown" {
		t.Fatalf("run-t1 = %+v err=%v, want outcome_unknown", run1, err)
	}

	// Nothing else moved: t2 still running on conn-2's claim, t3
	// succeeded, both runs untouched.
	t2, _ := st.GetDagTask(ctx, "g-claim", "t2")
	if t2.Status != "running" || t2.NodeSnapshot != snap2 || t2.RunID != "run-t2b" {
		t.Fatalf("re-claimed t2 disturbed: %+v", t2)
	}
	t3, _ := st.GetDagTask(ctx, "g-claim", "t3")
	if t3.Status != "succeeded" {
		t.Fatalf("finished t3 disturbed: %+v", t3)
	}
	runT2, _ := st.GetRun(ctx, "run-t2b")
	if runT2.Status != "running" {
		t.Fatalf("re-claimed run disturbed: %+v", runT2)
	}
	runT3, _ := st.GetRun(ctx, "run-t3")
	if runT3.Status != "running" {
		t.Fatalf("finished-task run disturbed: %+v", runT3)
	}
}

func TestClaimGuardedNodeLossOutcomes(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-claim2")

	g, tasks := dagTestGraph("g-claim2", "th-claim2",
		DagTask{ID: "asg", Goal: "assigned", AgentID: "executor", Access: "write"},
		DagTask{ID: "rd", Goal: "read assigned", AgentID: "executor", Access: "read"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("create: %v", err)
	}
	snap := `{"id":"node-a","conn_id":"conn-1"}`
	claim := DagTaskNodeClaim{AssignedNode: "node-a", NodeSnapshot: snap}
	for _, id := range []string{"asg", "rd"} {
		if err := st.MarkDagTaskReady(ctx, "g-claim2", id); err != nil {
			t.Fatal(err)
		}
		if err := st.ClaimDagTaskNode(ctx, "g-claim2", id, "node-a", "test", snap); err != nil {
			t.Fatal(err)
		}
	}

	// awaiting_human pinned to the claim: hit on the scanned claim.
	if err := st.SetDagTaskNodeOutcomeForClaim(ctx, "g-claim2", "asg", "awaiting_human", "node lost", claim, []string{"assigned"}); err != nil {
		t.Fatalf("awaiting_human: %v", err)
	}
	got, _ := st.GetDagTask(ctx, "g-claim2", "asg")
	if got.Status != "awaiting_human" {
		t.Fatalf("asg = %s, want awaiting_human", got.Status)
	}

	// The same call against a drifted claim misses.
	if err := st.SetDagTaskNodeOutcomeForClaim(ctx, "g-claim2", "rd", "awaiting_human", "node lost",
		DagTaskNodeClaim{AssignedNode: "node-a", NodeSnapshot: `{"id":"node-a","conn_id":"conn-9"}`},
		[]string{"assigned"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("wrong-claim awaiting_human err = %v, want ErrConflict", err)
	}

	// Requeue pinned to the claim: hit, migrate counter bumped once.
	if err := st.RequeueDagTaskNodeForClaim(ctx, "g-claim2", "rd", claim); err != nil {
		t.Fatalf("requeue: %v", err)
	}
	got, _ = st.GetDagTask(ctx, "g-claim2", "rd")
	if got.Status != "pending" || got.MigrateTries != 1 {
		t.Fatalf("rd after requeue = %+v", got)
	}
	// A second stale requeue misses — the row is pending now.
	if err := st.RequeueDagTaskNodeForClaim(ctx, "g-claim2", "rd", claim); !errors.Is(err, ErrConflict) {
		t.Fatalf("second requeue err = %v, want ErrConflict", err)
	}

	// awaiting_human refuses to touch a running task even with a valid
	// claim: from={assigned} keeps in-flight work on the freeze path.
	if err := st.MarkDagTaskReady(ctx, "g-claim2", "rd"); err != nil {
		t.Fatal(err)
	}
	if err := st.StartDagTask(ctx, "g-claim2", "rd", "run-rd"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskNodeOutcomeForClaim(ctx, "g-claim2", "rd", "awaiting_human", "node lost", claim, []string{"assigned"}); !errors.Is(err, ErrConflict) {
		t.Fatalf("running awaiting_human err = %v, want ErrConflict", err)
	}
	// And the freeze path takes it instead.
	if _, err := st.FreezeDagTaskNodeClaim(ctx, "g-claim2", "rd", "node lost", claim, "node", "node-a", "conn-1"); err != nil {
		t.Fatalf("freeze running rd: %v", err)
	}
	got, _ = st.GetDagTask(ctx, "g-claim2", "rd")
	if got.Status != "outcome_unknown" {
		t.Fatalf("rd = %s, want outcome_unknown", got.Status)
	}
}
