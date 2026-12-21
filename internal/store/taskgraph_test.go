package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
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
