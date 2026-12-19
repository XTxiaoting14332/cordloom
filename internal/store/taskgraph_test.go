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
