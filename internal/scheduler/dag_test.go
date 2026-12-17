package scheduler

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// seedDagGraph inserts an active graph with the given tasks directly —
// dispatch-action validation is covered by P2-1C tests; engine tests need
// arbitrary graphs including failure injection.
func seedDagGraph(t *testing.T, st *store.Store, threadID, graphID, coordID string, tasks ...store.DagTask) {
	t.Helper()
	ctx := context.Background()
	g := store.TaskGraph{ID: graphID, ThreadID: threadID, CoordinatorAgentID: coordID, Status: "active"}
	for i := range tasks {
		tasks[i].GraphID = graphID
		tasks[i].ThreadID = threadID
		if tasks[i].Status == "" {
			tasks[i].Status = "pending"
		}
		if tasks[i].Deps == "" {
			tasks[i].Deps = "[]"
		}
		if tasks[i].Access == "" {
			tasks[i].Access = "write"
		}
	}
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatalf("seed graph: %v", err)
	}
}

func dagTask(id, agentID, agentName, access, goal string, deps ...string) store.DagTask {
	return store.DagTask{
		ID:        id,
		Goal:      goal,
		AgentID:   agentID,
		AgentName: agentName,
		Access:    access,
		Deps:      marshalDeps(deps),
	}
}

func waitDagTerminal(t *testing.T, st *store.Store, graphID string) store.TaskGraph {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < 400; i++ {
		g, err := st.GetTaskGraph(ctx, graphID)
		if err != nil {
			t.Fatalf("get graph: %v", err)
		}
		if g.Status != "active" {
			return g
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("graph %s still active after timeout", graphID)
	return store.TaskGraph{}
}

func graphTasks(t *testing.T, st *store.Store, graphID string) map[string]store.DagTask {
	t.Helper()
	_, tasks, err := st.GetTaskGraphWithTasks(context.Background(), graphID)
	if err != nil {
		t.Fatalf("tasks: %v", err)
	}
	out := make(map[string]store.DagTask, len(tasks))
	for _, task := range tasks {
		out[task.ID] = task
	}
	return out
}

// overlapHandler blocks each turn until `want` turns are concurrently
// inside the handler (or a timeout), proving real parallelism.
func overlapHandler(want int) runtime.MockHandler {
	var mu sync.Mutex
	inside := 0
	release := make(chan struct{})
	var once sync.Once
	return func(ctx context.Context, agent store.Agent, th store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		inside++
		if inside >= want {
			once.Do(func() { close(release) })
		}
		mu.Unlock()
		select {
		case <-release:
		case <-time.After(3 * time.Second):
		case <-ctx.Done():
			return "", ctx.Err()
		}
		return "result-" + agent.Name + "\n```action\n{\"action\":\"report\"}\n```", nil
	}
}

func TestDagEngineParallelReadTasks(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(overlapHandler(2))
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	// planner + reviewer are both plan-mode (read access).
	seedDagGraph(t, st, "th-1", "g-par", "planner",
		dagTask("t1", "planner", "规划者", "read", "分析A"),
		dagTask("t2", "reviewer", "审查者", "read", "分析B"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-par")

	g := waitDagTerminal(t, st, "g-par")
	if g.Status != "done" {
		t.Fatalf("graph status = %q summary=%q", g.Status, g.Summary)
	}
	tasks := graphTasks(t, st, "g-par")
	for _, id := range []string{"t1", "t2"} {
		if tasks[id].Status != "succeeded" {
			t.Fatalf("task %s = %s err=%s", id, tasks[id].Status, tasks[id].Error)
		}
		if tasks[id].RunID == "" || tasks[id].StartedAt == 0 || tasks[id].FinishedAt == 0 {
			t.Fatalf("task %s missing run/timing: %+v", id, tasks[id])
		}
	}
	// The overlap handler only releases when 2 turns are inside at once —
	// reaching 'done' proves real concurrency.

	// Aggregation: a system message was posted and the coordinator chain ran.
	waitIdle(t, sched, "th-1")
	msgs, err := st.ListMessagesSince(ctx, "th-1", 0, "")
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, m := range msgs {
		if m.AuthorType == "system" && strings.Contains(m.Content, "任务图") {
			found = true
		}
	}
	if !found {
		t.Fatal("expected aggregation system message")
	}
}

func TestDagEngineDependencyOrder(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var order []string
	handler := func(_ context.Context, agent store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		order = append(order, agent.Name)
		mu.Unlock()
		return "ok-" + agent.Name + "\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	// t2 (reviewer, read) depends on t1 (planner, read).
	seedDagGraph(t, st, "th-1", "g-dep", "planner",
		dagTask("t1", "planner", "规划者", "read", "第一步"),
		dagTask("t2", "reviewer", "审查者", "read", "第二步", "t1"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-dep")
	waitDagTerminal(t, st, "g-dep")
	waitIdle(t, sched, "th-1")

	t1 := graphTasks(t, st, "g-dep")["t1"]
	t2 := graphTasks(t, st, "g-dep")["t2"]
	if t1.Status != "succeeded" || t2.Status != "succeeded" {
		t.Fatalf("statuses = %s/%s", t1.Status, t2.Status)
	}
	// Dependent started only after dependency finished.
	if !(t2.StartedAt >= t1.FinishedAt) {
		t.Fatalf("t2 started %d before t1 finished %d", t2.StartedAt, t1.FinishedAt)
	}
	// Dependent's prompt carried the dependency result.
	_, _, _, turns := rt.snapshot()
	var sawDep bool
	for _, tc := range turns {
		if strings.Contains(tc.prompt, "result-") || strings.Contains(tc.prompt, "前置任务") {
			sawDep = true
		}
	}
	if !sawDep {
		t.Fatal("expected dependency results in task prompt")
	}
}

func TestDagEngineWriteExcludesAll(t *testing.T) {
	ctx := context.Background()
	// Gate: writer and reader must never be inside the handler together.
	var mu sync.Mutex
	inside := map[string]int{}
	var violations []string
	handler := func(ctx context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		inside[agent.ID]++
		if len(inside) > 1 {
			violations = append(violations, fmt.Sprintf("%v", inside))
		}
		mu.Unlock()
		// Hold the turn briefly so overlap would be observable.
		select {
		case <-time.After(30 * time.Millisecond):
		case <-ctx.Done():
		}
		mu.Lock()
		inside[agent.ID]--
		if inside[agent.ID] == 0 {
			delete(inside, agent.ID)
		}
		mu.Unlock()
		return "done\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	// executor = accept-edits -> write; planner = plan -> read.
	seedDagGraph(t, st, "th-1", "g-rw", "planner",
		dagTask("w", "executor", "执行者", "write", "写任务"),
		dagTask("r", "planner", "规划者", "read", "读任务"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-rw")
	g := waitDagTerminal(t, st, "g-rw")
	waitIdle(t, sched, "th-1")
	if g.Status != "done" {
		t.Fatalf("graph = %q %q", g.Status, g.Summary)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(violations) > 0 {
		t.Fatalf("read/write overlap detected: %v", violations)
	}
}

func TestDagEngineFailureSkipsDependents(t *testing.T) {
	ctx := context.Background()
	handler := func(_ context.Context, agent store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "executor" {
			return "", fmt.Errorf("boom")
		}
		return "ok\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	// a(executor,write) fails -> b(dep a) skipped; c(reviewer,read) independent succeeds.
	seedDagGraph(t, st, "th-1", "g-fail", "planner",
		dagTask("a", "executor", "执行者", "write", "会失败"),
		dagTask("b", "reviewer", "审查者", "read", "依赖a", "a"),
		dagTask("c", "planner", "规划者", "read", "独立任务"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-fail")
	g := waitDagTerminal(t, st, "g-fail")
	waitIdle(t, sched, "th-1")
	if g.Status != "failed" {
		t.Fatalf("graph = %q", g.Status)
	}
	tasks := graphTasks(t, st, "g-fail")
	if tasks["a"].Status != "failed" {
		t.Fatalf("a = %s", tasks["a"].Status)
	}
	if tasks["b"].Status != "skipped" {
		t.Fatalf("b = %s (dep-blocked should skip)", tasks["b"].Status)
	}
	if tasks["c"].Status != "succeeded" {
		t.Fatalf("c = %s (independent branch should complete)", tasks["c"].Status)
	}
}

func TestDagEngineSingleSlotSerializes(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	inside := 0
	maxInside := 0
	handler := func(ctx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		inside++
		if inside > maxInside {
			maxInside = inside
		}
		mu.Unlock()
		select {
		case <-time.After(40 * time.Millisecond):
		case <-ctx.Done():
		}
		mu.Lock()
		inside--
		mu.Unlock()
		return "ok\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	// max_concurrent_runs stays 1 (seeded default).
	seedDagGraph(t, st, "th-1", "g-slot", "planner",
		dagTask("a", "planner", "规划者", "read", "任务A"),
		dagTask("b", "reviewer", "审查者", "read", "任务B"),
		dagTask("c", "planner", "规划者", "read", "任务C"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-slot")
	g := waitDagTerminal(t, st, "g-slot")
	waitIdle(t, sched, "th-1")
	if g.Status != "done" {
		t.Fatalf("graph = %q %q", g.Status, g.Summary)
	}
	mu.Lock()
	defer mu.Unlock()
	if maxInside != 1 {
		t.Fatalf("single slot should serialize, maxInside=%d", maxInside)
	}
}

func TestDagEngineSameAgentSessionIsolation(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(reportHandler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	// Two concurrent tasks for the SAME agent must not share a session.
	// Coordinator is executor so planner's only turns are the two tasks.
	seedDagGraph(t, st, "th-1", "g-sess", "executor",
		dagTask("a", "planner", "规划者", "read", "任务A"),
		dagTask("b", "planner", "规划者", "read", "任务B"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-sess")
	g := waitDagTerminal(t, st, "g-sess")
	waitIdle(t, sched, "th-1")
	if g.Status != "done" {
		t.Fatalf("graph = %q", g.Status)
	}

	// Two distinct scoped session rows exist.
	sa, err := st.GetSession(ctx, "planner", "th-1::dag:g-sess:a")
	if err != nil || sa.RuntimeSessionID == "" {
		t.Fatalf("session a: %+v err=%v", sa, err)
	}
	sb, err := st.GetSession(ctx, "planner", "th-1::dag:g-sess:b")
	if err != nil || sb.RuntimeSessionID == "" {
		t.Fatalf("session b: %+v err=%v", sb, err)
	}
	if sa.RuntimeSessionID == sb.RuntimeSessionID {
		t.Fatal("same-agent tasks shared a runtime session")
	}
	// The parent thread session must remain untouched by task turns.
	if _, err := st.GetSession(ctx, "planner", "th-1"); err == nil {
		t.Fatal("task turns must not write the parent thread session")
	}
}

func TestDagEngineStopCancelsGraph(t *testing.T) {
	ctx := context.Background()
	handler := func(ctx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		select {
		case <-time.After(10 * time.Second):
			return "late", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	seedDagGraph(t, st, "th-1", "g-stop", "planner",
		dagTask("a", "planner", "规划者", "read", "长任务"),
		dagTask("b", "reviewer", "审查者", "read", "依赖a", "a"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-stop")
	// Wait until the task is actually running, then stop.
	for i := 0; i < 200; i++ {
		task, _ := st.GetDagTask(ctx, "g-stop", "a")
		if task.Status == "running" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !sched.StopThread(ctx, "th-1") {
		t.Fatal("StopThread returned false")
	}
	g := waitDagTerminal(t, st, "g-stop")
	if g.Status != "cancelled" {
		t.Fatalf("graph = %q", g.Status)
	}
	tasks := graphTasks(t, st, "g-stop")
	for _, id := range []string{"a", "b"} {
		if tasks[id].Status == "running" || tasks[id].Status == "pending" || tasks[id].Status == "ready" {
			t.Fatalf("task %s still %s after stop", id, tasks[id].Status)
		}
	}
}

func TestDagRecoveryCancelsActiveGraphs(t *testing.T) {
	ctx := context.Background()
	st, _, _ := setupContextLayerTest(t, newRecRuntime(reportHandler))
	seedDagGraph(t, st, "th-1", "g-rec", "planner",
		dagTask("a", "planner", "规划者", "read", "任务"),
	)
	// Simulate a task that was mid-flight at crash.
	if _, err := st.ListDagTasks(ctx, "g-rec"); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkDagTaskReady(ctx, "g-rec", "a"); err != nil {
		t.Fatal(err)
	}
	if err := st.StartDagTask(ctx, "g-rec", "a", "run-x"); err != nil {
		t.Fatal(err)
	}

	res, err := st.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.InterruptedTaskGraphs != 1 {
		t.Fatalf("interrupted graphs = %d", res.InterruptedTaskGraphs)
	}
	g, err := st.GetTaskGraph(ctx, "g-rec")
	if err != nil {
		t.Fatal(err)
	}
	if g.Status != "cancelled" {
		t.Fatalf("graph = %q", g.Status)
	}
	task, err := st.GetDagTask(ctx, "g-rec", "a")
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != "cancelled" || task.Error != "daemon restarted" {
		t.Fatalf("task = %+v", task)
	}
}

// dispatchOnceHandler returns a dispatch action on the first serial turn
// and a report action afterwards; task turns (prompt contains 子任务)
// always report.
func dispatchOnceHandler(dispatchJSON string) runtime.MockHandler {
	var mu sync.Mutex
	dispatched := false
	return func(_ context.Context, agent store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		if strings.Contains(prompt, "子任务") {
			return "task-" + agent.Name + " done\n```action\n{\"action\":\"report\"}\n```", nil
		}
		mu.Lock()
		first := !dispatched
		dispatched = true
		mu.Unlock()
		if first {
			return "已拆解任务图。\n```action\n" + dispatchJSON + "\n```", nil
		}
		return "已汇总。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
	}
}

func TestDispatchActionEndToEnd(t *testing.T) {
	ctx := context.Background()
	dispatchJSON := `{"action":"dispatch","summary":"两路并行","dispatch":{"tasks":[{"id":"a","agent":"规划者","goal":"分析任务","deps":[]},{"id":"b","agent":"审查者","goal":"审查方案","deps":["a"]}]}}`
	rt := newRecRuntime(dispatchOnceHandler(dispatchJSON))
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 请拆解并派发任务", "m-dag-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	// The dispatch turn ended the chain; the engine then ran the graph and
	// the coordinator (规划者) got the aggregation turn.
	graphs, err := st.ListTaskGraphs(ctx, "th-1", 10)
	if err != nil || len(graphs) != 1 {
		t.Fatalf("graphs = %+v err=%v", graphs, err)
	}
	g := graphs[0]
	if g.CoordinatorAgentID != "planner" {
		t.Fatalf("coordinator = %q", g.CoordinatorAgentID)
	}
	waitDagTerminal(t, st, g.ID)
	waitIdle(t, sched, "th-1")

	gg, err := st.GetTaskGraph(ctx, g.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gg.Status != "done" {
		t.Fatalf("graph = %q summary=%q", gg.Status, gg.Summary)
	}
	tasks := graphTasks(t, st, g.ID)
	if tasks["a"].Status != "succeeded" || tasks["b"].Status != "succeeded" {
		t.Fatalf("tasks = %s/%s", tasks["a"].Status, tasks["b"].Status)
	}
	// Dependency ordering held end-to-end.
	if !(tasks["b"].StartedAt >= tasks["a"].FinishedAt) {
		t.Fatalf("b started %d before a finished %d", tasks["b"].StartedAt, tasks["a"].FinishedAt)
	}
	// Aggregation reached the thread and the coordinator resumed.
	msgs, err := st.ListMessagesSince(ctx, "th-1", 0, "")
	if err != nil {
		t.Fatal(err)
	}
	var sawAgg bool
	for _, m := range msgs {
		if m.AuthorType == "system" && strings.Contains(m.Content, "任务图") {
			sawAgg = true
		}
	}
	if !sawAgg {
		t.Fatal("missing aggregation message")
	}
}

func TestDispatchActionRejectedWholesale(t *testing.T) {
	ctx := context.Background()
	// Cycle a<->b plus an unknown agent: the whole graph must be rejected
	// before anything persists or runs.
	dispatchJSON := `{"action":"dispatch","dispatch":{"tasks":[{"id":"a","agent":"规划者","goal":"g","deps":["b"]},{"id":"b","agent":"不存在","goal":"g","deps":["a"]}]}}`
	rt := newRecRuntime(dispatchOnceHandler(dispatchJSON))
	st, sched, _ := setupContextLayerTest(t, rt)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 派发任务", "m-dag-bad"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	graphs, err := st.ListTaskGraphs(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(graphs) != 0 {
		t.Fatalf("invalid graph persisted: %+v", graphs)
	}
	// Rejection surfaced as a system message.
	msgs, err := st.ListMessagesSince(ctx, "th-1", 0, "")
	if err != nil {
		t.Fatal(err)
	}
	var sawReject bool
	for _, m := range msgs {
		if m.AuthorType == "system" && strings.Contains(m.Content, "派发被拒绝") {
			sawReject = true
		}
	}
	if !sawReject {
		t.Fatal("missing rejection system message")
	}
}

func TestDispatchActionWriteAgentClassifiedMutuallyExclusive(t *testing.T) {
	ctx := context.Background()
	// 执行者 is accept-edits -> write class even though the task looks
	// read-only; it must not overlap the parallel readers.
	dispatchJSON := `{"action":"dispatch","dispatch":{"tasks":[{"id":"w","agent":"执行者","goal":"改代码"},{"id":"r1","agent":"规划者","goal":"读A"},{"id":"r2","agent":"审查者","goal":"读B"}]}}`
	handler := func(ctx context.Context, agent store.Agent, th store.Thread, _, prompt string, onEvent func(runtime.Event)) (string, error) {
		if strings.Contains(prompt, "子任务") {
			time.Sleep(30 * time.Millisecond)
			return "task done\n```action\n{\"action\":\"report\"}\n```", nil
		}
		return dispatchOnceHandler(dispatchJSON)(ctx, agent, th, "", prompt, onEvent)
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 派发", "m-dag-rw"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	graphs, _ := st.ListTaskGraphs(ctx, "th-1", 10)
	if len(graphs) != 1 {
		t.Fatalf("graphs = %d", len(graphs))
	}
	waitDagTerminal(t, st, graphs[0].ID)
	waitIdle(t, sched, "th-1")
	tasks := graphTasks(t, st, graphs[0].ID)
	if tasks["w"].Access != "write" || tasks["r1"].Access != "read" || tasks["r2"].Access != "read" {
		t.Fatalf("access classes = %s/%s/%s", tasks["w"].Access, tasks["r1"].Access, tasks["r2"].Access)
	}
	for _, id := range []string{"w", "r1", "r2"} {
		if tasks[id].Status != "succeeded" {
			t.Fatalf("task %s = %s err=%s", id, tasks[id].Status, tasks[id].Error)
		}
	}
}

// TestDagEngineParallelSpeedup runs the SAME 4-task graph twice: once with
// max_concurrent_runs=4 (parallel) and once with =1 (serial degradation).
// The parallel wall time must be clearly lower — the deterministic gate
// makes overlap measurable rather than timing-noise.
func TestDagEngineParallelSpeedup(t *testing.T) {
	ctx := context.Background()
	const taskSleep = 120 * time.Millisecond
	handler := func(ctx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		select {
		case <-time.After(taskSleep):
		case <-ctx.Done():
			return "", ctx.Err()
		}
		return "ok\n```action\n{\"action\":\"report\"}\n```", nil
	}

	run := func(t *testing.T, slots string, graphID string) time.Duration {
		t.Helper()
		rt := newRecRuntime(handler)
		st, sched, _ := setupContextLayerTest(t, rt)
		if err := st.SetSetting(ctx, "max_concurrent_runs", slots); err != nil {
			t.Fatal(err)
		}
		seedDagGraph(t, st, "th-1", graphID, "executor",
			dagTask("a", "planner", "规划者", "read", "任务A"),
			dagTask("b", "reviewer", "审查者", "read", "任务B"),
			dagTask("c", "planner", "规划者", "read", "任务C"),
			dagTask("d", "reviewer", "审查者", "read", "任务D"),
		)
		start := time.Now()
		sched.launchTaskGraph(ctx, "th-1", graphID)
		g := waitDagTerminal(t, st, graphID)
		if g.Status != "done" {
			t.Fatalf("graph %s = %q", graphID, g.Status)
		}
		return time.Since(start)
	}

	serial := run(t, "1", "g-serial")
	parallel := run(t, "4", "g-parallel")
	t.Logf("DAGBENCH serial=%v parallel=%v speedup=%.1fx", serial, parallel, float64(serial)/float64(parallel))
	// 4 tasks x 120ms: serial ~= 480ms+, parallel ~= 120-250ms. Require a
	// comfortable margin so CI jitter cannot flake the assertion.
	if parallel*2 >= serial {
		t.Fatalf("parallel (%v) not meaningfully faster than serial (%v)", parallel, serial)
	}
}

// --- P2-2A: scheduling protection -------------------------------------

// TestDagEngineTurnMetaAndBudget proves task turns carry real run
// identity through TurnMeta (RunID + parent ThreadID for approval
// routing) while the runtime-facing session stays scope-isolated, and
// that every task turn is counted exactly once against the thread
// budget via atomic reservation.
func TestDagEngineTurnMetaAndBudget(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var metas []runtime.TurnMeta
	var scopedThreadIDs []string
	handler := func(ctx context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		metas = append(metas, runtime.TurnMetaFromContext(ctx))
		scopedThreadIDs = append(scopedThreadIDs, th.ID)
		mu.Unlock()
		return "ok\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	seedDagGraph(t, st, "th-1", "g-meta", "planner",
		dagTask("t1", "planner", "规划者", "read", "分析A"),
		dagTask("t2", "reviewer", "审查者", "read", "分析B"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-meta")
	g := waitDagTerminal(t, st, "g-meta")
	if g.Status != "done" {
		t.Fatalf("graph = %q summary=%q", g.Status, g.Summary)
	}

	mu.Lock()
	defer mu.Unlock()
	// The coordinator's aggregation turn also runs with TurnMeta; keep
	// only task-scoped turns (runtime-facing thread carries ::dag:).
	var taskMetas []runtime.TurnMeta
	var taskScoped []string
	for i, m := range metas {
		if strings.Contains(scopedThreadIDs[i], "::dag:") {
			taskMetas = append(taskMetas, m)
			taskScoped = append(taskScoped, scopedThreadIDs[i])
		}
	}
	if len(taskMetas) != 2 {
		t.Fatalf("expected 2 task turns, got %d", len(taskMetas))
	}
	for i, m := range taskMetas {
		if m.RunID == "" {
			t.Fatalf("meta[%d] missing RunID", i)
		}
		// Approvals must route to the REAL parent thread, not the
		// scope-derived session identity.
		if m.ThreadID != "th-1" {
			t.Fatalf("meta[%d].ThreadID = %q, want th-1", i, m.ThreadID)
		}
		if !strings.Contains(taskScoped[i], "::dag:g-meta:") {
			t.Fatalf("runtime-facing thread = %q, want dag scope", taskScoped[i])
		}
	}
	// Each task's persisted RunID matches a TurnMeta RunID.
	tasks := graphTasks(t, st, "g-meta")
	seen := map[string]bool{}
	for _, m := range taskMetas {
		seen[m.RunID] = true
	}
	for id, task := range tasks {
		if task.RunID == "" || !seen[task.RunID] {
			t.Fatalf("task %s RunID %q not delivered via TurnMeta", id, task.RunID)
		}
	}
	// Both task turns counted (the coordinator's aggregation turn adds
	// its own serial-path turn on top).
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed < 2 {
		t.Fatalf("TurnsUsed = %d, want >= 2 task turns", th.TurnsUsed)
	}
}

// TestDagEngineBudgetAtomic verifies the atomic reservation: with a
// budget of 1 and two parallel tasks, exactly one turn may run — the
// loser fails cleanly and the budget is never exceeded.
func TestDagEngineBudgetAtomic(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return "ok\n```action\n{\"action\":\"report\"}\n```", nil
	})
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "turn_budget", "1"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	seedDagGraph(t, st, "th-1", "g-budget", "planner",
		dagTask("t1", "planner", "规划者", "read", "任务A"),
		dagTask("t2", "reviewer", "审查者", "read", "任务B"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-budget")
	g := waitDagTerminal(t, st, "g-budget")

	tasks := graphTasks(t, st, "g-budget")
	var succeeded, failedBudget int
	for _, task := range tasks {
		switch task.Status {
		case "succeeded":
			succeeded++
		case "failed":
			if strings.Contains(task.Error, "budget exhausted") {
				failedBudget++
			}
		}
	}
	if succeeded != 1 || failedBudget != 1 {
		t.Fatalf("statuses: succeeded=%d budget-failed=%d graph=%q", succeeded, failedBudget, g.Status)
	}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 1 {
		t.Fatalf("TurnsUsed = %d, want exactly 1 (never exceed budget)", th.TurnsUsed)
	}
}

// TestDagEngineOutcomeUnknownFreezesThread verifies that a task turn
// whose remote outcome is unconfirmed does NOT degrade into a normal
// failure: the thread is frozen as outcome_unknown, the run row records
// outcome_unknown for !retry/!confirm handling, the graph is cancelled,
// and no aggregation/coordinator turn auto-continues.
func TestDagEngineOutcomeUnknownFreezesThread(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return "", runtime.ErrOutcomeUnknown
	})
	st, sched, _ := setupContextLayerTest(t, rt)
	fm, _ := sched.getMessenger().(*fakeMessenger)
	if fm == nil {
		t.Fatal("expected fakeMessenger")
	}
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	seedDagGraph(t, st, "th-1", "g-unknown", "planner",
		dagTask("t1", "planner", "规划者", "read", "任务A"),
		dagTask("t2", "reviewer", "审查者", "read", "任务B"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-unknown")
	g := waitDagTerminal(t, st, "g-unknown")

	if g.Status != "cancelled" {
		t.Fatalf("graph = %q, want cancelled (no auto-continue)", g.Status)
	}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread status = %q, want outcome_unknown", th.Status)
	}
	// The failed task records the unknown outcome distinctly.
	tasks := graphTasks(t, st, "g-unknown")
	foundUnknown := false
	for _, task := range tasks {
		if strings.Contains(task.Error, "outcome_unknown") {
			foundUnknown = true
		}
	}
	if !foundUnknown {
		t.Fatal("expected a task error mentioning outcome_unknown")
	}
	// The run row is discoverable by LatestUnknownOutcomeRun so the
	// human can !retry/!confirm through the standard mechanism.
	if _, err := st.LatestUnknownOutcomeRun(ctx, "th-1"); err != nil {
		t.Fatalf("LatestUnknownOutcomeRun: %v", err)
	}
	// No aggregation system message was persisted — nothing resumed the chain.
	msgs, err := st.ListThreadMessages(ctx, "th-1", 50)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range msgs {
		if strings.Contains(m.Content, "任务图「") {
			t.Fatalf("unexpected aggregation message persisted: %q", m.Content)
		}
	}
	if !fm.hasSystem("outcome_unknown") {
		t.Fatal("expected Discord system notice about outcome_unknown")
	}
	waitIdle(t, sched, "th-1")
}

// TestDagTaskPromptInheritsThreadContext verifies tasks see the
// thread's durable context: channel memory, active batch constraints,
// and the latest human instruction — inlined because task sessions are
// one-shot with no dynamic-layer history.
func TestDagTaskPromptInheritsThreadContext(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var prompts []string
	handler := func(_ context.Context, agent store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		prompts = append(prompts, prompt)
		mu.Unlock()
		return "done\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, wsMgr := setupContextLayerTest(t, rt)

	if err := wsMgr.AppendChannelMemory("ch-1", "约束：不要修改 vendor/ 目录", workspace.DefaultMemoryMax); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThreadBatch(ctx, store.ThreadBatch{
		ID: "batch-ctx", ThreadID: "th-1", Goal: "批次目标XYZ", OwnerAgentID: "planner",
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "human", AuthorID: "u1", Kind: "speech",
		Content: "请用中文回复",
	}); err != nil {
		t.Fatal(err)
	}

	seedDagGraph(t, st, "th-1", "g-ctx", "planner",
		dagTask("t1", "planner", "规划者", "read", "分析现状"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-ctx")
	g := waitDagTerminal(t, st, "g-ctx")
	if g.Status != "done" {
		t.Fatalf("graph = %q", g.Status)
	}
	mu.Lock()
	defer mu.Unlock()
	// The coordinator's aggregation turn also runs; pick the task prompt.
	var p string
	for _, pr := range prompts {
		if strings.Contains(pr, "子任务") {
			p = pr
		}
	}
	if p == "" {
		t.Fatalf("no task prompt captured: %v", prompts)
	}
	for _, want := range []string{"vendor/", "批次目标XYZ", "请用中文回复", "分析现状"} {
		if !strings.Contains(p, want) {
			t.Fatalf("task prompt missing %q:\n%s", want, p)
		}
	}
}

// TestDagEngineWriteTaskWorktree verifies a write task runs inside a
// managed git worktree: the task row records base SHA/branch/path, the
// turn's file change is committed on the generated branch, artifacts
// are persisted, and the clean worktree is released while the branch
// survives for integration.
func TestDagEngineWriteTaskWorktree(t *testing.T) {
	ctx := context.Background()
	// Real git repo as the thread workspace.
	repo := t.TempDir()
	git := func(args ...string) string {
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-b", "main")
	git("config", "user.email", "test@test")
	git("config", "user.name", "test")
	if err := os.WriteFile(filepath.Join(repo, "a.txt"), []byte("base\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	git("add", "-A")
	git("commit", "-m", "init")
	baseSHA := git("rev-parse", "HEAD")

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		// The runtime-facing thread carries the TASK worktree path.
		if err := os.WriteFile(filepath.Join(th.WorkspacePath, "task-"+agent.ID+".txt"), []byte("work\n"), 0o644); err != nil {
			return "", err
		}
		return "wrote file\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-git", ChannelID: "ch-1", Title: "git", WorkspacePath: repo, WorkspaceType: "dir",
		Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}
	seedDagGraph(t, st, "th-git", "g-wt", "executor",
		dagTask("w1", "executor", "执行者", "write", "写一个文件"),
	)
	sched.launchTaskGraph(ctx, "th-git", "g-wt")
	g := waitDagTerminal(t, st, "g-wt")
	if g.Status != "done" {
		t.Fatalf("graph = %q summary=%q", g.Status, g.Summary)
	}

	task := graphTasks(t, st, "g-wt")["w1"]
	if task.Status != "succeeded" {
		t.Fatalf("task = %s err=%s", task.Status, task.Error)
	}
	if task.BaseSHA != baseSHA {
		t.Fatalf("base_sha = %q, want %q", task.BaseSHA, baseSHA)
	}
	if !strings.HasPrefix(task.TaskBranch, "dag-") || task.WorkspacePath == "" {
		t.Fatalf("missing branch/path: %+v", task)
	}
	if task.ResultSHA == "" || task.ResultSHA == baseSHA {
		t.Fatalf("result_sha = %q", task.ResultSHA)
	}
	if task.IntegrationStatus != "integrated" {
		t.Fatalf("integration_status = %q", task.IntegrationStatus)
	}
	// Branch exists in the repo with the task commit.
	if out := git("rev-parse", "--verify", task.TaskBranch); out != task.ResultSHA {
		t.Fatalf("branch %s = %q, want %q", task.TaskBranch, out, task.ResultSHA)
	}
	if out := git("show", task.TaskBranch+":task-executor.txt"); strings.TrimSpace(out) != "work" {
		t.Fatalf("branch content = %q", out)
	}
	// Clean committed worktree was released.
	if _, err := os.Stat(task.WorkspacePath); !os.IsNotExist(err) {
		t.Fatalf("worktree not released: %v", err)
	}
	// Parent fast-forwarded to the integrated result containing the file.
	if head := git("rev-parse", "HEAD"); head == baseSHA {
		t.Fatal("parent HEAD did not advance after integration")
	}
	if out := git("show", "HEAD:task-executor.txt"); strings.TrimSpace(out) != "work" {
		t.Fatalf("parent content = %q", out)
	}
	waitIdle(t, sched, "th-git")
}

// gitRepoForDagTest builds a real git repo and returns it plus a runner.
func gitRepoForDagTest(t *testing.T) (string, func(args ...string) string) {
	t.Helper()
	repo := t.TempDir()
	git := func(args ...string) string {
		cmd := exec.Command("git", args...)
		cmd.Dir = repo
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-b", "main")
	git("config", "user.email", "test@test")
	git("config", "user.name", "test")
	if err := os.WriteFile(filepath.Join(repo, "seed.txt"), []byte("seed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	git("add", "-A")
	git("commit", "-m", "init")
	return repo, git
}

func seedGitThread(t *testing.T, st *store.Store, repo string) {
	t.Helper()
	if err := st.CreateThread(context.Background(), store.Thread{
		ID: "th-git2", ChannelID: "ch-1", Title: "git", WorkspacePath: repo, WorkspaceType: "dir",
		Status: "open", TurnBudget: 50,
	}); err != nil {
		t.Fatal(err)
	}
}

// TestDagEngineDependentWriteSeesArtifacts proves dependency artifact
// passing: t2's worktree starts with t1's committed change already
// merged in, so the dependent agent builds on real files — not just
// text summaries.
func TestDagEngineDependentWriteSeesArtifacts(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		if strings.Contains(prompt, "追加") {
			// Dependent task: t1's artifact must already be in the tree.
			b, err := os.ReadFile(filepath.Join(th.WorkspacePath, "dep.txt"))
			if err != nil || !strings.Contains(string(b), "alpha") {
				return "", fmt.Errorf("dependency artifact missing: %v %q", err, b)
			}
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "dep.txt"), []byte("alpha+beta\n"), 0o644); err != nil {
				return "", err
			}
			return "extended\n```action\n{\"action\":\"report\"}\n```", nil
		}
		if err := os.WriteFile(filepath.Join(th.WorkspacePath, "dep.txt"), []byte("alpha\n"), 0o644); err != nil {
			return "", err
		}
		return "created\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	seedGitThread(t, st, repo)
	seedDagGraph(t, st, "th-git2", "g-depwt", "executor",
		dagTask("t1", "executor", "执行者", "write", "创建 dep.txt 写 alpha"),
		dagTask("t2", "executor", "执行者", "write", "追加：把 dep.txt 改成 alpha+beta", "t1"),
	)
	sched.launchTaskGraph(ctx, "th-git2", "g-depwt")
	g := waitDagTerminal(t, st, "g-depwt")
	if g.Status != "done" {
		tasks := graphTasks(t, st, "g-depwt")
		t.Fatalf("graph = %q t1=%s(%s) t2=%s(%s)", g.Status,
			tasks["t1"].Status, tasks["t1"].Error, tasks["t2"].Status, tasks["t2"].Error)
	}
	tasks := graphTasks(t, st, "g-depwt")
	if tasks["t2"].ResultSHA == "" {
		t.Fatal("t2 missing result sha")
	}
	// t2's branch contains t1's change on top of base.
	cmd := exec.Command("git", "show", tasks["t2"].TaskBranch+":dep.txt")
	cmd.Dir = repo
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "alpha+beta") {
		t.Fatalf("t2 branch dep.txt = %q err=%v", out, err)
	}
	// t2 started strictly after t1 finished.
	if !(tasks["t2"].StartedAt >= tasks["t1"].FinishedAt) {
		t.Fatal("dependent did not wait for dependency")
	}
	// Integration fast-forwarded the parent to the merged result.
	if head := git("rev-parse", "HEAD"); head == baseSHA {
		t.Fatal("parent HEAD did not advance after integration")
	}
	if out := git("show", "HEAD:dep.txt"); !strings.Contains(out, "alpha+beta") {
		t.Fatalf("parent dep.txt = %q", out)
	}
	waitIdle(t, sched, "th-git2")
}

// TestDagEngineParallelWritesIsolated proves independent write tasks now
// run in parallel inside their own worktrees — the old graph-wide wsMu
// write exclusion no longer serializes them.
func TestDagEngineParallelWritesIsolated(t *testing.T) {
	ctx := context.Background()
	repo, _ := gitRepoForDagTest(t)

	handler := overlapHandler(2) // releases only when 2 turns overlap
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	seedGitThread(t, st, repo)
	seedDagGraph(t, st, "th-git2", "g-pwt", "executor",
		dagTask("w1", "executor", "执行者", "write", "任务A"),
		dagTask("w2", "executor", "执行者", "write", "任务B"),
	)
	sched.launchTaskGraph(ctx, "th-git2", "g-pwt")
	g := waitDagTerminal(t, st, "g-pwt")
	if g.Status != "done" {
		t.Fatalf("graph = %q (writes should overlap in worktrees)", g.Status)
	}
	tasks := graphTasks(t, st, "g-pwt")
	if tasks["w1"].TaskBranch == "" || tasks["w2"].TaskBranch == "" ||
		tasks["w1"].TaskBranch == tasks["w2"].TaskBranch {
		t.Fatalf("expected distinct task branches: %+v / %+v", tasks["w1"], tasks["w2"])
	}
	if tasks["w1"].WorkspacePath == tasks["w2"].WorkspacePath {
		t.Fatal("write tasks shared a workspace path")
	}
	waitIdle(t, sched, "th-git2")
}

// TestDagEngineIntegrationMergesAndUpdatesParent verifies the full P2-2D
// flow: two parallel write tasks on different files merge cleanly in
// topo order, channel verification passes (none configured), and the
// parent workspace fast-forwards to the integrated result.
func TestDagEngineIntegrationMergesAndUpdatesParent(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		name := "x"
		if strings.Contains(prompt, "文件B") {
			name = "b.txt"
		} else {
			name = "a.txt"
		}
		if err := os.WriteFile(filepath.Join(th.WorkspacePath, name), []byte("content-"+name+"\n"), 0o644); err != nil {
			return "", err
		}
		return "done\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	seedGitThread(t, st, repo)
	seedDagGraph(t, st, "th-git2", "g-int", "executor",
		dagTask("i1", "executor", "执行者", "write", "创建文件A"),
		dagTask("i2", "executor", "执行者", "write", "创建文件B"),
	)
	sched.launchTaskGraph(ctx, "th-git2", "g-int")
	g := waitDagTerminal(t, st, "g-int")
	if g.Status != "done" {
		tasks := graphTasks(t, st, "g-int")
		t.Fatalf("graph = %q i1=%s(%s) i2=%s(%s)", g.Status,
			tasks["i1"].Status, tasks["i1"].Error, tasks["i2"].Status, tasks["i2"].Error)
	}
	tasks := graphTasks(t, st, "g-int")
	for _, id := range []string{"i1", "i2"} {
		if tasks[id].IntegrationStatus != "integrated" {
			t.Fatalf("task %s integration = %q", id, tasks[id].IntegrationStatus)
		}
	}
	// Parent fast-forwarded: HEAD moved past base and contains both files.
	head := git("rev-parse", "HEAD")
	if head == baseSHA {
		t.Fatal("parent HEAD did not advance after integration")
	}
	for _, f := range []string{"a.txt", "b.txt"} {
		cmd := exec.Command("git", "show", "HEAD:"+f)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("parent missing %s: %v %s", f, err, out)
		}
	}
	waitIdle(t, sched, "th-git2")
}

// TestDagEngineIntegrationConflictPreserves verifies a same-file
// conflict stops auto-integration: parent untouched, worktree+branches
// preserved, tasks marked conflict, conflict fed into the summary.
func TestDagEngineIntegrationConflictPreserves(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		content := "version-A\n"
		if strings.Contains(prompt, "版本B") {
			content = "version-B\n"
		}
		if err := os.WriteFile(filepath.Join(th.WorkspacePath, "same.txt"), []byte(content), 0o644); err != nil {
			return "", err
		}
		return "done\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	seedGitThread(t, st, repo)
	seedDagGraph(t, st, "th-git2", "g-conf", "executor",
		dagTask("c1", "executor", "执行者", "write", "写 same.txt 版本A"),
		dagTask("c2", "executor", "执行者", "write", "写 same.txt 版本B"),
	)
	sched.launchTaskGraph(ctx, "th-git2", "g-conf")
	g := waitDagTerminal(t, st, "g-conf")
	if g.Status != "done" {
		t.Fatalf("graph = %q", g.Status)
	}
	tasks := graphTasks(t, st, "g-conf")
	for _, id := range []string{"c1", "c2"} {
		if tasks[id].IntegrationStatus != "conflict" {
			t.Fatalf("task %s integration = %q, want conflict", id, tasks[id].IntegrationStatus)
		}
	}
	if !strings.Contains(g.Summary, "冲突") || !strings.Contains(g.Summary, "same.txt") {
		t.Fatalf("summary missing conflict info: %q", g.Summary)
	}
	// Parent untouched.
	if head := git("rev-parse", "HEAD"); head != baseSHA {
		t.Fatalf("parent HEAD moved despite conflict: %q", head)
	}
	// Task branches preserved for humans.
	for _, id := range []string{"c1", "c2"} {
		git("rev-parse", "--verify", tasks[id].TaskBranch)
	}
	waitIdle(t, sched, "th-git2")
}

// TestDagEngineIntegrationVerifyGate verifies channel verification runs
// on the merged tree and blocks the parent update on failure.
func TestDagEngineIntegrationVerifyGate(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if err := os.WriteFile(filepath.Join(th.WorkspacePath, "v.txt"), []byte("v\n"), 0o644); err != nil {
			return "", err
		}
		return "done\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	// Enable a failing verify task.
	channel, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	channel.VerifyTasks = []store.VerifyTask{
		{Name: "must-pass", Command: "exit 1", Enabled: true, Required: true},
	}
	if err := st.UpdateChannel(ctx, channel); err != nil {
		t.Fatal(err)
	}
	seedGitThread(t, st, repo)
	seedDagGraph(t, st, "th-git2", "g-ver", "executor",
		dagTask("v1", "executor", "执行者", "write", "写文件"),
	)
	sched.launchTaskGraph(ctx, "th-git2", "g-ver")
	g := waitDagTerminal(t, st, "g-ver")
	if g.Status != "done" {
		t.Fatalf("graph = %q", g.Status)
	}
	task := graphTasks(t, st, "g-ver")["v1"]
	if task.IntegrationStatus != "verify_failed" {
		t.Fatalf("integration = %q, want verify_failed", task.IntegrationStatus)
	}
	if !strings.Contains(g.Summary, "验证失败") {
		t.Fatalf("summary missing verify failure: %q", g.Summary)
	}
	if head := git("rev-parse", "HEAD"); head != baseSHA {
		t.Fatalf("parent HEAD moved despite verify failure: %q", head)
	}
	waitIdle(t, sched, "th-git2")
}

// TestDagEngineParallelWriteSpeedup compares wall-clock time for four
// independent write tasks under max_concurrent_runs=1 (serialized by
// the node slot) vs 4 (parallel worktrees). Writes touch distinct files
// so merges stay trivial; the work is the file write + fixed sleep.
func TestDagEngineParallelWriteSpeedup(t *testing.T) {
	ctx := context.Background()
	const taskSleep = 120 * time.Millisecond

	handler := func(ctx context.Context, agent store.Agent, th store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		// Extract task marker from the goal and write a distinct file.
		var name string
		for _, c := range []string{"w1", "w2", "w3", "w4"} {
			if strings.Contains(prompt, "文件"+c) {
				name = c + ".txt"
			}
		}
		if name == "" {
			name = "out.txt"
		}
		if err := os.WriteFile(filepath.Join(th.WorkspacePath, name), []byte("x\n"), 0o644); err != nil {
			return "", err
		}
		select {
		case <-time.After(taskSleep):
		case <-ctx.Done():
			return "", ctx.Err()
		}
		return "done\n```action\n{\"action\":\"report\"}\n```", nil
	}

	run := func(t *testing.T, slots, threadID, graphID string) time.Duration {
		t.Helper()
		repo, _ := gitRepoForDagTest(t)
		rt := newRecRuntime(handler)
		st, sched, _ := setupContextLayerTest(t, rt)
		if err := st.SetSetting(ctx, "max_concurrent_runs", slots); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateThread(ctx, store.Thread{
			ID: threadID, ChannelID: "ch-1", Title: "git", WorkspacePath: repo, WorkspaceType: "dir",
			Status: "open", TurnBudget: 50,
		}); err != nil {
			t.Fatal(err)
		}
		seedDagGraph(t, st, threadID, graphID, "executor",
			dagTask("w1", "executor", "执行者", "write", "创建文件w1"),
			dagTask("w2", "executor", "执行者", "write", "创建文件w2"),
			dagTask("w3", "executor", "执行者", "write", "创建文件w3"),
			dagTask("w4", "executor", "执行者", "write", "创建文件w4"),
		)
		start := time.Now()
		sched.launchTaskGraph(ctx, threadID, graphID)
		g := waitDagTerminal(t, st, graphID)
		if g.Status != "done" {
			tasks := graphTasks(t, st, graphID)
			for id, task := range tasks {
				if task.Status != "succeeded" {
					t.Fatalf("task %s = %s err=%s", id, task.Status, task.Error)
				}
			}
			t.Fatalf("graph = %q", g.Status)
		}
		return time.Since(start)
	}

	serial := run(t, "1", "th-ws", "g-ws-serial")
	parallel := run(t, "4", "th-wp", "g-ws-parallel")
	t.Logf("WRITEBENCH serial=%v parallel=%v speedup=%.1fx", serial, parallel, float64(serial)/float64(parallel))
	if parallel*2 >= serial {
		t.Fatalf("parallel writes (%v) not meaningfully faster than serial (%v)", parallel, serial)
	}
}
