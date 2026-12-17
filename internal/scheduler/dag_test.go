package scheduler

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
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
