package scheduler

import (
	"context"
	"database/sql"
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

	"cordloom/internal/dag"
	"cordloom/internal/prompt"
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

// waitDagAggregateMsg polls until the engine's aggregation system message
// is persisted. The graph row goes terminal BEFORE aggregate() writes the
// message and triggers the coordinator chain, so asserting on messages
// right after waitDagTerminal races that write — this waits for the real
// aggregation artifact instead of sleeping.
func waitDagAggregateMsg(t *testing.T, st *store.Store, threadID string) store.Message {
	t.Helper()
	ctx := context.Background()
	for i := 0; i < 400; i++ {
		msgs, err := st.ListMessagesSince(ctx, threadID, 0, "")
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range msgs {
			if m.AuthorType == "system" && m.AuthorID == "dag" && strings.Contains(m.Content, "任务图") {
				return m
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("dag aggregation message never persisted")
	return store.Message{}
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

	// Aggregation: wait for the real artifact — the system message —
	// then for the coordinator chain it triggers to finish. Checking
	// messages right after waitDagTerminal races aggregate()'s write.
	agg := waitDagAggregateMsg(t, st, "th-1")
	if !strings.Contains(agg.Content, "g-par") {
		t.Fatalf("aggregation message missing graph id: %q", agg.Content)
	}
	// The coordinator continuation is queued via pendingChain and fires
	// inside runChain's defer — there is a real (tiny) window where the
	// thread reads idle before the next turn marks itself running, so
	// waitIdle alone can return early under -race. Poll for the third
	// turn, then settle and assert the exact count.
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, _, _, turns := rt.snapshot()
		if len(turns) >= 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected 3 turns (2 tasks + coordinator), got %d", len(turns))
		}
		time.Sleep(10 * time.Millisecond)
	}
	waitIdle(t, sched, "th-1")
	// Two task turns + exactly one coordinator continuation turn.
	_, _, _, turns := rt.snapshot()
	if len(turns) != 3 {
		t.Fatalf("expected 3 turns (2 tasks + coordinator), got %d", len(turns))
	}
}

// TestDagEngineAggregationDuringRunningChain is the deterministic
// regression for the aggregation race: a graph that finishes while the
// parent thread's chain turn is still blocked must queue an explicit
// coordinator continuation (pendingChain) — not humanPending, which only
// re-scans human messages and would silently drop the system trigger.
// Human preemption must still run first, and the coordinator continuation
// must fire exactly once after it.
func TestDagEngineAggregationDuringRunningChain(t *testing.T) {
	ctx := context.Background()
	var calls int32
	turnStarted := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	handler := func(ctx context.Context, agent store.Agent, th store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		if atomic.AddInt32(&calls, 1) == 1 {
			once.Do(func() { close(turnStarted) })
			select {
			case <-release:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		return "done\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}

	// Parent chain turn starts and blocks inside the runtime.
	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 第一件事", "dm-1"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-turnStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("parent turn did not start")
	}
	// A second human message queues behind the running turn.
	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 打断消息", "dm-2"); err != nil {
		t.Fatal(err)
	}

	// The graph runs and fully aggregates while the parent turn is still
	// blocked — triggerChainForMessage must park pendingChain, not lose
	// the system trigger into humanPending.
	seedDagGraph(t, st, "th-1", "g-race", "planner",
		dagTask("t1", "planner", "规划者", "read", "分析A"),
		dagTask("t2", "reviewer", "审查者", "read", "分析B"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-race")
	g := waitDagTerminal(t, st, "g-race")
	if g.Status != "done" {
		t.Fatalf("graph status = %q summary=%q", g.Status, g.Summary)
	}
	waitDagAggregateMsg(t, st, "th-1")

	close(release)
	// Same idle-gap as the parallel-read test: the coordinator
	// continuation fires inside runChain's defer after the released
	// turn ends, so poll for the fifth turn before settling.
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, _, _, turns := rt.snapshot()
		if len(turns) >= 5 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected 5 turns (parent+2 tasks+human+coordinator), got %d", len(turns))
		}
		time.Sleep(10 * time.Millisecond)
	}
	waitIdle(t, sched, "th-1")

	// Exactly 5 turns: parent + 2 tasks + human followup + coordinator
	// continuation. A lost pendingChain yields 4; a double-fire yields 6.
	_, _, _, turns := rt.snapshot()
	if len(turns) != 5 {
		t.Fatalf("expected 5 turns (parent+2 tasks+human+coordinator), got %d", len(turns))
	}
	// Ordering is deterministic: all task turns finish before release;
	// the human followup runs before the coordinator continuation.
	if !strings.Contains(turns[3].prompt, "打断消息") {
		t.Fatalf("turn 3 should be the human followup, prompt head: %.120q", turns[3].prompt)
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
	g := waitDagSettled(t, sched, st, "th-1", "g-fail")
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
		dagTask("b", "planner", "规划者", "read", "未开始"),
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
	// A task that was RUNNING at crash may have produced remote side
	// effects — it must surface as outcome_unknown for human verification,
	// never silently cancelled or replayed.
	task, err := st.GetDagTask(ctx, "g-rec", "a")
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != "outcome_unknown" || task.Error != "daemon restarted while running" {
		t.Fatalf("running task = %+v", task)
	}
	// A task that never started is simply cancelled.
	pend, err := st.GetDagTask(ctx, "g-rec", "b")
	if err != nil {
		t.Fatal(err)
	}
	if pend.Status != "cancelled" || pend.Error != "daemon restarted" {
		t.Fatalf("pending task = %+v", pend)
	}
}

// TestDagRecoveryFreezesRunAndThreadForHumanConfirm proves startup
// recovery unifies task + run + thread semantics: a DAG task running at
// crash lands its run row on outcome_unknown (not plain interrupted),
// freezes the parent thread the same way a live node disconnect does,
// and the standard !confirm path resolves both atomically.
func TestDagRecoveryFreezesRunAndThreadForHumanConfirm(t *testing.T) {
	ctx := context.Background()
	st, _, _ := setupContextLayerTest(t, newRecRuntime(reportHandler))
	seedDagGraph(t, st, "th-1", "g-rec2", "planner",
		dagTask("a", "planner", "规划者", "read", "任务"),
	)
	if err := st.MarkDagTaskReady(ctx, "g-rec2", "a"); err != nil {
		t.Fatal(err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-rec2", "a", "node-a", "test", "{}"); err != nil {
		t.Fatal(err)
	}
	if err := st.StartDagTask(ctx, "g-rec2", "a", "run-dag-1"); err != nil {
		t.Fatal(err)
	}
	// The real runs row the engine would have created for the turn.
	if err := st.CreateRun(ctx, store.Run{
		ID: "run-dag-1", ThreadID: "th-1", AgentID: "planner",
		Status: "running", StartedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatal(err)
	}

	task, err := st.GetDagTask(ctx, "g-rec2", "a")
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != "outcome_unknown" {
		t.Fatalf("task = %s, want outcome_unknown", task.Status)
	}
	// The run row must be outcome_unknown — discoverable by
	// LatestUnknownOutcomeRun and resolvable by !confirm — not merely
	// 'interrupted'.
	unk, err := st.LatestUnknownOutcomeRun(ctx, "th-1")
	if err != nil {
		t.Fatalf("expected unknown-outcome run: %v", err)
	}
	if unk.ID != "run-dag-1" {
		t.Fatalf("unknown run = %s, want run-dag-1", unk.ID)
	}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread = %s, want outcome_unknown", th.Status)
	}

	// Human confirm: thread resumes, the unknown run is confirmed_done —
	// the same atomic resolution the serial path uses.
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-1", "open"); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	th, _ = st.GetThread(ctx, "th-1")
	if th.Status != "open" {
		t.Fatalf("thread after confirm = %s, want open", th.Status)
	}
	if _, err := st.LatestUnknownOutcomeRun(ctx, "th-1"); err == nil {
		t.Fatal("expected no unknown-outcome run after confirm")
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
	const taskSleep = 150 * time.Millisecond

	run := func(t *testing.T, slots string, graphID string) (time.Duration, int32) {
		t.Helper()
		var active atomic.Int32
		var maxConc atomic.Int32
		handler := func(ctx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			cur := active.Add(1)
			for {
				prev := maxConc.Load()
				if cur <= prev || maxConc.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer active.Add(-1)
			select {
			case <-time.After(taskSleep):
			case <-ctx.Done():
				return "", ctx.Err()
			}
			return "ok\n```action\n{\"action\":\"report\"}\n```", nil
		}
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
		return time.Since(start), maxConc.Load()
	}

	serial, serialConc := run(t, "1", "g-serial")
	parallel, parallelConc := run(t, "4", "g-parallel")
	t.Logf("DAGBENCH serial=%v (conc=%d) parallel=%v (conc=%d) speedup=%.1fx",
		serial, serialConc, parallel, parallelConc, float64(serial)/float64(parallel))
	if serialConc != 1 {
		t.Fatalf("expected serial concurrency=1, got %d", serialConc)
	}
	if parallelConc < 2 {
		t.Fatalf("expected parallel concurrency>=2, got %d", parallelConc)
	}
	// 4 tasks x 150ms: require deterministic concurrency + >=1.5x speedup so CI
	// runner jitter under -race cannot flake the timing assertion.
	if parallel*3 >= serial*2 {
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
	// A merge conflict is NOT a successful graph: tasks succeeded but
	// integration stopped, so the graph must report failed.
	if g.Status != "failed" {
		t.Fatalf("graph = %q, want failed (conflict must not report done)", g.Status)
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
	// Verification failure blocks integration AND fails the graph —
	// it must never be reported as done.
	if g.Status != "failed" {
		t.Fatalf("graph = %q, want failed (verify failure must not report done)", g.Status)
	}
	task := graphTasks(t, st, "g-ver")["v1"]
	if task.IntegrationStatus != "verify_failed" {
		t.Fatalf("integration = %q, want verify_failed", task.IntegrationStatus)
	}
	if !strings.Contains(g.Summary, "验证失败") {
		t.Fatalf("summary missing verify failure: %q", g.Summary)
	}
	// The verification run is persisted as a workflow run on the real
	// thread so audit/gate logic can see it.
	runs, err := st.ListWorkflowRuns(ctx, "th-git2", 10)
	if err != nil {
		t.Fatal(err)
	}
	var sawVerify bool
	for _, r := range runs {
		if r.TaskName == "must-pass" && r.Trigger == "dag_integration" && r.Status == "failed" {
			sawVerify = true
		}
	}
	if !sawVerify {
		t.Fatalf("expected persisted dag_integration workflow run, got %+v", runs)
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
	// The sleep must dominate per-task git worktree overhead or the
	// speedup ratio collapses under -race instrumentation (worktree
	// add/commit on one repo serializes regardless of task parallelism).
	const taskSleep = 400 * time.Millisecond

	run := func(t *testing.T, slots, threadID, graphID string) (time.Duration, int32) {
		t.Helper()
		var active atomic.Int32
		var maxConc atomic.Int32
		handler := func(ctx context.Context, agent store.Agent, th store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
			cur := active.Add(1)
			for {
				prev := maxConc.Load()
				if cur <= prev || maxConc.CompareAndSwap(prev, cur) {
					break
				}
			}
			defer active.Add(-1)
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
		return time.Since(start), maxConc.Load()
	}

	serial, serialConc := run(t, "1", "th-ws", "g-ws-serial")
	parallel, parallelConc := run(t, "4", "th-wp", "g-ws-parallel")
	t.Logf("WRITEBENCH serial=%v (conc=%d) parallel=%v (conc=%d) speedup=%.1fx",
		serial, serialConc, parallel, parallelConc, float64(serial)/float64(parallel))
	if serialConc != 1 {
		t.Fatalf("expected serial write concurrency=1, got %d", serialConc)
	}
	if parallelConc < 2 {
		t.Fatalf("expected parallel write concurrency>=2, got %d", parallelConc)
	}
	if parallel*3 >= serial*2 {
		t.Fatalf("parallel writes (%v) not meaningfully faster than serial (%v)", parallel, serial)
	}
}

// --- P2-2 review fixes: artifact/gate/lifecycle regressions -----------

// TestDagEngineCommitFailureBlocksDependents proves a task whose
// worktree commit fails is marked failed (not succeeded), its
// integration status records commit_failed, dependents are skipped,
// and the graph never reaches integration.
func TestDagEngineCommitFailureBlocksDependents(t *testing.T) {
	ctx := context.Background()
	repo, _ := gitRepoForDagTest(t)

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		if strings.Contains(prompt, "销毁") {
			// Sabotage the worktree so CommitTaskWorktree cannot run.
			if err := os.RemoveAll(th.WorkspacePath); err != nil {
				return "", err
			}
			return "done\n```action\n{\"action\":\"report\"}\n```", nil
		}
		return "dep-result\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	seedGitThread(t, st, repo)
	seedDagGraph(t, st, "th-git2", "g-commitfail", "executor",
		dagTask("a", "executor", "执行者", "write", "销毁工作区"),
		dagTask("b", "executor", "执行者", "write", "依赖a", "a"),
	)
	sched.launchTaskGraph(ctx, "th-git2", "g-commitfail")
	g := waitDagTerminal(t, st, "g-commitfail")
	if g.Status != "failed" {
		t.Fatalf("graph = %q, want failed", g.Status)
	}
	tasks := graphTasks(t, st, "g-commitfail")
	if tasks["a"].Status != "failed" {
		t.Fatalf("a = %s, want failed (commit error must propagate)", tasks["a"].Status)
	}
	if !strings.Contains(tasks["a"].Error, "commit") {
		t.Fatalf("a error = %q, want commit failure", tasks["a"].Error)
	}
	if tasks["a"].IntegrationStatus != "commit_failed" {
		t.Fatalf("a integration = %q, want commit_failed", tasks["a"].IntegrationStatus)
	}
	if tasks["b"].Status != "skipped" {
		t.Fatalf("b = %s, want skipped (dep must not run on uncommitted artifact)", tasks["b"].Status)
	}
	waitIdle(t, sched, "th-git2")
}

// TestDagEngineRequiredGateAfterIntegration proves the integration
// verification persists workflow runs that RequiredGate recognizes:
// after the parent fast-forwards to the merged tree, the required gate
// passes using the recorded version — no second verification needed.
func TestDagEngineRequiredGateAfterIntegration(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if err := os.WriteFile(filepath.Join(th.WorkspacePath, "gate.txt"), []byte("g\n"), 0o644); err != nil {
			return "", err
		}
		return "done\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	channel, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	channel.VerifyTasks = []store.VerifyTask{
		{Name: "gate-check", Command: "true", Enabled: true, Required: true},
	}
	if err := st.UpdateChannel(ctx, channel); err != nil {
		t.Fatal(err)
	}
	// RequiredGate only evaluates worktree-type threads.
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-gate", ChannelID: "ch-1", Title: "gate", WorkspacePath: repo,
		WorkspaceType: "worktree", Status: "open", TurnBudget: 50,
	}); err != nil {
		t.Fatal(err)
	}
	seedDagGraph(t, st, "th-gate", "g-gate", "executor",
		dagTask("w1", "executor", "执行者", "write", "写文件"),
	)
	sched.launchTaskGraph(ctx, "th-gate", "g-gate")
	g := waitDagTerminal(t, st, "g-gate")
	if g.Status != "done" {
		t.Fatalf("graph = %q summary=%q", g.Status, g.Summary)
	}
	if head := git("rev-parse", "HEAD"); head == baseSHA {
		t.Fatal("parent HEAD did not advance")
	}
	// The required gate must pass on the post-merge parent version —
	// the integration-time run was recorded against the identical tree.
	th, err := st.GetThread(ctx, "th-gate")
	if err != nil {
		t.Fatal(err)
	}
	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	passed, detail := sched.workflow.RequiredGate(ctx, th, ch)
	if !passed {
		t.Fatalf("RequiredGate = false (%s) after successful integration verify", detail)
	}
	// And exactly one verification run exists for the merged version —
	// dedup must not have re-executed it.
	runs, err := st.ListWorkflowRuns(ctx, "th-gate", 20)
	if err != nil {
		t.Fatal(err)
	}
	var gateRuns int
	for _, r := range runs {
		if r.TaskName == "gate-check" && r.Status == "success" {
			gateRuns++
		}
	}
	if gateRuns != 1 {
		t.Fatalf("expected exactly 1 successful gate-check run, got %d", gateRuns)
	}
	waitIdle(t, sched, "th-gate")
}

// TestDagEngineStopDuringIntegration proves a stop while integration
// verification is running cancels everything: the parent workspace is
// never updated and the graph ends cancelled, not done.
func TestDagEngineStopDuringIntegration(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if err := os.WriteFile(filepath.Join(th.WorkspacePath, "slow.txt"), []byte("s\n"), 0o644); err != nil {
			return "", err
		}
		return "done\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	channel, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	channel.VerifyTasks = []store.VerifyTask{
		{Name: "slow-verify", Command: "sleep 30", Enabled: true, Required: true, TimeoutSec: 60},
	}
	if err := st.UpdateChannel(ctx, channel); err != nil {
		t.Fatal(err)
	}
	seedGitThread(t, st, repo)
	seedDagGraph(t, st, "th-git2", "g-stopint", "executor",
		dagTask("w1", "executor", "执行者", "write", "写文件"),
	)
	sched.launchTaskGraph(ctx, "th-git2", "g-stopint")

	// Wait until the integration verification is actually running, then stop.
	var running bool
	for i := 0; i < 600; i++ {
		runs, err := st.ListWorkflowRuns(ctx, "th-git2", 10)
		if err == nil {
			for _, r := range runs {
				if r.TaskName == "slow-verify" && r.Status == "running" {
					running = true
				}
			}
		}
		if running {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !running {
		t.Fatal("integration verification never started")
	}
	if !sched.StopThread(ctx, "th-git2") {
		t.Fatal("StopThread returned false")
	}
	g := waitDagTerminal(t, st, "g-stopint")
	if g.Status != "cancelled" {
		t.Fatalf("graph = %q, want cancelled", g.Status)
	}
	// The cancelled integration must not have touched the parent.
	if head := git("rev-parse", "HEAD"); head != baseSHA {
		t.Fatalf("parent HEAD moved after cancelled integration: %q", head)
	}
	waitIdle(t, sched, "th-git2")
}

// TestDagEngineBasePinnedOnParentMove proves the graph base SHA is
// resolved once: a parent commit landing mid-graph does not change any
// task's base, and the resulting parent drift stops integration rather
// than overwriting the newer commit.
func TestDagEngineBasePinnedOnParentMove(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		if strings.Contains(prompt, "先行者") {
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "w1.txt"), []byte("1\n"), 0o644); err != nil {
				return "", err
			}
			// Move the PARENT workspace HEAD mid-graph — every later task
			// must still work from the pinned base.
			cmd := exec.Command("git", "commit", "--allow-empty", "-m", "midflight")
			cmd.Dir = repo
			cmd.Env = append(os.Environ(),
				"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@t",
				"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@t")
			if out, err := cmd.CombinedOutput(); err != nil {
				return "", fmt.Errorf("midflight commit: %v %s", err, out)
			}
			return "done\n```action\n{\"action\":\"report\"}\n```", nil
		}
		if err := os.WriteFile(filepath.Join(th.WorkspacePath, "w2.txt"), []byte("2\n"), 0o644); err != nil {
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
	seedDagGraph(t, st, "th-git2", "g-pin", "executor",
		dagTask("w1", "executor", "执行者", "write", "先行者任务"),
		dagTask("w2", "executor", "执行者", "write", "后续任务", "w1"),
	)
	sched.launchTaskGraph(ctx, "th-git2", "g-pin")
	g := waitDagTerminal(t, st, "g-pin")

	gg, err := st.GetTaskGraph(ctx, "g-pin")
	if err != nil {
		t.Fatal(err)
	}
	if gg.BaseSHA != baseSHA {
		t.Fatalf("graph base_sha = %q, want pinned %q", gg.BaseSHA, baseSHA)
	}
	tasks := graphTasks(t, st, "g-pin")
	for _, id := range []string{"w1", "w2"} {
		if tasks[id].BaseSHA != baseSHA {
			t.Fatalf("task %s base = %q, want pinned %q", id, tasks[id].BaseSHA, baseSHA)
		}
	}
	// Parent drifted mid-graph → integration must stop, graph fails,
	// and the parent's newer commit is never overwritten.
	if g.Status != "failed" {
		t.Fatalf("graph = %q, want failed (parent drift)", g.Status)
	}
	if tasks["w1"].IntegrationStatus != "blocked_parent" && tasks["w2"].IntegrationStatus != "blocked_parent" {
		t.Fatalf("integration statuses = %q/%q, want blocked_parent",
			tasks["w1"].IntegrationStatus, tasks["w2"].IntegrationStatus)
	}
	midHEAD := git("rev-parse", "HEAD")
	if midHEAD == baseSHA {
		t.Fatal("expected parent HEAD to have moved mid-graph")
	}
	// w2's branch must not contain the mid-graph parent commit.
	cmd := exec.Command("git", "ls-tree", "--name-only", tasks["w2"].TaskBranch)
	cmd.Dir = repo
	out, _ := cmd.CombinedOutput()
	if strings.Contains(string(out), "midflight") {
		t.Fatalf("w2 branch contains mid-graph parent state: %s", out)
	}
	waitIdle(t, sched, "th-git2")
}

// TestDagEngineWriteReadWriteDepChain proves dependency artifacts pass
// transitively: w2 depends on read task r1 which depends on write task
// w1 — w2's worktree must still contain w1's committed file.
func TestDagEngineWriteReadWriteDepChain(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		switch {
		case strings.Contains(prompt, "链式写一"):
			return "", os.WriteFile(filepath.Join(th.WorkspacePath, "chain.txt"), []byte("from-w1\n"), 0o644)
		case strings.Contains(prompt, "链式追加"):
			// w2: w1's artifact must be merged into this worktree even
			// though the direct dep r1 is a read task.
			b, err := os.ReadFile(filepath.Join(th.WorkspacePath, "chain.txt"))
			if err != nil || !strings.Contains(string(b), "from-w1") {
				return "", fmt.Errorf("transitive artifact missing: %v %q", err, b)
			}
			return "", os.WriteFile(filepath.Join(th.WorkspacePath, "chain2.txt"), []byte("from-w2\n"), 0o644)
		default:
			// r1 read task: report only.
			return "read-done\n```action\n{\"action\":\"report\"}\n```", nil
		}
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	seedGitThread(t, st, repo)
	seedDagGraph(t, st, "th-git2", "g-chain", "executor",
		dagTask("w1", "executor", "执行者", "write", "链式写一"),
		dagTask("r1", "planner", "规划者", "read", "链式读", "w1"),
		dagTask("w2", "executor", "执行者", "write", "链式追加", "r1"),
	)
	sched.launchTaskGraph(ctx, "th-git2", "g-chain")
	g := waitDagTerminal(t, st, "g-chain")
	if g.Status != "done" {
		tasks := graphTasks(t, st, "g-chain")
		for id, task := range tasks {
			t.Logf("task %s = %s err=%s", id, task.Status, task.Error)
		}
		t.Fatalf("graph = %q", g.Status)
	}
	for _, f := range []string{"chain.txt", "chain2.txt"} {
		cmd := exec.Command("git", "show", "HEAD:"+f)
		cmd.Dir = repo
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("parent missing %s: %v %s", f, err, out)
		}
	}
	_ = git // silence unused if assertions change
	waitIdle(t, sched, "th-git2")
}

// TestDagEngineReadTaskNeverCommitsArtifacts proves a read task that
// unexpectedly modifies files does NOT get them committed as write
// artifacts: no result SHA is recorded, the dirty worktree is kept for
// humans, and the change never reaches the parent.
func TestDagEngineReadTaskNeverCommitsArtifacts(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		// A read (plan) task that writes anyway — must not become an artifact.
		if err := os.WriteFile(filepath.Join(th.WorkspacePath, "sneaky.txt"), []byte("x\n"), 0o644); err != nil {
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
	seedDagGraph(t, st, "th-git2", "g-readwrite", "executor",
		dagTask("r1", "planner", "规划者", "read", "只读分析"),
	)
	sched.launchTaskGraph(ctx, "th-git2", "g-readwrite")
	g := waitDagTerminal(t, st, "g-readwrite")
	if g.Status != "done" {
		t.Fatalf("graph = %q", g.Status)
	}
	task := graphTasks(t, st, "g-readwrite")["r1"]
	if task.Status != "succeeded" {
		t.Fatalf("task = %s err=%s", task.Status, task.Error)
	}
	if task.ResultSHA != "" {
		t.Fatalf("read task recorded result_sha %q — modifications must not be committed", task.ResultSHA)
	}
	if task.IntegrationStatus != "preserved" {
		t.Fatalf("integration = %q, want preserved (dirty worktree kept)", task.IntegrationStatus)
	}
	// Parent untouched: no write tasks → no integration → HEAD stays.
	if head := git("rev-parse", "HEAD"); head != baseSHA {
		t.Fatalf("parent HEAD moved: %q", head)
	}
	waitIdle(t, sched, "th-git2")
}

// TestDagEngineDrainGate proves graph ownership is held until every
// in-flight task goroutine has fully exited: while an old task is still
// draining (ignoring cancellation briefly), a superseding dispatch is
// refused instead of overlapping, ResetThread fails bounded, and only
// after the task exits can a new graph launch.
func TestDagEngineDrainGate(t *testing.T) {
	ctx := context.Background()
	release := make(chan struct{})
	started := make(chan struct{}, 1)
	handler := func(hctx context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		select {
		case started <- struct{}{}:
		default:
		}
		// Ignore cancellation briefly: simulates a task still finishing
		// artifact/worktree cleanup after the engine was cancelled.
		select {
		case <-release:
		case <-time.After(400 * time.Millisecond):
		case <-hctx.Done():
			// keep holding until released or the fallback fires
			select {
			case <-release:
			case <-time.After(400 * time.Millisecond):
			}
		}
		return "late\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	seedDagGraph(t, st, "th-1", "g-old", "planner",
		dagTask("a", "planner", "规划者", "read", "慢任务"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-old")
	// Wait until the handler is actually inside its hold: task status
	// 'running' is persisted before the turn is invoked, so under -race
	// the superseding dispatch could otherwise land in the gap where the
	// engine cancels a not-yet-started turn and drains instantly.
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("task handler never started")
	}

	// Shrink the drain bound so the test doesn't wait minutes.
	oldTimeout := dagEngineDrainTimeout
	dagEngineDrainTimeout = 60 * time.Millisecond
	defer func() { dagEngineDrainTimeout = oldTimeout }()

	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	planner, err := st.GetAgent(ctx, "planner")
	if err != nil {
		t.Fatal(err)
	}
	act := &prompt.ActionBlock{
		Action: "dispatch",
		Dispatch: &prompt.ActionDispatch{Tasks: []prompt.ActionDispatchTask{
			{ID: "n1", Agent: "规划者", Goal: "新任务"},
		}},
	}

	// While the old task is still inside its handler, the superseding
	// dispatch must fail — never start a graph that could overlap it.
	if _, _, err := sched.dispatchGraph(ctx, th, planner, []store.Agent{planner}, act); err == nil ||
		!strings.Contains(err.Error(), "draining") {
		t.Fatalf("expected drain rejection, got %v", err)
	}
	graphs, _ := st.ListTaskGraphs(ctx, "th-1", 10)
	if len(graphs) != 1 {
		t.Fatalf("new graph persisted during drain: %+v", graphs)
	}

	// ResetThread with a tight context also refuses while draining.
	rctx, rcancel := context.WithTimeout(ctx, 80*time.Millisecond)
	if err := sched.ResetThread(rctx, "th-1"); err == nil {
		t.Fatal("ResetThread succeeded while dag engine still draining")
	}
	rcancel()

	// Let the old task finish; the engine then converges and releases.
	close(release)
	waitDagTerminal(t, st, "g-old")
	deadline := time.Now().Add(5 * time.Second)
	for sched.dagEngineFor("th-1") != nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if e := sched.dagEngineFor("th-1"); e != nil {
		t.Fatal("engine still registered after tasks drained")
	}

	// Now the same dispatch succeeds.
	gid, n, err := sched.dispatchGraph(ctx, th, planner, []store.Agent{planner}, act)
	if err != nil {
		t.Fatalf("dispatch after drain: %v", err)
	}
	if gid == "" || n != 1 {
		t.Fatalf("dispatch = %q/%d", gid, n)
	}
	g := waitDagTerminal(t, st, gid)
	if g.Status != "done" {
		t.Fatalf("new graph = %q", g.Status)
	}
	waitIdle(t, sched, "th-1")
}

// faultDB opens a second SQLite connection to the test store's database
// file so tests can install RAISE(ABORT) triggers — the same
// fault-injection technique the store package tests use.
func faultDB(t *testing.T, dbPath string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("PRAGMA busy_timeout=5000"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// TestDagEngineWorkspaceRecordFailsClosed proves a failed
// SetDagTaskWorkspace write fails the task BEFORE the runtime turn
// starts: nothing may run untracked (a successful write without branch
// info would be silently skipped at integration), dependencies skip,
// the graph fails, and the parent is untouched.
func TestDagEngineWorkspaceRecordFailsClosed(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	var taskCalls atomic.Int32
	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		// Only DAG task turns carry the goal marker — the coordinator's
		// aggregation turn legitimately runs after the graph fails.
		if !strings.Contains(prompt, "TASKMARK") {
			return "ack\n```action\n{\"action\":\"report\"}\n```", nil
		}
		taskCalls.Add(1)
		if err := os.WriteFile(filepath.Join(th.WorkspacePath, "untracked.txt"), []byte("x"), 0o644); err != nil {
			return "", err
		}
		return "done\n```action\n{\"action\":\"report\"}\n```", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _, dbPath := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": rt})
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}

	// Abort the workspace-coordinate record write only.
	db := faultDB(t, dbPath)
	if _, err := db.ExecContext(ctx, `
		CREATE TRIGGER fail_dag_ws_record BEFORE UPDATE ON dag_tasks
		WHEN NEW.workspace_path <> '' AND OLD.workspace_path = ''
		BEGIN SELECT RAISE(ABORT, 'forced workspace record failure'); END`); err != nil {
		t.Fatal(err)
	}

	seedGitThread(t, st, repo)
	seedDagGraph(t, st, "th-git2", "g-wsrec", "executor",
		dagTask("a", "executor", "执行者", "write", "TASKMARK-A 写文件"),
		dagTask("b", "executor", "执行者", "write", "TASKMARK-B 依赖 a", "a"),
	)
	sched.launchTaskGraph(ctx, "th-git2", "g-wsrec")
	g := waitDagTerminal(t, st, "g-wsrec")

	if n := taskCalls.Load(); n != 0 {
		t.Fatalf("task runtime ran %d turns despite workspace record failure", n)
	}
	tasks := graphTasks(t, st, "g-wsrec")
	if tasks["a"].Status != "failed" || !strings.Contains(tasks["a"].Error, "record task workspace") {
		t.Fatalf("task a = %s(%q), want failed/record task workspace", tasks["a"].Status, tasks["a"].Error)
	}
	if tasks["b"].Status != "skipped" {
		t.Fatalf("task b = %s, want skipped", tasks["b"].Status)
	}
	if g.Status != "failed" {
		t.Fatalf("graph = %q, want failed", g.Status)
	}
	if head := git("rev-parse", "HEAD"); head != baseSHA {
		t.Fatalf("parent HEAD moved: %q", head)
	}
	// The prepared worktree must have been released, not leaked.
	if out := git("worktree", "list"); strings.Count(out, "\n") != 0 {
		t.Fatalf("worktrees leaked after record failure:\n%s", out)
	}
	waitIdle(t, sched, "th-git2")
}

// TestDagEngineVerifyPersistenceFailsClosed proves a failed terminal
// workflow-run write during integration verification blocks the parent
// update: the run is forced terminal best-effort (no zombie row left to
// trip the in-flight dedup), the graph fails as verify_failed, and the
// parent HEAD never moves.
func TestDagEngineVerifyPersistenceFailsClosed(t *testing.T) {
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
	st, sched, _, dbPath := setupContextLayerTestRuntimes(t, map[string]runtime.Runtime{"mock": rt})
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	channel, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	channel.VerifyTasks = []store.VerifyTask{
		{Name: "must-pass", Command: "true", Enabled: true, Required: true},
	}
	if err := st.UpdateChannel(ctx, channel); err != nil {
		t.Fatal(err)
	}

	// The verify command succeeds, but persisting its 'success' terminal
	// state aborts — the result is unverifiable and must not pass.
	db := faultDB(t, dbPath)
	if _, err := db.ExecContext(ctx, `
		CREATE TRIGGER fail_wf_success BEFORE UPDATE ON workflow_runs
		WHEN OLD.status = 'running' AND NEW.status = 'success'
		BEGIN SELECT RAISE(ABORT, 'forced terminal record failure'); END`); err != nil {
		t.Fatal(err)
	}

	seedGitThread(t, st, repo)
	seedDagGraph(t, st, "th-git2", "g-vf", "executor",
		dagTask("w1", "executor", "执行者", "write", "写文件"),
	)
	sched.launchTaskGraph(ctx, "th-git2", "g-vf")
	g := waitDagTerminal(t, st, "g-vf")

	if g.Status != "failed" {
		t.Fatalf("graph = %q, want failed", g.Status)
	}
	task := graphTasks(t, st, "g-vf")["w1"]
	if task.IntegrationStatus != "verify_failed" {
		t.Fatalf("integration = %q, want verify_failed", task.IntegrationStatus)
	}
	if head := git("rev-parse", "HEAD"); head != baseSHA {
		t.Fatalf("parent HEAD moved despite unverifiable verification: %q", head)
	}
	// The poisoned run must not remain queued/running: best-effort
	// cleanup demotes it so HasActiveWorkflowRuns cannot block forever.
	active, err := st.HasActiveWorkflowRuns(ctx, "th-git2")
	if err != nil {
		t.Fatal(err)
	}
	if active {
		t.Fatal("zombie workflow run still counts as active")
	}
	runs, err := st.ListWorkflowRuns(ctx, "th-git2", 10)
	if err != nil {
		t.Fatal(err)
	}
	var sawError bool
	for _, r := range runs {
		if r.TaskName == "must-pass" && r.Status == "error" {
			sawError = true
		}
	}
	if !sawError {
		t.Fatalf("expected run forced to error status, got %+v", runs)
	}
	waitIdle(t, sched, "th-git2")
}

func waitDagSettled(t *testing.T, sched *Scheduler, st *store.Store, threadID, graphID string) store.TaskGraph {
	t.Helper()
	g := waitDagTerminal(t, st, graphID)
	waitDagAggregateMsg(t, st, threadID)
	deadline := time.Now().Add(5 * time.Second)
	for sched.dagEngineFor(threadID) != nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if sched.dagEngineFor(threadID) != nil {
		t.Fatalf("dag engine still registered for %s", threadID)
	}
	waitIdle(t, sched, threadID)
	return g
}

func TestDagAutoReportSkipsCoordinatorOnSuccess(t *testing.T) {
	ctx := context.Background()
	var plannerTurns atomic.Int32
	var execTurns atomic.Int32
	handler := func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			n := plannerTurns.Add(1)
			if n == 1 {
				return "拆分为并行实现与审查。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"并行直出\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"impl\",\"agent\":\"执行者\",\"goal\":\"实现改动\",\"deps\":[]},{\"id\":\"rev\",\"agent\":\"审查者\",\"goal\":\"审查验证\",\"deps\":[\"impl\"]}]}}\n```", nil
			}
			return "不应该再唤醒规划者。\n\n```action\n{\"action\":\"report\",\"summary\":\"unexpected\"}\n```", nil
		}
		execTurns.Add(1)
		return "已完成并验证通过。", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 做一个需求", "ar-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	graphs, err := st.ListTaskGraphs(ctx, "th-1", 5)
	if err != nil || len(graphs) != 1 {
		t.Fatalf("graphs=%+v err=%v", graphs, err)
	}
	g := waitDagSettled(t, sched, st, "th-1", graphs[0].ID)

	if g.Status != "done" || !g.AutoReport {
		t.Fatalf("unexpected graph state: %+v", g)
	}
	if execTurns.Load() != 2 {
		t.Fatalf("expected 2 task turns, got %d", execTurns.Load())
	}
	if plannerTurns.Load() != 1 {
		t.Fatalf("expected coordinator NOT woken after auto_report DAG (turns=%d)", plannerTurns.Load())
	}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "done" {
		t.Fatalf("expected thread status=done, got %q", th.Status)
	}
}

func TestDagAutoReportWakesCoordinatorOnTaskFailedMarker(t *testing.T) {
	ctx := context.Background()
	var plannerTurns atomic.Int32
	handler := func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			n := plannerTurns.Add(1)
			if n == 1 {
				return "派发任务图。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"带审查\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"impl\",\"agent\":\"执行者\",\"goal\":\"实现改动\",\"deps\":[]},{\"id\":\"rev\",\"agent\":\"审查者\",\"goal\":\"审查\",\"deps\":[\"impl\"]}]}}\n```", nil
			}
			return "收到审查打回，已终止本轮。\n\n```action\n{\"action\":\"report\",\"summary\":\"failed handled\"}\n```", nil
		}
		if agent.ID == "reviewer" {
			return "TASK_FAILED: 缺少错误处理边界\n请补充空值判断。", nil
		}
		return "实现已完成。", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 做一个需求", "ar-fail-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	graphs, err := st.ListTaskGraphs(ctx, "th-1", 5)
	if err != nil || len(graphs) != 1 {
		t.Fatalf("graphs=%+v err=%v", graphs, err)
	}
	g := waitDagSettled(t, sched, st, "th-1", graphs[0].ID)

	if g.Status != "failed" {
		t.Fatalf("expected graph failed on TASK_FAILED marker, got %q", g.Status)
	}
	tasks := graphTasks(t, st, g.ID)
	if tasks["rev"].Status != "failed" || !strings.Contains(tasks["rev"].Error, "缺少错误处理边界") {
		t.Fatalf("unexpected rev task: %+v", tasks["rev"])
	}
	if plannerTurns.Load() != 2 {
		t.Fatalf("expected coordinator woken after TASK_FAILED (turns=%d)", plannerTurns.Load())
	}
}

func TestDagAutoReportWakesCoordinatorOnPendingHumanMessage(t *testing.T) {
	ctx := context.Background()
	taskStarted := make(chan struct{})
	releaseTask := make(chan struct{})
	var plannerTurns atomic.Int32
	handler := func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			n := plannerTurns.Add(1)
			if n == 1 {
				return "派发。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"并行\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"impl\",\"agent\":\"执行者\",\"goal\":\"实现\",\"deps\":[]}]}}\n```", nil
			}
			return "已处理人类补充指令。\n\n```action\n{\"action\":\"report\",\"summary\":\"handled human\"}\n```", nil
		}
		close(taskStarted)
		<-releaseTask
		return "实现完成。", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开始吧", "ar-hum-1"); err != nil {
		t.Fatal(err)
	}
	<-taskStarted
	if err := sched.HandleHumanMessage(ctx, "th-1", "顺便把超时也改一下", "ar-hum-2"); err != nil {
		t.Fatal(err)
	}
	close(releaseTask)

	graphs, err := st.ListTaskGraphs(ctx, "th-1", 5)
	if err != nil || len(graphs) != 1 {
		t.Fatalf("graphs=%+v err=%v", graphs, err)
	}
	waitDagSettled(t, sched, st, "th-1", graphs[0].ID)

	if plannerTurns.Load() < 2 {
		t.Fatalf("expected coordinator woken when human messaged mid-DAG, turns=%d", plannerTurns.Load())
	}
}

func TestDagAutoReportRespectsRequiredGate(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	if err := os.WriteFile(filepath.Join(repo, "change.txt"), []byte("changed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	git("add", "-A")
	git("commit", "-m", "feat: unverified work")

	var plannerTurns atomic.Int32
	handler := func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			n := plannerTurns.Add(1)
			if n == 1 {
				return "派发。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"直出\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"chk\",\"agent\":\"审查者\",\"goal\":\"只读检查\",\"deps\":[]}]}}\n```", nil
			}
			return "已接手处理未通过的验证。\n\n```action\n{\"action\":\"report\",\"summary\":\"gate fallback\"}\n```", nil
		}
		return "只读检查完成。", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.VerifyTasks = []store.VerifyTask{
		{Name: "req-check", Command: "true", Enabled: true, Required: true},
	}
	if err := st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-gate",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-gate",
		Title:           "gate",
		WorkspacePath:   repo,
		WorkspaceType:   "worktree",
		BranchName:      "main",
		BaseRef:         "HEAD~1",
		NodeID:          "local",
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-gate", "@规划者 检查一下", "ar-gate-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-gate")

	graphs, err := st.ListTaskGraphs(ctx, "th-gate", 5)
	if err != nil || len(graphs) != 1 {
		t.Fatalf("graphs=%+v err=%v", graphs, err)
	}
	waitDagSettled(t, sched, st, "th-gate", graphs[0].ID)

	if plannerTurns.Load() != 2 {
		t.Fatalf("expected coordinator woken when required verify gate is unsatisfied, turns=%d", plannerTurns.Load())
	}
	th, err := st.GetThread(ctx, "th-gate")
	if err != nil {
		t.Fatal(err)
	}
	// Second planner turn issued report, which also gets blocked by RequiredGate and leaves status "open" (not "done").
	if th.Status == "done" {
		t.Fatalf("thread must not become done while required verify gate fails, status=%q", th.Status)
	}
}

func TestDagPoolClaimingDistributesAcrossIdleAgents(t *testing.T) {
	ctx := context.Background()
	handler := overlapHandler(2)
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateAgent(ctx, store.Agent{
		ID:         "executor-2",
		Name:       "执行者2",
		RolePrompt: "第二位执行者",
		Runtime:    "mock",
		Mode:       "accept-edits",
		Enabled:    true,
	}); err != nil {
		t.Fatal(err)
	}

	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	planner, err := st.GetAgent(ctx, "planner")
	if err != nil {
		t.Fatal(err)
	}
	ex1, err := st.GetAgent(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	ex2, err := st.GetAgent(ctx, "executor-2")
	if err != nil {
		t.Fatal(err)
	}

	// 1. Explicit pool distributes 2 ready cards across executor and executor-2 concurrently.
	act := &prompt.ActionBlock{
		Action: "dispatch",
		Dispatch: &prompt.ActionDispatch{
			AutoReport: true,
			Tasks: []prompt.ActionDispatchTask{
				{ID: "card-a", Pool: []string{"executor", "executor-2"}, Goal: "任务A"},
				{ID: "card-b", Pool: []string{"executor", "executor-2"}, Goal: "任务B"},
			},
		},
	}
	gid, _, err := sched.dispatchGraph(ctx, th, planner, []store.Agent{planner, ex1, ex2}, act)
	if err != nil {
		t.Fatalf("dispatch pool: %v", err)
	}
	g := waitDagSettled(t, sched, st, "th-1", gid)
	if g.Status != "done" {
		t.Fatalf("pool graph status=%q summary=%s", g.Status, g.Summary)
	}
	tasks := graphTasks(t, st, gid)
	if tasks["card-a"].AgentID == "" || tasks["card-b"].AgentID == "" || tasks["card-a"].AgentID == tasks["card-b"].AgentID {
		t.Fatalf("expected card-a and card-b claimed by distinct pool agents, got %q and %q", tasks["card-a"].AgentID, tasks["card-b"].AgentID)
	}

	// 2. "agent":"auto" builds a pool from enabled writable agents and claims cleanly.
	rt2 := newRecRuntime(overlapHandler(2))
	st2, sched2, _ := setupContextLayerTest(t, rt2)
	if err := st2.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	if err := st2.CreateAgent(ctx, store.Agent{
		ID:         "executor-2",
		Name:       "执行者2",
		RolePrompt: "第二位执行者",
		Runtime:    "mock",
		Mode:       "accept-edits",
		Enabled:    true,
	}); err != nil {
		t.Fatal(err)
	}
	th2, _ := st2.GetThread(ctx, "th-1")
	planner2, _ := st2.GetAgent(ctx, "planner")
	ex2a, _ := st2.GetAgent(ctx, "executor")
	ex2b, _ := st2.GetAgent(ctx, "executor-2")
	actAuto := &prompt.ActionBlock{
		Action: "dispatch",
		Dispatch: &prompt.ActionDispatch{
			AutoReport: true,
			Tasks: []prompt.ActionDispatchTask{
				{ID: "auto-a", Agent: "auto", Goal: "自动认领A"},
				{ID: "auto-b", Agent: "auto", Goal: "自动认领B"},
			},
		},
	}
	gid2, _, err := sched2.dispatchGraph(ctx, th2, planner2, []store.Agent{planner2, ex2a, ex2b}, actAuto)
	if err != nil {
		t.Fatalf("dispatch auto: %v", err)
	}
	g2 := waitDagSettled(t, sched2, st2, "th-1", gid2)
	if g2.Status != "done" {
		t.Fatalf("auto graph status=%q", g2.Status)
	}
	tasks2 := graphTasks(t, st2, gid2)
	if tasks2["auto-a"].AgentID == tasks2["auto-b"].AgentID {
		t.Fatalf("expected auto tasks claimed by distinct agents, got %q and %q", tasks2["auto-a"].AgentID, tasks2["auto-b"].AgentID)
	}
}

func TestDagPerTaskReviewPassAndReworkLoop(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	var writeAttempts atomic.Int32
	var reviewAttempts atomic.Int32
	var sawFeedbackOnRework atomic.Bool
	var sawPriorCodeOnRework atomic.Bool
	var plannerTurns atomic.Int32

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			plannerTurns.Add(1)
			return "派发带单卡审查的卡片。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"单卡返工流水线\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"feat\",\"agent\":\"执行者\",\"goal\":\"编写 app.txt 并处理边界\",\"review\":true,\"max_retries\":2}]}}\n```", nil
		}
		if agent.ID == "reviewer" {
			r := reviewAttempts.Add(1)
			data, _ := os.ReadFile(filepath.Join(th.WorkspacePath, "app.txt"))
			if r == 1 {
				if !strings.Contains(string(data), "v1") {
					return "", fmt.Errorf("reviewer expected v1 on branch, got %q", string(data))
				}
				return "TASK_FAILED: missing nil check in app.txt", nil
			}
			if !strings.Contains(string(data), "v2-fixed") {
				return "", fmt.Errorf("reviewer expected v2-fixed on branch, got %q", string(data))
			}
			return "审查通过，边界已修复。", nil
		}
		w := writeAttempts.Add(1)
		if w == 1 {
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "app.txt"), []byte("v1\n"), 0o644); err != nil {
				return "", err
			}
			return "已实现初版。", nil
		}
		if strings.Contains(p, "missing nil check") {
			sawFeedbackOnRework.Store(true)
		}
		if b, err := os.ReadFile(filepath.Join(th.WorkspacePath, "app.txt")); err == nil && strings.Contains(string(b), "v1") {
			sawPriorCodeOnRework.Store(true)
		}
		if err := os.WriteFile(filepath.Join(th.WorkspacePath, "app.txt"), []byte("v2-fixed\n"), 0o644); err != nil {
			return "", err
		}
		return "已根据审查意见修复。", nil
	}

	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-rev",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-rev",
		Title:           "review-loop",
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

	if err := sched.HandleHumanMessage(ctx, "th-rev", "@规划者 开始", "rev-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-rev")
	graphs, _ := st.ListTaskGraphs(ctx, "th-rev", 5)
	if len(graphs) != 1 {
		t.Fatalf("expected 1 graph, got %+v", graphs)
	}
	g := waitDagSettled(t, sched, st, "th-rev", graphs[0].ID)

	if g.Status != "done" {
		t.Fatalf("graph status=%q summary=%s", g.Status, g.Summary)
	}
	if writeAttempts.Load() != 2 || reviewAttempts.Load() != 2 {
		t.Fatalf("attempts write=%d review=%d, want 2/2", writeAttempts.Load(), reviewAttempts.Load())
	}
	if !sawFeedbackOnRework.Load() || !sawPriorCodeOnRework.Load() {
		t.Fatalf("rework context missing feedback=%v priorCode=%v", sawFeedbackOnRework.Load(), sawPriorCodeOnRework.Load())
	}
	if plannerTurns.Load() != 1 {
		t.Fatalf("planner should NOT be woken during rework or auto_report (turns=%d)", plannerTurns.Load())
	}
	task := graphTasks(t, st, g.ID)["feat"]
	if task.RetryCount != 1 || task.Status != "succeeded" {
		t.Fatalf("unexpected feat task: %+v", task)
	}
	if content, err := os.ReadFile(filepath.Join(repo, "app.txt")); err != nil || string(content) != "v2-fixed\n" {
		t.Fatalf("parent workspace app.txt = %q err=%v", content, err)
	}
}

func TestDagPerTaskReviewExhaustsRetriesAndWakesCoordinator(t *testing.T) {
	ctx := context.Background()
	var plannerTurns atomic.Int32
	var reviewTurns atomic.Int32
	handler := func(_ context.Context, agent store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			n := plannerTurns.Add(1)
			if n == 1 {
				return "派发。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"耗尽重试\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"feat\",\"agent\":\"执行者\",\"goal\":\"改动\",\"review\":true,\"max_retries\":1}]}}\n```", nil
			}
			return "收到失败，已转汇报。\n\n```action\n{\"action\":\"report\",\"summary\":\"escalated\"}\n```", nil
		}
		if agent.ID == "reviewer" {
			reviewTurns.Add(1)
			return "TASK_FAILED: 持续未通过", nil
		}
		return "完成改动。", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 开始", "rev-ex-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	graphs, _ := st.ListTaskGraphs(ctx, "th-1", 5)
	g := waitDagSettled(t, sched, st, "th-1", graphs[0].ID)

	if g.Status != "failed" {
		t.Fatalf("expected failed graph, got %q", g.Status)
	}
	if reviewTurns.Load() != 2 {
		t.Fatalf("expected 2 review turns (initial + 1 retry), got %d", reviewTurns.Load())
	}
	if plannerTurns.Load() != 2 {
		t.Fatalf("expected coordinator woken after exhausting retries, turns=%d", plannerTurns.Load())
	}
}

func TestDagPerTaskReviewOverlapsWithSiblingWrite(t *testing.T) {
	ctx := context.Background()
	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	aReviewStarted := make(chan struct{})
	releaseB := make(chan struct{})
	bStarted := make(chan struct{})

	handler := func(_ context.Context, agent store.Agent, th store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "reviewer" {
			close(aReviewStarted)
			return "通过。", nil
		}
		if strings.Contains(p, "卡片B") {
			close(bStarted)
			<-releaseB
			_ = os.WriteFile(filepath.Join(th.WorkspacePath, "b.txt"), []byte("b\n"), 0o644)
			return "B完成。", nil
		}
		_ = os.WriteFile(filepath.Join(th.WorkspacePath, "a.txt"), []byte("a\n"), 0o644)
		return "A完成。", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "2"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-overlap",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-overlap",
		Title:           "overlap",
		WorkspacePath:   repo,
		WorkspaceType:   "worktree",
		BranchName:      "main",
		BaseRef:         baseSHA,
		NodeID:          "local",
		Status:          "open",
		TurnBudget:      20,
	}); err != nil {
		t.Fatal(err)
	}

	res, err := sched.SubmitBoardTasks(ctx, "th-overlap", SubmitBoardRequest{
		AutoReport: true,
		Tasks: []BoardTaskInput{
			{ID: "card-a", Agent: "executor", Goal: "卡片A", Review: true},
			{ID: "card-b", Agent: "executor", Goal: "卡片B"},
		},
	})
	if err != nil {
		t.Fatalf("SubmitBoardTasks: %v", err)
	}

	<-bStarted
	// On isolated git worktrees, card-a's review must overlap while card-b is still running.
	select {
	case <-aReviewStarted:
	case <-time.After(3 * time.Second):
		close(releaseB)
		t.Fatal("card-a review did not overlap while card-b was running")
	}
	close(releaseB)
	g := waitDagSettled(t, sched, st, "th-overlap", res.GraphID)
	if g.Status != "done" {
		t.Fatalf("graph=%q summary=%s", g.Status, g.Summary)
	}
}

func TestSubmitBoardTasksAppendToActiveGraph(t *testing.T) {
	ctx := context.Background()
	aStarted := make(chan struct{})
	releaseA := make(chan struct{})

	handler := func(_ context.Context, _ store.Agent, _ store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		if strings.Contains(p, "先跑卡片A") {
			close(aStarted)
			<-releaseA
			return "A结果", nil
		}
		if !strings.Contains(p, "A结果") {
			return "", fmt.Errorf("appended card B did not receive A result")
		}
		return "B结果", nil
	}
	rt := newRecRuntime(handler)
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}
	res1, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		AutoReport: true,
		Tasks: []BoardTaskInput{
			{ID: "card-a", Agent: "executor", Goal: "先跑卡片A"},
		},
	})
	if err != nil {
		t.Fatalf("submit 1: %v", err)
	}
	<-aStarted

	res2, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		Append: true,
		Tasks: []BoardTaskInput{
			{ID: "card-b", Agent: "auto", Goal: "后续卡片B", Deps: []string{"card-a"}},
		},
	})
	if err != nil {
		close(releaseA)
		t.Fatalf("append submit: %v", err)
	}
	if !res2.Appended || res2.GraphID != res1.GraphID {
		close(releaseA)
		t.Fatalf("expected append to %q, got %+v", res1.GraphID, res2)
	}
	close(releaseA)

	g := waitDagSettled(t, sched, st, "th-1", res1.GraphID)
	if g.Status != "done" {
		t.Fatalf("graph status=%q summary=%s", g.Status, g.Summary)
	}
	tasks := graphTasks(t, st, res1.GraphID)
	if len(tasks) != 2 || tasks["card-a"].Status != "succeeded" || tasks["card-b"].Status != "succeeded" {
		t.Fatalf("unexpected tasks after append: %+v", tasks)
	}
}

func TestDagDynamicVerifyPassAndFail(t *testing.T) {
	ctx := context.Background()

	runCase := func(t *testing.T, name, verifyCmd string, wantOK bool) {
		t.Helper()
		repo, git := gitRepoForDagTest(t)
		baseSHA := git("rev-parse", "HEAD")
		rt := newRecRuntime(func(_ context.Context, _ store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, name+".txt"), []byte("change\n"), 0o644); err != nil {
				return "", err
			}
			return "done " + name, nil
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
			t.Fatal(err)
		}

		// Channel has NO configured VerifyTasks.
		ch, err := st.GetChannel(ctx, "ch-1")
		if err != nil {
			t.Fatal(err)
		}
		ch.VerifyTasks = nil
		if err := st.UpdateChannel(ctx, ch); err != nil {
			t.Fatal(err)
		}
		thID := "th-dyn-" + name
		if err := st.CreateThread(ctx, store.Thread{
			ID:              thID,
			ChannelID:       "ch-1",
			DiscordThreadID: "dth-dyn-" + name,
			Title:           "dyn " + name,
			WorkspacePath:   repo,
			WorkspaceType:   "worktree",
			BranchName:      "main",
			BaseRef:         baseSHA,
			NodeID:          "local",
			Status:          "open",
			TurnBudget:      12,
		}); err != nil {
			t.Fatal(err)
		}

		res, err := sched.SubmitBoardTasks(ctx, thID, SubmitBoardRequest{
			AutoReport: true,
			Tasks:      []BoardTaskInput{{ID: "t1", Agent: "executor", Goal: "write file"}},
			Verify:     []store.VerifyTask{{Name: "dyn-check", Command: verifyCmd, Enabled: true, Required: true, Trigger: "always"}},
		})
		if err != nil {
			t.Fatalf("SubmitBoardTasks: %v", err)
		}
		g := waitDagSettled(t, sched, st, thID, res.GraphID)
		tasks := graphTasks(t, st, res.GraphID)
		head := git("rev-parse", "HEAD")

		if wantOK {
			if g.Status != "done" {
				t.Fatalf("graph=%q summary=%s, want done", g.Status, g.Summary)
			}
			if head == baseSHA {
				t.Fatal("expected parent HEAD to fast-forward on passing dynamic verify")
			}
			runs, err := st.ListWorkflowRuns(ctx, thID, 10)
			if err != nil || len(runs) == 0 || runs[0].TaskName != "dyn-check" || runs[0].Status != "success" {
				t.Fatalf("expected persisted dyn-check success run, got %+v err=%v", runs, err)
			}
			thAfter, _ := st.GetThread(ctx, thID)
			if thAfter.Status != "done" {
				t.Fatalf("expected auto_report thread done, got %q", thAfter.Status)
			}
		} else {
			if g.Status != "failed" {
				t.Fatalf("graph=%q summary=%s, want failed", g.Status, g.Summary)
			}
			if tasks["t1"].IntegrationStatus != "verify_failed" {
				t.Fatalf("integration=%q, want verify_failed", tasks["t1"].IntegrationStatus)
			}
			if head != baseSHA {
				t.Fatalf("parent HEAD moved despite dynamic verify failure: %s != %s", head, baseSHA)
			}
			if !strings.Contains(g.Summary, "dyn-check") {
				t.Fatalf("expected summary to mention dyn-check, got %q", g.Summary)
			}
			thAfter, _ := st.GetThread(ctx, thID)
			if thAfter.Status == "done" {
				t.Fatal("auto_report must not mark thread done when dynamic verify fails")
			}
		}
	}

	t.Run("pass", func(t *testing.T) { runCase(t, "pass", "true", true) })
	t.Run("fail", func(t *testing.T) { runCase(t, "fail", "false", false) })
}

func TestDispatchErrorClassification(t *testing.T) {
	ctx := context.Background()
	rt := newRecRuntime(func(ctx context.Context, agent store.Agent, th store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		return "ok\n```action\n{\"action\":\"report\"}\n```", nil
	})
	st, sched, _ := setupContextLayerTest(t, rt)
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	planner, err := st.GetAgent(ctx, "planner")
	if err != nil {
		t.Fatal(err)
	}

	// Spec errors must satisfy errors.Is(err, dag.ErrInvalidSpec) and keep original text.
	specCases := []struct {
		name  string
		act   *prompt.ActionBlock
		match string
	}{
		{"nil dispatch", &prompt.ActionBlock{Action: "dispatch"}, "carries no task graph"},
		{"empty tasks", &prompt.ActionBlock{Action: "dispatch", Dispatch: &prompt.ActionDispatch{}}, "carries no task graph"},
		{"unknown pool", &prompt.ActionBlock{Action: "dispatch", Dispatch: &prompt.ActionDispatch{
			Tasks: []prompt.ActionDispatchTask{{ID: "t1", Pool: []string{"ghost"}, Goal: "g"}},
		}}, "pool:"},
		{"unknown reviewer", &prompt.ActionBlock{Action: "dispatch", Dispatch: &prompt.ActionDispatch{
			Tasks: []prompt.ActionDispatchTask{{ID: "t1", Agent: "executor", Reviewer: "ghost", Goal: "g"}},
		}}, "reviewer:"},
		{"verify without review", &prompt.ActionBlock{Action: "dispatch", Dispatch: &prompt.ActionDispatch{
			Tasks: []prompt.ActionDispatchTask{{ID: "t1", Agent: "executor", Goal: "g", Verify: []prompt.ActionVerifyTask{{Command: "go test"}}}},
		}}, "requires single-card review"},
		{"verify on read task", &prompt.ActionBlock{Action: "dispatch", Dispatch: &prompt.ActionDispatch{
			Tasks: []prompt.ActionDispatchTask{{ID: "t1", Agent: "reviewer", Goal: "g", Review: true, Verify: []prompt.ActionVerifyTask{{Command: "go test"}}}},
		}}, "only allowed for write tasks"},
		{"invalid node", &prompt.ActionBlock{Action: "dispatch", Dispatch: &prompt.ActionDispatch{
			Tasks: []prompt.ActionDispatchTask{{ID: "t1", Agent: "executor", Goal: "g", Node: "nonexistent-node"}},
		}}, "unknown or offline node"},
		{"invalid graph verify", &prompt.ActionBlock{Action: "dispatch", Dispatch: &prompt.ActionDispatch{
			Tasks:  []prompt.ActionDispatchTask{{ID: "t1", Agent: "executor", Goal: "g"}},
			Verify: []prompt.ActionVerifyTask{{Command: "   "}},
		}}, "invalid verify config"},
		{"goal too long", &prompt.ActionBlock{Action: "dispatch", Dispatch: &prompt.ActionDispatch{
			Tasks: []prompt.ActionDispatchTask{{ID: "t1", Agent: "executor", Goal: strings.Repeat("字", dag.MaxGoalRunes+1)}},
		}}, fmt.Sprintf("%d", dag.MaxGoalRunes+1)},
	}
	for _, tc := range specCases {
		t.Run("spec_"+tc.name, func(t *testing.T) {
			_, _, derr := sched.dispatchGraph(ctx, th, planner, []store.Agent{planner}, tc.act)
			if derr == nil {
				t.Fatalf("expected error")
			}
			if !errors.Is(derr, dag.ErrInvalidSpec) {
				t.Fatalf("expected dag.ErrInvalidSpec, got %v", derr)
			}
			if !strings.Contains(derr.Error(), tc.match) {
				t.Fatalf("error %q missing %q", derr.Error(), tc.match)
			}
		})
	}

	// Guardrail / lifecycle errors must NOT match dag.ErrInvalidSpec.
	validAct := &prompt.ActionBlock{
		Action: "dispatch",
		Dispatch: &prompt.ActionDispatch{
			Tasks: []prompt.ActionDispatchTask{{ID: "t1", Agent: "executor", Goal: "ok"}},
		},
	}

	t.Run("guardrail_draining", func(t *testing.T) {
		sched.mu.Lock()
		sched.updateDraining = true
		sched.mu.Unlock()
		defer func() {
			sched.mu.Lock()
			sched.updateDraining = false
			sched.mu.Unlock()
		}()
		_, _, derr := sched.dispatchGraph(ctx, th, planner, []store.Agent{planner}, validAct)
		if derr == nil || !strings.Contains(derr.Error(), "draining") {
			t.Fatalf("expected draining error, got %v", derr)
		}
		if errors.Is(derr, dag.ErrInvalidSpec) {
			t.Fatalf("draining error must not match dag.ErrInvalidSpec: %v", derr)
		}
	})

	t.Run("guardrail_paused_graph", func(t *testing.T) {
		if err := st.CreateTaskGraph(ctx, store.TaskGraph{
			ID:                 "g-paused-cls",
			ThreadID:           "th-1",
			CoordinatorAgentID: "planner",
			Status:             "paused",
		}, []store.DagTask{dagTask("p1", "executor", "执行者", "write", "paused")}); err != nil {
			t.Fatal(err)
		}
		_, _, derr := sched.dispatchGraph(ctx, th, planner, []store.Agent{planner}, validAct)
		if !errors.Is(derr, store.ErrGraphPaused) {
			t.Fatalf("expected store.ErrGraphPaused, got %v", derr)
		}
		if errors.Is(derr, dag.ErrInvalidSpec) {
			t.Fatalf("paused graph error must not match dag.ErrInvalidSpec: %v", derr)
		}
	})
}

func TestDispatchInvalidSpecAutoRetryAndRecovers(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var plannerCalls int
	var retryPrompts []string

	rt := newRecRuntime(func(ctx context.Context, agent store.Agent, th store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			mu.Lock()
			plannerCalls++
			call := plannerCalls
			if call == 2 {
				retryPrompts = append(retryPrompts, p)
			}
			mu.Unlock()
			switch call {
			case 1:
				return "派发任务图\n```action\n{\"action\":\"dispatch\",\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"ghost\",\"goal\":\"do work\"}]}}\n```", nil
			case 2:
				return "已修正重新派发\n```action\n{\"action\":\"dispatch\",\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"reviewer\",\"goal\":\"inspect\"}]}}\n```", nil
			default:
				// The graph-completion aggregation hands the coordinator
				// one more turn; it must report, not dispatch a duplicate.
				return "任务图已完成\n```action\n{\"action\":\"report\"}\n```", nil
			}
		}
		return "done\n```action\n{\"action\":\"report\"}\n```", nil
	})
	st, sched, _ := setupContextLayerTest(t, rt)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 请派发任务", "m-dr-recover"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	graphs, err := st.ListTaskGraphs(ctx, "th-1", 10)
	if err != nil || len(graphs) != 1 {
		t.Fatalf("expected 1 persisted graph, got %+v err=%v", graphs, err)
	}
	waitDagTerminal(t, st, graphs[0].ID)
	waitIdle(t, sched, "th-1")

	// The aggregation resume is asynchronous: poll until the third
	// planner turn (a report, not another dispatch) has run.
	deadline := time.Now().Add(5 * time.Second)
	for {
		mu.Lock()
		calls := plannerCalls
		mu.Unlock()
		if calls == 3 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("plannerCalls = %d, want 3 (1 rejected + 1 corrected + 1 aggregate resume)", calls)
		}
		time.Sleep(20 * time.Millisecond)
	}

	mu.Lock()
	prompts := append([]string(nil), retryPrompts...)
	mu.Unlock()
	if len(prompts) != 1 || !strings.Contains(prompts[0], "ghost") || !strings.Contains(prompts[0], "1/2") {
		t.Fatalf("expected retry prompt to carry rejection reason and 1/2 count, got %q", prompts)
	}

	sched.mu.Lock()
	tc := sched.threads["th-1"]
	remCount := 0
	remAgent := ""
	if tc != nil {
		remCount = tc.dispatchRetryCount
		remAgent = tc.dispatchRetryAgent
	}
	sched.mu.Unlock()
	if remCount != 0 || remAgent != "" {
		t.Fatalf("expected retry counter cleared after success, got agent=%q count=%d", remAgent, remCount)
	}
}

func TestDispatchInvalidSpecAutoRetryExhaustedWaitingHuman(t *testing.T) {
	ctx := context.Background()
	var plannerCalls atomic.Int32

	rt := newRecRuntime(func(ctx context.Context, agent store.Agent, th store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			plannerCalls.Add(1)
			return "派发\n```action\n{\"action\":\"dispatch\",\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"ghost\",\"goal\":\"bad\"}]}}\n```", nil
		}
		return "ok\n```action\n{\"action\":\"report\"}\n```", nil
	})
	st, sched, _ := setupContextLayerTest(t, rt)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 请派发任务", "m-dr-exhaust"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	if got := plannerCalls.Load(); got != 3 {
		t.Fatalf("plannerCalls = %d, want 3 (1 initial + 2 auto retries)", got)
	}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "waiting_human" {
		t.Fatalf("thread status = %q, want waiting_human", th.Status)
	}
	msgs, err := st.ListMessagesSince(ctx, "th-1", 0, "system")
	if err != nil {
		t.Fatal(err)
	}
	foundExhausted := false
	for _, m := range msgs {
		if strings.Contains(m.Content, "已自动重试 2 次") {
			foundExhausted = true
			break
		}
	}
	if !foundExhausted {
		t.Fatalf("expected exhausted retry notice in system messages, got %+v", msgs)
	}
}

func TestDispatchGuardrailErrorDoesNotAutoRetry(t *testing.T) {
	ctx := context.Background()
	var plannerCalls atomic.Int32

	rt := newRecRuntime(func(ctx context.Context, agent store.Agent, th store.Thread, _, p string, _ func(runtime.Event)) (string, error) {
		if agent.ID == "planner" {
			plannerCalls.Add(1)
			return "派发\n```action\n{\"action\":\"dispatch\",\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"reviewer\",\"goal\":\"inspect\"}]}}\n```", nil
		}
		return "ok\n```action\n{\"action\":\"report\"}\n```", nil
	})
	st, sched, _ := setupContextLayerTest(t, rt)
	if err := st.CreateTaskGraph(ctx, store.TaskGraph{
		ID:                 "g-paused-no-retry",
		ThreadID:           "th-1",
		CoordinatorAgentID: "planner",
		Status:             "paused",
	}, []store.DagTask{dagTask("p1", "executor", "执行者", "write", "paused")}); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "@规划者 请派发任务", "m-dr-guard"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	if got := plannerCalls.Load(); got != 1 {
		t.Fatalf("plannerCalls = %d, want 1 (guardrail error must not auto retry)", got)
	}
	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status == "waiting_human" {
		t.Fatalf("guardrail rejection must not set waiting_human, got %q", th.Status)
	}
}

func TestDagLateApprovalWaitDoesNotResurrectOutcomeUnknownRun(t *testing.T) {
	ctx := context.Background()
	var capturedMu sync.Mutex
	var capturedWait func(bool)
	rt := newRecRuntime(func(runCtx context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		meta := runtime.TurnMetaFromContext(runCtx)
		if meta.OnApprovalWait == nil {
			return "", fmt.Errorf("missing OnApprovalWait callback")
		}
		capturedMu.Lock()
		capturedWait = meta.OnApprovalWait
		capturedMu.Unlock()
		meta.OnApprovalWait(true)
		return "", runtime.ErrOutcomeUnknown
	})
	st, sched, _ := setupContextLayerTest(t, rt)
	seedDagGraph(t, st, "th-1", "g-late-wait", "planner",
		dagTask("t1", "planner", "规划者", "read", "任务A"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-late-wait")
	waitDagTerminal(t, st, "g-late-wait")

	run, err := st.LatestUnknownOutcomeRun(ctx, "th-1")
	if err != nil {
		t.Fatalf("LatestUnknownOutcomeRun: %v", err)
	}
	if run.Status != "outcome_unknown" {
		t.Fatalf("run status = %q, want outcome_unknown", run.Status)
	}

	capturedMu.Lock()
	late := capturedWait
	capturedMu.Unlock()
	if late == nil {
		t.Fatal("expected captured OnApprovalWait callback")
	}
	late(false)
	late(true)

	got, err := st.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != "outcome_unknown" {
		t.Fatalf("late OnApprovalWait resurrected DAG run to %q, want outcome_unknown", got.Status)
	}
	counts, err := st.ActivityCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if counts.Runs != 0 {
		t.Fatalf("ActivityCounts.Runs = %d, want 0", counts.Runs)
	}
}
