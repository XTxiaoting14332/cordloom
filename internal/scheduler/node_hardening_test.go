package scheduler

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

const okActionReply = "完成。\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```"

// setupHardeningTest mirrors setupSchedulerTest but keeps the db path and wires
// a node.Manager whose local node exposes the same mock runtime, so tests can
// exercise node-bound routing and outcome_unknown guards.
func setupHardeningTest(t *testing.T, handler runtime.MockHandler) (*store.Store, *Scheduler, *fakeMessenger, *runtime.MockRuntime, string) {
	t.Helper()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db", "test.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults: config.Defaults{
			MaxConcurrentRuns:  2,
			MaxIdleACPProcs:    1,
			TurnBudget:         12,
			TurnTimeoutMin:     15,
			ApprovalTimeoutMin: 5,
			ACPIdleTimeoutMin:  10,
		},
		SeedChannels: []config.SeedChannel{
			{DiscordChannelID: "dc-1", Name: "dev"},
		},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-1",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-1",
		Title:           "task",
		WorkspacePath:   t.TempDir(),
		WorkspaceType:   "empty",
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatal(err)
	}

	mockRT := runtime.NewMockRuntime(handler)
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": mockRT}, coord, fm, t.TempDir())

	local := node.NewLocalNode(workspace.NewManager(t.TempDir()), map[string]runtime.Runtime{"mock": mockRT})
	nm := node.NewManager(local, coord, "test-worker-token", nil)
	sched.SetNodeManager(nm)
	t.Cleanup(func() { nm.Shutdown() })

	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	return st, sched, fm, mockRT, dbPath
}

func runCount(t *testing.T, st *store.Store, threadID string) int {
	t.Helper()
	runs, err := st.ListRuns(context.Background(), threadID, 100)
	if err != nil {
		t.Fatal(err)
	}
	return len(runs)
}

func TestOutcomeUnknownBlocksMessagesAndConfirmUnlocks(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var prompts []string
	handler := func(_ context.Context, _ store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		prompts = append(prompts, prompt)
		mu.Unlock()
		return okActionReply, nil
	}
	st, sched, fm, _, _ := setupHardeningTest(t, handler)

	// Turn 1 completes normally.
	if err := sched.HandleHumanMessage(ctx, "th-1", "TASK-ORIGINAL", ""); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "done" {
		t.Fatalf("expected done after report, got %s", th.Status)
	}

	// Simulate a turn lost to a node disconnect: a newer human message exists
	// whose run is marked outcome_unknown and the thread is guarded.
	lost, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK-INTERRUPTED",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, store.Run{
		ID: "run-lost", ThreadID: "th-1", AgentID: "executor", TriggerMsgID: lost.ID, Status: "outcome_unknown",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateThreadStatus(ctx, "th-1", "outcome_unknown"); err != nil {
		t.Fatal(err)
	}

	// A normal message during the guard is recorded but must not start a run.
	before := runCount(t, st, "th-1")
	if err := sched.HandleHumanMessage(ctx, "th-1", "TASK-DURING-GUARD", "dm-guard"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if got := runCount(t, st, "th-1"); got != before {
		t.Fatalf("message during outcome_unknown must not start a run, runs %d -> %d", before, got)
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "outcome_unknown" {
		t.Fatalf("thread left outcome_unknown without confirmation: %s", th.Status)
	}
	if !fm.hasSystem("outcome_unknown") {
		t.Fatal("expected a system notice explaining the outcome_unknown guard")
	}

	// Confirm handled: guard lifts, run marked confirmed_done, watermark advances.
	if err := sched.ResolveUnknownThread(ctx, "th-1"); err != nil {
		t.Fatalf("resolve unknown: %v", err)
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "open" {
		t.Fatalf("expected open after confirm, got %s", th.Status)
	}
	run, err := st.GetRun(ctx, "run-lost")
	if err != nil || run.Status != "confirmed_done" {
		t.Fatalf("expected run confirmed_done, got %+v err=%v", run, err)
	}
	sess, err := st.GetSession(ctx, "executor", "th-1")
	if err == nil && sess.LastSeenMsgID < lost.ID {
		t.Fatalf("session watermark not advanced past trigger %d: %d", lost.ID, sess.LastSeenMsgID)
	}

	// Next turn sees the post-confirm messages but NOT the interrupted instruction.
	if err := sched.HandleHumanMessage(ctx, "th-1", "TASK-AFTER-CONFIRM", "dm-after"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	mu.Lock()
	defer mu.Unlock()
	if len(prompts) == 0 {
		t.Fatal("no turn prompt captured")
	}
	last := prompts[len(prompts)-1]
	if !strings.Contains(last, "TASK-AFTER-CONFIRM") {
		t.Fatalf("expected new instruction in prompt, got:\n%s", last)
	}
	if strings.Contains(last, "TASK-INTERRUPTED") {
		t.Fatalf("confirmed turn must not replay the interrupted instruction, got:\n%s", last)
	}
}

func TestRetryUnknownKeepsGuardUntilNodeAvailable(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var prompts []string
	handler := func(_ context.Context, _ store.Agent, _ store.Thread, _, prompt string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		prompts = append(prompts, prompt)
		mu.Unlock()
		return okActionReply, nil
	}
	st, sched, _, _, _ := setupHardeningTest(t, handler)

	// Bind the thread to a node that does not exist.
	if err := st.UpdateThreadNodeID(ctx, "th-1", "ghost-node"); err != nil {
		t.Fatal(err)
	}
	lost, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK-LOST",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, store.Run{
		ID: "run-lost", ThreadID: "th-1", AgentID: "executor", TriggerMsgID: lost.ID, Status: "outcome_unknown",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateThreadStatus(ctx, "th-1", "outcome_unknown"); err != nil {
		t.Fatal(err)
	}

	// Retry while the bound node is offline: must fail AND keep the guard.
	err = sched.RetryUnknownThread(ctx, "th-1")
	if err == nil || !strings.Contains(err.Error(), "离线") {
		t.Fatalf("expected offline-node retry error, got %v", err)
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "outcome_unknown" {
		t.Fatalf("premature retry unlocked the thread: %s", th.Status)
	}
	if run, _ := st.GetRun(ctx, "run-lost"); run.Status != "outcome_unknown" {
		t.Fatalf("premature retry changed run status: %s", run.Status)
	}

	// Rebind to the local node and retry: guard lifts and the original
	// instruction is re-driven.
	if err := st.UpdateThreadNodeID(ctx, "th-1", "local"); err != nil {
		t.Fatal(err)
	}
	if err := sched.RetryUnknownThread(ctx, "th-1"); err != nil {
		t.Fatalf("retry after node available: %v", err)
	}
	waitIdle(t, sched, "th-1")

	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "done" {
		t.Fatalf("expected retried turn to finish done, got %s", th.Status)
	}
	if run, _ := st.GetRun(ctx, "run-lost"); run.Status != "retried" {
		t.Fatalf("expected original run marked retried, got %s", run.Status)
	}

	mu.Lock()
	defer mu.Unlock()
	found := false
	for _, p := range prompts {
		if strings.Contains(p, "TASK-LOST") {
			found = true
		}
	}
	if !found {
		t.Fatal("retry did not re-drive the original interrupted instruction")
	}
}

// TestTurnOutcomeUnknownEndToEnd drives the real failure path: the runtime
// reports ErrTurnOutcomeUnknown mid-turn, the scheduler must mark both the run
// and the thread outcome_unknown, block further auto-runs, and only unlock via
// the !confirm command.
func TestTurnOutcomeUnknownEndToEnd(t *testing.T) {
	ctx := context.Background()
	calls := 0
	var mu sync.Mutex
	handler := func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		mu.Lock()
		calls++
		n := calls
		mu.Unlock()
		if n == 1 {
			return "", fmt.Errorf("%w: conn-1 dropped", node.ErrTurnOutcomeUnknown)
		}
		return okActionReply, nil
	}
	st, sched, fm, _, _ := setupHardeningTest(t, handler)

	if err := sched.HandleHumanMessage(ctx, "th-1", "TASK-LOST", "dm-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	th, _ := st.GetThread(ctx, "th-1")
	if th.Status != "outcome_unknown" {
		t.Fatalf("expected thread outcome_unknown, got %s", th.Status)
	}
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil || len(runs) == 0 {
		t.Fatalf("expected runs, got %v err=%v", runs, err)
	}
	if runs[0].Status != "outcome_unknown" {
		t.Fatalf("expected latest run outcome_unknown, got %s", runs[0].Status)
	}
	if !fm.hasSystem("outcome_unknown") {
		t.Fatal("expected disconnect notice via messenger")
	}

	// New messages are recorded but blocked while guarded.
	before := runCount(t, st, "th-1")
	if err := sched.HandleHumanMessage(ctx, "th-1", "TASK-BLOCKED", "dm-2"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if got := runCount(t, st, "th-1"); got != before {
		t.Fatalf("guarded thread must not auto-run, runs %d -> %d", before, got)
	}

	// !confirm (the Discord/WebUI-equivalent command) lifts the guard.
	if err := sched.HandleHumanMessage(ctx, "th-1", "!confirm", ""); err != nil {
		t.Fatal(err)
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "open" {
		t.Fatalf("expected open after !confirm, got %s", th.Status)
	}

	// Scheduling resumes on the next human message.
	if err := sched.HandleHumanMessage(ctx, "th-1", "TASK-RESUME", "dm-3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	mu.Lock()
	defer mu.Unlock()
	if calls < 2 {
		t.Fatalf("expected runtime to be called again after confirm, calls=%d", calls)
	}
}

func TestUnboundNodeThreadPausesAndBindResumes(t *testing.T) {
	ctx := context.Background()
	handler := func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return okActionReply, nil
	}
	dbPath := filepath.Join(t.TempDir(), "db", "test.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults:     config.Defaults{MaxConcurrentRuns: 1, TurnBudget: 12},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1", Title: "task",
		WorkspacePath: t.TempDir(), WorkspaceType: "empty", Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}

	// Simulate a legacy row whose node_id was never backfilled.
	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, "UPDATE threads SET node_id = '' WHERE id = 'th-1'"); err != nil {
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}

	mockRT := runtime.NewMockRuntime(handler)
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": mockRT}, coord, fm, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})

	// Message on an unbound thread: recorded, thread paused, no run.
	if err := sched.HandleHumanMessage(ctx, "th-1", "TASK-UNBOUND", "dm-1"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "paused" {
		t.Fatalf("expected paused for unbound thread, got %s", th.Status)
	}
	if got := runCount(t, st, "th-1"); got != 0 {
		t.Fatalf("unbound thread must not run, got %d runs", got)
	}
	msgs, err := st.ListMessagesSince(ctx, "th-1", 0, "")
	if err != nil || len(msgs) != 1 {
		t.Fatalf("message should still be recorded, got %d msgs err=%v", len(msgs), err)
	}

	// Binding a node (as the WebUI endpoint does) unpauses the thread.
	if err := st.UpdateThreadNodeID(ctx, "th-1", "local"); err != nil {
		t.Fatal(err)
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "open" {
		t.Fatalf("expected open after bind, got %s", th.Status)
	}

	// The next message drives a turn normally.
	if err := sched.HandleHumanMessage(ctx, "th-1", "TASK-AFTER-BIND", "dm-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")
	if got := runCount(t, st, "th-1"); got == 0 {
		t.Fatal("expected a run after binding the node")
	}
}

// TestRetryUnknownDagAttributionQueryFailsClosed injects a SQLite
// failure into the DAG-attribution lookup: when ThreadHasUnknownDagRuns
// cannot answer, !retry must fail closed — keep the outcome_unknown
// guard, never reach ResolveUnknownOutcome or run a serial turn.
func TestRetryUnknownDagAttributionQueryFailsClosed(t *testing.T) {
	ctx := context.Background()
	handler := func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return okActionReply, nil
	}
	st, sched, fm, _, dbPath := setupHardeningTest(t, handler)

	// Frozen DAG state WITH a run row: task outcome_unknown linked to an
	// outcome_unknown run, thread guarded.
	seedDagGraph(t, st, "th-1", "g-fail", "planner",
		dagTask("t1", "planner", "规划者", "read", "归属查询故障"),
	)
	if err := st.MarkDagTaskReady(ctx, "g-fail", "t1"); err != nil {
		t.Fatal(err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-fail", "t1", "node-b", "explicit:node-b", "{}"); err != nil {
		t.Fatal(err)
	}
	if err := st.StartDagTask(ctx, "g-fail", "t1", "run-dag-lost"); err != nil {
		t.Fatal(err)
	}
	lost, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK-DAG-LOST",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, store.Run{
		ID: "run-dag-lost", ThreadID: "th-1", AgentID: "planner", TriggerMsgID: lost.ID, Status: "outcome_unknown",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskNodeOutcome(ctx, "g-fail", "t1", "outcome_unknown", "node lost"); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateThreadStatus(ctx, "th-1", "outcome_unknown"); err != nil {
		t.Fatal(err)
	}

	// Break the dag_tasks table so the attribution JOIN cannot run.
	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, "DROP TABLE dag_tasks"); err != nil {
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}

	// !retry must return an explicit error and leave EVERYTHING frozen:
	// thread status, run status, and zero new runs.
	err = sched.RetryUnknownThread(ctx, "th-1")
	if err == nil || !strings.Contains(err.Error(), "任务图归属") {
		t.Fatalf("retry = %v, want attribution failure", err)
	}
	if err := sched.HandleHumanMessage(ctx, "th-1", "!retry", ""); err != nil {
		t.Fatal(err)
	}
	if !fm.hasSystem("重试失败") {
		t.Fatal("expected !retry failure notice")
	}
	if th, _ := st.GetThread(ctx, "th-1"); th.Status != "outcome_unknown" {
		t.Fatalf("guard lifted on attribution failure: %s", th.Status)
	}
	if run, _ := st.GetRun(ctx, "run-dag-lost"); run.Status != "outcome_unknown" {
		t.Fatalf("unknown run mutated on attribution failure: %s", run.Status)
	}
	if got := runCount(t, st, "th-1"); got != 1 {
		t.Fatalf("attribution failure spawned %d runs, want the single frozen run", got)
	}
}
