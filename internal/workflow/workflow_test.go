package workflow

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

type fakeExec struct {
	mu         sync.Mutex
	version    string
	versionErr error
	diff       workspace.DiffSummary
	diffErr    error
	runFn      func(ctx context.Context, cmd string) (workspace.CommandResult, error)
	ran        []string
}

func (f *fakeExec) WorkspaceVersion(ctx context.Context, wsPath string) (string, error) {
	return f.version, f.versionErr
}

func (f *fakeExec) CollectDiffSummary(ctx context.Context, wsPath, baseRef string) (workspace.DiffSummary, error) {
	return f.diff, f.diffErr
}

func (f *fakeExec) RunCommand(ctx context.Context, wsPath, command string, timeoutSec int) (workspace.CommandResult, error) {
	f.mu.Lock()
	f.ran = append(f.ran, command)
	f.mu.Unlock()
	if f.runFn != nil {
		return f.runFn(ctx, command)
	}
	return workspace.CommandResult{ExitCode: 0, DurationMs: 5}, nil
}

func (f *fakeExec) ranCommands() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.ran...)
}

func openWFStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	return st
}

func wfFixture(t *testing.T, exec *fakeExec) (*Manager, *store.Store, store.Thread, store.Channel) {
	t.Helper()
	st := openWFStore(t)
	m := New(st, func(nodeID string) (Executor, error) {
		if exec == nil {
			return nil, errors.New("no exec")
		}
		return exec, nil
	}, nil)
	t.Cleanup(func() { m.Shutdown(context.Background()) })
	th := store.Thread{ID: "th-1", ChannelID: "ch-1", NodeID: "local", WorkspacePath: "/repo", BaseRef: "main", WorkspaceType: "worktree"}
	ch := store.Channel{
		ID: "ch-1", NodeID: "local",
		VerifyTasks: []store.VerifyTask{
			{Name: "tests", Command: "go test ./...", Enabled: true, Required: true},
			{Name: "lint", Command: "go vet ./...", Enabled: true},
			{Name: "off", Command: "false", Enabled: false},
		},
	}
	return m, st, th, ch
}

func changedDiff() workspace.DiffSummary {
	return workspace.DiffSummary{Dirty: true, DirtyStatus: " M a.go", Stat: " a.go | 2 +-", HeadSHA: "abc"}
}

func waitRuns(t *testing.T, st *store.Store, threadID string, n int) []store.WorkflowRun {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		runs, err := st.ListWorkflowRuns(context.Background(), threadID, 50)
		if err == nil {
			terminal := 0
			for _, r := range runs {
				switch r.Status {
				case "success", "failed", "timeout", "cancelled", "interrupted", "error":
					terminal++
				}
			}
			if terminal >= n {
				return runs
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("workflow runs did not reach terminal state")
	return nil
}

func TestTriggerRunsTasksParallelAndPersists(t *testing.T) {
	gate := make(chan struct{})
	exec := &fakeExec{
		version: "tree:v1",
		diff:    changedDiff(),
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			<-gate // both tasks must be in-flight before either finishes
			return workspace.CommandResult{ExitCode: 0, DurationMs: 7, OutputTail: "ok"}, nil
		},
	}
	m, st, th, ch := wfFixture(t, exec)

	done := make(chan string, 1)
	m.SetBatchDoneHandler(func(ctx context.Context, threadID, summary string) {
		done <- summary
	})

	res := m.Trigger(context.Background(), th, ch, "run-1", "handoff")
	if res.Started != 2 || res.Reused != 0 {
		t.Fatalf("trigger = %+v, want 2 started", res)
	}

	// Both commands started while the gate is still closed → parallel.
	deadline := time.Now().Add(3 * time.Second)
	for len(exec.ranCommands()) < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := len(exec.ranCommands()); got != 2 {
		t.Fatalf("expected 2 parallel runs, got %d", got)
	}
	for _, c := range exec.ranCommands() {
		if c != "go test ./..." && c != "go vet ./..." {
			t.Fatalf("unexpected command %q", c)
		}
	}

	close(gate)
	runs := waitRuns(t, st, th.ID, 2)
	for _, r := range runs {
		if r.Status != "success" {
			t.Fatalf("run %s status = %s", r.TaskName, r.Status)
		}
		if r.WorkspaceVersion != "tree:v1" || r.NodeID != "local" || r.AgentRunID != "run-1" {
			t.Fatalf("run fields = %+v", r)
		}
	}
	select {
	case summary := <-done:
		if !strings.Contains(summary, "全部通过") {
			t.Fatalf("batch summary = %q", summary)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("batch done callback not fired")
	}
}

func TestTriggerDedupSameVersionReusesSuccess(t *testing.T) {
	exec := &fakeExec{version: "tree:v1", diff: changedDiff()}
	m, st, th, ch := wfFixture(t, exec)

	if res := m.Trigger(context.Background(), th, ch, "run-1", "handoff"); res.Started != 2 {
		t.Fatalf("first trigger = %+v", res)
	}
	waitRuns(t, st, th.ID, 2)

	// Same version + same config → no new runs, all reused.
	res := m.Trigger(context.Background(), th, ch, "run-2", "handoff")
	if res.Started != 0 || res.Reused != 2 {
		t.Fatalf("dedup trigger = %+v, want 2 reused 0 started", res)
	}
	if n := len(exec.ranCommands()); n != 2 {
		t.Fatalf("commands re-executed: %d", n)
	}
}

func TestTriggerNewVersionReruns(t *testing.T) {
	exec := &fakeExec{version: "tree:v1", diff: changedDiff()}
	m, st, th, ch := wfFixture(t, exec)
	m.Trigger(context.Background(), th, ch, "run-1", "handoff")
	waitRuns(t, st, th.ID, 2)

	// Workspace changed → new version → fresh runs (stale success not reused).
	exec.mu.Lock()
	exec.version = "tree:v2"
	exec.mu.Unlock()
	res := m.Trigger(context.Background(), th, ch, "run-2", "handoff")
	if res.Started != 2 || res.Reused != 0 {
		t.Fatalf("new version trigger = %+v, want 2 started", res)
	}
	waitRuns(t, st, th.ID, 4)
}

func TestTriggerSkipsWithoutChangesOrTasks(t *testing.T) {
	// No code changes → skip.
	exec := &fakeExec{version: "tree:v1", diff: workspace.DiffSummary{HeadSHA: "abc"}}
	m, _, th, ch := wfFixture(t, exec)
	if res := m.Trigger(context.Background(), th, ch, "r", "handoff"); res.Skipped == "" {
		t.Fatalf("expected skip, got %+v", res)
	}

	// No enabled tasks → skip.
	exec2 := &fakeExec{version: "tree:v1", diff: changedDiff()}
	m2, _, th2, ch2 := wfFixture(t, exec2)
	ch2.VerifyTasks = nil
	if res := m2.Trigger(context.Background(), th2, ch2, "r", "handoff"); res.Skipped == "" {
		t.Fatalf("expected skip for empty tasks, got %+v", res)
	}
}

func TestTriggerNodeOfflineSkips(t *testing.T) {
	m, st, th, ch := wfFixture(t, nil) // getExec returns error
	res := m.Trigger(context.Background(), th, ch, "r", "handoff")
	if res.Failed == "" || !strings.Contains(res.Failed, "不可用") {
		t.Fatalf("expected node-unavailable failure, got %+v", res)
	}
	if runs, _ := st.ListWorkflowRuns(context.Background(), th.ID, 10); len(runs) != 0 {
		t.Fatal("runs persisted despite node offline")
	}
}

func TestTriggerProbeFailureIsExplicit(t *testing.T) {
	// An old worker without workspace.version must surface a clear failure
	// (with upgrade hint), not a silent skip.
	exec := &fakeExec{
		version:    "",
		versionErr: errors.New("unknown method: workspace.version"),
		diff:       changedDiff(),
	}
	m, _, th, ch := wfFixture(t, exec)
	res := m.Trigger(context.Background(), th, ch, "r", "handoff")
	if res.Failed == "" || !strings.Contains(res.Failed, "升级") {
		t.Fatalf("expected explicit upgrade-hint failure, got %+v", res)
	}
	if res.Skipped != "" {
		t.Fatalf("probe failure must not be reported as benign skip: %+v", res)
	}
}

func TestTriggerInFlightDedup(t *testing.T) {
	gate := make(chan struct{})
	defer close(gate)
	exec := &fakeExec{
		version: "tree:v1",
		diff:    changedDiff(),
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			<-gate
			return workspace.CommandResult{ExitCode: 0}, nil
		},
	}
	m, _, th, ch := wfFixture(t, exec)
	m.Trigger(context.Background(), th, ch, "run-1", "handoff")

	// Second trigger while runs are queued/running → skipped, no stacking.
	res := m.Trigger(context.Background(), th, ch, "run-2", "handoff")
	if res.Skipped != "verification already in flight" {
		t.Fatalf("expected in-flight skip, got %+v", res)
	}
}

func TestFailedTaskRecordedAndReruns(t *testing.T) {
	exec := &fakeExec{
		version: "tree:v1",
		diff:    changedDiff(),
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			if strings.Contains(cmd, "go test") {
				return workspace.CommandResult{ExitCode: 1, OutputTail: "FAIL: boom"}, nil
			}
			return workspace.CommandResult{ExitCode: 0}, nil
		},
	}
	m, st, th, ch := wfFixture(t, exec)
	m.Trigger(context.Background(), th, ch, "run-1", "handoff")
	runs := waitRuns(t, st, th.ID, 2)

	var failed bool
	for _, r := range runs {
		if r.TaskName == "tests" {
			failed = r.Status == "failed" && r.ExitCode == 1 && strings.Contains(r.OutputTail, "boom")
		}
	}
	if !failed {
		t.Fatal("failed run not recorded correctly")
	}

	// Same version retrigger: failed task re-runs (success tasks reused).
	res := m.Trigger(context.Background(), th, ch, "run-2", "handoff")
	if res.Started != 1 || res.Reused != 1 {
		t.Fatalf("partial rerun = %+v, want 1 started 1 reused", res)
	}
}

func TestRequiredGate(t *testing.T) {
	exec := &fakeExec{version: "tree:v1", diff: changedDiff()}
	m, st, th, ch := wfFixture(t, exec)
	ctx := context.Background()

	// No runs yet → required gate blocks.
	if ok, detail := m.RequiredGate(ctx, th, ch); ok || !strings.Contains(detail, "tests") {
		t.Fatalf("gate = %v %q, want block on missing tests", ok, detail)
	}

	m.Trigger(ctx, th, ch, "run-1", "handoff")
	waitRuns(t, st, th.ID, 2)
	if ok, detail := m.RequiredGate(ctx, th, ch); !ok {
		t.Fatalf("gate after success = %v %q", ok, detail)
	}

	// New version → stale success must not satisfy the gate.
	exec.mu.Lock()
	exec.version = "tree:v2"
	exec.mu.Unlock()
	if ok, _ := m.RequiredGate(ctx, th, ch); ok {
		t.Fatal("gate passed on stale version success")
	}
}

func TestCancelThread(t *testing.T) {
	gate := make(chan struct{})
	exec := &fakeExec{
		version: "tree:v1",
		diff:    changedDiff(),
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			select {
			case <-gate:
				return workspace.CommandResult{ExitCode: 0}, nil
			case <-ctx.Done():
				return workspace.CommandResult{}, ctx.Err()
			}
		},
	}
	m, st, th, ch := wfFixture(t, exec)
	m.Trigger(context.Background(), th, ch, "run-1", "handoff")

	// Wait until at least one run is in-flight, then cancel.
	deadline := time.Now().Add(3 * time.Second)
	for len(exec.ranCommands()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	m.CancelThread(context.Background(), th.ID)
	close(gate)

	runs := waitRuns(t, st, th.ID, 2)
	for _, r := range runs {
		if r.Status != "cancelled" {
			t.Fatalf("run %s status = %s, want cancelled", r.TaskName, r.Status)
		}
	}
}

func TestNoteReflectsRunStatus(t *testing.T) {
	exec := &fakeExec{version: "tree:v1", diff: changedDiff()}
	m, st, th, ch := wfFixture(t, exec)
	ctx := context.Background()

	// Before any run: configuration notice.
	note := m.Note(ctx, th, ch)
	if !strings.Contains(note, "自动化验证") || !strings.Contains(note, "tests") {
		t.Fatalf("note = %q", note)
	}

	m.Trigger(ctx, th, ch, "run-1", "handoff")
	waitRuns(t, st, th.ID, 2)
	note = m.Note(ctx, th, ch)
	if !strings.Contains(note, "✅") || !strings.Contains(note, "tests") {
		t.Fatalf("note after runs = %q", note)
	}
}

func TestPerTaskConcurrencyBound(t *testing.T) {
	// Channel bound = 1 → tasks serialize even though both are queued.
	var inFlight, maxInFlight atomic.Int32
	exec := &fakeExec{
		version: "tree:v1",
		diff:    changedDiff(),
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			n := inFlight.Add(1)
			for {
				old := maxInFlight.Load()
				if n <= old || maxInFlight.CompareAndSwap(old, n) {
					break
				}
			}
			time.Sleep(50 * time.Millisecond)
			inFlight.Add(-1)
			return workspace.CommandResult{ExitCode: 0}, nil
		},
	}
	m, st, th, ch := wfFixture(t, exec)
	ch.VerifyMaxConcurrent = 1

	m.Trigger(context.Background(), th, ch, "run-1", "handoff")
	waitRuns(t, st, th.ID, 2)
	if got := maxInFlight.Load(); got != 1 {
		t.Fatalf("max concurrent runs = %d, want 1 (channel bound)", got)
	}
	if got := len(exec.ranCommands()); got != 2 {
		t.Fatalf("expected 2 total runs, got %d", got)
	}
}

func TestOldWorkerUnsupportedError(t *testing.T) {
	// Simulates a remote worker that does not implement workspace.exec:
	// the error surfaces as a failed/interrupted run, not a hang.
	exec := &fakeExec{
		version: "tree:v1",
		diff:    changedDiff(),
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			return workspace.CommandResult{}, &node.InFlightDisconnectError{NodeID: "w1", Method: "workspace.exec"}
		},
	}
	m, st, th, ch := wfFixture(t, exec)
	m.Trigger(context.Background(), th, ch, "run-1", "handoff")
	runs := waitRuns(t, st, th.ID, 2)
	for _, r := range runs {
		if r.Status != "interrupted" {
			t.Fatalf("run %s status = %s, want interrupted", r.TaskName, r.Status)
		}
	}
}

func TestRequiredGateVersionFailureNeverFallsBack(t *testing.T) {
	exec := &fakeExec{version: "tree:v1", diff: changedDiff()}
	m, st, th, ch := wfFixture(t, exec)
	ctx := context.Background()

	m.Trigger(ctx, th, ch, "run-1", "handoff")
	waitRuns(t, st, th.ID, 2)
	if ok, _ := m.RequiredGate(ctx, th, ch); !ok {
		t.Fatal("gate should pass after success on current version")
	}

	// Version can no longer be computed (e.g. old worker, node lost): the
	// gate must block — historical success on the same version string is
	// not proof for an unverifiable current tree.
	exec.mu.Lock()
	exec.versionErr = errors.New("unknown method: workspace.version")
	exec.mu.Unlock()
	if ok, detail := m.RequiredGate(ctx, th, ch); ok {
		t.Fatal("gate passed while workspace version was unverifiable")
	} else if !strings.Contains(detail, "版本") {
		t.Fatalf("gate detail should mention version failure, got %q", detail)
	}
}

func TestRequiredGateNoChangesPasses(t *testing.T) {
	// Required tasks configured but the thread has no code changes (plain
	// Q&A): the gate must not demand verification that can never run.
	exec := &fakeExec{version: "tree:v1", diff: workspace.DiffSummary{HeadSHA: "abc"}}
	m, _, th, ch := wfFixture(t, exec)
	if ok, detail := m.RequiredGate(context.Background(), th, ch); !ok {
		t.Fatalf("gate blocked a no-change thread: %v %q", ok, detail)
	}
}

func TestNoteMarksStaleResults(t *testing.T) {
	exec := &fakeExec{version: "tree:v1", diff: changedDiff()}
	m, st, th, ch := wfFixture(t, exec)
	ctx := context.Background()

	m.Trigger(ctx, th, ch, "run-1", "handoff")
	waitRuns(t, st, th.ID, 2)

	// Fresh results on the current version: plain success icons.
	note := m.Note(ctx, th, ch)
	if !strings.Contains(note, "✅") || strings.Contains(note, "已过期") {
		t.Fatalf("fresh note = %q", note)
	}

	// Workspace moved on → same stored successes must be flagged stale,
	// never presented as verification of the current tree.
	exec.mu.Lock()
	exec.version = "tree:v2"
	exec.mu.Unlock()
	note = m.Note(ctx, th, ch)
	if !strings.Contains(note, "⚠️") || !strings.Contains(note, "旧版本") {
		t.Fatalf("stale note missing expiry warning: %q", note)
	}
}

func TestAcquireTaskSlotCancelDoesNotStealTokens(t *testing.T) {
	st := openWFStore(t)
	m := New(st, nil, nil)
	ctx := context.Background()
	task := store.VerifyTask{Name: "tests", MaxConcurrent: 1}

	// Holder A occupies the only task slot; waiter B queues behind it.
	batchSem := make(chan struct{}, 4)
	relA, okA := m.acquireTaskSlot(ctx, "ch-1", task, batchSem)
	if !okA {
		t.Fatal("holder failed to acquire slot")
	}
	ctxB, cancelB := context.WithCancel(ctx)
	bDone := make(chan bool, 1)
	go func() {
		_, ok := m.acquireTaskSlot(ctxB, "ch-1", task, batchSem)
		bDone <- ok
	}()
	time.Sleep(50 * time.Millisecond) // let B reach the task-sem wait
	cancelB()
	if ok := <-bDone; ok {
		t.Fatal("cancelled waiter reported acquired")
	}

	// B's release path must not have drained A's token: a fresh acquirer
	// with a short timeout still cannot get in while A holds the slot.
	ctxC, cancelC := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancelC()
	if _, ok := m.acquireTaskSlot(ctxC, "ch-1", task, batchSem); ok {
		t.Fatal("cancelled waiter's release stole the holder's slot")
	}

	// After A releases, acquisition succeeds normally.
	relA()
	relC, okC := m.acquireTaskSlot(ctx, "ch-1", task, batchSem)
	if !okC {
		t.Fatal("slot not released after holder finished")
	}
	relC()
}

func TestTaskSlotIsolatedPerChannelAndRefreshesCap(t *testing.T) {
	st := openWFStore(t)
	m := New(st, nil, nil)
	ctx := context.Background()
	task := store.VerifyTask{Name: "tests", MaxConcurrent: 1}
	batchSem := make(chan struct{}, 8)

	// Same task name on different channels gets independent quotas.
	relA, _ := m.acquireTaskSlot(ctx, "ch-A", task, batchSem)
	relB, okB := m.acquireTaskSlot(ctx, "ch-B", task, batchSem)
	if !okB {
		t.Fatal("same-named task on another channel was blocked")
	}
	relB()

	// Raising MaxConcurrent replaces the slot: the new cap takes effect
	// instead of the first-seen cap sticking forever.
	task2 := store.VerifyTask{Name: "tests", MaxConcurrent: 2}
	ctxT, cancelT := context.WithTimeout(ctx, time.Second)
	defer cancelT()
	relC, okC := m.acquireTaskSlot(ctxT, "ch-A", task2, batchSem)
	if !okC {
		t.Fatal("raised cap did not take effect")
	}
	relC()
	relA()
}

func TestBatchSummaryWaitsForAllTasksAndFiresOnce(t *testing.T) {
	// vet returns instantly; tests stays gated. The first finisher must not
	// emit a premature summary, and the completed batch must emit exactly one.
	slowGate := make(chan struct{})
	exec := &fakeExec{
		version: "tree:v1",
		diff:    changedDiff(),
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			if strings.Contains(cmd, "go vet") {
				return workspace.CommandResult{ExitCode: 0, DurationMs: 1}, nil
			}
			select {
			case <-slowGate:
			case <-ctx.Done():
				return workspace.CommandResult{}, ctx.Err()
			}
			return workspace.CommandResult{ExitCode: 0, DurationMs: 2}, nil
		},
	}
	m, st, th, ch := wfFixture(t, exec)

	var mu sync.Mutex
	var summaries []string
	m.SetBatchDoneHandler(func(ctx context.Context, threadID, summary string) {
		mu.Lock()
		summaries = append(summaries, summary)
		mu.Unlock()
	})

	m.Trigger(context.Background(), th, ch, "run-1", "handoff")

	// Wait until vet is terminal while tests is still gated: no summary yet.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		runs, _ := st.ListWorkflowRuns(context.Background(), th.ID, 10)
		vetDone := false
		for _, r := range runs {
			if r.TaskName == "lint" && r.Status == "success" {
				vetDone = true
			}
		}
		if vetDone {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // let the finisher's notify attempt run
	mu.Lock()
	if len(summaries) != 0 {
		t.Fatalf("premature summary while sibling run in flight: %v", summaries)
	}
	mu.Unlock()

	close(slowGate)
	waitRuns(t, st, th.ID, 2)

	// Concurrent finishers must still produce exactly one summary.
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(summaries)
		mu.Unlock()
		if n > 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(summaries) != 1 {
		t.Fatalf("expected exactly 1 batch summary, got %d: %v", len(summaries), summaries)
	}
	if !strings.Contains(summaries[0], "全部通过") {
		t.Fatalf("summary = %q", summaries[0])
	}
}

func TestBatchSummaryReportsPersistFailures(t *testing.T) {
	// A task whose run row never persisted must surface as an error in the
	// summary — never silently counted as success.
	exec := &fakeExec{version: "tree:v1", diff: changedDiff()}
	m, _, th, _ := wfFixture(t, exec)
	calls := 0
	m.SetBatchDoneHandler(func(ctx context.Context, threadID, summary string) {
		calls++
		if !strings.Contains(summary, "ghost(error)") || !strings.Contains(summary, "未全部通过") {
			t.Errorf("persist-failure summary = %q", summary)
		}
	})
	tr := &batchTracker{
		version:  "tree:v1",
		cfgHash:  "h",
		trigger:  "handoff",
		expected: map[string]struct{}{},
		missing:  []string{"ghost"},
	}
	m.batches["g1"] = tr
	m.maybeNotifyBatchDone(context.Background(), th.ID, "g1")
	// Second call must not re-notify.
	m.maybeNotifyBatchDone(context.Background(), th.ID, "g1")
	if calls != 1 {
		t.Fatalf("batch summary fired %d times, want 1", calls)
	}
}

func TestNoteShowsLatestRunPerTask(t *testing.T) {
	// Same version retrigger: a failed task re-runs while the succeeded
	// sibling is reused. The note must show the NEWEST result per task —
	// an older failure must not mask the fresh success.
	var mu sync.Mutex
	testCalls := 0
	exec := &fakeExec{
		version: "tree:v1",
		diff:    changedDiff(),
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			if strings.Contains(cmd, "go test") {
				mu.Lock()
				testCalls++
				n := testCalls
				mu.Unlock()
				if n == 1 {
					return workspace.CommandResult{ExitCode: 1, OutputTail: "boom"}, nil
				}
			}
			return workspace.CommandResult{ExitCode: 0}, nil
		},
	}
	m, st, th, ch := wfFixture(t, exec)
	ctx := context.Background()

	m.Trigger(ctx, th, ch, "run-1", "handoff")
	waitRuns(t, st, th.ID, 2)

	m.Trigger(ctx, th, ch, "run-2", "handoff")
	waitRuns(t, st, th.ID, 3) // 2 original + 1 rerun

	note := m.Note(ctx, th, ch)
	if !strings.Contains(note, "✅ tests") {
		t.Fatalf("note should show latest success for tests: %q", note)
	}
	if strings.Contains(note, "❌ tests") {
		t.Fatalf("note shows stale failure for tests: %q", note)
	}
}

// verifyFixture builds a Manager+store pair with a known dbPath so tests
// can install SQLite fault triggers, plus a thread/channel with a single
// required verify task.
func verifyFixture(t *testing.T, exec *fakeExec) (*Manager, *store.Store, store.Thread, store.Channel, string) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "db", "test.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	m := New(st, func(nodeID string) (Executor, error) { return exec, nil }, nil)
	t.Cleanup(func() { m.Shutdown(context.Background()) })
	th := store.Thread{ID: "th-1", ChannelID: "ch-1", NodeID: "local", WorkspacePath: "/repo", BaseRef: "main", WorkspaceType: "worktree"}
	ch := store.Channel{
		ID: "ch-1", NodeID: "local",
		VerifyTasks: []store.VerifyTask{
			{Name: "tests", Command: "go test ./...", Enabled: true, Required: true},
		},
	}
	return m, st, th, ch, dbPath
}

// faultDB opens a second SQLite connection to the store's file so tests
// can install RAISE(ABORT) triggers — the same fault-injection technique
// the store package tests use.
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

// TestVerifyWorkspacePersistenceFailures proves unverifiable run records
// fail closed: when the lifecycle writes abort, required verification
// reports failure (never success), the command does not run when it was
// never marked started, zombie rows are forced terminal so they cannot
// block later triggers, and verification recovers once writes succeed.
func TestVerifyWorkspacePersistenceFailures(t *testing.T) {
	ctx := context.Background()
	exec := &fakeExec{version: "v1"}
	m, st, th, ch, dbPath := verifyFixture(t, exec)

	// Phase 1: MarkWorkflowRunRunning aborts — the command must not run
	// and the stuck 'queued' row must be forced terminal.
	fdb := faultDB(t, dbPath)
	if _, err := fdb.ExecContext(ctx, `
		CREATE TRIGGER fail_mark_running BEFORE UPDATE ON workflow_runs
		WHEN NEW.status = 'running' AND OLD.status = 'queued'
		BEGIN SELECT RAISE(ABORT, 'forced mark-running failure'); END`); err != nil {
		t.Fatal(err)
	}
	report, ok := m.VerifyWorkspace(ctx, th, ch, "/repo", "dag_integration")
	if ok {
		t.Fatalf("VerifyWorkspace ok=true despite mark-running failure: %q", report)
	}
	if !strings.Contains(report, "状态记录失败") {
		t.Fatalf("report missing record-failure marker: %q", report)
	}
	if n := len(exec.ranCommands()); n != 0 {
		t.Fatalf("command ran %d times without a persisted running state", n)
	}
	if active, _ := st.HasActiveWorkflowRuns(ctx, th.ID); active {
		t.Fatal("queued zombie still counts as active after mark-running failure")
	}

	// Phase 2: terminal 'success' write aborts — command runs but its
	// result is unverifiable; cleanup still clears the zombie.
	if _, err := fdb.ExecContext(ctx, "DROP TRIGGER IF EXISTS fail_mark_running"); err != nil {
		t.Fatal(err)
	}
	if _, err := fdb.ExecContext(ctx, `
		CREATE TRIGGER fail_term_success BEFORE UPDATE ON workflow_runs
		WHEN OLD.status = 'running' AND NEW.status = 'success'
		BEGIN SELECT RAISE(ABORT, 'forced terminal failure'); END`); err != nil {
		t.Fatal(err)
	}
	report, ok = m.VerifyWorkspace(ctx, th, ch, "/repo", "dag_integration")
	if ok {
		t.Fatalf("VerifyWorkspace ok=true despite terminal record failure: %q", report)
	}
	if !strings.Contains(report, "结果记录失败") {
		t.Fatalf("report missing terminal-failure marker: %q", report)
	}
	if n := len(exec.ranCommands()); n != 1 {
		t.Fatalf("expected exactly 1 command run, got %d", n)
	}
	if active, _ := st.HasActiveWorkflowRuns(ctx, th.ID); active {
		t.Fatal("running zombie still counts as active after terminal failure")
	}

	// Phase 3: writes recovered — verification succeeds and failed
	// records do not block or poison the retry.
	if _, err := fdb.ExecContext(ctx, "DROP TRIGGER IF EXISTS fail_term_success"); err != nil {
		t.Fatal(err)
	}
	report, ok = m.VerifyWorkspace(ctx, th, ch, "/repo", "dag_integration")
	if !ok {
		t.Fatalf("VerifyWorkspace still failing after recovery: %q", report)
	}
	if n := len(exec.ranCommands()); n != 2 {
		t.Fatalf("expected re-run after recovery, commands=%d", n)
	}
	runs, err := st.ListWorkflowRuns(ctx, th.ID, 20)
	if err != nil {
		t.Fatal(err)
	}
	var successes int
	for _, r := range runs {
		if r.TaskName == "tests" && r.Status == "success" {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("expected exactly 1 persisted success after recovery, got %d (%+v)", successes, runs)
	}
}

// TestVerifyWorkspaceTreeMutationInvalidatesSuccess proves that when a
// verify command rewrites the tree, the 'success' rows persisted during
// that call are demoted — a later verification of the original version
// must re-run the commands instead of reusing poisoned results.
func TestVerifyWorkspaceTreeMutationInvalidatesSuccess(t *testing.T) {
	ctx := context.Background()
	exec := &fakeExec{version: "v1"}
	var flipped atomic.Bool
	exec.runFn = func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
		// Simulate a verify command that rewrites the tree mid-run —
		// only on the first invocation so the retry verifies cleanly.
		if flipped.CompareAndSwap(false, true) {
			exec.version = "v2"
		}
		return workspace.CommandResult{ExitCode: 0, DurationMs: 5, OutputTail: "ok"}, nil
	}
	m, st, th, ch, _ := verifyFixture(t, exec)

	report, ok := m.VerifyWorkspace(ctx, th, ch, "/repo", "dag_integration")
	if ok {
		t.Fatalf("VerifyWorkspace ok=true despite tree mutation: %q", report)
	}
	if !strings.Contains(report, "改写") {
		t.Fatalf("report missing mutation marker: %q", report)
	}

	// The recorded 'success' must have been demoted to failed.
	runs, err := st.ListWorkflowRuns(ctx, th.ID, 20)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range runs {
		if r.TaskName == "tests" && r.Status == "success" {
			t.Fatalf("mutated-tree success was not invalidated: %+v", r)
		}
	}

	// Tree returns to the original version: dedup must NOT reuse the
	// poisoned success — the command has to run again.
	exec.version = "v1"
	exec.runFn = nil
	before := len(exec.ranCommands())
	report, ok = m.VerifyWorkspace(ctx, th, ch, "/repo", "dag_integration")
	if !ok {
		t.Fatalf("second VerifyWorkspace failed: %q", report)
	}
	if n := len(exec.ranCommands()); n != before+1 {
		t.Fatalf("poisoned success was reused: commands %d -> %d", before, n)
	}
}

func TestVerifyWorkspaceExtra(t *testing.T) {
	ctx := context.Background()

	// 1. Channel with NO VerifyTasks still executes dynamic tasks and blocks on required failure.
	exec1 := &fakeExec{
		version: "v1",
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			if strings.Contains(cmd, "fail") {
				return workspace.CommandResult{ExitCode: 1, DurationMs: 5, OutputTail: "boom"}, nil
			}
			return workspace.CommandResult{ExitCode: 0, DurationMs: 5, OutputTail: "ok"}, nil
		},
	}
	m1, _, th1, ch1, _ := verifyFixture(t, exec1)
	ch1.VerifyTasks = nil
	extraFail := []store.VerifyTask{{Name: "dyn-fail", Command: "fail-cmd", Enabled: true, Required: true, Trigger: "always"}}
	report, ok := m1.VerifyWorkspaceExtra(ctx, th1, ch1, "/repo", "dag_integration", extraFail)
	if ok || !strings.Contains(report, "dyn-fail") {
		t.Fatalf("expected dynamic required failure to block, ok=%v report=%q", ok, report)
	}

	// 2. Channel WITH VerifyTasks + dynamic tasks: both run under separate configHashes
	//    and RequiredGate still sees the channel tasks as passing.
	exec2 := &fakeExec{version: "v1", diff: changedDiff()}
	m2, st2, th2, ch2, _ := verifyFixture(t, exec2)
	extraPass := []store.VerifyTask{{Name: "dyn-ok", Command: "echo ok", Enabled: true, Required: true, Trigger: "always"}}
	report2, ok2 := m2.VerifyWorkspaceExtra(ctx, th2, ch2, "/repo", "dag_integration", extraPass)
	if !ok2 || !strings.Contains(report2, "dyn-ok") {
		t.Fatalf("expected both channel and dynamic tasks to pass, ok=%v report=%q", ok2, report2)
	}
	if passed, detail := m2.RequiredGate(ctx, th2, ch2); !passed {
		t.Fatalf("RequiredGate should pass after VerifyWorkspaceExtra: %s", detail)
	}
	runs, err := st2.ListWorkflowRuns(ctx, th2.ID, 20)
	if err != nil {
		t.Fatal(err)
	}
	chHash := configHash(ch2.VerifyTasks)
	dynHash := configHash(extraPass)
	if chHash == dynHash {
		t.Fatal("channel and dynamic configHash must differ")
	}
	var sawCh, sawDyn bool
	for _, r := range runs {
		if r.TaskName == "tests" && r.ConfigHash == chHash && r.Status == "success" {
			sawCh = true
		}
		if r.TaskName == "dyn-ok" && r.ConfigHash == dynHash && r.Status == "success" {
			sawDyn = true
		}
	}
	if !sawCh || !sawDyn {
		t.Fatalf("expected separate configHash runs, sawCh=%v sawDyn=%v runs=%+v", sawCh, sawDyn, runs)
	}

	// 3. Dynamic task mutating the tree invalidates its success and fails.
	exec3 := &fakeExec{version: "v1"}
	exec3.runFn = func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
		exec3.version = "v2"
		return workspace.CommandResult{ExitCode: 0, DurationMs: 5, OutputTail: "ok"}, nil
	}
	m3, _, th3, ch3, _ := verifyFixture(t, exec3)
	ch3.VerifyTasks = nil
	report3, ok3 := m3.VerifyWorkspaceExtra(ctx, th3, ch3, "/repo", "dag_integration", extraPass)
	if ok3 || !strings.Contains(report3, "改写") {
		t.Fatalf("expected tree mutation failure, ok=%v report=%q", ok3, report3)
	}
}

func TestTriggerExtra(t *testing.T) {
	ctx := context.Background()
	exec := &fakeExec{version: "v1", diff: changedDiff()}
	m, st, th, ch := wfFixture(t, exec)
	ch.VerifyTasks = nil

	extra := []store.VerifyTask{{Name: "dyn-async", Command: "echo async", Enabled: true, Required: true, Trigger: "always"}}
	res := m.TriggerExtra(ctx, th, ch, "run-1", "agent_verify", extra)
	if res.Failed != "" || res.Started != 1 {
		t.Fatalf("unexpected TriggerExtra result: %+v", res)
	}
	runs := waitRuns(t, st, th.ID, 1)
	if len(runs) != 1 || runs[0].TaskName != "dyn-async" || runs[0].Status != "success" {
		t.Fatalf("unexpected async dynamic runs: %+v", runs)
	}
}
