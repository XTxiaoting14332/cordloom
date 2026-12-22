package workflow

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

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

func TestVerifyDagReviewNoopAndInvalidWorkspace(t *testing.T) {
	ctx := context.Background()
	exec := &fakeExec{version: "tree:v1"}
	m, st, th, ch, _ := verifyFixture(t, exec)

	// Empty task list is a no-op.
	if report, ok := m.VerifyDagReview(ctx, th, ch, "", nil); !ok || report != "" {
		t.Fatalf("empty tasks = (%q, %v), want (\"\", true)", report, ok)
	}

	// Only disabled tasks is also a no-op.
	disabled := []store.VerifyTask{{Name: "off", Command: "false", Enabled: false, Required: true}}
	if report, ok := m.VerifyDagReview(ctx, th, ch, "", disabled); !ok || report != "" {
		t.Fatalf("disabled tasks = (%q, %v), want (\"\", true)", report, ok)
	}

	// Non-empty enabled config must NOT silently skip on empty/whitespace wsPath,
	// even if the thread itself is not a worktree thread.
	nonWT := th
	nonWT.WorkspaceType = "empty"
	tasks := []store.VerifyTask{{Name: "tests", Command: "go test ./...", Enabled: true, Required: true}}
	for _, ws := range []string{"", "   "} {
		if report, ok := m.VerifyDagReview(ctx, nonWT, ch, ws, tasks); ok || !strings.Contains(report, "工作区路径") {
			t.Fatalf("ws=%q got (%q, %v), want explicit failure", ws, report, ok)
		}
	}
	if n := len(exec.ranCommands()); n != 0 {
		t.Fatalf("commands executed on invalid workspace: %d", n)
	}
	if runs, _ := st.ListWorkflowRuns(ctx, th.ID, 10); len(runs) != 0 {
		t.Fatalf("runs persisted on invalid workspace: %+v", runs)
	}
}

func TestVerifyDagReviewSuccessAndReuse(t *testing.T) {
	ctx := context.Background()
	var seenWS, seenNode []string
	var mu sync.Mutex
	exec := &fakeExec{version: "tree:v1"}
	m := New(openWFStore(t), func(nodeID string) (Executor, error) {
		mu.Lock()
		seenNode = append(seenNode, nodeID)
		mu.Unlock()
		return &recordingExec{
			fakeExec: exec,
			onWS: func(wsPath string) {
				mu.Lock()
				seenWS = append(seenWS, wsPath)
				mu.Unlock()
			},
		}, nil
	}, nil)
	t.Cleanup(func() { m.Shutdown(context.Background()) })

	th := store.Thread{ID: "th-rev", ChannelID: "ch-1", NodeID: "", WorkspacePath: "/parent-ws", WorkspaceType: "dir"}
	ch := store.Channel{ID: "ch-1", NodeID: "local"}
	tasks := []store.VerifyTask{
		{Name: "tests", Command: "go test ./...", Enabled: true, Required: true},
		{Name: "disabled", Command: "false", Enabled: false, Required: true},
	}

	report, ok := m.VerifyDagReview(ctx, th, ch, "/review-ws", tasks)
	if !ok || !strings.Contains(report, "tests：success") {
		t.Fatalf("first VerifyDagReview = (%q, %v)", report, ok)
	}
	mu.Lock()
	if len(seenNode) == 0 || seenNode[0] != "local" {
		t.Fatalf("expected normalized bound node 'local', got %v", seenNode)
	}
	if len(seenWS) == 0 || seenWS[0] != "/review-ws" {
		t.Fatalf("expected independent review wsPath '/review-ws', got %v", seenWS)
	}
	mu.Unlock()

	runs, err := m.store.ListWorkflowRuns(ctx, th.ID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 || runs[0].Trigger != "dag_review" || runs[0].Status != "success" || runs[0].WorkspaceVersion != "tree:v1" {
		t.Fatalf("unexpected persisted runs: %+v", runs)
	}

	// Same thread + version + config -> reused without re-running command.
	report, ok = m.VerifyDagReview(ctx, th, ch, "/review-ws", tasks)
	if !ok || !strings.Contains(report, "复用已验证结果") {
		t.Fatalf("reuse VerifyDagReview = (%q, %v)", report, ok)
	}
	if n := len(exec.ranCommands()); n != 1 {
		t.Fatalf("expected command reuse (1 run), got %d", n)
	}

	// Different thread must NOT reuse th-rev's cached success.
	other := th
	other.ID = "th-other"
	report, ok = m.VerifyDagReview(ctx, other, ch, "/review-ws", tasks)
	if !ok || strings.Contains(report, "复用已验证结果") {
		t.Fatalf("other thread reused cached success: (%q, %v)", report, ok)
	}
	if n := len(exec.ranCommands()); n != 2 {
		t.Fatalf("expected fresh run for other thread, got %d", n)
	}

	// New workspace version -> re-runs.
	exec.mu.Lock()
	exec.version = "tree:v2"
	exec.mu.Unlock()
	report, ok = m.VerifyDagReview(ctx, th, ch, "/review-ws", tasks)
	if !ok || strings.Contains(report, "复用已验证结果") {
		t.Fatalf("new version reused stale success: (%q, %v)", report, ok)
	}
	if n := len(exec.ranCommands()); n != 3 {
		t.Fatalf("expected fresh run for new version, got %d", n)
	}

	// Changed task config on same version -> re-runs.
	changedTasks := []store.VerifyTask{
		{Name: "tests", Command: "go test -race ./...", Enabled: true, Required: true},
	}
	report, ok = m.VerifyDagReview(ctx, th, ch, "/review-ws", changedTasks)
	if !ok || strings.Contains(report, "复用已验证结果") {
		t.Fatalf("changed config reused stale success: (%q, %v)", report, ok)
	}
	if n := len(exec.ranCommands()); n != 4 {
		t.Fatalf("expected fresh run for changed config, got %d", n)
	}
}

type recordingExec struct {
	*fakeExec
	onWS func(wsPath string)
}

func (r *recordingExec) WorkspaceVersion(ctx context.Context, wsPath string) (string, error) {
	if r.onWS != nil {
		r.onWS(wsPath)
	}
	return r.fakeExec.WorkspaceVersion(ctx, wsPath)
}

func (r *recordingExec) RunCommand(ctx context.Context, wsPath, command string, timeoutSec int) (workspace.CommandResult, error) {
	if r.onWS != nil {
		r.onWS(wsPath)
	}
	return r.fakeExec.RunCommand(ctx, wsPath, command, timeoutSec)
}

func TestVerifyDagReviewFailureOptionalTimeoutAndProbeErrors(t *testing.T) {
	ctx := context.Background()

	// 1. Optional task failure does not block review; required failure blocks.
	exec := &fakeExec{
		version: "tree:v1",
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			if strings.Contains(cmd, "opt-fail") {
				return workspace.CommandResult{ExitCode: 1, OutputTail: "optional err"}, nil
			}
			if strings.Contains(cmd, "req-timeout") {
				return workspace.CommandResult{TimedOut: true, ExitCode: -1}, nil
			}
			if strings.Contains(cmd, "req-fail") {
				return workspace.CommandResult{ExitCode: 2, OutputTail: "boom"}, nil
			}
			return workspace.CommandResult{ExitCode: 0}, nil
		},
	}
	m, _, th, ch, _ := verifyFixture(t, exec)
	report, ok := m.VerifyDagReview(ctx, th, ch, "/review-ws", []store.VerifyTask{
		{Name: "req-ok", Command: "ok", Enabled: true, Required: true},
		{Name: "opt", Command: "opt-fail", Enabled: true, Required: false},
	})
	if !ok || !strings.Contains(report, "可选验证未通过") || !strings.Contains(report, "opt(failed)") {
		t.Fatalf("optional failure = (%q, %v), want ok=true with warning", report, ok)
	}

	report, ok = m.VerifyDagReview(ctx, th, ch, "/review-ws", []store.VerifyTask{
		{Name: "req", Command: "req-fail", Enabled: true, Required: true},
		{Name: "opt", Command: "opt-fail", Enabled: true, Required: false},
	})
	if ok || !strings.Contains(report, "必需验证未通过") || !strings.Contains(report, "req(failed)") {
		t.Fatalf("required failure = (%q, %v), want ok=false", report, ok)
	}

	report, ok = m.VerifyDagReview(ctx, th, ch, "/review-ws", []store.VerifyTask{
		{Name: "tmo", Command: "req-timeout", Enabled: true, Required: true, TimeoutSec: 5},
	})
	if ok || !strings.Contains(report, "tmo(timeout)") {
		t.Fatalf("required timeout = (%q, %v), want ok=false timeout", report, ok)
	}

	// 2. Node unavailable fails closed.
	mNoExec := New(openWFStore(t), func(nodeID string) (Executor, error) {
		return nil, errors.New("node offline")
	}, nil)
	t.Cleanup(func() { mNoExec.Shutdown(context.Background()) })
	if report, ok := mNoExec.VerifyDagReview(ctx, th, ch, "/review-ws", []store.VerifyTask{
		{Name: "tests", Command: "go test", Enabled: true, Required: true},
	}); ok || !strings.Contains(report, "执行节点不可用") {
		t.Fatalf("node offline = (%q, %v)", report, ok)
	}

	// 3. Version probe error (old worker) fails closed with upgrade hint.
	execProbeErr := &fakeExec{versionErr: errors.New("unknown method: workspace.version")}
	mProbe, _, thP, chP, _ := verifyFixture(t, execProbeErr)
	if report, ok := mProbe.VerifyDagReview(ctx, thP, chP, "/review-ws", []store.VerifyTask{
		{Name: "tests", Command: "go test", Enabled: true, Required: true},
	}); ok || !strings.Contains(report, "升级") {
		t.Fatalf("version probe error = (%q, %v)", report, ok)
	}

	// 4. Empty version string without error fails closed.
	execEmptyVer := &fakeExec{version: "   "}
	mEmpty, _, thE, chE, _ := verifyFixture(t, execEmptyVer)
	if report, ok := mEmpty.VerifyDagReview(ctx, thE, chE, "/review-ws", []store.VerifyTask{
		{Name: "tests", Command: "go test", Enabled: true, Required: true},
	}); ok || !strings.Contains(report, "工作区版本为空") {
		t.Fatalf("empty version = (%q, %v)", report, ok)
	}
}

func TestVerifyDagReviewCancellation(t *testing.T) {
	// 1. Pre-cancelled context does not run commands or persist queued rows.
	exec := &fakeExec{version: "tree:v1"}
	m, st, th, ch, _ := verifyFixture(t, exec)
	preCtx, preCancel := context.WithCancel(context.Background())
	preCancel()
	tasks := []store.VerifyTask{{Name: "tests", Command: "go test", Enabled: true, Required: true}}
	if report, ok := m.VerifyDagReview(preCtx, th, ch, "/review-ws", tasks); ok || !strings.Contains(report, "已取消") {
		t.Fatalf("pre-cancelled = (%q, %v)", report, ok)
	}
	if len(exec.ranCommands()) != 0 {
		t.Fatal("command ran with pre-cancelled ctx")
	}

	// 2. Caller context cancellation while running marks runs cancelled.
	started := make(chan struct{}, 2)
	execRun := &fakeExec{
		version: "tree:v1",
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			started <- struct{}{}
			<-ctx.Done()
			return workspace.CommandResult{}, ctx.Err()
		},
	}
	m2, st2, th2, ch2, _ := verifyFixture(t, execRun)
	ctx2, cancel2 := context.WithCancel(context.Background())
	resCh := make(chan struct {
		report string
		ok     bool
	}, 1)
	go func() {
		r, ok := m2.VerifyDagReview(ctx2, th2, ch2, "/review-ws", tasks)
		resCh <- struct {
			report string
			ok     bool
		}{r, ok}
	}()
	<-started
	cancel2()
	res := <-resCh
	if res.ok || !strings.Contains(res.report, "已取消") {
		t.Fatalf("cancelled run = (%q, %v)", res.report, res.ok)
	}
	runs2, _ := st2.ListWorkflowRuns(context.Background(), th2.ID, 10)
	if len(runs2) != 1 || runs2[0].Status != "cancelled" {
		t.Fatalf("expected cancelled run record, got %+v", runs2)
	}

	// 3. CancelThread also cancels an in-flight VerifyDagReview run cleanly.
	started3 := make(chan struct{}, 1)
	exec3 := &fakeExec{
		version: "tree:v1",
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			started3 <- struct{}{}
			<-ctx.Done()
			return workspace.CommandResult{}, ctx.Err()
		},
	}
	m3, st3, th3, ch3, _ := verifyFixture(t, exec3)
	resCh3 := make(chan struct {
		report string
		ok     bool
	}, 1)
	go func() {
		r, ok := m3.VerifyDagReview(context.Background(), th3, ch3, "/review-ws", tasks)
		resCh3 <- struct {
			report string
			ok     bool
		}{r, ok}
	}()
	<-started3
	m3.CancelThread(context.Background(), th3.ID)
	res3 := <-resCh3
	if res3.ok || !strings.Contains(res3.report, "已取消") {
		t.Fatalf("CancelThread review = (%q, %v)", res3.report, res3.ok)
	}
	runs3, _ := st3.ListWorkflowRuns(context.Background(), th3.ID, 10)
	if len(runs3) != 1 || runs3[0].Status != "cancelled" {
		t.Fatalf("expected cancelled run after CancelThread, got %+v", runs3)
	}
	_ = st
}

func TestVerifyDagReviewConcurrencyLimit(t *testing.T) {
	ctx := context.Background()

	// 1. Channel batch bound = 1 serializes tasks within one VerifyDagReview call.
	var inFlight, maxInFlight atomic.Int32
	exec := &fakeExec{
		version: "tree:v1",
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			n := inFlight.Add(1)
			for {
				old := maxInFlight.Load()
				if n <= old || maxInFlight.CompareAndSwap(old, n) {
					break
				}
			}
			time.Sleep(40 * time.Millisecond)
			inFlight.Add(-1)
			return workspace.CommandResult{ExitCode: 0}, nil
		},
	}
	m, _, th, ch, _ := verifyFixture(t, exec)
	ch.VerifyMaxConcurrent = 1
	tasks := []store.VerifyTask{
		{Name: "t1", Command: "cmd1", Enabled: true, Required: true},
		{Name: "t2", Command: "cmd2", Enabled: true, Required: true},
		{Name: "t3", Command: "cmd3", Enabled: true, Required: true},
	}
	report, ok := m.VerifyDagReview(ctx, th, ch, "/review-ws", tasks)
	if !ok {
		t.Fatalf("serialized review failed: %q", report)
	}
	if got := maxInFlight.Load(); got != 1 {
		t.Fatalf("max concurrent tasks = %d, want 1", got)
	}

	// 2. Per-task MaxConcurrent = 1 serializes across concurrent VerifyDagReview calls.
	inFlight.Store(0)
	maxInFlight.Store(0)
	ch.VerifyMaxConcurrent = 4
	th2 := th
	th2.ID = "th-2"
	sharedTask := []store.VerifyTask{
		{Name: "shared", Command: "cmd", Enabled: true, Required: true, MaxConcurrent: 1},
	}
	var wg sync.WaitGroup
	errs := make(chan string, 2)
	for _, thread := range []store.Thread{th, th2} {
		thread := thread
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, ok := m.VerifyDagReview(ctx, thread, ch, "/review-ws", sharedTask)
			if !ok {
				errs <- fmt.Sprintf("%s failed: %s", thread.ID, r)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatal(e)
	}
	if got := maxInFlight.Load(); got != 1 {
		t.Fatalf("cross-call max concurrent = %d, want 1", got)
	}
}

func TestVerifyDagReviewCacheIsolation(t *testing.T) {
	ctx := context.Background()
	exec := &fakeExec{version: "tree:v1", diff: changedDiff()}
	m, st, th, ch, _ := verifyFixture(t, exec)

	// Identical task definition as channel verify_tasks.
	reviewTasks := ch.EnabledVerifyTasks()
	chHash := configHash(ch.VerifyTasks)
	revHash := configHashWithNamespace(configNamespaceDagReview, reviewTasks)
	if chHash == revHash {
		t.Fatalf("dag_review config hash collided with channel hash: %s", chHash)
	}

	// Single-card review succeeds on tree:v1.
	report, ok := m.VerifyDagReview(ctx, th, ch, "/review-ws", reviewTasks)
	if !ok {
		t.Fatalf("VerifyDagReview failed: %q", report)
	}
	runs, err := st.ListWorkflowRuns(ctx, th.ID, 10)
	if err != nil || len(runs) != 1 || runs[0].Trigger != "dag_review" || runs[0].ConfigHash != revHash {
		t.Fatalf("unexpected dag_review run: %+v err=%v", runs, err)
	}

	// Channel RequiredGate MUST NOT pass from dag_review alone.
	if passed, detail := m.RequiredGate(ctx, th, ch); passed {
		t.Fatalf("RequiredGate falsely satisfied by dag_review (%q)", detail)
	}

	// Note must mark the dag_review result stale relative to channel config.
	if note := m.Note(ctx, th, ch); !strings.Contains(note, "⚠️") {
		t.Fatalf("Note did not isolate dag_review result: %q", note)
	}

	// Integration VerifyWorkspace must NOT reuse dag_review cache.
	before := len(exec.ranCommands())
	ireport, iok := m.VerifyWorkspace(ctx, th, ch, "/integration-ws", "dag_integration")
	if !iok || strings.Contains(ireport, "复用已验证结果") {
		t.Fatalf("VerifyWorkspace reused dag_review cache: (%q, %v)", ireport, iok)
	}
	if n := len(exec.ranCommands()); n != before+1 {
		t.Fatalf("expected integration command to run, commands %d -> %d", before, n)
	}
	if passed, detail := m.RequiredGate(ctx, th, ch); !passed {
		t.Fatalf("RequiredGate failed after integration verify: %s", detail)
	}

	// Reverse direction: dag_review on a new version must NOT reuse VerifyWorkspace cache.
	exec.mu.Lock()
	exec.version = "tree:v2"
	exec.mu.Unlock()
	if _, ok := m.VerifyWorkspace(ctx, th, ch, "/integration-ws", "dag_integration"); !ok {
		t.Fatal("integration verify v2 failed")
	}
	before = len(exec.ranCommands())
	r2, ok2 := m.VerifyDagReview(ctx, th, ch, "/review-ws", reviewTasks)
	if !ok2 || strings.Contains(r2, "复用已验证结果") {
		t.Fatalf("VerifyDagReview reused integration cache: (%q, %v)", r2, ok2)
	}
	if n := len(exec.ranCommands()); n != before+1 {
		t.Fatalf("expected dag_review command to run on v2, commands %d -> %d", before, n)
	}
}

func TestVerifyDagReviewWorkspaceMutationInvalidatesSuccess(t *testing.T) {
	ctx := context.Background()
	var flipped atomic.Bool
	exec := &fakeExec{version: "tree:v1"}
	exec.runFn = func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
		if flipped.CompareAndSwap(false, true) {
			exec.mu.Lock()
			exec.version = "tree:v2"
			exec.mu.Unlock()
		}
		return workspace.CommandResult{ExitCode: 0, DurationMs: 5, OutputTail: "ok"}, nil
	}
	m, st, th, ch, _ := verifyFixture(t, exec)
	tasks := []store.VerifyTask{{Name: "tests", Command: "go test ./...", Enabled: true, Required: true}}

	report, ok := m.VerifyDagReview(ctx, th, ch, "/review-ws", tasks)
	if ok || !strings.Contains(report, "改写") {
		t.Fatalf("expected mutation failure, got (%q, %v)", report, ok)
	}

	runs, err := st.ListWorkflowRuns(ctx, th.ID, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range runs {
		if r.Status == "success" {
			t.Fatalf("mutated success was not invalidated: %+v", r)
		}
	}

	// Restoring version to v1 must NOT reuse the invalidated run.
	exec.mu.Lock()
	exec.version = "tree:v1"
	exec.runFn = nil
	exec.mu.Unlock()
	before := len(exec.ranCommands())
	report, ok = m.VerifyDagReview(ctx, th, ch, "/review-ws", tasks)
	if !ok || strings.Contains(report, "复用已验证结果") {
		t.Fatalf("invalidated run reused: (%q, %v)", report, ok)
	}
	if n := len(exec.ranCommands()); n != before+1 {
		t.Fatalf("expected re-run after invalidation, commands %d -> %d", before, n)
	}

	// Post-run version probe failure invalidates recorded successes and fails closed.
	var calls atomic.Int32
	exec2 := &funcVersionExec{
		fakeExec: &fakeExec{version: "tree:v1"},
		versionFn: func() (string, error) {
			if calls.Add(1) >= 2 {
				return "", errors.New("probe lost")
			}
			return "tree:v1", nil
		},
	}
	st2 := openWFStore(t)
	m2 := New(st2, func(nodeID string) (Executor, error) { return exec2, nil }, nil)
	t.Cleanup(func() { m2.Shutdown(context.Background()) })
	report2, ok2 := m2.VerifyDagReview(ctx, th, ch, "/review-ws", tasks)
	if ok2 || !strings.Contains(report2, "无法复核工作区版本") {
		t.Fatalf("post-run probe failure = (%q, %v)", report2, ok2)
	}
	runs2, _ := st2.ListWorkflowRuns(ctx, th.ID, 10)
	for _, r := range runs2 {
		if r.Status == "success" {
			t.Fatalf("unverifiable post-run success was not invalidated: %+v", r)
		}
	}

	// Prior verified run on v1 under hash([a]) must remain intact while the
	// mutated batch under hash([a,b]) invalidates every success produced in it.
	var flipMix atomic.Bool
	var execMix *fakeExec
	execMix = &fakeExec{
		version: "tree:v1",
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			if cmd == "mutate" && flipMix.CompareAndSwap(false, true) {
				execMix.mu.Lock()
				execMix.version = "tree:v2"
				execMix.mu.Unlock()
			}
			return workspace.CommandResult{ExitCode: 0}, nil
		},
	}
	mMix, stMix, thMix, chMix, _ := verifyFixture(t, execMix)
	taskA := store.VerifyTask{Name: "a", Command: "ok", Enabled: true, Required: true}
	taskB := store.VerifyTask{Name: "b", Command: "mutate", Enabled: true, Required: true}
	hashA := configHashWithNamespace(configNamespaceDagReview, []store.VerifyTask{taskA})
	hashAB := configHashWithNamespace(configNamespaceDagReview, []store.VerifyTask{taskA, taskB})
	if r, ok := mMix.VerifyDagReview(ctx, thMix, chMix, "/review-ws", []store.VerifyTask{taskA}); !ok {
		t.Fatalf("seed taskA failed: %q", r)
	}
	if r, ok := mMix.VerifyDagReview(ctx, thMix, chMix, "/review-ws", []store.VerifyTask{taskA, taskB}); ok || !strings.Contains(r, "改写") {
		t.Fatalf("mixed mutation = (%q, %v)", r, ok)
	}
	runsMix, _ := stMix.ListWorkflowRuns(ctx, thMix.ID, 10)
	var sawHashASuccess, sawHashABSuccess bool
	for _, r := range runsMix {
		if r.ConfigHash == hashA && r.Status == "success" {
			sawHashASuccess = true
		}
		if r.ConfigHash == hashAB && r.Status == "success" {
			sawHashABSuccess = true
		}
	}
	if !sawHashASuccess || sawHashABSuccess {
		t.Fatalf("expected hashA success preserved and hashAB invalidated, hashA=%v hashAB=%v runs=%+v", sawHashASuccess, sawHashABSuccess, runsMix)
	}
}

type funcVersionExec struct {
	*fakeExec
	versionFn func() (string, error)
}

func (f *funcVersionExec) WorkspaceVersion(ctx context.Context, wsPath string) (string, error) {
	return f.versionFn()
}

func TestVerifyDagReviewPersistenceFailures(t *testing.T) {
	ctx := context.Background()
	exec := &fakeExec{version: "tree:v1"}
	m, st, th, ch, dbPath := verifyFixture(t, exec)
	tasks := []store.VerifyTask{{Name: "tests", Command: "go test ./...", Enabled: true, Required: true}}
	fdb := faultDB(t, dbPath)

	// 1. CreateWorkflowRun failure blocks required verification without running command.
	if _, err := fdb.ExecContext(ctx, `
		CREATE TRIGGER fail_insert BEFORE INSERT ON workflow_runs
		BEGIN SELECT RAISE(ABORT, 'forced insert failure'); END`); err != nil {
		t.Fatal(err)
	}
	if report, ok := m.VerifyDagReview(ctx, th, ch, "/review-ws", tasks); ok || !strings.Contains(report, "记录失败") {
		t.Fatalf("insert failure = (%q, %v)", report, ok)
	}
	if len(exec.ranCommands()) != 0 {
		t.Fatal("command ran despite CreateWorkflowRun failure")
	}
	_, _ = fdb.ExecContext(ctx, "DROP TRIGGER IF EXISTS fail_insert")

	// 2. MarkWorkflowRunRunning failure blocks without running command and clears zombie.
	if _, err := fdb.ExecContext(ctx, `
		CREATE TRIGGER fail_mark_running BEFORE UPDATE ON workflow_runs
		WHEN NEW.status = 'running' AND OLD.status = 'queued'
		BEGIN SELECT RAISE(ABORT, 'forced mark-running failure'); END`); err != nil {
		t.Fatal(err)
	}
	if report, ok := m.VerifyDagReview(ctx, th, ch, "/review-ws", tasks); ok || !strings.Contains(report, "状态记录失败") {
		t.Fatalf("mark-running failure = (%q, %v)", report, ok)
	}
	if len(exec.ranCommands()) != 0 {
		t.Fatal("command ran despite MarkWorkflowRunRunning failure")
	}
	if active, _ := st.HasActiveWorkflowRuns(ctx, th.ID); active {
		t.Fatal("queued zombie still active after mark-running failure")
	}
	_, _ = fdb.ExecContext(ctx, "DROP TRIGGER IF EXISTS fail_mark_running")

	// 3. Terminal status write failure fails closed and clears zombie.
	if _, err := fdb.ExecContext(ctx, `
		CREATE TRIGGER fail_term_success BEFORE UPDATE ON workflow_runs
		WHEN OLD.status = 'running' AND NEW.status = 'success'
		BEGIN SELECT RAISE(ABORT, 'forced terminal failure'); END`); err != nil {
		t.Fatal(err)
	}
	if report, ok := m.VerifyDagReview(ctx, th, ch, "/review-ws", tasks); ok || !strings.Contains(report, "结果记录失败") {
		t.Fatalf("terminal write failure = (%q, %v)", report, ok)
	}
	if active, _ := st.HasActiveWorkflowRuns(ctx, th.ID); active {
		t.Fatal("running zombie still active after terminal write failure")
	}
	_, _ = fdb.ExecContext(ctx, "DROP TRIGGER IF EXISTS fail_term_success")

	// 4. Rejecting a mutated-tree run fails closed, reports it, and never leaves a success row.
	if _, err := fdb.ExecContext(ctx, `
		CREATE TRIGGER fail_invalidate BEFORE UPDATE ON workflow_runs
		WHEN OLD.status = 'running' AND NEW.status = 'failed'
		BEGIN SELECT RAISE(ABORT, 'forced invalidate failure'); END`); err != nil {
		t.Fatal(err)
	}
	var flipInv atomic.Bool
	exec.mu.Lock()
	exec.runFn = func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
		if flipInv.CompareAndSwap(false, true) {
			exec.mu.Lock()
			exec.version = "tree:v2"
			exec.mu.Unlock()
		}
		return workspace.CommandResult{ExitCode: 0}, nil
	}
	exec.mu.Unlock()
	if report, ok := m.VerifyDagReview(ctx, th, ch, "/review-ws", tasks); ok || !strings.Contains(report, "作废失败") {
		t.Fatalf("invalidate failure = (%q, %v)", report, ok)
	}
	if active, _ := st.HasActiveWorkflowRuns(ctx, th.ID); active {
		t.Fatal("running zombie still active after reject failure")
	}
	_, _ = fdb.ExecContext(ctx, "DROP TRIGGER IF EXISTS fail_invalidate")
	exec.mu.Lock()
	exec.version = "tree:v1"
	exec.runFn = nil
	exec.mu.Unlock()

	// 5. Recovery succeeds cleanly (on a clean version with no poisoned row).
	exec.mu.Lock()
	exec.version = "tree:v3"
	exec.mu.Unlock()
	if report, ok := m.VerifyDagReview(ctx, th, ch, "/review-ws", tasks); !ok {
		t.Fatalf("expected recovery success, got %q", report)
	}
	runs, _ := st.ListWorkflowRuns(ctx, th.ID, 20)
	var successes int
	for _, r := range runs {
		if r.Trigger == "dag_review" && r.WorkspaceVersion == "tree:v3" && r.Status == "success" {
			successes++
		}
	}
	if successes != 1 {
		t.Fatalf("expected 1 persisted success after recovery on tree:v3, got %d (%+v)", successes, runs)
	}
}

func TestVerifyDagReviewReportSanitizedAndBounded(t *testing.T) {
	ctx := context.Background()
	secret := "sk-super-secret-value-1234567890"
	exec := &fakeExec{
		version: "tree:v1",
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			return workspace.CommandResult{ExitCode: 1, OutputTail: "token=" + secret + " RAW_OUTPUT_LEAK"}, nil
		},
	}
	m, _, th, ch, _ := verifyFixture(t, exec)

	// 1. Secrets in task names and raw command output never leak into report.
	report, ok := m.VerifyDagReview(ctx, th, ch, "/review-ws", []store.VerifyTask{
		{Name: "check api_key=" + secret, Command: "fail", Enabled: true, Required: true},
	})
	if ok {
		t.Fatalf("expected failure, got ok=true report=%q", report)
	}
	if strings.Contains(report, secret) || strings.Contains(report, "RAW_OUTPUT_LEAK") {
		t.Fatalf("report leaked secret or raw output: %q", report)
	}

	// 2. Secrets in node/version errors are redacted.
	mErr := New(openWFStore(t), func(nodeID string) (Executor, error) {
		return nil, errors.New("Authorization: Bearer " + secret)
	}, nil)
	t.Cleanup(func() { mErr.Shutdown(context.Background()) })
	errReport, errOK := mErr.VerifyDagReview(ctx, th, ch, "/review-ws", []store.VerifyTask{
		{Name: "tests", Command: "ok", Enabled: true, Required: true},
	})
	if errOK || strings.Contains(errReport, secret) {
		t.Fatalf("error report leaked secret: ok=%v report=%q", errOK, errReport)
	}

	// 3. Large task sets stay bounded while keeping the failure footer verdict.
	execOK := &fakeExec{
		version: "tree:v1",
		runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
			if cmd == "fail-last" {
				return workspace.CommandResult{ExitCode: 1}, nil
			}
			return workspace.CommandResult{ExitCode: 0}, nil
		},
	}
	mBig, _, thBig, chBig, _ := verifyFixture(t, execOK)
	var many []store.VerifyTask
	for i := 0; i < 60; i++ {
		many = append(many, store.VerifyTask{
			Name:     fmt.Sprintf("verification-task-with-a-long-name-%02d", i),
			Command:  "ok",
			Enabled:  true,
			Required: false,
		})
	}
	many = append(many, store.VerifyTask{
		Name:     "final-required",
		Command:  "fail-last",
		Enabled:  true,
		Required: true,
	})
	bigReport, bigOK := mBig.VerifyDagReview(ctx, thBig, chBig, "/review-ws", many)
	if bigOK {
		t.Fatalf("expected failure for final-required task: %q", bigReport)
	}
	if n := utf8.RuneCountInString(bigReport); n > maxDagReviewReportRunes {
		t.Fatalf("report exceeded bound: %d > %d runes", n, maxDagReviewReportRunes)
	}
	if !strings.Contains(bigReport, "必需验证未通过") || !strings.Contains(bigReport, "final-required") {
		t.Fatalf("bounded report lost authoritative footer: %q", bigReport)
	}
}

type ctxTagKey struct{}

type ctxControlledExec struct {
	*fakeExec
	versionFn func(ctx context.Context, wsPath string) (string, error)
	runFn     func(ctx context.Context, cmd string) (workspace.CommandResult, error)
}

func (e *ctxControlledExec) WorkspaceVersion(ctx context.Context, wsPath string) (string, error) {
	if e.versionFn != nil {
		return e.versionFn(ctx, wsPath)
	}
	return e.fakeExec.WorkspaceVersion(ctx, wsPath)
}

func (e *ctxControlledExec) RunCommand(ctx context.Context, wsPath, command string, timeoutSec int) (workspace.CommandResult, error) {
	if e.runFn != nil {
		return e.runFn(ctx, command)
	}
	return e.fakeExec.RunCommand(ctx, wsPath, command, timeoutSec)
}

func TestVerifyDagReviewNoReuseBeforeVersionRecheck(t *testing.T) {
	type reviewResult struct {
		report string
		ok     bool
	}
	tasks := []store.VerifyTask{{Name: "tests", Command: "go test ./...", Enabled: true, Required: true}}
	cfgHash := configHashWithNamespace(configNamespaceDagReview, tasks)

	findRun := func(t *testing.T, st *store.Store, threadID, runID string) store.WorkflowRun {
		t.Helper()
		runs, err := st.ListWorkflowRuns(context.Background(), threadID, 20)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range runs {
			if r.ID == runID {
				return r
			}
		}
		t.Fatalf("run %s not found in %+v", runID, runs)
		return store.WorkflowRun{}
	}

	ctxFixture := func(t *testing.T, exec Executor) (*Manager, *store.Store, store.Thread, store.Channel) {
		t.Helper()
		st := openWFStore(t)
		m := New(st, func(nodeID string) (Executor, error) { return exec, nil }, nil)
		t.Cleanup(func() { m.Shutdown(context.Background()) })
		th := store.Thread{ID: "th-1", ChannelID: "ch-1", NodeID: "local", WorkspacePath: "/ws", WorkspaceType: "worktree"}
		ch := store.Channel{ID: "ch-1", NodeID: "local", VerifyMaxConcurrent: 2}
		return m, st, th, ch
	}

	t.Run("recheck_success_blocks_concurrent_reuse_then_publishes", func(t *testing.T) {
		var call1Ver atomic.Int32
		var call2Ran, call3Ran atomic.Bool
		recheckEntered := make(chan struct{})
		releaseRecheck := make(chan struct{})

		exec := &ctxControlledExec{
			fakeExec: &fakeExec{version: "tree:v1"},
			versionFn: func(ctx context.Context, wsPath string) (string, error) {
				if ctx.Value(ctxTagKey{}) == "call1" && call1Ver.Add(1) == 2 {
					close(recheckEntered)
					select {
					case <-releaseRecheck:
					case <-ctx.Done():
						return "", ctx.Err()
					}
				}
				return "tree:v1", nil
			},
			runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
				switch ctx.Value(ctxTagKey{}) {
				case "call2":
					call2Ran.Store(true)
					return workspace.CommandResult{ExitCode: 1, OutputTail: "call2 failed"}, nil
				case "call3":
					call3Ran.Store(true)
				}
				return workspace.CommandResult{ExitCode: 0, DurationMs: 5, OutputTail: "ok"}, nil
			},
		}
		m, st, th, ch := ctxFixture(t, exec)

		res1Ch := make(chan reviewResult, 1)
		go func() {
			r, ok := m.VerifyDagReview(context.WithValue(context.Background(), ctxTagKey{}, "call1"), th, ch, "/review-ws", tasks)
			res1Ch <- reviewResult{r, ok}
		}()

		<-recheckEntered

		// Before version recheck finishes, call1's row MUST stay non-success and invisible to dedup.
		runs, err := st.ListWorkflowRuns(context.Background(), th.ID, 10)
		if err != nil || len(runs) != 1 {
			t.Fatalf("expected 1 in-flight run, got %+v err=%v", runs, err)
		}
		call1ID := runs[0].ID
		if runs[0].Status != "running" {
			t.Fatalf("call1 exposed status %q before version recheck finished", runs[0].Status)
		}
		if prior, err := st.LatestSuccessfulWorkflowRunsForVersion(context.Background(), th.ID, "tree:v1", cfgHash); err != nil || len(prior) != 0 {
			t.Fatalf("unconfirmed success leaked into dedup cache: %+v err=%v", prior, err)
		}

		// Concurrent call2 must NOT reuse call1's unconfirmed success.
		r2, ok2 := m.VerifyDagReview(context.WithValue(context.Background(), ctxTagKey{}, "call2"), th, ch, "/review-ws", tasks)
		if ok2 || strings.Contains(r2, "复用已验证结果") || !call2Ran.Load() {
			t.Fatalf("call2 reused unconfirmed result: ok=%v report=%q call2Ran=%v", ok2, r2, call2Ran.Load())
		}

		close(releaseRecheck)
		res1 := <-res1Ch
		if !res1.ok {
			t.Fatalf("call1 failed after successful recheck: %q", res1.report)
		}
		if got := findRun(t, st, th.ID, call1ID).Status; got != "success" {
			t.Fatalf("call1 status after confirmed recheck = %q, want success", got)
		}

		// Subsequent call3 MUST reuse call1's confirmed success.
		r3, ok3 := m.VerifyDagReview(context.WithValue(context.Background(), ctxTagKey{}, "call3"), th, ch, "/review-ws", tasks)
		if !ok3 || !strings.Contains(r3, "复用已验证结果") || call3Ran.Load() {
			t.Fatalf("call3 did not reuse confirmed success: ok=%v report=%q call3Ran=%v", ok3, r3, call3Ran.Load())
		}
	})

	for _, tc := range []struct {
		name         string
		recheckVer   string
		recheckErr   error
		wantContains string
	}{
		{name: "version_drift", recheckVer: "tree:v2", wantContains: "改写"},
		{name: "recheck_error", recheckErr: errors.New("probe lost"), wantContains: "无法复核工作区版本"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var call1Ver atomic.Int32
			var call2Ran, call3Ran atomic.Bool
			recheckEntered := make(chan struct{})
			releaseRecheck := make(chan struct{})

			exec := &ctxControlledExec{
				fakeExec: &fakeExec{version: "tree:v1"},
				versionFn: func(ctx context.Context, wsPath string) (string, error) {
					if ctx.Value(ctxTagKey{}) == "call1" && call1Ver.Add(1) == 2 {
						close(recheckEntered)
						select {
						case <-releaseRecheck:
						case <-ctx.Done():
							return "", ctx.Err()
						}
						return tc.recheckVer, tc.recheckErr
					}
					return "tree:v1", nil
				},
				runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
					switch ctx.Value(ctxTagKey{}) {
					case "call2":
						call2Ran.Store(true)
						return workspace.CommandResult{ExitCode: 1, OutputTail: "call2 failed"}, nil
					case "call3":
						call3Ran.Store(true)
					}
					return workspace.CommandResult{ExitCode: 0, DurationMs: 5, OutputTail: "ok"}, nil
				},
			}
			m, st, th, ch := ctxFixture(t, exec)

			res1Ch := make(chan reviewResult, 1)
			go func() {
				r, ok := m.VerifyDagReview(context.WithValue(context.Background(), ctxTagKey{}, "call1"), th, ch, "/review-ws", tasks)
				res1Ch <- reviewResult{r, ok}
			}()

			<-recheckEntered

			runs, err := st.ListWorkflowRuns(context.Background(), th.ID, 10)
			if err != nil || len(runs) != 1 {
				t.Fatalf("expected 1 in-flight run, got %+v err=%v", runs, err)
			}
			call1ID := runs[0].ID
			if runs[0].Status != "running" {
				t.Fatalf("call1 exposed status %q before version recheck finished", runs[0].Status)
			}

			r2, ok2 := m.VerifyDagReview(context.WithValue(context.Background(), ctxTagKey{}, "call2"), th, ch, "/review-ws", tasks)
			if ok2 || strings.Contains(r2, "复用已验证结果") || !call2Ran.Load() {
				t.Fatalf("call2 reused unconfirmed result: ok=%v report=%q call2Ran=%v", ok2, r2, call2Ran.Load())
			}

			close(releaseRecheck)
			res1 := <-res1Ch
			if res1.ok || !strings.Contains(res1.report, tc.wantContains) {
				t.Fatalf("call1 = (%q, %v), want failure containing %q", res1.report, res1.ok, tc.wantContains)
			}
			if got := findRun(t, st, th.ID, call1ID).Status; got != "failed" {
				t.Fatalf("call1 status after %s = %q, want failed", tc.name, got)
			}
			if prior, err := st.LatestSuccessfulWorkflowRunsForVersion(context.Background(), th.ID, "tree:v1", cfgHash); err != nil || len(prior) != 0 {
				t.Fatalf("rejected run left reusable success: %+v err=%v", prior, err)
			}

			r3, ok3 := m.VerifyDagReview(context.WithValue(context.Background(), ctxTagKey{}, "call3"), th, ch, "/review-ws", tasks)
			if !ok3 || strings.Contains(r3, "复用已验证结果") || !call3Ran.Load() {
				t.Fatalf("call3 unexpectedly reused rejected run: ok=%v report=%q call3Ran=%v", ok3, r3, call3Ran.Load())
			}
		})
	}

	t.Run("cancel_during_recheck_via_context", func(t *testing.T) {
		var call1Ver atomic.Int32
		var call2Ran atomic.Bool
		recheckEntered := make(chan struct{})

		exec := &ctxControlledExec{
			fakeExec: &fakeExec{version: "tree:v1"},
			versionFn: func(ctx context.Context, wsPath string) (string, error) {
				if ctx.Value(ctxTagKey{}) == "call1" && call1Ver.Add(1) == 2 {
					close(recheckEntered)
					<-ctx.Done()
					return "tree:v1", nil // even a fake ignoring ctx error must not publish
				}
				return "tree:v1", nil
			},
			runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
				if ctx.Value(ctxTagKey{}) == "call2" {
					call2Ran.Store(true)
					return workspace.CommandResult{ExitCode: 1}, nil
				}
				return workspace.CommandResult{ExitCode: 0}, nil
			},
		}
		m, st, th, ch := ctxFixture(t, exec)

		ctx1, cancel1 := context.WithCancel(context.WithValue(context.Background(), ctxTagKey{}, "call1"))
		res1Ch := make(chan reviewResult, 1)
		go func() {
			r, ok := m.VerifyDagReview(ctx1, th, ch, "/review-ws", tasks)
			res1Ch <- reviewResult{r, ok}
		}()

		<-recheckEntered

		runs, err := st.ListWorkflowRuns(context.Background(), th.ID, 10)
		if err != nil || len(runs) != 1 || runs[0].Status != "running" {
			t.Fatalf("expected 1 running row during recheck, got %+v err=%v", runs, err)
		}
		call1ID := runs[0].ID

		if r2, ok2 := m.VerifyDagReview(context.WithValue(context.Background(), ctxTagKey{}, "call2"), th, ch, "/review-ws", tasks); ok2 || strings.Contains(r2, "复用已验证结果") || !call2Ran.Load() {
			t.Fatalf("call2 reused unconfirmed result: (%q, %v) call2Ran=%v", r2, ok2, call2Ran.Load())
		}

		cancel1()
		res1 := <-res1Ch
		if res1.ok || !strings.Contains(res1.report, "已取消") {
			t.Fatalf("cancelled recheck = (%q, %v)", res1.report, res1.ok)
		}
		if got := findRun(t, st, th.ID, call1ID).Status; got != "cancelled" {
			t.Fatalf("call1 status after ctx cancel = %q, want cancelled", got)
		}
		if prior, err := st.LatestSuccessfulWorkflowRunsForVersion(context.Background(), th.ID, "tree:v1", cfgHash); err != nil || len(prior) != 0 {
			t.Fatalf("cancelled run left reusable success: %+v err=%v", prior, err)
		}
	})

	t.Run("cancel_during_recheck_via_cancel_thread", func(t *testing.T) {
		var verCalls atomic.Int32
		recheckEntered := make(chan struct{})
		recheckCancelled := make(chan struct{})

		exec := &ctxControlledExec{
			fakeExec: &fakeExec{version: "tree:v1"},
			versionFn: func(ctx context.Context, wsPath string) (string, error) {
				if verCalls.Add(1) == 2 {
					close(recheckEntered)
					<-ctx.Done()
					close(recheckCancelled)
					return "tree:v1", nil
				}
				return "tree:v1", nil
			},
			runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
				return workspace.CommandResult{ExitCode: 0}, nil
			},
		}
		m, st, th, ch := ctxFixture(t, exec)

		resCh := make(chan reviewResult, 1)
		go func() {
			r, ok := m.VerifyDagReview(context.Background(), th, ch, "/review-ws", tasks)
			resCh <- reviewResult{r, ok}
		}()

		<-recheckEntered

		runs, err := st.ListWorkflowRuns(context.Background(), th.ID, 10)
		if err != nil || len(runs) != 1 || runs[0].Status != "running" {
			t.Fatalf("expected 1 running row during recheck, got %+v err=%v", runs, err)
		}
		call1ID := runs[0].ID

		m.CancelThread(context.Background(), th.ID)
		select {
		case <-recheckCancelled:
		case <-time.After(3 * time.Second):
			t.Fatal("CancelThread did not cancel blocked post-run WorkspaceVersion")
		}
		res := <-resCh
		if res.ok || !strings.Contains(res.report, "已取消") {
			t.Fatalf("CancelThread during recheck = (%q, %v)", res.report, res.ok)
		}
		if got := findRun(t, st, th.ID, call1ID).Status; got != "cancelled" {
			t.Fatalf("call1 status after CancelThread = %q, want cancelled", got)
		}
		if prior, err := st.LatestSuccessfulWorkflowRunsForVersion(context.Background(), th.ID, "tree:v1", cfgHash); err != nil || len(prior) != 0 {
			t.Fatalf("CancelThread left reusable success: %+v err=%v", prior, err)
		}
	})

	t.Run("parallel_sibling_cancel_does_not_leave_fast_success", func(t *testing.T) {
		slowStarted := make(chan struct{})
		fastDone := make(chan struct{})
		exec := &fakeExec{
			version: "tree:v1",
			runFn: func(ctx context.Context, cmd string) (workspace.CommandResult, error) {
				if cmd == "slow" {
					close(slowStarted)
					<-ctx.Done()
					return workspace.CommandResult{}, ctx.Err()
				}
				defer close(fastDone)
				return workspace.CommandResult{ExitCode: 0}, nil
			},
		}
		m, st, th, ch := ctxFixture(t, exec)
		ch.VerifyMaxConcurrent = 2
		parallelTasks := []store.VerifyTask{
			{Name: "fast", Command: "fast", Enabled: true, Required: true},
			{Name: "slow", Command: "slow", Enabled: true, Required: true},
		}
		resCh := make(chan reviewResult, 1)
		go func() {
			r, ok := m.VerifyDagReview(context.Background(), th, ch, "/review-ws", parallelTasks)
			resCh <- reviewResult{r, ok}
		}()

		<-slowStarted
		<-fastDone
		// Give the fast goroutine time to complete its defer; it must NOT publish 'success'.
		time.Sleep(50 * time.Millisecond)
		runsMid, err := st.ListWorkflowRuns(context.Background(), th.ID, 10)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range runsMid {
			if r.Status == "success" {
				t.Fatalf("fast sibling published success before batch recheck: %+v", runsMid)
			}
		}

		m.CancelThread(context.Background(), th.ID)
		res := <-resCh
		if res.ok || !strings.Contains(res.report, "已取消") {
			t.Fatalf("cancelled parallel review = (%q, %v)", res.report, res.ok)
		}
		runs, err := st.ListWorkflowRuns(context.Background(), th.ID, 10)
		if err != nil || len(runs) != 2 {
			t.Fatalf("expected 2 runs, got %+v err=%v", runs, err)
		}
		for _, r := range runs {
			if r.Status != "cancelled" {
				t.Fatalf("expected cancelled after CancelThread, got %+v", r)
			}
		}
	})
}
