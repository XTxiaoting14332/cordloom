package store

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

func openWorkflowTestStore(t *testing.T) *Store {
	t.Helper()
	st, err := Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	return st
}

func seedWorkflowChannel(t *testing.T, st *Store) Channel {
	t.Helper()
	ctx := context.Background()
	ch := Channel{
		ID:               "ch-1",
		DiscordChannelID: "dc-1",
		Name:             "dev",
		DefaultAgentID:   "planner",
		NodeID:           "local",
		VerifyTasks: []VerifyTask{
			{Name: "tests", Command: "go test ./...", Enabled: true, TimeoutSec: 60, Trigger: "handoff", Required: true},
			{Name: "lint", Command: "go vet ./...", Enabled: false},
		},
		VerifyMaxConcurrent: 2,
	}
	if err := st.CreateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}
	return ch
}

func TestChannelVerifyTasksRoundTrip(t *testing.T) {
	st := openWorkflowTestStore(t)
	ctx := context.Background()
	ch := seedWorkflowChannel(t, st)

	got, err := st.GetChannel(ctx, ch.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.VerifyTasks) != 2 {
		t.Fatalf("verify tasks = %d, want 2", len(got.VerifyTasks))
	}
	if got.VerifyTasks[0].Name != "tests" || !got.VerifyTasks[0].Required || got.VerifyTasks[0].TimeoutSec != 60 {
		t.Fatalf("task fields lost: %+v", got.VerifyTasks[0])
	}
	if got.VerifyMaxConcurrent != 2 {
		t.Fatalf("verify_max_concurrent = %d, want 2", got.VerifyMaxConcurrent)
	}
	enabled := got.EnabledVerifyTasks()
	if len(enabled) != 1 || enabled[0].Name != "tests" {
		t.Fatalf("enabled tasks = %+v", enabled)
	}

	// UpdateChannel persists changes.
	got.VerifyTasks[1].Enabled = true
	got.VerifyTasks = append(got.VerifyTasks, VerifyTask{Name: "build", Command: "go build ./...", Enabled: true})
	if err := st.UpdateChannel(ctx, got); err != nil {
		t.Fatal(err)
	}
	got2, _ := st.GetChannel(ctx, ch.ID)
	if len(got2.EnabledVerifyTasks()) != 3 {
		t.Fatalf("after update enabled = %+v", got2.EnabledVerifyTasks())
	}
}

func TestChannelVerifyTasksLegacyDefault(t *testing.T) {
	st := openWorkflowTestStore(t)
	ctx := context.Background()
	// A channel created without verify fields (pre-migration shape) reads
	// back with empty tasks and zero concurrency — feature off by default.
	if err := st.CreateChannel(ctx, Channel{ID: "ch-old", DiscordChannelID: "dc-old", DefaultAgentID: "planner"}); err != nil {
		t.Fatal(err)
	}
	got, err := st.GetChannel(ctx, "ch-old")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.VerifyTasks) != 0 || got.VerifyMaxConcurrent != 0 {
		t.Fatalf("legacy channel gained verify config: %+v", got)
	}
}

func TestWorkflowRunLifecycle(t *testing.T) {
	st := openWorkflowTestStore(t)
	ctx := context.Background()
	seedWorkflowChannel(t, st)

	run := WorkflowRun{
		ID:               "wfr-1",
		ThreadID:         "th-1",
		ChannelID:        "ch-1",
		TaskName:         "tests",
		ConfigHash:       "cfg1",
		WorkspaceVersion: "tree:abc",
		NodeID:           "local",
		Status:           "queued",
		Trigger:          "handoff",
	}
	if err := st.CreateWorkflowRun(ctx, run); err != nil {
		t.Fatal(err)
	}
	if active, err := st.HasActiveWorkflowRuns(ctx, "th-1"); err != nil || !active {
		t.Fatalf("HasActiveWorkflowRuns = %v, %v", active, err)
	}
	if err := st.MarkWorkflowRunRunning(ctx, "wfr-1"); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateWorkflowRunStatus(ctx, "wfr-1", "success", 0, 1234, "all good"); err != nil {
		t.Fatal(err)
	}
	if active, _ := st.HasActiveWorkflowRuns(ctx, "th-1"); active {
		t.Fatal("terminal run still counts as active")
	}

	runs, err := st.WorkflowRunsForVersion(ctx, "th-1", "tree:abc")
	if err != nil || len(runs) != 1 {
		t.Fatalf("WorkflowRunsForVersion = %d runs, %v", len(runs), err)
	}
	if runs[0].Status != "success" || runs[0].DurationMs != 1234 || runs[0].OutputTail != "all good" {
		t.Fatalf("run fields = %+v", runs[0])
	}

	succ, err := st.LatestSuccessfulWorkflowRunsForVersion(ctx, "th-1", "tree:abc", "cfg1")
	if err != nil || len(succ) != 1 || succ["tests"].ID != "wfr-1" {
		t.Fatalf("success lookup = %+v, %v", succ, err)
	}
	// Different config hash → no reuse.
	succ2, _ := st.LatestSuccessfulWorkflowRunsForVersion(ctx, "th-1", "tree:abc", "cfg2")
	if len(succ2) != 0 {
		t.Fatal("config hash ignored in dedup")
	}
	// Different version → no reuse (stale results never reused).
	succ3, _ := st.LatestSuccessfulWorkflowRunsForVersion(ctx, "th-1", "tree:def", "cfg1")
	if len(succ3) != 0 {
		t.Fatal("workspace version ignored in dedup")
	}

	group, err := st.LatestWorkflowGroup(ctx, "th-1")
	if err != nil || len(group) != 1 {
		t.Fatalf("LatestWorkflowGroup = %d, %v", len(group), err)
	}

	list, err := st.ListWorkflowRuns(ctx, "th-1", 10)
	if err != nil || len(list) != 1 {
		t.Fatalf("ListWorkflowRuns = %d, %v", len(list), err)
	}
}

func TestWorkflowRunCancelActive(t *testing.T) {
	st := openWorkflowTestStore(t)
	ctx := context.Background()
	for _, id := range []string{"wfr-a", "wfr-b"} {
		if err := st.CreateWorkflowRun(ctx, WorkflowRun{ID: id, ThreadID: "th-1", TaskName: "t", Status: "running"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.CreateWorkflowRun(ctx, WorkflowRun{ID: "wfr-c", ThreadID: "th-2", TaskName: "t", Status: "running"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CancelActiveWorkflowRuns(ctx, "th-1", "stopped"); err != nil {
		t.Fatal(err)
	}
	runs, _ := st.ListWorkflowRuns(ctx, "th-1", 10)
	for _, r := range runs {
		if r.Status != "cancelled" {
			t.Fatalf("run %s status = %s", r.ID, r.Status)
		}
	}
	other, _ := st.ListWorkflowRuns(ctx, "th-2", 10)
	if other[0].Status != "running" {
		t.Fatal("cancel leaked across threads")
	}
}

func TestSanitizeWorkflowOutput(t *testing.T) {
	raw := "line1\x1b[31mred\x1b[0m\x07bell\x00null\n" + strings.Repeat("x", 5000)
	out := SanitizeWorkflowOutput(raw, 100)
	if strings.Contains(out, "\x1b") || strings.Contains(out, "\x00") {
		t.Fatalf("unsanitized output: %q", out)
	}
	if len(out) > 200 {
		t.Fatalf("output not truncated: %d bytes", len(out))
	}
	if !strings.HasPrefix(out, "…(truncated)…") {
		t.Fatalf("missing truncation marker: %q", out[:30])
	}
}

func TestSanitizeWorkflowOutputRedactsSecrets(t *testing.T) {
	// Command output is untrusted text: recognizable credentials must be
	// masked before the tail is persisted or shown to agents/users.
	raw := "connecting with api_key=sk-live-abcdef123456 and token: \"ghp_secretvalue99\" ok"
	out := SanitizeWorkflowOutput(raw, 4096)
	if strings.Contains(out, "sk-live-abcdef123456") || strings.Contains(out, "ghp_secretvalue99") {
		t.Fatalf("secret leaked into sanitized output: %q", out)
	}
	if !strings.Contains(out, "***") {
		t.Fatalf("expected redaction marker, got %q", out)
	}
}

// TestRecoverOnStartupInterruptsWorkflowRuns guards against orphaned
// queued/running verification rows after a daemon restart: they must be
// marked interrupted so HasActiveWorkflowRuns cannot deadlock future
// triggers or the required-verify push gate forever.
func TestRecoverOnStartupInterruptsWorkflowRuns(t *testing.T) {
	ctx := context.Background()
	st := openWorkflowTestStore(t)
	ch := seedWorkflowChannel(t, st)
	if err := st.CreateThread(ctx, Thread{
		ID: "th-1", ChannelID: ch.ID, DiscordThreadID: "dth-1", Title: "t",
		WorkspacePath: "/tmp/ws", WorkspaceType: "empty", Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}
	mk := func(id, status string) WorkflowRun {
		return WorkflowRun{
			ID: id, ThreadID: "th-1", ChannelID: ch.ID, TaskName: "tests",
			ConfigHash: "h", WorkspaceVersion: "v1", NodeID: "local",
			Status: status, Trigger: "handoff",
		}
	}
	for _, r := range []WorkflowRun{
		mk("wfr-q", "queued"), mk("wfr-r", "running"), mk("wfr-s", "success"),
	} {
		if err := st.CreateWorkflowRun(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	if active, _ := st.HasActiveWorkflowRuns(ctx, "th-1"); !active {
		t.Fatal("expected active runs before recovery")
	}

	rec, err := st.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rec.InterruptedWorkflowRuns != 2 {
		t.Fatalf("InterruptedWorkflowRuns = %d, want 2", rec.InterruptedWorkflowRuns)
	}
	if active, _ := st.HasActiveWorkflowRuns(ctx, "th-1"); active {
		t.Fatal("active workflow runs survived startup recovery")
	}
	runs, err := st.ListWorkflowRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]WorkflowRun{}
	for _, r := range runs {
		byID[r.ID] = r
	}
	for _, id := range []string{"wfr-q", "wfr-r"} {
		if byID[id].Status != "interrupted" {
			t.Fatalf("run %s status = %q, want interrupted", id, byID[id].Status)
		}
		if byID[id].FinishedAt == 0 {
			t.Fatalf("run %s missing finished_at", id)
		}
	}
	if byID["wfr-s"].Status != "success" {
		t.Fatalf("terminal success run was touched: %+v", byID["wfr-s"])
	}
}

func TestFinalizeWorkflowRunsAtomic(t *testing.T) {
	ctx := context.Background()
	st := openWorkflowTestStore(t)

	// Empty slice is a no-op.
	if err := st.FinalizeWorkflowRuns(ctx, nil); err != nil {
		t.Fatalf("empty FinalizeWorkflowRuns = %v", err)
	}

	// All active runs commit together.
	for _, id := range []string{"wfr-1", "wfr-2"} {
		if err := st.CreateWorkflowRun(ctx, WorkflowRun{
			ID: id, ThreadID: "th-1", TaskName: id, ConfigHash: "cfg1",
			WorkspaceVersion: "tree:v1", Status: "running", Trigger: "dag_review",
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.FinalizeWorkflowRuns(ctx, []WorkflowRunOutcome{
		{ID: "wfr-1", Status: "success", ExitCode: 0, DurationMs: 10, OutputTail: "ok1"},
		{ID: "wfr-2", Status: "success", ExitCode: 0, DurationMs: 20, OutputTail: "ok2"},
	}); err != nil {
		t.Fatalf("FinalizeWorkflowRuns commit = %v", err)
	}
	succ, err := st.LatestSuccessfulWorkflowRunsForVersion(ctx, "th-1", "tree:v1", "cfg1")
	if err != nil || len(succ) != 2 {
		t.Fatalf("expected 2 committed successes, got %+v err=%v", succ, err)
	}

	// If any run in the batch was cancelled concurrently, the whole transaction
	// rolls back and returns ErrNotFound without publishing the sibling.
	for _, r := range []WorkflowRun{
		{ID: "wfr-3", ThreadID: "th-2", TaskName: "a", ConfigHash: "cfg1", WorkspaceVersion: "tree:v1", Status: "running", Trigger: "dag_review"},
		{ID: "wfr-4", ThreadID: "th-2", TaskName: "b", ConfigHash: "cfg1", WorkspaceVersion: "tree:v1", Status: "cancelled", Trigger: "dag_review"},
	} {
		if err := st.CreateWorkflowRun(ctx, r); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.FinalizeWorkflowRuns(ctx, []WorkflowRunOutcome{
		{ID: "wfr-3", Status: "success", ExitCode: 0, DurationMs: 5, OutputTail: "ok"},
		{ID: "wfr-4", Status: "success", ExitCode: 0, DurationMs: 5, OutputTail: "ok"},
	}); err != ErrNotFound {
		t.Fatalf("expected ErrNotFound on partial cancel, got %v", err)
	}
	runs, err := st.ListWorkflowRuns(ctx, "th-2", 10)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[string]WorkflowRun{}
	for _, r := range runs {
		byID[r.ID] = r
	}
	if byID["wfr-3"].Status != "running" {
		t.Fatalf("wfr-3 should remain running after rollback, got %s", byID["wfr-3"].Status)
	}
	if byID["wfr-4"].Status != "cancelled" {
		t.Fatalf("wfr-4 should remain cancelled, got %s", byID["wfr-4"].Status)
	}
}
