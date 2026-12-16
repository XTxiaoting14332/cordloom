package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func createBatchTestThread(t *testing.T, ctx context.Context, st *Store, id string) {
	t.Helper()
	if err := st.CreateThread(ctx, Thread{
		ID:              id,
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-" + id,
		Title:           "batch test",
		WorkspacePath:   "/tmp/ws-" + id,
		WorkspaceType:   "empty",
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatalf("create thread: %v", err)
	}
}

func TestThreadBatchRoundTrip(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-b1")

	in := ThreadBatch{
		ID:           "batch-1",
		ThreadID:     "th-b1",
		Goal:         "实现批次持久化",
		Scope:        "internal/store",
		Acceptance:   "go test ./internal/store",
		OwnerAgentID: "executor",
	}
	if err := st.CreateThreadBatch(ctx, in); err != nil {
		t.Fatalf("create batch: %v", err)
	}
	if in.Status != "" { // status default applied inside CreateThreadBatch on a copy
		t.Fatalf("unexpected mutation of input status: %q", in.Status)
	}

	got, err := st.GetThreadBatch(ctx, "batch-1")
	if err != nil {
		t.Fatalf("get batch: %v", err)
	}
	if got.Goal != in.Goal || got.Scope != in.Scope || got.Acceptance != in.Acceptance ||
		got.OwnerAgentID != in.OwnerAgentID || got.ThreadID != in.ThreadID {
		t.Fatalf("batch fields mismatch: %+v", got)
	}
	if got.Status != "active" {
		t.Fatalf("expected default status active, got %q", got.Status)
	}
	if got.CreatedAt == 0 || got.UpdatedAt == 0 {
		t.Fatalf("expected timestamps, got %+v", got)
	}

	act, err := st.ActiveThreadBatch(ctx, "th-b1")
	if err != nil || act.ID != "batch-1" {
		t.Fatalf("active batch: %+v err=%v", act, err)
	}

	if err := st.UpdateThreadBatchProgress(ctx, "batch-1", "步骤1完成，步骤2待接手者核对"); err != nil {
		t.Fatalf("update progress: %v", err)
	}
	got, err = st.GetThreadBatch(ctx, "batch-1")
	if err != nil {
		t.Fatalf("get after progress: %v", err)
	}
	if got.Progress != "步骤1完成，步骤2待接手者核对" || got.ProgressAt == 0 {
		t.Fatalf("progress not recorded: %+v", got)
	}

	if err := st.SetThreadBatchStatus(ctx, "batch-1", "done"); err != nil {
		t.Fatalf("set status: %v", err)
	}
	if _, err := st.ActiveThreadBatch(ctx, "th-b1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for closed batch, got %v", err)
	}
	if _, err := st.GetThreadBatch(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing batch, got %v", err)
	}
	if err := st.UpdateThreadBatchProgress(ctx, "missing", "x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound updating missing batch, got %v", err)
	}
	if err := st.SetThreadBatchStatus(ctx, "missing", "done"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound setting status on missing batch, got %v", err)
	}
}

func TestThreadBatchSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db", "test.db")

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	createBatchTestThread(t, ctx, st, "th-reopen")
	if err := st.CreateThreadBatch(ctx, ThreadBatch{
		ID: "batch-r", ThreadID: "th-reopen", Goal: "重开后仍可读", OwnerAgentID: "planner",
	}); err != nil {
		t.Fatalf("create batch: %v", err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-r", ThreadID: "th-reopen", AgentID: "executor",
		Status: "done", BatchID: "batch-r", StartedAt: 10, EndedAt: 20,
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := st.CheckpointAndClose(); err != nil {
		t.Fatalf("close: %v", err)
	}

	st2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = st2.CheckpointAndClose() }()

	b, err := st2.GetThreadBatch(ctx, "batch-r")
	if err != nil || b.Goal != "重开后仍可读" || b.OwnerAgentID != "planner" {
		t.Fatalf("batch lost after reopen: %+v err=%v", b, err)
	}
	runs, err := st2.ListRunsByBatch(ctx, "batch-r", 10)
	if err != nil || len(runs) != 1 || runs[0].ID != "run-r" || runs[0].Status != "done" {
		t.Fatalf("batch runs lost after reopen: %+v err=%v", runs, err)
	}
}

func TestThreadBatchRunAssociationSurvivesRecovery(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-rec")
	if err := st.CreateThreadBatch(ctx, ThreadBatch{
		ID: "batch-rec", ThreadID: "th-rec", Goal: "中断后仍有关联", OwnerAgentID: "executor",
	}); err != nil {
		t.Fatalf("create batch: %v", err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-live", ThreadID: "th-rec", AgentID: "executor",
		Status: "running", BatchID: "batch-rec", StartedAt: 100,
	}); err != nil {
		t.Fatalf("create running run: %v", err)
	}
	// Legacy run written before batch tracking: batch_id stays ''.
	if err := st.CreateRun(ctx, Run{
		ID: "run-legacy", ThreadID: "th-rec", AgentID: "planner",
		Status: "done", StartedAt: 50, EndedAt: 60,
	}); err != nil {
		t.Fatalf("create legacy run: %v", err)
	}

	rec, err := st.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if rec.InterruptedRuns != 1 {
		t.Fatalf("expected 1 interrupted run, got %+v", rec)
	}

	r, err := st.GetRun(ctx, "run-live")
	if err != nil {
		t.Fatalf("get interrupted run: %v", err)
	}
	if r.Status != "interrupted" || r.BatchID != "batch-rec" {
		t.Fatalf("interrupted run lost batch link: %+v", r)
	}
	lr, err := st.GetRun(ctx, "run-legacy")
	if err != nil {
		t.Fatalf("get legacy run: %v", err)
	}
	if lr.BatchID != "" {
		t.Fatalf("legacy run should have empty batch_id, got %q", lr.BatchID)
	}
	runs, err := st.ListRunsByBatch(ctx, "batch-rec", 10)
	if err != nil || len(runs) != 1 || runs[0].ID != "run-live" {
		t.Fatalf("ListRunsByBatch after recovery: %+v err=%v", runs, err)
	}
}

func TestThreadBatchMigratesLegacyDB(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db", "legacy.db")

	// Simulate a pre-batch database: runs table without batch_id, no thread_batches.
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw: %v", err)
	}
	if _, err := raw.Exec(`
		CREATE TABLE runs (
			id             TEXT PRIMARY KEY,
			thread_id      TEXT NOT NULL,
			agent_id       TEXT NOT NULL,
			trigger_msg_id INTEGER NOT NULL DEFAULT 0,
			is_repair      INTEGER NOT NULL DEFAULT 0,
			status         TEXT NOT NULL,
			action         TEXT NOT NULL DEFAULT '',
			error_msg      TEXT NOT NULL DEFAULT '',
			started_at     INTEGER NOT NULL DEFAULT 0,
			ended_at       INTEGER NOT NULL DEFAULT 0,
			duration_ms    INTEGER NOT NULL DEFAULT 0,
			token_usage    TEXT NOT NULL DEFAULT '',
			log_path       TEXT NOT NULL DEFAULT ''
		);
		INSERT INTO runs(id, thread_id, agent_id, status, started_at, ended_at)
		VALUES('run-old', 'th-old', 'executor', 'done', 1, 2);
	`); err != nil {
		t.Fatalf("seed legacy db: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close raw: %v", err)
	}

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open migrated: %v", err)
	}
	defer func() { _ = st.CheckpointAndClose() }()

	r, err := st.GetRun(ctx, "run-old")
	if err != nil {
		t.Fatalf("get migrated run: %v", err)
	}
	if r.BatchID != "" {
		t.Fatalf("migrated run should have empty batch_id, got %q", r.BatchID)
	}

	if err := st.CreateThreadBatch(ctx, ThreadBatch{
		ID: "batch-new", ThreadID: "th-old", Goal: "升级后可用",
	}); err != nil {
		t.Fatalf("create batch on migrated db: %v", err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-new", ThreadID: "th-old", AgentID: "executor",
		Status: "done", BatchID: "batch-new",
	}); err != nil {
		t.Fatalf("create run on migrated db: %v", err)
	}
	got, err := st.GetThreadBatch(ctx, "batch-new")
	if err != nil || got.Goal != "升级后可用" {
		t.Fatalf("batch on migrated db: %+v err=%v", got, err)
	}
}

func TestDeleteThreadRemovesBatches(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-del")
	if err := st.CreateThreadBatch(ctx, ThreadBatch{
		ID: "batch-del", ThreadID: "th-del", Goal: "随 Thread 删除",
	}); err != nil {
		t.Fatalf("create batch: %v", err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-del", ThreadID: "th-del", AgentID: "executor",
		Status: "done", BatchID: "batch-del",
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}

	if err := st.DeleteThread(ctx, "th-del"); err != nil {
		t.Fatalf("delete thread: %v", err)
	}
	if _, err := st.GetThreadBatch(ctx, "batch-del"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected batch removed with thread, got %v", err)
	}
	if _, err := st.ActiveThreadBatch(ctx, "th-del"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected no active batch after delete, got %v", err)
	}
	if runs, err := st.ListRunsByBatch(ctx, "batch-del", 10); err != nil || len(runs) != 0 {
		t.Fatalf("expected batch runs removed with thread, got %+v err=%v", runs, err)
	}
}

func TestCreateThreadBatchKeepsSingleActive(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-single")

	for _, id := range []string{"batch-a", "batch-b"} {
		if err := st.CreateThreadBatch(ctx, ThreadBatch{
			ID: id, ThreadID: "th-single", Goal: "goal-" + id,
		}); err != nil {
			t.Fatalf("create %s: %v", id, err)
		}
	}

	old, err := st.GetThreadBatch(ctx, "batch-a")
	if err != nil {
		t.Fatalf("get old batch: %v", err)
	}
	if old.Status != "cancelled" {
		t.Fatalf("expected prior active batch cancelled, got %q", old.Status)
	}
	act, err := st.ActiveThreadBatch(ctx, "th-single")
	if err != nil || act.ID != "batch-b" {
		t.Fatalf("expected batch-b active, got %+v err=%v", act, err)
	}

	// CancelActiveThreadBatches clears remaining active rows (!reset path).
	if err := st.CancelActiveThreadBatches(ctx, "th-single"); err != nil {
		t.Fatalf("cancel active: %v", err)
	}
	if _, err := st.ActiveThreadBatch(ctx, "th-single"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected no active batch, got %v", err)
	}
	for _, id := range []string{"batch-a", "batch-b"} {
		b, err := st.GetThreadBatch(ctx, id)
		if err != nil || b.Status != "cancelled" {
			t.Fatalf("expected %s preserved as cancelled, got %+v err=%v", id, b, err)
		}
	}
}
