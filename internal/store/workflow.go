package store

import (
	"context"
	"strings"
	"time"

	"cordloom/internal/config"
	"cordloom/internal/logging"
)

// verifyTasksFromConfig converts config-file seed tasks into persisted
// channel tasks. Task definitions only ever originate from trusted admin
// configuration (config file or WebUI channel settings), never from agent
// output.
func verifyTasksFromConfig(tasks []config.VerifyTask) []VerifyTask {
	if len(tasks) == 0 {
		return nil
	}
	out := make([]VerifyTask, 0, len(tasks))
	for _, t := range tasks {
		out = append(out, VerifyTask{
			Name:          t.Name,
			Command:       t.Command,
			Enabled:       t.Enabled,
			TimeoutSec:    t.TimeoutSec,
			Trigger:       t.Trigger,
			Required:      t.Required,
			MaxConcurrent: t.MaxConcurrent,
		})
	}
	return out
}

// --- Workflow runs (automated verification tasks) ---

const workflowRunCols = `id, thread_id, channel_id, task_name, config_hash, workspace_version, node_id, status, exit_code, duration_ms, output_tail, trigger, agent_run_id, batch_id, created_at, started_at, finished_at`

func scanWorkflowRun(row rowScanner) (WorkflowRun, error) {
	var r WorkflowRun
	err := row.Scan(&r.ID, &r.ThreadID, &r.ChannelID, &r.TaskName, &r.ConfigHash, &r.WorkspaceVersion,
		&r.NodeID, &r.Status, &r.ExitCode, &r.DurationMs, &r.OutputTail, &r.Trigger,
		&r.AgentRunID, &r.BatchID, &r.CreatedAt, &r.StartedAt, &r.FinishedAt)
	return r, err
}

// CreateWorkflowRun inserts a queued run record. created_at/started_at are
// set to now when zero.
func (s *Store) CreateWorkflowRun(ctx context.Context, r WorkflowRun) error {
	now := time.Now().Unix()
	if r.CreatedAt == 0 {
		r.CreatedAt = now
	}
	if r.StartedAt == 0 {
		r.StartedAt = now
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO workflow_runs(`+workflowRunCols+`)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, r.ID, r.ThreadID, r.ChannelID, r.TaskName, r.ConfigHash, r.WorkspaceVersion,
		r.NodeID, r.Status, r.ExitCode, r.DurationMs, r.OutputTail, r.Trigger,
		r.AgentRunID, r.BatchID, r.CreatedAt, r.StartedAt, r.FinishedAt)
	return err
}

// UpdateWorkflowRunStatus moves a run to a terminal status and records
// execution outcome fields. The WHERE guard keeps cancellation authoritative:
// a row already marked cancelled (or otherwise terminal) is not resurrected
// by a late-finishing goroutine.
func (s *Store) UpdateWorkflowRunStatus(ctx context.Context, id, status string, exitCode int, durationMs int64, outputTail string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE workflow_runs
		SET status=?, exit_code=?, duration_ms=?, output_tail=?, finished_at=?
		WHERE id=? AND status IN ('queued','running')
	`, status, exitCode, durationMs, outputTail, time.Now().Unix(), id)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// WorkflowRunOutcome holds the terminal fields written for one workflow run.
type WorkflowRunOutcome struct {
	ID         string
	Status     string
	ExitCode   int
	DurationMs int64
	OutputTail string
}

// FinalizeWorkflowRuns atomically moves every given run that is still
// queued/running to its terminal outcome inside a single transaction. If any
// run is no longer queued/running (for example, cancelled concurrently), the
// transaction rolls back and returns ErrNotFound so a batch either commits
// together or yields to cancellation.
func (s *Store) FinalizeWorkflowRuns(ctx context.Context, outcomes []WorkflowRunOutcome) error {
	if len(outcomes) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	now := time.Now().Unix()
	for _, o := range outcomes {
		res, err := tx.ExecContext(ctx, `
			UPDATE workflow_runs
			SET status=?, exit_code=?, duration_ms=?, output_tail=?, finished_at=?
			WHERE id=? AND status IN ('queued','running')
		`, o.Status, o.ExitCode, o.DurationMs, o.OutputTail, now, o.ID)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
	}
	return tx.Commit()
}

// MarkWorkflowRunRunning flips a queued run to running.
func (s *Store) MarkWorkflowRunRunning(ctx context.Context, id string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE workflow_runs SET status='running' WHERE id=? AND status='queued'
	`, id)
	return err
}

// CancelActiveWorkflowRuns marks queued/running runs for a thread as
// cancelled; in-flight exec contexts are cancelled separately by the runner.
func (s *Store) CancelActiveWorkflowRuns(ctx context.Context, threadID, outputTail string) error {
	_, err := s.db.ExecContext(ctx, `
		UPDATE workflow_runs
		SET status='cancelled', output_tail=?, finished_at=?
		WHERE thread_id=? AND status IN ('queued','running')
	`, outputTail, time.Now().Unix(), threadID)
	return err
}

// ListWorkflowRuns returns the most recent runs for a thread, newest first.
func (s *Store) ListWorkflowRuns(ctx context.Context, threadID string, limit int) ([]WorkflowRun, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+workflowRunCols+`
		FROM workflow_runs WHERE thread_id=?
		ORDER BY created_at DESC, id DESC LIMIT ?
	`, threadID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WorkflowRun
	for rows.Next() {
		r, err := scanWorkflowRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// LatestWorkflowGroup returns the newest run group for a thread — the set of
// runs sharing the most recent (workspace_version, config_hash, created_at
// window) trigger. Runs are grouped by identical workspace_version +
// config_hash + trigger, taking the group with the latest created_at.
func (s *Store) LatestWorkflowGroup(ctx context.Context, threadID string) ([]WorkflowRun, error) {
	runs, err := s.ListWorkflowRuns(ctx, threadID, 200)
	if err != nil || len(runs) == 0 {
		return runs, err
	}
	// ListWorkflowRuns is newest-first; the first run's group key identifies
	// the latest trigger batch.
	key := runs[0].WorkspaceVersion + "|" + runs[0].ConfigHash + "|" + runs[0].Trigger
	var out []WorkflowRun
	for _, r := range runs {
		if r.WorkspaceVersion+"|"+r.ConfigHash+"|"+r.Trigger == key {
			out = append(out, r)
		}
	}
	return out, nil
}

// WorkflowRunsForVersion returns all runs recorded for a thread at a given
// workspace version, newest first.
func (s *Store) WorkflowRunsForVersion(ctx context.Context, threadID, version string) ([]WorkflowRun, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+workflowRunCols+`
		FROM workflow_runs WHERE thread_id=? AND workspace_version=?
		ORDER BY created_at DESC, id DESC
	`, threadID, version)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WorkflowRun
	for rows.Next() {
		r, err := scanWorkflowRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// ListActiveWorkflowRuns returns queued/running runs for a thread regardless
// of history depth — used by cancellation so active runs are never missed
// behind a window of older terminal records.
func (s *Store) ListActiveWorkflowRuns(ctx context.Context, threadID string) ([]WorkflowRun, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+workflowRunCols+`
		FROM workflow_runs
		WHERE thread_id=? AND status IN ('queued','running')
		ORDER BY created_at DESC, id DESC
	`, threadID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []WorkflowRun
	for rows.Next() {
		r, err := scanWorkflowRun(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// HasActiveWorkflowRuns reports whether any queued/running verification runs
// exist for a thread — used to deduplicate trigger attempts.
func (s *Store) HasActiveWorkflowRuns(ctx context.Context, threadID string) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM workflow_runs
		WHERE thread_id=? AND status IN ('queued','running')
	`, threadID).Scan(&n)
	return n > 0, err
}

// LatestSuccessfulWorkflowRunsForVersion returns the newest terminal-success
// run per task name for a thread+version+config group, used for result reuse.
func (s *Store) LatestSuccessfulWorkflowRunsForVersion(ctx context.Context, threadID, version, configHash string) (map[string]WorkflowRun, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+workflowRunCols+`
		FROM workflow_runs
		WHERE thread_id=? AND workspace_version=? AND config_hash=? AND status='success'
		ORDER BY created_at DESC, id DESC
	`, threadID, version, configHash)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]WorkflowRun)
	for rows.Next() {
		r, err := scanWorkflowRun(rows)
		if err != nil {
			return nil, err
		}
		if _, seen := out[r.TaskName]; !seen {
			out[r.TaskName] = r // first (newest) success per task wins
		}
	}
	return out, rows.Err()
}

// InvalidateWorkflowRunSuccesses demotes the given runs from 'success' to
// 'failed' so version+config dedup can never reuse them. VerifyWorkspace
// calls it when post-run checks prove the tree no longer matches the
// recorded workspace version — those "successes" were produced against
// content that no longer exists and must not satisfy a later gate.
func (s *Store) InvalidateWorkflowRunSuccesses(ctx context.Context, ids []string, reason string) error {
	if len(ids) == 0 {
		return nil
	}
	marks := make([]string, len(ids))
	args := []any{reason, reason, time.Now().Unix()}
	for i, id := range ids {
		marks[i] = "?"
		args = append(args, id)
	}
	_, err := s.db.ExecContext(ctx, `
		UPDATE workflow_runs
		SET status='failed',
		    output_tail = CASE WHEN output_tail = '' THEN ? ELSE output_tail || char(10) || ? END,
		    finished_at = ?
		WHERE id IN (`+strings.Join(marks, ",")+`) AND status='success'
	`, args...)
	return err
}

// SanitizeWorkflowOutput strips ANSI escape sequences, collapses control
// characters, and keeps only the tail of command output for persistence.
func SanitizeWorkflowOutput(raw string, maxBytes int) string {
	if maxBytes <= 0 {
		maxBytes = 4096
	}
	// Strip ANSI CSI/OSC sequences.
	var b strings.Builder
	b.Grow(len(raw))
	for i := 0; i < len(raw); {
		if raw[i] == 0x1b && i+1 < len(raw) && raw[i+1] == '[' {
			j := i + 2
			for j < len(raw) && !(raw[j] >= 0x40 && raw[j] <= 0x7e) {
				j++
			}
			if j < len(raw) {
				i = j + 1
				continue
			}
		}
		if raw[i] == 0x1b && i+1 < len(raw) && raw[i+1] == ']' {
			j := i + 2
			for j+1 < len(raw) && !(raw[j] == 0x07 || (raw[j] == 0x1b && raw[j+1] == '\\')) {
				j++
			}
			if j+1 < len(raw) {
				i = j + 2
				continue
			}
		}
		if raw[i] < 0x20 && raw[i] != '\n' && raw[i] != '\t' {
			i++
			continue
		}
		b.WriteByte(raw[i])
		i++
	}
	out := strings.TrimSpace(b.String())
	// Mask recognizable credentials before the tail is persisted or shown to
	// agents/users — verification output is untrusted command text.
	out = logging.Redact(out)
	if len(out) > maxBytes {
		out = "…(truncated)…\n" + out[len(out)-maxBytes:]
	}
	return out
}
