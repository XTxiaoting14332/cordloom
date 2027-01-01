package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Task-graph persistence (P2-1). Status strings mirror internal/dag; the
// store layer enforces them only through guarded UPDATEs so concurrent or
// replayed transitions fail instead of corrupting state.

// ErrGraphPaused is returned when creating a new active task graph on a thread
// that already has a paused graph awaiting resume or explicit cancellation.
var ErrGraphPaused = errors.New("dag: thread has a paused task graph")

const taskGraphCols = `id, thread_id, coordinator_agent_id, status, summary, base_sha, auto_report, verify_tasks, created_at, updated_at, aggregated_at`

func scanTaskGraph(row rowScanner) (TaskGraph, error) {
	var g TaskGraph
	var autoReport int
	var verifyJSON string
	err := row.Scan(&g.ID, &g.ThreadID, &g.CoordinatorAgentID, &g.Status,
		&g.Summary, &g.BaseSHA, &autoReport, &verifyJSON, &g.CreatedAt, &g.UpdatedAt, &g.AggregatedAt)
	g.AutoReport = autoReport != 0
	g.VerifyTasks = decodeVerifyTasks(verifyJSON)
	return g, err
}

const dagTaskCols = `graph_id, id, thread_id, goal, agent_id, agent_name, agent_pool, access, deps,
	status, result, run_id, error, reviewer_agent_id, max_retries, retry_count, review_feedback, pause_checkpoint, verify_tasks,
	base_sha, task_branch, workspace_path, result_sha, change_summary, integration_status,
	node_hint, assigned_node, assign_reason, node_snapshot, assigned_at, lease_owner,
	lease_expires_at, migrate_attempts, created_at, started_at, finished_at`

func scanDagTask(row rowScanner) (DagTask, error) {
	var t DagTask
	var verifyJSON string
	err := row.Scan(&t.GraphID, &t.ID, &t.ThreadID, &t.Goal, &t.AgentID,
		&t.AgentName, &t.AgentPool, &t.Access, &t.Deps, &t.Status, &t.Result, &t.RunID,
		&t.Error, &t.ReviewerAgentID, &t.MaxRetries, &t.RetryCount, &t.ReviewFeedback, &t.PauseCheckpoint, &verifyJSON,
		&t.BaseSHA, &t.TaskBranch, &t.WorkspacePath, &t.ResultSHA,
		&t.ChangeSummary, &t.IntegrationStatus, &t.NodeHint, &t.AssignedNode,
		&t.AssignReason, &t.NodeSnapshot, &t.AssignedAt, &t.LeaseOwner,
		&t.LeaseExpireAt, &t.MigrateTries,
		&t.CreatedAt, &t.StartedAt, &t.FinishedAt)
	if err != nil {
		return t, err
	}
	verifyTasks, err := unmarshalVerifyTasks(verifyJSON)
	if err != nil {
		return t, fmt.Errorf("dag task %s/%s: invalid verify_tasks: %w", t.GraphID, t.ID, err)
	}
	t.VerifyTasks = verifyTasks
	return t, nil
}

// CreateTaskGraph inserts a graph and its tasks atomically. Like batches,
// a new 'active' graph supersedes every other active graph of the thread:
// the old rows are marked 'cancelled' so a thread never runs two graphs.
func (s *Store) CreateTaskGraph(ctx context.Context, g TaskGraph, tasks []DagTask) error {
	now := time.Now().Unix()
	if g.CreatedAt == 0 {
		g.CreatedAt = now
	}
	if g.UpdatedAt == 0 {
		g.UpdatedAt = now
	}
	if g.Status == "" {
		g.Status = "active"
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if g.Status == "active" {
		// Refuse creating a new active graph while a paused graph exists on
		// the thread so paused progress is never silently overwritten.
		var pausedCount int
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM task_graphs WHERE thread_id = ? AND status = 'paused'
		`, g.ThreadID).Scan(&pausedCount); err != nil {
			return err
		}
		if pausedCount > 0 {
			return ErrGraphPaused
		}
		// Cancel tasks of superseded active graphs so nothing keeps running
		// under a dead graph id.
		if _, err := tx.ExecContext(ctx, `
			UPDATE dag_tasks SET status = 'cancelled', finished_at = ?, error = 'superseded'
			WHERE thread_id = ? AND status IN ('pending','ready','assigned','running','in_review')
			  AND graph_id IN (SELECT id FROM task_graphs WHERE thread_id = ? AND status = 'active')
		`, now, g.ThreadID, g.ThreadID); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE task_graphs SET status = 'cancelled', updated_at = ?, aggregated_at = ?
			WHERE thread_id = ? AND status = 'active'
		`, now, now, g.ThreadID); err != nil {
			return err
		}
	}
	verifyJSON, err := marshalVerifyTasks(g.VerifyTasks)
	if err != nil {
		return err
	}
	if err := insertTaskGraphTx(ctx, tx, g, tasks, verifyJSON, now); err != nil {
		return err
	}
	return tx.Commit()
}

// ReplacePausedTaskGraph atomically cancels pausedGraphID (only while it is
// still paused on g.ThreadID) and inserts the replacement graph and its tasks
// inside a single transaction. If pausedGraphID is no longer paused (for
// example, concurrently resumed or cancelled), or if inserting the replacement
// fails, the transaction rolls back so the paused graph and checkpoints stay intact.
func (s *Store) ReplacePausedTaskGraph(ctx context.Context, pausedGraphID string, g TaskGraph, tasks []DagTask) error {
	if strings.TrimSpace(pausedGraphID) == "" {
		return errors.New("dag: empty paused graph id")
	}
	now := time.Now().Unix()
	if g.CreatedAt == 0 {
		g.CreatedAt = now
	}
	if g.UpdatedAt == 0 {
		g.UpdatedAt = now
	}
	if g.Status == "" {
		g.Status = "active"
	}
	verifyJSON, err := marshalVerifyTasks(g.VerifyTasks)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
		UPDATE task_graphs
		SET status = 'cancelled', summary = '任务图已被新派发替代', updated_at = ?, aggregated_at = ?
		WHERE id = ? AND thread_id = ? AND status = 'paused'
	`, now, now, pausedGraphID, g.ThreadID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		var exists int
		if qerr := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM task_graphs WHERE id = ? AND thread_id = ?`, pausedGraphID, g.ThreadID).Scan(&exists); qerr == nil && exists == 0 {
			return ErrNotFound
		}
		return ErrConflict
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE dag_tasks
		SET status = 'cancelled', finished_at = ?, error = 'graph cancelled',
		    lease_owner = '', lease_expires_at = 0
		WHERE graph_id = ? AND status IN ('pending','ready','assigned','running','in_review')
	`, now, pausedGraphID); err != nil {
		return err
	}
	if g.Status == "active" {
		var pausedCount int
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM task_graphs WHERE thread_id = ? AND status = 'paused'
		`, g.ThreadID).Scan(&pausedCount); err != nil {
			return err
		}
		if pausedCount > 0 {
			return ErrGraphPaused
		}
		var activeCount int
		if err := tx.QueryRowContext(ctx, `
			SELECT COUNT(*) FROM task_graphs WHERE thread_id = ? AND status = 'active'
		`, g.ThreadID).Scan(&activeCount); err != nil {
			return err
		}
		if activeCount > 0 {
			return ErrConflict
		}
	}
	if err := insertTaskGraphTx(ctx, tx, g, tasks, verifyJSON, now); err != nil {
		return err
	}
	return tx.Commit()
}

func insertTaskGraphTx(ctx context.Context, tx sqlTx, g TaskGraph, tasks []DagTask, verifyJSON string, now int64) error {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO task_graphs(id, thread_id, coordinator_agent_id, status, summary, auto_report, verify_tasks, created_at, updated_at, aggregated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, g.ID, g.ThreadID, g.CoordinatorAgentID, g.Status, g.Summary, boolToInt(g.AutoReport), verifyJSON, g.CreatedAt, g.UpdatedAt, g.AggregatedAt); err != nil {
		return err
	}
	for _, t := range tasks {
		if t.CreatedAt == 0 {
			t.CreatedAt = now
		}
		if t.Status == "" {
			t.Status = "pending"
		}
		if t.AgentPool == "" {
			t.AgentPool = "[]"
		}
		taskVerifyJSON, err := marshalVerifyTasks(t.VerifyTasks)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO dag_tasks(graph_id, id, thread_id, goal, agent_id, agent_name, agent_pool, access, deps,
				status, result, run_id, error, reviewer_agent_id, max_retries, retry_count, review_feedback, verify_tasks,
				node_hint, assigned_node, assign_reason,
				node_snapshot, assigned_at, lease_owner, lease_expires_at, migrate_attempts,
				created_at, started_at, finished_at)
			VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		`, t.GraphID, t.ID, t.ThreadID, t.Goal, t.AgentID, t.AgentName, t.AgentPool, t.Access, t.Deps,
			t.Status, t.Result, t.RunID, t.Error, t.ReviewerAgentID, t.MaxRetries, t.RetryCount, t.ReviewFeedback, taskVerifyJSON,
			t.NodeHint, t.AssignedNode, t.AssignReason,
			t.NodeSnapshot, t.AssignedAt, t.LeaseOwner, t.LeaseExpireAt, t.MigrateTries,
			t.CreatedAt, t.StartedAt, t.FinishedAt); err != nil {
			return err
		}
	}
	return nil
}

// GetTaskGraph returns one graph row.
func (s *Store) GetTaskGraph(ctx context.Context, id string) (TaskGraph, error) {
	g, err := scanTaskGraph(s.db.QueryRowContext(ctx,
		"SELECT "+taskGraphCols+" FROM task_graphs WHERE id = ?", id))
	if errors.Is(err, sql.ErrNoRows) {
		return g, ErrNotFound
	}
	return g, err
}

// UpdateTaskGraphVerifyTasks replaces a graph's dynamic verification task list.
func (s *Store) UpdateTaskGraphVerifyTasks(ctx context.Context, graphID string, tasks []VerifyTask) error {
	raw, err := marshalVerifyTasks(tasks)
	if err != nil {
		return err
	}
	res, err := s.db.ExecContext(ctx,
		`UPDATE task_graphs SET verify_tasks = ?, updated_at = ? WHERE id = ?`,
		raw, time.Now().Unix(), graphID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrNotFound
	}
	return nil
}

// ActiveTaskGraph returns the most recently created 'active' graph of the
// thread, or ErrNotFound.
func (s *Store) ActiveTaskGraph(ctx context.Context, threadID string) (TaskGraph, error) {
	g, err := scanTaskGraph(s.db.QueryRowContext(ctx, `
		SELECT `+taskGraphCols+` FROM task_graphs
		WHERE thread_id = ? AND status = 'active'
		ORDER BY created_at DESC, id DESC
		LIMIT 1
	`, threadID))
	if errors.Is(err, sql.ErrNoRows) {
		return g, ErrNotFound
	}
	return g, err
}

// PausedTaskGraph returns the most recently created 'paused' graph of the
// thread, or ErrNotFound.
func (s *Store) PausedTaskGraph(ctx context.Context, threadID string) (TaskGraph, error) {
	g, err := scanTaskGraph(s.db.QueryRowContext(ctx, `
		SELECT `+taskGraphCols+` FROM task_graphs
		WHERE thread_id = ? AND status = 'paused'
		ORDER BY created_at DESC, id DESC
		LIMIT 1
	`, threadID))
	if errors.Is(err, sql.ErrNoRows) {
		return g, ErrNotFound
	}
	return g, err
}

// GetTaskGraphWithTasks loads a graph and all its tasks in declaration
// order (insertion rowid order within the graph).
func (s *Store) GetTaskGraphWithTasks(ctx context.Context, id string) (TaskGraph, []DagTask, error) {
	g, err := s.GetTaskGraph(ctx, id)
	if err != nil {
		return g, nil, err
	}
	tasks, err := s.ListDagTasks(ctx, id)
	return g, tasks, err
}

// ListTaskGraphs returns graphs of a thread, newest first.
func (s *Store) ListTaskGraphs(ctx context.Context, threadID string, limit int) ([]TaskGraph, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+taskGraphCols+` FROM task_graphs
		WHERE thread_id = ?
		ORDER BY created_at DESC, id DESC
		LIMIT ?
	`, threadID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TaskGraph
	for rows.Next() {
		g, err := scanTaskGraph(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// ListDagTasks returns all tasks of a graph in insertion (declaration)
// order.
func (s *Store) ListDagTasks(ctx context.Context, graphID string) ([]DagTask, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+dagTaskCols+` FROM dag_tasks
		WHERE graph_id = ?
		ORDER BY rowid
	`, graphID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DagTask
	for rows.Next() {
		t, err := scanDagTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// GetDagTask returns one task row.
func (s *Store) GetDagTask(ctx context.Context, graphID, taskID string) (DagTask, error) {
	t, err := scanDagTask(s.db.QueryRowContext(ctx,
		"SELECT "+dagTaskCols+" FROM dag_tasks WHERE graph_id = ? AND id = ?", graphID, taskID))
	if errors.Is(err, sql.ErrNoRows) {
		return t, ErrNotFound
	}
	return t, err
}

// DagTaskNodeClaim is the node-claim identity a scan observed: the
// assigned node plus the capability snapshot persisted at claim time.
// The snapshot embeds the connection generation (conn_id), so a task
// re-claimed after a reconnect never matches the stale claim — the
// guarded UPDATE simply misses instead of touching the new claim.
type DagTaskNodeClaim struct {
	AssignedNode string
	NodeSnapshot string
}

// guardedDagTaskUpdate runs an UPDATE restricted to rows whose status is in
// `from`. `set` may contain '?' placeholders whose args are passed via
// `args`; they bind before the graph/task/from parameters because the SET
// clause precedes WHERE. When claim is non-nil the row must additionally
// still carry the scanned assigned_node and node_snapshot, pinning the
// transition to the exact claim the caller observed. It returns false
// when the guard rejected the transition (already moved, re-claimed, or
// terminal).
func guardedDagTaskUpdate(ctx context.Context, tx sqlTx, graphID, taskID string, from []string, claim *DagTaskNodeClaim, set string, args ...any) (bool, error) {
	if len(from) == 0 {
		return false, errors.New("dag: empty transition guard")
	}
	q := `UPDATE dag_tasks SET ` + set + ` WHERE graph_id = ? AND id = ? AND status IN (`
	params := append([]any{}, args...)
	params = append(params, graphID, taskID)
	for i, f := range from {
		if i > 0 {
			q += ","
		}
		q += "?"
		params = append(params, f)
	}
	q += `)`
	if claim != nil {
		q += ` AND assigned_node = ? AND node_snapshot = ?`
		params = append(params, claim.AssignedNode, claim.NodeSnapshot)
	}
	res, err := tx.ExecContext(ctx, q, params...)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n == 1, nil
}

func (s *Store) dagTaskTx(ctx context.Context, fn func(tx sqlTx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// MarkDagTaskReady transitions pending -> ready once dependencies are
// satisfied. Returns ErrConflict when the task already moved on.
func (s *Store) MarkDagTaskReady(ctx context.Context, graphID, taskID string) error {
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID,
			[]string{"pending"}, nil, "status = 'ready'")
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// StartDagTask transitions ready|assigned -> running and records the
// owning run id, start timestamp, and a refreshed lease expiry. Returns
// ErrConflict on double-start or wrong state — the guarded UPDATE is the
// atomic claim that prevents two nodes ever running the same task.
func (s *Store) StartDagTask(ctx context.Context, graphID, taskID, runID string) error {
	now := time.Now().Unix()
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID,
			[]string{"ready", "assigned"}, nil,
			"status = 'running', run_id = ?, started_at = ?, lease_expires_at = ?",
			runID, now, now+dagLeaseTTLSeconds)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// SetDagTaskRunID links a running or in_review task to the run_id whose row
// has already been persisted in runs. Guarded so paused, requeued, or
// terminal tasks are never overwritten.
func (s *Store) SetDagTaskRunID(ctx context.Context, graphID, taskID, runID string) error {
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID,
			[]string{"running", "in_review"}, nil,
			"run_id = ?",
			runID)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// dagLeaseTTLSeconds bounds how long an assignment lease stays fresh
// after claim/start. It is an observability horizon, not an eviction
// timer: expiry marks a claim stale for audit and node-loss handling.
const dagLeaseTTLSeconds int64 = 7200

// ClaimDagTaskNode atomically moves ready -> assigned and records the
// node selection: assigned node, human-readable reason, capability
// snapshot JSON, assignment time, and the lease fields. Returns
// ErrConflict when the task already moved on — this guarded UPDATE is
// the single-claim guarantee.
func (s *Store) ClaimDagTaskNode(ctx context.Context, graphID, taskID, nodeID, reason, snapshot string) error {
	now := time.Now().Unix()
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID,
			[]string{"ready"}, nil,
			`status = 'assigned', assigned_node = ?, assign_reason = ?,
			 node_snapshot = ?, assigned_at = ?, lease_owner = ?, lease_expires_at = ?`,
			nodeID, reason, snapshot, now, graphID+":"+taskID, now+dagLeaseTTLSeconds)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// FinishDagTask transitions ready|assigned|running -> a terminal task
// status, persisting the bounded result text, error, and finish
// timestamp, and releasing the lease. Returns ErrConflict if the task is
// already terminal (double-finish or premature finish) — terminal rows
// are never overwritten.
func (s *Store) FinishDagTask(ctx context.Context, graphID, taskID, status, result, errMsg string) error {
	now := time.Now().Unix()
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID,
			[]string{"ready", "assigned", "running", "in_review"}, nil,
			`status = ?, result = ?, error = ?, finished_at = ?,
			 lease_owner = '', lease_expires_at = 0`,
			status, result, errMsg, now)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// ClaimDagTaskAgent atomically records which pool agent claimed a ready or
// assigned task.
func (s *Store) ClaimDagTaskAgent(ctx context.Context, graphID, taskID, agentID, agentName, access string) error {
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID,
			[]string{"ready", "assigned"}, nil,
			`agent_id = ?, agent_name = ?, access = ?`,
			agentID, agentName, access)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// MarkDagTaskInReview transitions running -> in_review once the write phase
// completes and per-task review begins.
func (s *Store) MarkDagTaskInReview(ctx context.Context, graphID, taskID string) error {
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID,
			[]string{"running"}, nil,
			`status = 'in_review'`)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// RequeueDagTaskForRework transitions in_review -> pending, incrementing
// retry_count and persisting review feedback so the next attempt picks up on
// the latest committed branch with full context.
func (s *Store) RequeueDagTaskForRework(ctx context.Context, graphID, taskID, feedback string) error {
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID,
			[]string{"in_review"}, nil,
			`status = 'pending', retry_count = retry_count + 1, review_feedback = ?,
			 run_id = '', error = '', assigned_node = '', assign_reason = '',
			 node_snapshot = '', assigned_at = 0, lease_owner = '', lease_expires_at = 0,
			 pause_checkpoint = ''`,
			feedback)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// MaxTotalBoardTasks caps total cards in one active graph after incremental appends.
const MaxTotalBoardTasks = 32

// AppendDagTasks adds new task rows into an active task graph inside one
// transaction, rejecting missing/inactive graphs, duplicate task IDs, or
// graphs exceeding MaxTotalBoardTasks.
func (s *Store) AppendDagTasks(ctx context.Context, graphID string, tasks []DagTask) error {
	if len(tasks) == 0 {
		return errors.New("dag: no tasks to append")
	}
	now := time.Now().Unix()
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		var status, threadID string
		err := tx.QueryRowContext(ctx, `SELECT status, thread_id FROM task_graphs WHERE id = ?`, graphID).Scan(&status, &threadID)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if status != "active" {
			return ErrConflict
		}
		var existingCount int
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM dag_tasks WHERE graph_id = ?`, graphID).Scan(&existingCount); err != nil {
			return err
		}
		if existingCount+len(tasks) > MaxTotalBoardTasks {
			return fmt.Errorf("dag: graph would have %d tasks (limit %d)", existingCount+len(tasks), MaxTotalBoardTasks)
		}
		for _, t := range tasks {
			if t.CreatedAt == 0 {
				t.CreatedAt = now
			}
			if t.Status == "" {
				t.Status = "pending"
			}
			if t.AgentPool == "" {
				t.AgentPool = "[]"
			}
			taskVerifyJSON, err := marshalVerifyTasks(t.VerifyTasks)
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO dag_tasks(graph_id, id, thread_id, goal, agent_id, agent_name, agent_pool, access, deps,
					status, result, run_id, error, reviewer_agent_id, max_retries, retry_count, review_feedback, verify_tasks,
					node_hint, assigned_node, assign_reason,
					node_snapshot, assigned_at, lease_owner, lease_expires_at, migrate_attempts,
					created_at, started_at, finished_at)
				VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			`, graphID, t.ID, threadID, t.Goal, t.AgentID, t.AgentName, t.AgentPool, t.Access, t.Deps,
				t.Status, t.Result, t.RunID, t.Error, t.ReviewerAgentID, t.MaxRetries, t.RetryCount, t.ReviewFeedback, taskVerifyJSON,
				t.NodeHint, t.AssignedNode, t.AssignReason,
				t.NodeSnapshot, t.AssignedAt, t.LeaseOwner, t.LeaseExpireAt, t.MigrateTries,
				t.CreatedAt, t.StartedAt, t.FinishedAt); err != nil {
				return err
			}
		}
		_, err = tx.ExecContext(ctx, `UPDATE task_graphs SET updated_at = ? WHERE id = ?`, now, graphID)
		return err
	})
}

// SetDagTaskNodeOutcome moves an assigned/running task to a node-loss
// status (outcome_unknown | awaiting_human | interrupted) and releases
// the lease. Guarded so a task that already finished is never
// resurrected into an unknown state.
func (s *Store) SetDagTaskNodeOutcome(ctx context.Context, graphID, taskID, status, errMsg string) error {
	switch status {
	case "outcome_unknown", "awaiting_human", "interrupted":
	default:
		return errors.New("dag: invalid node-outcome status " + status)
	}
	now := time.Now().Unix()
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID,
			[]string{"assigned", "running", "in_review"}, nil,
			`status = ?, error = ?, finished_at = ?,
			 lease_owner = '', lease_expires_at = 0`,
			status, errMsg, now)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// ReleaseDagTaskReady returns a claimed-but-unstarted 'ready' task to
// 'pending' so a later engine pass re-evaluates node assignment — used
// when the chosen node is temporarily unavailable for NEW work (paused
// for a coordinated upgrade). Unlike RequeueDagTaskNode this is not a
// node migration: attempt counters stay untouched and assigned_node is
// cleared so the next claim records a fresh decision.
func (s *Store) ReleaseDagTaskReady(ctx context.Context, graphID, taskID string) error {
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID,
			[]string{"ready"}, nil,
			`status = 'pending', assigned_node = '', assign_reason = '',
			 node_snapshot = '', lease_owner = '', lease_expires_at = 0`)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// RequeueDagTaskNode returns an assigned (claimed but not yet running)
// task to 'pending' so the engine re-assigns it — used only for read
// tasks whose node vanished before any remote turn could start. The
// attempt counter is bumped; callers enforce the migration cap.
// assigned_node is kept for audit; the next claim overwrites it.
func (s *Store) RequeueDagTaskNode(ctx context.Context, graphID, taskID string) error {
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID,
			[]string{"assigned"}, nil,
			`status = 'pending', migrate_attempts = migrate_attempts + 1,
			 lease_owner = '', lease_expires_at = 0`)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// SetDagTaskNodeOutcomeForClaim is SetDagTaskNodeOutcome pinned to the
// node claim a scan observed: the UPDATE only applies while the row
// still sits in one of `from` AND still carries the scanned
// assigned_node and node_snapshot. A task re-claimed on a new
// connection — or finished, requeued, or migrated — between the scan
// and this write makes the guard miss (ErrConflict), so a stale
// offline callback can never park a live claim for a human.
func (s *Store) SetDagTaskNodeOutcomeForClaim(ctx context.Context, graphID, taskID, status, errMsg string, claim DagTaskNodeClaim, from []string) error {
	switch status {
	case "outcome_unknown", "awaiting_human", "interrupted":
	default:
		return errors.New("dag: invalid node-outcome status " + status)
	}
	now := time.Now().Unix()
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID, from, &claim,
			`status = ?, error = ?, finished_at = ?,
			 lease_owner = '', lease_expires_at = 0`,
			status, errMsg, now)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// RequeueDagTaskNodeForClaim is RequeueDagTaskNode pinned to the node
// claim a scan observed: the migration only applies while the task is
// still 'assigned' under the SAME assigned_node and node_snapshot. A
// re-claimed task makes the guard miss instead of double-counting a
// migration attempt against a live claim.
func (s *Store) RequeueDagTaskNodeForClaim(ctx context.Context, graphID, taskID string, claim DagTaskNodeClaim) error {
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID,
			[]string{"assigned"}, &claim,
			`status = 'pending', migrate_attempts = migrate_attempts + 1,
			 lease_owner = '', lease_expires_at = 0`)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// FreezeDagTaskNodeClaim atomically freezes a running/in_review task as
// outcome_unknown AND freezes the run the verified claim currently
// links, in one transaction. The task UPDATE is pinned to the scanned
// claim (assigned_node + node_snapshot) so a re-claimed, finished, or
// requeued row makes the whole freeze miss with ErrConflict — the run
// freeze inside the same transaction then never runs, so a stale
// offline callback cannot freeze a live claim's run either.
//
// The run freeze uses the run_id read AFTER the guarded task UPDATE
// inside the same transaction: every run_id writer requires a live
// status this UPDATE just ended, so the value is the claim's final
// run link — covering the write-run → review-run rotation that a
// scan-time run_id could not. outcomeCause/outcomeNode/outcomeLostConn
// persist the same disconnect attribution MarkDagRunOutcomeUnknown
// records — preserve-on-empty with the explicit 'online' verdict kept
// sticky — so the startup audit and the auto-resume scope guard read
// trustworthy per-run proof back after a crash. Returns the linked
// run_id ("" when the task had none) so callers can log which run was
// frozen.
func (s *Store) FreezeDagTaskNodeClaim(ctx context.Context, graphID, taskID, errMsg string, claim DagTaskNodeClaim, outcomeCause, outcomeNode, outcomeLostConn string) (string, error) {
	now := time.Now().Unix()
	var runID string
	err := s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID,
			[]string{"running", "in_review"}, &claim,
			`status = 'outcome_unknown', error = ?, finished_at = ?,
			 lease_owner = '', lease_expires_at = 0`,
			errMsg, now)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		if err := tx.QueryRowContext(ctx,
			`SELECT run_id FROM dag_tasks WHERE graph_id = ? AND id = ?`,
			graphID, taskID).Scan(&runID); err != nil {
			return err
		}
		if runID == "" {
			return nil
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE runs
			SET status = 'outcome_unknown',
			    error_msg = CASE WHEN error_msg = '' THEN ? ELSE error_msg END,
			    ended_at = CASE WHEN ended_at = 0 THEN ? ELSE ended_at END,
			    outcome_cause = CASE WHEN outcome_cause != '' THEN outcome_cause ELSE ? END,
			    outcome_node = CASE WHEN outcome_cause = 'online' THEN '' WHEN outcome_node != '' THEN outcome_node ELSE ? END,
			    outcome_lost_conn = CASE WHEN outcome_cause = 'online' THEN '' WHEN outcome_lost_conn != '' THEN outcome_lost_conn ELSE ? END
			WHERE id = ? AND status IN ('queued','running','waiting_approval')
		`, errMsg, now, outcomeCause, outcomeNode, outcomeLostConn, runID)
		return err
	})
	if err != nil {
		return "", err
	}
	return runID, nil
}

// MarkDagRunOutcomeUnknown freezes a DAG task's run row as
// outcome_unknown when its node disappears mid-flight, so the thread's
// !confirm/!retry recovery treats it like any other unknown turn.
// outcomeCause/outcomeNode/outcomeLostConn persist the same freeze
// attribution the serial finalize path records — they are what the
// startup audit and the auto-resume scope guard read back to prove the
// interruption was a disconnect, not an online anomaly. Existing
// non-empty attribution is preserved — including the explicit
// 'online' anomaly verdict (OutcomeCauseOnline): the status still
// transitions, but the verdict keeps its ('online', '', '') triple so
// a disconnect stamp can never attach node proof to an online anomaly.
// Guarded: only in-flight statuses transition; terminal rows untouched.
func (s *Store) MarkDagRunOutcomeUnknown(ctx context.Context, runID, errMsg, outcomeCause, outcomeNode, outcomeLostConn string) error {
	if strings.TrimSpace(runID) == "" {
		return nil
	}
	now := time.Now().Unix()
	_, err := s.db.ExecContext(ctx, `
		UPDATE runs
		SET status = 'outcome_unknown',
		    error_msg = CASE WHEN error_msg = '' THEN ? ELSE error_msg END,
		    ended_at = CASE WHEN ended_at = 0 THEN ? ELSE ended_at END,
		    outcome_cause = CASE WHEN outcome_cause != '' THEN outcome_cause ELSE ? END,
		    outcome_node = CASE WHEN outcome_cause = 'online' THEN '' WHEN outcome_node != '' THEN outcome_node ELSE ? END,
		    outcome_lost_conn = CASE WHEN outcome_cause = 'online' THEN '' WHEN outcome_lost_conn != '' THEN outcome_lost_conn ELSE ? END
		WHERE id = ? AND status IN ('queued','running','waiting_approval')
	`, errMsg, now, outcomeCause, outcomeNode, outcomeLostConn, runID)
	return err
}

// CountOutcomeUnknownDagTasks counts tasks frozen as outcome_unknown on
// a thread. Node loss can freeze a task before its run row exists, so
// the thread may be guarded with NO unknown run to retry — callers use
// this to offer the verify-then-confirm path instead of a serial retry.
func (s *Store) CountOutcomeUnknownDagTasks(ctx context.Context, threadID string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM dag_tasks
		WHERE thread_id = ? AND status = 'outcome_unknown'
	`, threadID).Scan(&n)
	return n, err
}

// ThreadHasUnknownDagRuns reports whether any 'outcome_unknown' run on
// the thread is referenced by an outcome_unknown DAG task. Such runs are
// graph work that cannot be replayed as a serial turn, and resolving
// them in bulk would mislabel side effects a human has not verified.
func (s *Store) ThreadHasUnknownDagRuns(ctx context.Context, threadID string) (bool, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM runs r
		JOIN dag_tasks d ON d.run_id = r.id
		WHERE r.thread_id = ? AND r.status = 'outcome_unknown'
		  AND d.status = 'outcome_unknown'
	`, threadID).Scan(&n)
	return n > 0, err
}

// ListInterruptedDagTasks returns the thread's DAG tasks frozen as
// outcome_unknown whose finished_at is at or after sinceUnix. Pass
// sinceUnix <= 0 for an unbounded scan — used for freeze markers with no
// recorded timestamp (frozen_at = 0) where every unknown task is a
// candidate. Callers scope the result to the CURRENT freeze; tasks left
// over from older resolved freezes keep their status but predate the
// marker and are excluded by the time bound.
func (s *Store) ListInterruptedDagTasks(ctx context.Context, threadID string, sinceUnix int64) ([]DagTask, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+dagTaskCols+` FROM dag_tasks
		WHERE thread_id = ? AND status = 'outcome_unknown'
		  AND (? <= 0 OR finished_at >= ?)
		ORDER BY graph_id, rowid
	`, threadID, sinceUnix, sinceUnix)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DagTask
	for rows.Next() {
		t, err := scanDagTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// ListDagTasksForNode returns non-terminal tasks claimed by nodeID —
// assigned or running — across all graphs. Used by node-loss handling.
func (s *Store) ListDagTasksForNode(ctx context.Context, nodeID string) ([]DagTask, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+dagTaskCols+` FROM dag_tasks
		WHERE assigned_node = ? AND status IN ('assigned','running','in_review')
		ORDER BY graph_id, rowid
	`, nodeID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DagTask
	for rows.Next() {
		t, err := scanDagTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// CountActiveDagTasksForNode counts assigned/running tasks on a node —
// the DAG-side load signal for deterministic assignment.
func (s *Store) CountActiveDagTasksForNode(ctx context.Context, nodeID string) (int, error) {
	var n int
	err := s.db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM dag_tasks
		WHERE assigned_node = ? AND status IN ('assigned','running','in_review')
	`, nodeID).Scan(&n)
	return n, err
}

// SetDagTaskWorkspace records the managed worktree coordinates of a
// running task: fixed base SHA, generated branch, and workspace path.
// Guarded on 'running' so it can only annotate a live task.
func (s *Store) SetDagTaskWorkspace(ctx context.Context, graphID, taskID, baseSHA, branch, wsPath string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE dag_tasks SET base_sha = ?, task_branch = ?, workspace_path = ?
		WHERE graph_id = ? AND id = ? AND status = 'running'
	`, baseSHA, branch, wsPath, graphID, taskID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrConflict
	}
	return nil
}

// SetDagTaskArtifacts records the task's produced commit SHA, a bounded
// change summary, and its integration status (e.g. "pending",
// "integrated", "conflict", "skipped"). Allowed from running or
// succeeded so post-finish integration can annotate the row.
func (s *Store) SetDagTaskArtifacts(ctx context.Context, graphID, taskID, resultSHA, changeSummary, integrationStatus string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE dag_tasks SET result_sha = ?, change_summary = ?, integration_status = ?
		WHERE graph_id = ? AND id = ? AND status IN ('running','succeeded')
	`, resultSHA, changeSummary, integrationStatus, graphID, taskID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrConflict
	}
	return nil
}

// SetDagTaskIntegrationStatus updates only the integration status of a
// finished task (post-merge bookkeeping must not clobber result_sha or
// change_summary).
func (s *Store) SetDagTaskIntegrationStatus(ctx context.Context, graphID, taskID, status string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE dag_tasks SET integration_status = ?
		WHERE graph_id = ? AND id = ? AND status IN ('succeeded','failed','cancelled','skipped')
	`, status, graphID, taskID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		return ErrConflict
	}
	return nil
}

// SkipDagTasks marks pending tasks skipped (dependency branch blocked).
// Tasks not in 'pending' are untouched; the count of skipped rows is
// returned so callers can detect races.
func (s *Store) SkipDagTasks(ctx context.Context, graphID string, taskIDs []string) (int, error) {
	if len(taskIDs) == 0 {
		return 0, nil
	}
	now := time.Now().Unix()
	q := `UPDATE dag_tasks SET status = 'skipped', finished_at = ?, error = 'dependency failed'
		WHERE graph_id = ? AND status = 'pending' AND id IN (`
	params := []any{now, graphID}
	for i, id := range taskIDs {
		if i > 0 {
			q += ","
		}
		q += "?"
		params = append(params, id)
	}
	q += `)`
	res, err := s.db.ExecContext(ctx, q, params...)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// ReleaseDagTaskAssigned returns an assigned (node claimed, turn not yet
// started) task to 'pending' without incrementing migrate_attempts — used when
// pausing a task graph before the remote turn began.
func (s *Store) ReleaseDagTaskAssigned(ctx context.Context, graphID, taskID string) error {
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID,
			[]string{"assigned"}, nil,
			`status = 'pending', assigned_node = '', assign_reason = '',
			 node_snapshot = '', assigned_at = 0, lease_owner = '', lease_expires_at = 0`)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// ReleaseUnstartedDagTasks returns all 'ready' and 'assigned' tasks of a graph
// to 'pending' and clears their leases/assignment metadata.
func (s *Store) ReleaseUnstartedDagTasks(ctx context.Context, graphID string) (int, error) {
	res, err := s.db.ExecContext(ctx, `
		UPDATE dag_tasks
		SET status = 'pending', assigned_node = '', assign_reason = '',
		    node_snapshot = '', assigned_at = 0, lease_owner = '', lease_expires_at = 0
		WHERE graph_id = ? AND status IN ('ready','assigned')
	`, graphID)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// PauseDagTaskCheckpoint moves a task interrupted by hard pause back to
// 'pending' while persisting its serialized recovery checkpoint and clearing
// run/lease metadata. Non-empty artifact fields replace existing values; empty
// strings preserve previously recorded artifacts (e.g. pre-review result_sha).
func (s *Store) PauseDagTaskCheckpoint(ctx context.Context, graphID, taskID string, from []string, checkpointJSON, resultSHA, changeSummary, integrationStatus string) error {
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID, from, nil,
			`status = 'pending',
			 pause_checkpoint = ?,
			 result_sha = CASE WHEN ? != '' THEN ? ELSE result_sha END,
			 change_summary = CASE WHEN ? != '' THEN ? ELSE change_summary END,
			 integration_status = CASE WHEN ? != '' THEN ? ELSE integration_status END,
			 run_id = '', error = '', assigned_node = '', assign_reason = '',
			 node_snapshot = '', assigned_at = 0, lease_owner = '', lease_expires_at = 0`,
			checkpointJSON,
			resultSHA, resultSHA,
			changeSummary, changeSummary,
			integrationStatus, integrationStatus)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// PauseDagTaskCheckpointForGraphState moves a live task back to 'pending'
// with the checkpoint that matches the graph's persisted status, decided
// inside the same transaction: an 'active' graph takes activeCheckpoint
// (the caller's not-delivered-turn requeue bookkeeping), while a graph
// already persisted 'paused' takes pausedCheckpoint. The persisted graph
// status is the single ordering point — PauseTaskGraph commits 'paused'
// before marking the engine — so a hard pause that landed first always
// wins and a stale requeue can never overwrite the recovery state the
// pause requires, and the task is never left behind in running/in_review.
// Terminal graph states reject the write with ErrConflict; artifact
// columns are preserved exactly like PauseDagTaskCheckpoint with empty
// artifact arguments.
func (s *Store) PauseDagTaskCheckpointForGraphState(ctx context.Context, graphID, taskID string, from []string, activeCheckpoint, pausedCheckpoint string) error {
	return s.dagTaskTx(ctx, func(tx sqlTx) error {
		var gstatus string
		err := tx.QueryRowContext(ctx,
			`SELECT status FROM task_graphs WHERE id = ?`, graphID).Scan(&gstatus)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		checkpoint := activeCheckpoint
		switch gstatus {
		case "active":
		case "paused":
			checkpoint = pausedCheckpoint
		default:
			return ErrConflict
		}
		ok, err := guardedDagTaskUpdate(ctx, tx, graphID, taskID, from, nil,
			`status = 'pending',
			 pause_checkpoint = ?,
			 run_id = '', error = '', assigned_node = '', assign_reason = '',
			 node_snapshot = '', assigned_at = 0, lease_owner = '', lease_expires_at = 0`,
			checkpoint)
		if err != nil {
			return err
		}
		if !ok {
			return ErrConflict
		}
		return nil
	})
}

// CancelTaskGraphByID atomically cancels all non-terminal tasks of graphID
// and transitions the graph from active|paused to cancelled. Safe to call
// after process restart when no dagEngine is in memory.
func (s *Store) CancelTaskGraphByID(ctx context.Context, graphID, summary string) (int, error) {
	return s.cancelTaskGraphWithStatuses(ctx, graphID, []string{"active", "paused"}, summary)
}

// CancelActiveTaskGraphByID atomically cancels all non-terminal tasks of
// graphID only while the graph is still active, preventing engine-side cancel
// races from wiping tasks of an already-paused graph.
func (s *Store) CancelActiveTaskGraphByID(ctx context.Context, graphID, summary string) (int, error) {
	return s.cancelTaskGraphWithStatuses(ctx, graphID, []string{"active"}, summary)
}

func (s *Store) cancelTaskGraphWithStatuses(ctx context.Context, graphID string, from []string, summary string) (int, error) {
	if len(from) == 0 {
		return 0, errors.New("dag: empty graph cancel guard")
	}
	now := time.Now().Unix()
	var cancelledTasks int
	placeholders := make([]string, len(from))
	args := make([]any, 0, 4+len(from))
	args = append(args, summary, now, now, graphID)
	for i, st := range from {
		placeholders[i] = "?"
		args = append(args, st)
	}
	query := fmt.Sprintf(`
		UPDATE task_graphs
		SET status = 'cancelled', summary = ?, updated_at = ?, aggregated_at = ?
		WHERE id = ? AND status IN (%s)
	`, strings.Join(placeholders, ","))
	err := s.dagTaskTx(ctx, func(tx sqlTx) error {
		res, err := tx.ExecContext(ctx, query, args...)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n != 1 {
			var exists int
			if qerr := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM task_graphs WHERE id = ?`, graphID).Scan(&exists); qerr == nil && exists == 0 {
				return ErrNotFound
			}
			return ErrConflict
		}
		tres, err := tx.ExecContext(ctx, `
			UPDATE dag_tasks
			SET status = 'cancelled', finished_at = ?, error = 'graph cancelled',
			    lease_owner = '', lease_expires_at = 0
			WHERE graph_id = ? AND status IN ('pending','ready','assigned','running','in_review')
		`, now, graphID)
		if err != nil {
			return err
		}
		tn, _ := tres.RowsAffected()
		cancelledTasks = int(tn)
		return nil
	})
	return cancelledTasks, err
}

// CancelDagTasksBulk moves every non-terminal task of the graph to
// 'cancelled'. Returns the number of rows affected.
func (s *Store) CancelDagTasksBulk(ctx context.Context, graphID string) (int, error) {
	now := time.Now().Unix()
	res, err := s.db.ExecContext(ctx, `
		UPDATE dag_tasks SET status = 'cancelled', finished_at = ?, error = 'graph cancelled'
		WHERE graph_id = ? AND status IN ('pending','ready','assigned','running','in_review')
	`, now, graphID)
	if err != nil {
		return 0, err
	}
	n, _ := res.RowsAffected()
	return int(n), nil
}

// SetTaskGraphStatus performs a guarded graph-level transition: the UPDATE
// only applies while the graph's status is in `from`. Terminal transitions
// stamp aggregated_at. Returns ErrConflict when the guard rejected.
func (s *Store) SetTaskGraphStatus(ctx context.Context, id string, from []string, to, summary string) error {
	if len(from) == 0 {
		return errors.New("dag: empty graph transition guard")
	}
	now := time.Now().Unix()
	set := "status = ?, summary = ?, updated_at = ?"
	params := []any{to, summary, now}
	switch to {
	case "done", "failed", "cancelled":
		set += ", aggregated_at = ?"
		params = append(params, now)
	}
	q := `UPDATE task_graphs SET ` + set + ` WHERE id = ? AND status IN (`
	params = append(params, id)
	for i, f := range from {
		if i > 0 {
			q += ","
		}
		q += "?"
		params = append(params, f)
	}
	q += `)`
	res, err := s.db.ExecContext(ctx, q, params...)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != 1 {
		// Distinguish missing row from rejected transition.
		if _, gerr := s.GetTaskGraph(ctx, id); errors.Is(gerr, ErrNotFound) {
			return ErrNotFound
		}
		return ErrConflict
	}
	return nil
}

// SetTaskGraphBaseSHA records the single fixed base commit the graph's
// task worktrees were cut from. Guarded on 'active' and only fills an
// empty value — once pinned, the base can never drift mid-graph.
func (s *Store) SetTaskGraphBaseSHA(ctx context.Context, id, baseSHA string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE task_graphs SET base_sha = ?, updated_at = ?
		WHERE id = ? AND status = 'active' AND (base_sha = '' OR base_sha = ?)
	`, baseSHA, time.Now().Unix(), id, baseSHA)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrConflict
	}
	return nil
}

// UpdateDagTaskResult fills result/error on a running task without changing
// status — used for partial progress before the terminal transition.
func (s *Store) UpdateDagTaskResult(ctx context.Context, graphID, taskID, result, errMsg string) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE dag_tasks SET result = ?, error = ?
		WHERE graph_id = ? AND id = ? AND status = 'running'
	`, result, errMsg, graphID, taskID)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return ErrConflict
	}
	return nil
}

// ListActiveDagTasks returns every non-terminal task across graphs of a
// thread — used by shutdown/recovery paths to find in-flight work.
func (s *Store) ListActiveDagTasks(ctx context.Context, threadID string) ([]DagTask, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+dagTaskCols+` FROM dag_tasks
		WHERE thread_id = ? AND status IN ('pending','ready','assigned','running','in_review')
		ORDER BY graph_id, rowid
	`, threadID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DagTask
	for rows.Next() {
		t, err := scanDagTask(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// DagTaskDeps decodes the deps JSON column of a task row.
func DagTaskDeps(t DagTask) ([]string, error) {
	var deps []string
	if t.Deps == "" {
		return deps, nil
	}
	if err := json.Unmarshal([]byte(t.Deps), &deps); err != nil {
		return nil, err
	}
	return deps, nil
}

// DagTaskAgentPool decodes the agent_pool JSON column of a task row.
func DagTaskAgentPool(t DagTask) ([]string, error) {
	var pool []string
	if t.AgentPool == "" {
		return pool, nil
	}
	if err := json.Unmarshal([]byte(t.AgentPool), &pool); err != nil {
		return nil, err
	}
	return pool, nil
}
