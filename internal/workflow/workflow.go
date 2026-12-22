// Package workflow runs channel-configured automated verification tasks
// (tests, builds, static checks) on a thread's bound execution node. Tasks
// are defined only by trusted admin configuration — the config file seed or
// the WebUI channel settings API — so agent output and repository content can
// never inject executable commands.
//
// Verification runs in parallel with agent review turns and never occupies an
// agent execution slot. Results are persisted per (thread, workspace version,
// task config) so identical trees reuse prior success instead of re-running,
// while any workspace change produces a new version and fresh runs.
package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"cordloom/internal/logging"
	"cordloom/internal/node"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// Executor is the subset of node.Executor the runner needs. node.Executor
// satisfies it once the workspace.version / workspace.exec methods exist;
// tests can substitute a fake.
type Executor interface {
	WorkspaceVersion(ctx context.Context, wsPath string) (string, error)
	CollectDiffSummary(ctx context.Context, wsPath, baseRef string) (workspace.DiffSummary, error)
	RunCommand(ctx context.Context, wsPath, command string, timeoutSec int) (workspace.CommandResult, error)
}

// Manager executes and tracks verification runs. It is safe for concurrent
// use; per-thread triggers are deduplicated through the store so a second
// handoff while runs are active does not double-schedule.
type Manager struct {
	store   *store.Store
	getExec func(nodeID string) (Executor, error)
	logger  *slog.Logger

	mu          sync.Mutex
	cancels     map[string]context.CancelFunc // run ID -> cancel
	taskSem     map[string]*taskSlot          // "channel\x00task" -> instance semaphore
	batches     map[string]*batchTracker      // trigger group ID -> completion tracker
	runSeq      atomic.Int64
	wg          sync.WaitGroup
	onBatchDone func(ctx context.Context, threadID, summary string)
}

// batchTracker coordinates the exactly-once terminal summary for one Trigger
// call. expected holds the run IDs this trigger persisted; missing lists
// task names whose run rows failed to persist (reported as errors so a
// partial write can never masquerade as full success); notified guarantees a
// single summary per trigger.
type batchTracker struct {
	version  string
	cfgHash  string
	trigger  string
	expected map[string]struct{}
	missing  []string
	notified bool
}

// New builds a Manager. getExec resolves the thread's bound node executor;
// it typically wraps node.Manager.Get.
func New(st *store.Store, getExec func(nodeID string) (Executor, error), logger *slog.Logger) *Manager {
	if logger == nil {
		logger = slog.Default()
	}
	return &Manager{
		store:   st,
		getExec: getExec,
		logger:  logger,
		cancels: make(map[string]context.CancelFunc),
		taskSem: make(map[string]*taskSlot),
		batches: make(map[string]*batchTracker),
	}
}

// SetBatchDoneHandler installs a callback fired once when every run of a
// trigger group reaches a terminal state. The scheduler uses it to post a
// summary to the thread.
func (m *Manager) SetBatchDoneHandler(fn func(ctx context.Context, threadID, summary string)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onBatchDone = fn
}

// TriggerResult summarizes one trigger attempt.
type TriggerResult struct {
	Started int    // newly queued runs
	Reused  int    // tasks satisfied by a prior success on the same version
	Skipped string // benign reason nothing ran ("" when runs started/reused)
	Failed  string // infrastructure failure — must be surfaced, never silent
}

const (
	triggerDagReview         = "dag_review"
	configNamespaceDagReview = "dag_review\x00"
	maxDagReviewReportRunes  = 1200
)

func enabledTasks(tasks []store.VerifyTask) []store.VerifyTask {
	var enabled []store.VerifyTask
	for _, t := range tasks {
		if t.Enabled {
			enabled = append(enabled, t)
		}
	}
	return enabled
}

// configHash fingerprints the enabled task set so config edits invalidate
// cached results even when the workspace tree is unchanged.
func configHash(tasks []store.VerifyTask) string {
	return configHashWithNamespace("", tasks)
}

func configHashWithNamespace(namespace string, tasks []store.VerifyTask) string {
	enabled := enabledTasks(tasks)
	sort.Slice(enabled, func(i, j int) bool { return enabled[i].Name < enabled[j].Name })
	b, _ := json.Marshal(enabled)
	h := sha256.New()
	if namespace != "" {
		h.Write([]byte(namespace))
	}
	h.Write(b)
	return hex.EncodeToString(h.Sum(nil))[:16]
}

// Trigger evaluates the channel's verification tasks for a handoff event and
// queues runs for tasks that have no successful result on the current
// workspace version. Node probing (diff/version) is a bounded metadata RPC —
// command execution itself always runs on background goroutines tracked by
// the manager's WaitGroup and never occupies an agent execution slot.
func (m *Manager) Trigger(ctx context.Context, th store.Thread, ch store.Channel, agentRunID, trigger string) TriggerResult {
	return m.triggerTaskSet(ctx, th, ch, agentRunID, trigger, ch.EnabledVerifyTasks(), false)
}

// TriggerExtra asynchronously runs agent-declared dynamic verification tasks
// on the thread's workspace under their own configHash, without mutating or
// blocking channel-level verify_tasks.
func (m *Manager) TriggerExtra(ctx context.Context, th store.Thread, ch store.Channel, agentRunID, trigger string, extra []store.VerifyTask) TriggerResult {
	return m.triggerTaskSet(ctx, th, ch, agentRunID, trigger, extra, true)
}

func (m *Manager) triggerTaskSet(ctx context.Context, th store.Thread, ch store.Channel, agentRunID, trigger string, tasks []store.VerifyTask, skipActiveCheck bool) TriggerResult {
	if len(tasks) == 0 {
		return TriggerResult{Skipped: "no enabled verify tasks"}
	}
	if th.WorkspacePath == "" {
		return TriggerResult{Skipped: "thread has no workspace binding"}
	}

	nodeID := node.NormalizeNodeID(th.NodeID)
	exec, err := m.getExec(nodeID)
	if err != nil {
		return TriggerResult{Failed: fmt.Sprintf("执行节点 %s 不可用：%v", nodeID, err)}
	}

	// Only run when the workspace actually changed relative to base — an
	// unchanged tree has nothing new to verify.
	diff, err := exec.CollectDiffSummary(ctx, th.WorkspacePath, th.BaseRef)
	if err != nil {
		return TriggerResult{Failed: fmt.Sprintf("无法获取工作区变更摘要：%v", probeErrHint(err))}
	}
	if !hasWorkspaceChanges(diff) {
		return TriggerResult{Skipped: "no code changes"}
	}

	version, err := exec.WorkspaceVersion(ctx, th.WorkspacePath)
	if err != nil {
		return TriggerResult{Failed: fmt.Sprintf("无法获取工作区版本：%v", probeErrHint(err))}
	}

	cfgHash := configHash(tasks)

	// Dedup 1: identical version+config already verified successfully —
	// reuse those results instead of re-running.
	prior, err := m.store.LatestSuccessfulWorkflowRunsForVersion(ctx, th.ID, version, cfgHash)
	if err != nil {
		m.logger.Warn("workflow dedup lookup failed", "component", "workflow", "thread_id", th.ID, "err", err)
	}

	// Dedup 2: runs already queued/running for this thread — do not stack
	// duplicate trigger batches.
	if !skipActiveCheck {
		if active, aerr := m.store.HasActiveWorkflowRuns(ctx, th.ID); aerr == nil && active {
			return TriggerResult{Skipped: "verification already in flight"}
		}
	}

	batchID := ""
	if b, berr := m.store.ActiveThreadBatch(ctx, th.ID); berr == nil {
		batchID = b.ID
	}

	var res TriggerResult
	var toRun []store.VerifyTask
	for _, t := range tasks {
		// Trigger rules: "" / "handoff" run on handoff events, "always" runs
		// on every trigger kind. Unknown task triggers never auto-run.
		if trigger != "agent_verify" {
			switch t.Trigger {
			case "", "handoff":
				if trigger != "handoff" && trigger != "always" {
					continue
				}
			case "always":
			default:
				continue
			}
		}
		if _, ok := prior[t.Name]; ok {
			res.Reused++
			continue
		}
		toRun = append(toRun, t)
	}
	if len(toRun) == 0 {
		return res
	}

	// Batch-level bound: at most verify_max_concurrent tasks of one trigger
	// group run at once, keeping shared-workspace verification parallel but
	// bounded. Per-task MaxConcurrent additionally caps same-name instances.
	batchCap := ch.VerifyMaxConcurrent
	if batchCap <= 0 {
		batchCap = store.DefaultVerifyMaxConcurrent
	}
	batchSem := make(chan struct{}, batchCap)

	// Phase 1: persist the complete run set before any goroutine starts, so
	// the first finisher can never observe a partial batch and report a
	// premature "all passed". Persistence failures are tracked as missing
	// tasks — they surface as errors in the summary, never as success.
	base := time.Now().UnixNano()
	groupID := fmt.Sprintf("wfg-%d", base)
	tracker := &batchTracker{
		version:  version,
		cfgHash:  cfgHash,
		trigger:  trigger,
		expected: make(map[string]struct{}, len(toRun)),
	}
	type pendingRun struct {
		task store.VerifyTask
		run  store.WorkflowRun
	}
	var created []pendingRun
	for i, t := range toRun {
		run := store.WorkflowRun{
			ID:               fmt.Sprintf("wfr-%d-%d", base, i),
			ThreadID:         th.ID,
			ChannelID:        th.ChannelID,
			TaskName:         t.Name,
			ConfigHash:       cfgHash,
			WorkspaceVersion: version,
			NodeID:           nodeID,
			Status:           "queued",
			Trigger:          trigger,
			AgentRunID:       agentRunID,
			BatchID:          batchID,
		}
		if err := m.store.CreateWorkflowRun(ctx, run); err != nil {
			m.logger.Warn("create workflow run failed", "component", "workflow", "thread_id", th.ID, "task", t.Name, "err", err)
			tracker.missing = append(tracker.missing, t.Name)
			continue
		}
		tracker.expected[run.ID] = struct{}{}
		created = append(created, pendingRun{task: t, run: run})
		res.Started++
	}

	// Phase 2: register the tracker, then launch. Every expected run reaches
	// a terminal state exactly once; the tracker emits one summary.
	m.mu.Lock()
	m.batches[groupID] = tracker
	m.mu.Unlock()
	for _, p := range created {
		m.launch(th, p.task, p.run, batchSem, groupID)
	}
	if len(created) == 0 {
		m.maybeNotifyBatchDone(context.Background(), th.ID, groupID)
	}
	return res
}

// launch schedules one verification run on a background goroutine. The run
// context derives from the manager's lifetime (not the triggering turn), so
// progress outlives the handoff; cancellation comes from CancelThread or
// Manager.Shutdown.
func (m *Manager) launch(th store.Thread, task store.VerifyTask, run store.WorkflowRun, batchSem chan struct{}, groupID string) {
	runCtx, cancel := context.WithCancel(context.Background())
	m.mu.Lock()
	m.cancels[run.ID] = cancel
	m.wg.Add(1)
	m.mu.Unlock()

	go func() {
		defer m.wg.Done()
		defer func() {
			m.mu.Lock()
			delete(m.cancels, run.ID)
			m.mu.Unlock()
			cancel()
			m.maybeNotifyBatchDone(context.Background(), th.ID, groupID)
		}()

		// Bound concurrent instances of the same task and total in-flight
		// tasks of this trigger batch. A run cancelled while queued exits
		// here without running the command and without touching tokens it
		// never acquired.
		release, acquired := m.acquireTaskSlot(runCtx, run.ChannelID, task, batchSem)
		if !acquired {
			m.finish(run.ID, "cancelled", 0, 0, "cancelled while waiting for a concurrency slot")
			return
		}
		defer release()

		_ = m.store.MarkWorkflowRunRunning(context.Background(), run.ID)

		exec, err := m.getExec(th.NodeID)
		if err != nil {
			m.finish(run.ID, "error", 0, 0, fmt.Sprintf("execution node %s unavailable: %v", th.NodeID, err))
			return
		}
		timeout := task.TimeoutSec
		if timeout <= 0 {
			timeout = store.DefaultVerifyTimeoutSec
		}
		res, err := exec.RunCommand(runCtx, th.WorkspacePath, task.Command, timeout)
		status := classifyCommandStatus(res, err)
		m.finish(run.ID, status, res.ExitCode, res.DurationMs, formatCommandOutputTail(res, err))
	}()
}

// VerifyWorkspace synchronously verifies wsPath — an arbitrary workspace
// path on the thread's execution node. The DAG engine uses it for its
// integration worktree, which is NOT th.WorkspacePath. Every executed
// task persists a WorkflowRun row keyed to the real parent thread, the
// tree's content version, and the channel's current config hash, so once
// the parent fast-forwards to the same tree RequiredGate recognizes the
// results and identical versions are never re-run.
//
// ctx is the caller's lifecycle context: cancellation aborts in-flight
// commands, and the caller must not update the parent afterwards. Only
// required-task failures (or infrastructure errors) make ok=false;
// optional failures are reported but do not block integration.
func (m *Manager) VerifyWorkspace(ctx context.Context, th store.Thread, ch store.Channel, wsPath, trigger string) (report string, ok bool) {
	return m.verifyTaskSet(ctx, th, wsPath, trigger, ch.EnabledVerifyTasks())
}

// VerifyWorkspaceExtra runs the channel's enabled verification tasks first,
// then runs any agent-declared dynamic tasks under their own configHash so
// dynamic runs never collide with or invalidate channel RequiredGate checks.
func (m *Manager) VerifyWorkspaceExtra(ctx context.Context, th store.Thread, ch store.Channel, wsPath, trigger string, extra []store.VerifyTask) (report string, ok bool) {
	report, ok = m.verifyTaskSet(ctx, th, wsPath, trigger, ch.EnabledVerifyTasks())
	if !ok || len(extra) == 0 {
		return report, ok
	}
	extraReport, extraOK := m.verifyTaskSet(ctx, th, wsPath, "agent_verify", extra)
	if strings.TrimSpace(report) != "" && strings.TrimSpace(extraReport) != "" {
		report = strings.TrimRight(report, "\n") + "\n" + extraReport
	} else if strings.TrimSpace(extraReport) != "" {
		report = extraReport
	}
	return report, extraOK
}

// VerifyTasksSync synchronously verifies an explicit dynamic task list inside
// wsPath (no-op for empty task lists or non-worktree threads).
func (m *Manager) VerifyTasksSync(ctx context.Context, th store.Thread, wsPath, trigger string, tasks []store.VerifyTask) (report string, ok bool) {
	if len(tasks) == 0 {
		return "", true
	}
	if th.WorkspaceType != "worktree" || strings.TrimSpace(wsPath) == "" {
		return "", true
	}
	return m.verifyTaskSet(ctx, th, wsPath, trigger, tasks)
}

// VerifyDagReview synchronously verifies an explicit task list inside the
// independent review workspace wsPath on the thread's bound execution node.
// It is intended to be called by the scheduler in its own goroutine and never
// occupies an agent execution slot.
//
// Runs are persisted with trigger "dag_review" under an isolated config
// namespace so single-card review results can never satisfy channel or
// graph-level integration gates. Empty enabled config is a no-op; non-empty
// config fails closed on invalid workspaces, unavailable nodes, version probe
// errors, workspace mutations, cancellations, or required persistence/task
// failures. The returned report contains only a redacted, bounded summary.
func (m *Manager) VerifyDagReview(ctx context.Context, th store.Thread, ch store.Channel, wsPath string, tasks []store.VerifyTask) (report string, ok bool) {
	enabled := enabledTasks(tasks)
	if len(enabled) == 0 {
		return "", true
	}
	wsPath = strings.TrimSpace(wsPath)
	if wsPath == "" {
		return "审查验证：工作区路径为空或无效", false
	}
	if ctx.Err() != nil {
		return "审查验证：已取消", false
	}
	if m.store == nil {
		return "审查验证：存储不可用", false
	}
	if m.getExec == nil {
		return "审查验证：执行节点不可用", false
	}
	nodeID := node.NormalizeNodeID(th.NodeID)
	exec, err := m.getExec(nodeID)
	if err != nil || exec == nil {
		detail := "executor unavailable"
		if err != nil {
			detail = sanitizeReportLine(err.Error(), 200)
		}
		return "审查验证：执行节点不可用：" + detail, false
	}
	version, err := exec.WorkspaceVersion(ctx, wsPath)
	if err != nil {
		return "审查验证：无法获取工作区版本：" + sanitizeReportLine(probeErrHint(err).Error(), 200), false
	}
	version = strings.TrimSpace(version)
	if version == "" {
		return "审查验证：工作区版本为空，无法确认内容版本", false
	}
	if ctx.Err() != nil {
		return "审查验证：已取消", false
	}

	cfgHash := configHashWithNamespace(configNamespaceDagReview, enabled)

	// Only reuse valid successful runs matching this thread, complete
	// workspace version, isolated dag_review config hash, and trigger.
	prior, err := m.store.LatestSuccessfulWorkflowRunsForVersion(ctx, th.ID, version, cfgHash)
	if err != nil {
		m.logger.Warn("dag review workflow dedup lookup failed", "component", "workflow", "thread_id", th.ID, "err", err)
		prior = nil
	}

	type taskOutcome struct {
		line           string
		requiredFailed string
		optionalFailed string
		ranID          string
		cancelled      bool
		pendingSuccess bool
		handedOff      bool
		required       bool
		safeName       string
		exitCode       int
		durationMs     int64
		tail           string
	}
	outcomes := make([]taskOutcome, len(enabled))

	type pendingTask struct {
		idx  int
		task store.VerifyTask
		run  store.WorkflowRun
	}
	var pending []pendingTask
	base := time.Now().UnixNano()
	seq := m.runSeq.Add(1)

	for i, t := range enabled {
		safeName := sanitizeReportLine(t.Name, 80)
		if r, ok := prior[t.Name]; ok &&
			r.ThreadID == th.ID &&
			r.WorkspaceVersion == version &&
			r.ConfigHash == cfgHash &&
			r.Trigger == triggerDagReview &&
			r.Status == "success" {
			outcomes[i] = taskOutcome{line: fmt.Sprintf("- %s：复用已验证结果", safeName)}
			continue
		}
		if ctx.Err() != nil {
			outcomes[i] = taskOutcome{cancelled: true}
			break
		}
		run := store.WorkflowRun{
			ID:               fmt.Sprintf("wfr-%d-%d-%d", base, seq, i),
			ThreadID:         th.ID,
			ChannelID:        th.ChannelID,
			TaskName:         t.Name,
			ConfigHash:       cfgHash,
			WorkspaceVersion: version,
			NodeID:           nodeID,
			Status:           "queued",
			Trigger:          triggerDagReview,
		}
		if err := m.store.CreateWorkflowRun(ctx, run); err != nil {
			m.logger.Warn("create dag review workflow run failed", "component", "workflow", "thread_id", th.ID, "task", t.Name, "err", err)
			if ctx.Err() != nil {
				outcomes[i] = taskOutcome{cancelled: true}
				break
			}
			label := safeName + "(记录失败)"
			out := taskOutcome{line: "- " + label}
			if t.Required {
				out.requiredFailed = label
			} else {
				out.optionalFailed = label
			}
			outcomes[i] = out
			continue
		}
		pending = append(pending, pendingTask{idx: i, task: t, run: run})
	}

	// If cancelled while creating runs, mark any queued rows terminal and stop.
	if ctx.Err() != nil {
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelCleanup()
		for _, p := range pending {
			_ = m.store.UpdateWorkflowRunStatus(cleanupCtx, p.run.ID, "cancelled", 0, 0, "cancelled before verification started")
		}
		var lines []string
		for _, o := range outcomes {
			if o.line != "" {
				lines = append(lines, o.line)
			}
		}
		return formatDagReviewReport(lines, "审查验证：已取消", maxDagReviewReportRunes), false
	}

	if len(pending) > 0 {
		verifyCtx, verifyCancel := context.WithCancel(ctx)
		defer verifyCancel()

		batchCap := ch.VerifyMaxConcurrent
		if batchCap <= 0 {
			batchCap = store.DefaultVerifyMaxConcurrent
		}
		batchSem := make(chan struct{}, batchCap)

		var wg sync.WaitGroup
		for _, p := range pending {
			p := p
			runCtx, cancel := context.WithCancel(verifyCtx)
			m.mu.Lock()
			m.cancels[p.run.ID] = cancel
			m.wg.Add(1)
			m.mu.Unlock()
			wg.Add(1)

			go func() {
				defer wg.Done()
				defer m.wg.Done()
				safeName := sanitizeReportLine(p.task.Name, 80)
				handoffPending := false
				defer func() {
					cancelInDefer := false
					m.mu.Lock()
					if handoffPending && runCtx.Err() == nil && verifyCtx.Err() == nil {
						// Keep this run cancellable and tracked by m.wg until the
						// post-run version check confirms and publishes its outcome.
						m.cancels[p.run.ID] = verifyCancel
						m.wg.Add(1)
						outcomes[p.idx].handedOff = true
					} else {
						delete(m.cancels, p.run.ID)
						if handoffPending {
							cancelInDefer = true
						}
					}
					m.mu.Unlock()
					cancel()
					if cancelInDefer {
						cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
						defer cancelCleanup()
						o := &outcomes[p.idx]
						if cerr := m.store.UpdateWorkflowRunStatus(cleanupCtx, o.ranID, "cancelled", o.exitCode, o.durationMs,
							"cancelled before verification result was confirmed"); cerr != nil && !errors.Is(cerr, store.ErrNotFound) {
							m.logger.Warn("cancel pending dag review run failed", "component", "workflow", "run_id", o.ranID, "err", cerr)
						}
						o.pendingSuccess = false
						o.cancelled = true
						o.line = fmt.Sprintf("- %s：cancelled", safeName)
					}
				}()

				release, acquired := m.acquireTaskSlot(runCtx, p.run.ChannelID, p.task, batchSem)
				if !acquired {
					cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancelCleanup()
					if cerr := m.store.UpdateWorkflowRunStatus(cleanupCtx, p.run.ID, "cancelled", 0, 0, "cancelled while waiting for a concurrency slot"); cerr != nil && !errors.Is(cerr, store.ErrNotFound) {
						m.logger.Warn("cancel queued dag review run failed", "component", "workflow", "run_id", p.run.ID, "err", cerr)
					}
					outcomes[p.idx] = taskOutcome{line: fmt.Sprintf("- %s：cancelled", safeName), cancelled: true}
					return
				}
				defer release()

				if runCtx.Err() != nil {
					cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancelCleanup()
					if cerr := m.store.UpdateWorkflowRunStatus(cleanupCtx, p.run.ID, "cancelled", 0, 0, "cancelled before verification started"); cerr != nil && !errors.Is(cerr, store.ErrNotFound) {
						m.logger.Warn("cancel queued dag review run failed", "component", "workflow", "run_id", p.run.ID, "err", cerr)
					}
					outcomes[p.idx] = taskOutcome{line: fmt.Sprintf("- %s：cancelled", safeName), cancelled: true}
					return
				}

				if err := m.store.MarkWorkflowRunRunning(runCtx, p.run.ID); err != nil {
					m.logger.Warn("mark dag review workflow run running failed", "component", "workflow", "run_id", p.run.ID, "err", err)
					cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancelCleanup()
					if cerr := m.store.UpdateWorkflowRunStatus(cleanupCtx, p.run.ID, "error", 0, 0,
						"run lifecycle record failed; result unverifiable"); cerr != nil && !errors.Is(cerr, store.ErrNotFound) {
						m.logger.Warn("dag review workflow run zombie cleanup failed", "component", "workflow", "run_id", p.run.ID, "err", cerr)
					}
					label := safeName + "(状态记录失败)"
					out := taskOutcome{line: "- " + label}
					if p.task.Required {
						out.requiredFailed = label
					} else {
						out.optionalFailed = label
					}
					outcomes[p.idx] = out
					return
				}

				timeout := p.task.TimeoutSec
				if timeout <= 0 {
					timeout = store.DefaultVerifyTimeoutSec
				}
				res, rerr := exec.RunCommand(runCtx, wsPath, p.task.Command, timeout)
				status := classifyCommandStatus(res, rerr)
				if status == "success" && runCtx.Err() != nil {
					if errors.Is(runCtx.Err(), context.DeadlineExceeded) {
						status = "timeout"
					} else {
						status = "cancelled"
					}
				}
				tail := formatCommandOutputTail(res, rerr)
				if status == "success" {
					// Defer persisting 'success' until the post-run workspace
					// version check confirms the tree is unchanged; keeping the
					// row 'running' prevents concurrent callers from reusing an
					// unconfirmed result and lets cancellation win atomically.
					outcomes[p.idx] = taskOutcome{
						line:           fmt.Sprintf("- %s：%s", safeName, status),
						ranID:          p.run.ID,
						pendingSuccess: true,
						required:       p.task.Required,
						safeName:       safeName,
						exitCode:       res.ExitCode,
						durationMs:     res.DurationMs,
						tail:           tail,
					}
					handoffPending = true
					return
				}

				cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancelCleanup()
				if uerr := m.store.UpdateWorkflowRunStatus(cleanupCtx, p.run.ID, status, res.ExitCode, res.DurationMs, tail); uerr != nil {
					if status == "cancelled" && errors.Is(uerr, store.ErrNotFound) {
						// CancelThread already marked the row cancelled concurrently — cancel wins.
						outcomes[p.idx] = taskOutcome{
							line:      fmt.Sprintf("- %s：cancelled", safeName),
							ranID:     p.run.ID,
							cancelled: true,
						}
						return
					}
					m.logger.Warn("update dag review workflow run status failed", "component", "workflow", "run_id", p.run.ID, "err", uerr)
					if cerr := m.store.UpdateWorkflowRunStatus(cleanupCtx, p.run.ID, "error", res.ExitCode, res.DurationMs,
						"terminal state record failed; result unverifiable"); cerr != nil && !errors.Is(cerr, store.ErrNotFound) {
						m.logger.Warn("dag review workflow run zombie cleanup failed", "component", "workflow", "run_id", p.run.ID, "err", cerr)
					}
					label := safeName + "(结果记录失败)"
					out := taskOutcome{line: "- " + label, ranID: p.run.ID}
					if p.task.Required {
						out.requiredFailed = label
					} else {
						out.optionalFailed = label
					}
					outcomes[p.idx] = out
					return
				}

				out := taskOutcome{
					line:      fmt.Sprintf("- %s：%s", safeName, status),
					ranID:     p.run.ID,
					cancelled: status == "cancelled",
				}
				label := safeName + "(" + status + ")"
				if p.task.Required {
					out.requiredFailed = label
				} else {
					out.optionalFailed = label
				}
				outcomes[p.idx] = out
			}()
		}
		wg.Wait()
		defer func() {
			var ids []string
			for _, o := range outcomes {
				if o.handedOff {
					ids = append(ids, o.ranID)
				}
			}
			if len(ids) > 0 {
				m.mu.Lock()
				for _, id := range ids {
					delete(m.cancels, id)
				}
				m.mu.Unlock()
				for range ids {
					m.wg.Done()
				}
			}
		}()

		var pendingSuccessIdx []int
		var ranIDs []string
		anyCancelled := false
		for i, o := range outcomes {
			if o.ranID != "" {
				ranIDs = append(ranIDs, o.ranID)
			}
			if o.pendingSuccess {
				pendingSuccessIdx = append(pendingSuccessIdx, i)
			}
			if o.cancelled {
				anyCancelled = true
			}
		}

		cancelPending := func() {
			if len(pendingSuccessIdx) == 0 {
				return
			}
			cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancelCleanup()
			for _, idx := range pendingSuccessIdx {
				o := &outcomes[idx]
				if cerr := m.store.UpdateWorkflowRunStatus(cleanupCtx, o.ranID, "cancelled", o.exitCode, o.durationMs,
					"cancelled before verification result was confirmed"); cerr != nil && !errors.Is(cerr, store.ErrNotFound) {
					m.logger.Warn("cancel pending dag review run failed", "component", "workflow", "run_id", o.ranID, "err", cerr)
				}
				o.pendingSuccess = false
				o.cancelled = true
				o.line = fmt.Sprintf("- %s：cancelled", o.safeName)
			}
		}

		rejectPending := func(reason string) bool {
			if len(pendingSuccessIdx) == 0 {
				return true
			}
			cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancelCleanup()
			allOK := true
			for _, idx := range pendingSuccessIdx {
				o := &outcomes[idx]
				tail := reason
				if o.tail != "" {
					tail = o.tail + "\n" + reason
				}
				if uerr := m.store.UpdateWorkflowRunStatus(cleanupCtx, o.ranID, "failed", o.exitCode, o.durationMs, tail); uerr != nil {
					if errors.Is(uerr, store.ErrNotFound) {
						o.pendingSuccess = false
						o.cancelled = true
						o.line = fmt.Sprintf("- %s：cancelled", o.safeName)
						anyCancelled = true
						continue
					}
					allOK = false
					m.logger.Warn("reject pending dag review run failed", "component", "workflow", "run_id", o.ranID, "err", uerr)
					if cerr := m.store.UpdateWorkflowRunStatus(cleanupCtx, o.ranID, "error", o.exitCode, o.durationMs,
						"terminal state record failed; result unverifiable"); cerr != nil && !errors.Is(cerr, store.ErrNotFound) {
						m.logger.Warn("dag review workflow run zombie cleanup failed", "component", "workflow", "run_id", o.ranID, "err", cerr)
					}
				}
				o.pendingSuccess = false
			}
			return allOK
		}

		buildSummary := func() (lines, requiredFailed, optionalFailed []string, cancelled bool) {
			cancelled = anyCancelled
			for _, o := range outcomes {
				if o.line != "" {
					lines = append(lines, o.line)
				}
				if o.requiredFailed != "" {
					requiredFailed = append(requiredFailed, o.requiredFailed)
				}
				if o.optionalFailed != "" {
					optionalFailed = append(optionalFailed, o.optionalFailed)
				}
				if o.cancelled {
					cancelled = true
				}
			}
			return lines, requiredFailed, optionalFailed, cancelled
		}

		if verifyCtx.Err() != nil || anyCancelled {
			cancelPending()
			lines, _, _, _ := buildSummary()
			return formatDagReviewReport(lines, "审查验证：已取消", maxDagReviewReportRunes), false
		}

		// Post-run version check: confirm the tree is unchanged before writing
		// any pending success status to SQLite.
		if len(ranIDs) > 0 {
			v2, verr := exec.WorkspaceVersion(verifyCtx, wsPath)
			if verifyCtx.Err() != nil {
				cancelPending()
				lines, _, _, _ := buildSummary()
				return formatDagReviewReport(lines, "审查验证：已取消", maxDagReviewReportRunes), false
			}
			v2 = strings.TrimSpace(v2)
			if verr != nil || v2 == "" {
				invOK := rejectPending("workspace version could not be re-verified")
				lines, _, _, cancelled := buildSummary()
				if cancelled {
					return formatDagReviewReport(lines, "审查验证：已取消", maxDagReviewReportRunes), false
				}
				footer := "审查验证：无法复核工作区版本"
				if verr != nil {
					footer += "：" + sanitizeReportLine(probeErrHint(verr).Error(), 200)
				}
				if !invOK {
					footer += "（成功记录作废失败）"
				}
				return formatDagReviewReport(lines, footer, maxDagReviewReportRunes), false
			}
			if v2 != version {
				invOK := rejectPending("verify command modified the workspace tree")
				lines, _, _, cancelled := buildSummary()
				if cancelled {
					return formatDagReviewReport(lines, "审查验证：已取消", maxDagReviewReportRunes), false
				}
				footer := "审查验证：验证命令改写了工作区内容，结果已作废"
				if !invOK {
					footer += "（成功记录作废失败）"
				}
				return formatDagReviewReport(lines, footer, maxDagReviewReportRunes), false
			}
		}

		if verifyCtx.Err() != nil {
			cancelPending()
			lines, _, _, _ := buildSummary()
			return formatDagReviewReport(lines, "审查验证：已取消", maxDagReviewReportRunes), false
		}

		if len(pendingSuccessIdx) > 0 {
			batch := make([]store.WorkflowRunOutcome, 0, len(pendingSuccessIdx))
			for _, idx := range pendingSuccessIdx {
				o := outcomes[idx]
				batch = append(batch, store.WorkflowRunOutcome{
					ID:         o.ranID,
					Status:     "success",
					ExitCode:   o.exitCode,
					DurationMs: o.durationMs,
					OutputTail: o.tail,
				})
			}
			cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancelCleanup()
			if uerr := m.store.FinalizeWorkflowRuns(cleanupCtx, batch); uerr != nil {
				if errors.Is(uerr, store.ErrNotFound) {
					cancelPending()
					lines, _, _, _ := buildSummary()
					return formatDagReviewReport(lines, "审查验证：已取消", maxDagReviewReportRunes), false
				}
				m.logger.Warn("publish dag review workflow run successes failed", "component", "workflow", "err", uerr)
				for _, idx := range pendingSuccessIdx {
					o := &outcomes[idx]
					if cerr := m.store.UpdateWorkflowRunStatus(cleanupCtx, o.ranID, "error", o.exitCode, o.durationMs,
						"terminal state record failed; result unverifiable"); cerr != nil && !errors.Is(cerr, store.ErrNotFound) {
						m.logger.Warn("dag review workflow run zombie cleanup failed", "component", "workflow", "run_id", o.ranID, "err", cerr)
					}
					label := o.safeName + "(结果记录失败)"
					o.line = "- " + label
					o.pendingSuccess = false
					if o.required {
						o.requiredFailed = label
					} else {
						o.optionalFailed = label
					}
				}
			} else {
				for _, idx := range pendingSuccessIdx {
					outcomes[idx].pendingSuccess = false
				}
			}
		}

		lines, requiredFailed, optionalFailed, cancelled := buildSummary()
		switch {
		case verifyCtx.Err() != nil || cancelled:
			return formatDagReviewReport(lines, "审查验证：已取消", maxDagReviewReportRunes), false
		case len(requiredFailed) > 0:
			return formatDagReviewReport(lines, "必需验证未通过："+strings.Join(requiredFailed, "、"), maxDagReviewReportRunes), false
		case len(optionalFailed) > 0:
			return formatDagReviewReport(lines, "可选验证未通过（不阻断审查）："+strings.Join(optionalFailed, "、"), maxDagReviewReportRunes), true
		default:
			return formatDagReviewReport(lines, "", maxDagReviewReportRunes), true
		}
	}

	var lines, requiredFailed, optionalFailed []string
	anyCancelled := false
	for _, o := range outcomes {
		if o.line != "" {
			lines = append(lines, o.line)
		}
		if o.requiredFailed != "" {
			requiredFailed = append(requiredFailed, o.requiredFailed)
		}
		if o.optionalFailed != "" {
			optionalFailed = append(optionalFailed, o.optionalFailed)
		}
		if o.cancelled {
			anyCancelled = true
		}
	}
	switch {
	case ctx.Err() != nil || anyCancelled:
		return formatDagReviewReport(lines, "审查验证：已取消", maxDagReviewReportRunes), false
	case len(requiredFailed) > 0:
		return formatDagReviewReport(lines, "必需验证未通过："+strings.Join(requiredFailed, "、"), maxDagReviewReportRunes), false
	case len(optionalFailed) > 0:
		return formatDagReviewReport(lines, "可选验证未通过（不阻断审查）："+strings.Join(optionalFailed, "、"), maxDagReviewReportRunes), true
	default:
		return formatDagReviewReport(lines, "", maxDagReviewReportRunes), true
	}
}

func (m *Manager) verifyTaskSet(ctx context.Context, th store.Thread, wsPath, trigger string, tasks []store.VerifyTask) (report string, ok bool) {
	if len(tasks) == 0 {
		return "", true
	}
	if strings.TrimSpace(wsPath) == "" {
		return "集成验证：无工作区路径", false
	}
	exec, err := m.getExec(node.NormalizeNodeID(th.NodeID))
	if err != nil {
		return fmt.Sprintf("集成验证：执行节点不可用：%v", err), false
	}
	version, err := exec.WorkspaceVersion(ctx, wsPath)
	if err != nil {
		return fmt.Sprintf("集成验证：无法获取工作区版本：%v", err), false
	}
	cfgHash := configHash(tasks)

	// Reuse prior successes on the identical tree+config — the same
	// version is never verified twice.
	prior, err := m.store.LatestSuccessfulWorkflowRunsForVersion(ctx, th.ID, version, cfgHash)
	if err != nil {
		m.logger.Warn("workflow dedup lookup failed", "component", "workflow", "thread_id", th.ID, "err", err)
	}

	var b strings.Builder
	var requiredFailed, optionalFailed []string
	var ranIDs []string // runs executed this call — candidates for invalidation
	base := time.Now().UnixNano()
	ran := 0
	for i, t := range tasks {
		if _, reused := prior[t.Name]; reused {
			fmt.Fprintf(&b, "- %s：复用已验证结果\n", t.Name)
			continue
		}
		if ctx.Err() != nil {
			return b.String() + "集成验证：已取消", false
		}
		run := store.WorkflowRun{
			ID:               fmt.Sprintf("wfr-%d-%d", base, i),
			ThreadID:         th.ID,
			ChannelID:        th.ChannelID,
			TaskName:         t.Name,
			ConfigHash:       cfgHash,
			WorkspaceVersion: version,
			NodeID:           node.NormalizeNodeID(th.NodeID),
			Status:           "queued",
			Trigger:          trigger,
		}
		if err := m.store.CreateWorkflowRun(ctx, run); err != nil {
			m.logger.Warn("create workflow run failed", "component", "workflow", "thread_id", th.ID, "task", t.Name, "err", err)
			line := t.Name + "(记录失败)"
			if t.Required {
				requiredFailed = append(requiredFailed, line)
			} else {
				optionalFailed = append(optionalFailed, line)
			}
			continue
		}
		// A run whose lifecycle rows cannot be persisted can never prove
		// verification — mark it failed-to-record instead of reporting a
		// success RequiredGate would never see (or worse, a stale one).
		if err := m.store.MarkWorkflowRunRunning(ctx, run.ID); err != nil {
			m.logger.Warn("mark workflow run running failed", "component", "workflow", "run_id", run.ID, "err", err)
			// Best-effort: move the row to a terminal state so a failed
			// record cannot sit queued/running forever and block future
			// triggers via the in-flight dedup. If writes are truly down
			// this fails too — the zombie is then cleared on restart.
			if cerr := m.store.UpdateWorkflowRunStatus(context.Background(), run.ID, "error", 0, 0,
				"run lifecycle record failed; result unverifiable"); cerr != nil {
				m.logger.Warn("workflow run zombie cleanup failed", "component", "workflow", "run_id", run.ID, "err", cerr)
			}
			line := t.Name + "(状态记录失败)"
			if t.Required {
				requiredFailed = append(requiredFailed, line)
			} else {
				optionalFailed = append(optionalFailed, line)
			}
			continue
		}
		ranIDs = append(ranIDs, run.ID)

		timeout := t.TimeoutSec
		if timeout <= 0 {
			timeout = store.DefaultVerifyTimeoutSec
		}
		res, rerr := exec.RunCommand(ctx, wsPath, t.Command, timeout)
		status := classifyCommandStatus(res, rerr)
		if uerr := m.store.UpdateWorkflowRunStatus(context.Background(), run.ID, status, res.ExitCode, res.DurationMs,
			formatCommandOutputTail(res, rerr)); uerr != nil {
			// The terminal state could not be persisted: the command ran
			// but its result is unverifiable — never report it as passed.
			m.logger.Warn("update workflow run status failed", "component", "workflow", "run_id", run.ID, "err", uerr)
			line := t.Name + "(结果记录失败)"
			b.WriteString("- " + line + "\n")
			if t.Required {
				requiredFailed = append(requiredFailed, line)
			} else {
				optionalFailed = append(optionalFailed, line)
			}
			ran++
			// Same zombie guard: the command ran but its terminal state
			// could not be persisted — force the row terminal best-effort.
			if cerr := m.store.UpdateWorkflowRunStatus(context.Background(), run.ID, "error", res.ExitCode, res.DurationMs,
				"terminal state record failed; result unverifiable"); cerr != nil {
				m.logger.Warn("workflow run zombie cleanup failed", "component", "workflow", "run_id", run.ID, "err", cerr)
			}
			continue
		}
		ran++

		line := fmt.Sprintf("- %s：%s", t.Name, status)
		if status == "success" {
			b.WriteString(line + "\n")
			continue
		}
		b.WriteString(line + "\n")
		if t.Required {
			requiredFailed = append(requiredFailed, t.Name+"("+status+")")
		} else {
			optionalFailed = append(optionalFailed, t.Name+"("+status+")")
		}
	}

	// Verification commands must not rewrite the tree: re-fingerprint and
	// compare — a changed tree means the recorded version no longer
	// describes what would be integrated into the parent.
	if ran > 0 {
		v2, verr := exec.WorkspaceVersion(ctx, wsPath)
		if verr != nil {
			// The tree cannot be re-fingerprinted: recorded successes are
			// unverifiable — invalidate them rather than risk reuse.
			if ierr := m.store.InvalidateWorkflowRunSuccesses(ctx, ranIDs,
				"workspace version could not be re-verified"); ierr != nil {
				m.logger.Warn("invalidate workflow runs failed", "component", "workflow", "err", ierr)
			}
			return b.String() + "集成验证：无法复核工作区版本：" + verr.Error(), false
		}
		if v2 != version {
			// A verify command rewrote the tree: any 'success' persisted
			// this call describes content that no longer exists. Demote
			// them so dedup can never reuse them for `version`.
			if ierr := m.store.InvalidateWorkflowRunSuccesses(ctx, ranIDs,
				"verify command modified the workspace tree"); ierr != nil {
				m.logger.Warn("invalidate workflow runs failed", "component", "workflow", "err", ierr)
			}
			return b.String() + "集成验证：验证命令改写了工作区内容，已验证版本与集成结果不一致", false
		}
	}

	switch {
	case ctx.Err() != nil:
		return b.String() + "集成验证：已取消", false
	case len(requiredFailed) > 0:
		return b.String() + "必需验证未通过：" + strings.Join(requiredFailed, "、"), false
	case len(optionalFailed) > 0:
		return b.String() + "可选验证未通过（不阻断集成）：" + strings.Join(optionalFailed, "、"), true
	default:
		return b.String(), true
	}
}

// classifyCommandStatus maps a command execution result/error to a workflow
// run status.
func classifyCommandStatus(res workspace.CommandResult, err error) string {
	switch {
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case err != nil:
		if isNodeDisconnect(err) {
			return "interrupted"
		}
		return "error"
	case res.TimedOut:
		return "timeout"
	case res.ExitCode != 0:
		return "failed"
	default:
		return "success"
	}
}

func formatCommandOutputTail(res workspace.CommandResult, err error) string {
	out := res.OutputTail
	if err != nil {
		if out == "" {
			out = err.Error()
		}
		if isUnsupportedWorkerErr(err) {
			out = "worker does not support automated verification (upgrade the worker node): " + out
		}
	}
	return store.SanitizeWorkflowOutput(out, 4096)
}

// sanitizeReportLine collapses control/ANSI/newline characters, redacts
// recognizable credentials, and caps the result to maxRunes runes.
func sanitizeReportLine(raw string, maxRunes int) string {
	s := store.SanitizeWorkflowOutput(raw, 4096)
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\t", " ")
	s = strings.Join(strings.Fields(s), " ")
	if maxRunes > 0 && utf8.RuneCountInString(s) > maxRunes {
		r := []rune(s)
		if maxRunes <= 1 {
			return "…"
		}
		s = string(r[:maxRunes-1]) + "…"
	}
	return s
}

// formatDagReviewReport builds a redacted, rune-bounded summary report while
// preserving the authoritative footer verdict when task lines are long.
func formatDagReviewReport(lines []string, footer string, maxRunes int) string {
	if maxRunes <= 0 {
		maxRunes = maxDagReviewReportRunes
	}
	footer = logging.Redact(strings.TrimSpace(footer))
	footerRunes := utf8.RuneCountInString(footer)
	if footerRunes > maxRunes {
		r := []rune(footer)
		if maxRunes <= 1 {
			return "…"
		}
		return string(r[:maxRunes-1]) + "…"
	}

	if len(lines) == 0 {
		return footer
	}

	bodyBudget := maxRunes
	if footer != "" {
		bodyBudget = maxRunes - footerRunes - 1
	}
	if bodyBudget <= 0 {
		return footer
	}

	var kept []string
	used := 0
	omitted := 0
	for i, line := range lines {
		clean := logging.Redact(strings.TrimSpace(line))
		lineLen := utf8.RuneCountInString(clean)
		sep := 0
		if len(kept) > 0 {
			sep = 1
		}
		remaining := len(lines) - i
		reserveNote := 0
		if remaining > 1 {
			reserveNote = utf8.RuneCountInString(fmt.Sprintf("…(其余 %d 项省略)", remaining)) + 1
		}
		if used+sep+lineLen+reserveNote > bodyBudget && (remaining > 1 || used+sep+lineLen > bodyBudget) {
			omitted = remaining
			break
		}
		kept = append(kept, clean)
		used += sep + lineLen
	}
	if omitted > 0 {
		note := fmt.Sprintf("…(其余 %d 项省略)", omitted)
		if used+1+utf8.RuneCountInString(note) <= bodyBudget {
			kept = append(kept, note)
		} else if len(kept) == 0 && utf8.RuneCountInString(note) <= bodyBudget {
			kept = append(kept, note)
		}
	}

	body := strings.Join(kept, "\n")
	if footer == "" {
		return body
	}
	if body == "" {
		return footer
	}
	return body + "\n" + footer
}

// hasWorkspaceChanges mirrors the trigger predicate: commits, a diff stat,
// or a dirty tree all count as code changes worth verifying.
func hasWorkspaceChanges(diff workspace.DiffSummary) bool {
	return strings.TrimSpace(diff.Commits) != "" || strings.TrimSpace(diff.Stat) != "" || diff.Dirty
}

// probeErrHint appends an upgrade hint when the bound worker predates the
// workspace.version/diff-summary protocol methods.
func probeErrHint(err error) error {
	if isUnsupportedWorkerErr(err) {
		return fmt.Errorf("%w（执行节点 Worker 版本过旧，不支持自动化验证协议，请升级 worker）", err)
	}
	return err
}

func isNodeDisconnect(err error) bool {
	var disc *node.InFlightDisconnectError
	return errors.Is(err, node.ErrNodeOffline) || errors.As(err, &disc)
}

// isUnsupportedWorkerErr reports whether the error came from an old worker
// that does not implement the workspace.exec/version methods — the hub
// relays the worker's "unknown method" reply verbatim.
func isUnsupportedWorkerErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "unknown method")
}

func (m *Manager) finish(runID, status string, exitCode int, durationMs int64, outputTail string) {
	if err := m.store.UpdateWorkflowRunStatus(context.Background(), runID, status, exitCode, durationMs, outputTail); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return // row was cancelled/removed concurrently — cancel wins
		}
		m.logger.Warn("update workflow run failed", "component", "workflow", "run_id", runID, "err", err)
	}
}

// taskSlot pairs a semaphore with the capacity it was built for, so a
// config change to MaxConcurrent replaces the slot instead of leaving a
// stale cap in effect forever.
type taskSlot struct {
	sem chan struct{}
	cap int
}

// acquireTaskSlot enforces two bounds: the trigger batch semaphore
// (batchSem, sized by the channel's verify_max_concurrent) and the
// per-(channel, task-name) MaxConcurrent cap (defaulting to
// DefaultVerifyMaxConcurrent when unset). It returns acquired=false when
// ctx is cancelled first; the release func then only returns tokens this
// call actually took, so a cancelled waiter can never steal another
// task's slot.
func (m *Manager) acquireTaskSlot(ctx context.Context, channelID string, task store.VerifyTask, batchSem chan struct{}) (func(), bool) {
	select {
	case batchSem <- struct{}{}:
	case <-ctx.Done():
		return func() {}, false
	}
	batchRelease := func() { <-batchSem }

	cap := task.MaxConcurrent
	if cap <= 0 {
		cap = store.DefaultVerifyMaxConcurrent
	}
	// Quotas are per channel: identically named tasks on different channels
	// never share a semaphore.
	key := channelID + "\x00" + task.Name
	m.mu.Lock()
	slot, ok := m.taskSem[key]
	if !ok || slot.cap != cap {
		slot = &taskSlot{sem: make(chan struct{}, cap), cap: cap}
		m.taskSem[key] = slot
	}
	sem := slot.sem
	m.mu.Unlock()

	select {
	case sem <- struct{}{}:
	case <-ctx.Done():
		batchRelease()
		return func() {}, false
	}
	return func() {
		<-sem
		batchRelease()
	}, true
}

// maybeNotifyBatchDone emits the trigger group's summary exactly once, after
// every run the trigger persisted reaches a terminal state. The tracker —
// not a store re-derivation — defines completeness, so a fast first finisher
// cannot report "all passed" while sibling runs are still queued, and
// concurrent finishers cannot double-report. Tasks whose rows failed to
// persist are folded into the summary as errors.
func (m *Manager) maybeNotifyBatchDone(ctx context.Context, threadID, groupID string) {
	m.mu.Lock()
	tr := m.batches[groupID]
	fn := m.onBatchDone
	m.mu.Unlock()
	if tr == nil || fn == nil {
		return
	}

	runs, err := m.store.WorkflowRunsForVersion(ctx, threadID, tr.version)
	if err != nil {
		return
	}
	byID := make(map[string]store.WorkflowRun, len(runs))
	for _, r := range runs {
		byID[r.ID] = r
	}
	for id := range tr.expected {
		r, ok := byID[id]
		if !ok {
			return // row not visible yet — keep waiting
		}
		switch r.Status {
		case "queued", "running":
			return // still in flight
		}
	}

	// Claim the single notification before building the summary so racing
	// finishers cannot both pass the terminal check.
	m.mu.Lock()
	if tr.notified {
		m.mu.Unlock()
		return
	}
	tr.notified = true
	delete(m.batches, groupID)
	m.mu.Unlock()

	// Runs arrive newest-first; keep only the latest run per task name so a
	// retried batch's fresh results supersede earlier failures in the same
	// version+config+trigger group.
	latest := make(map[string]store.WorkflowRun)
	for _, r := range runs {
		if r.ConfigHash != tr.cfgHash || r.Trigger != tr.trigger {
			continue
		}
		if _, seen := latest[r.TaskName]; !seen {
			latest[r.TaskName] = r
		}
	}
	group := make([]store.WorkflowRun, 0, len(latest)+len(tr.missing))
	for _, r := range latest {
		group = append(group, r)
	}
	for _, name := range tr.missing {
		group = append(group, store.WorkflowRun{TaskName: name, Status: "error"})
	}
	sort.Slice(group, func(i, j int) bool { return group[i].TaskName < group[j].TaskName })
	fn(context.Background(), threadID, formatBatchSummary(group))
}

func formatBatchSummary(runs []store.WorkflowRun) string {
	var ok, bad int
	var names []string
	for _, r := range runs {
		if r.Status == "success" {
			ok++
		} else {
			bad++
			names = append(names, fmt.Sprintf("%s(%s)", r.TaskName, r.Status))
		}
	}
	sort.Strings(names)
	if bad == 0 {
		return fmt.Sprintf("✅ 自动化验证全部通过（%d/%d）", ok, len(runs))
	}
	return fmt.Sprintf("❌ 自动化验证未全部通过：%s 失败/异常 %d 项（共 %d 项），详见 WebUI 验证记录", strings.Join(names, "、"), bad, len(runs))
}

// Note builds the verification status section appended to agent handoff
// notes so reviewers and planners see task state without spending turns on
// manual test runs.
func (m *Manager) Note(ctx context.Context, th store.Thread, ch store.Channel) string {
	tasks := ch.EnabledVerifyTasks()
	if len(tasks) == 0 {
		return ""
	}
	group, err := m.store.LatestWorkflowGroup(ctx, th.ID)
	if err != nil || len(group) == 0 {
		return fmt.Sprintf("[系统: 自动化验证] 本频道已配置 %d 个验证任务（%s），代码变更交棒时将自动并行执行，结果会汇总到后续交棒附注。",
			len(tasks), taskNameList(tasks))
	}

	// A group's runs share one (version, config, trigger) key. Flag results
	// that no longer match the current workspace version or task config so
	// stale successes are never presented as verification of the current
	// tree; when the version cannot be determined say so explicitly.
	cfgHash := configHash(ch.VerifyTasks)
	versionKnown := false
	currentVersion := ""
	if th.WorkspaceType == "worktree" && th.WorkspacePath != "" {
		if exec, gerr := m.getExec(node.NormalizeNodeID(th.NodeID)); gerr == nil {
			if v, verr := exec.WorkspaceVersion(ctx, th.WorkspacePath); verr == nil {
				currentVersion, versionKnown = v, true
			}
		}
	}
	stale := group[0].ConfigHash != cfgHash || (versionKnown && group[0].WorkspaceVersion != currentVersion)
	versionUnknown := !versionKnown && th.WorkspaceType == "worktree" && th.WorkspacePath != ""

	byName := make(map[string]store.WorkflowRun, len(group))
	for _, r := range group {
		// Newest-first: keep the first (latest) run per task so a retried
		// success supersedes an earlier failure on the same version.
		if _, seen := byName[r.TaskName]; !seen {
			byName[r.TaskName] = r
		}
	}
	var sb strings.Builder
	sb.WriteString("[系统: 自动化验证结果]")
	switch {
	case stale:
		sb.WriteString("（⚠️ 以下结果对应旧版本或旧配置，当前工作区变更后需重新验证）")
	case versionUnknown:
		sb.WriteString("（当前工作区版本获取失败，以下结果时效未确认）")
	}
	sb.WriteString("\n")
	for _, t := range tasks {
		r, ok := byName[t.Name]
		if !ok {
			fmt.Fprintf(&sb, "- %s：未执行\n", t.Name)
			continue
		}
		icon := "✅"
		switch r.Status {
		case "success":
			if stale {
				icon = "⚠️"
			}
		case "failed", "timeout", "error", "interrupted":
			icon = "❌"
		default:
			icon = "⏳"
		}
		line := fmt.Sprintf("- %s %s：%s", icon, t.Name, r.Status)
		if r.DurationMs > 0 {
			line += fmt.Sprintf("（%.1fs", float64(r.DurationMs)/1000)
			if r.ExitCode != 0 {
				line += fmt.Sprintf("，exit %d", r.ExitCode)
			}
			line += "）"
		}
		sb.WriteString(line + "\n")
		if r.Status != "success" && r.Status != "queued" && r.Status != "running" && r.OutputTail != "" {
			tail := r.OutputTail
			if len(tail) > 500 {
				tail = "…" + tail[len(tail)-500:]
			}
			fmt.Fprintf(&sb, "  输出尾部：\n  ```\n  %s\n  ```\n", indentBlock(tail, "  "))
		}
	}
	return strings.TrimRight(sb.String(), "\n")
}

func taskNameList(tasks []store.VerifyTask) string {
	names := make([]string, 0, len(tasks))
	for _, t := range tasks {
		names = append(names, t.Name)
	}
	sort.Strings(names)
	return strings.Join(names, "、")
}

func indentBlock(s, prefix string) string {
	lines := strings.Split(s, "\n")
	for i := range lines {
		lines[i] = prefix + lines[i]
	}
	return strings.Join(lines, "\n")
}

// RequiredGate reports whether all channel-required verification tasks have a
// successful run on the thread's current workspace version. It is consulted
// before success is recorded (thread/batch done) and before auto-push so
// required checks cannot be bypassed. Conservative by design: when the
// current workspace version cannot be determined, or required runs are
// missing/running/failed, the gate blocks — a stale success on an older
// version or config never satisfies it. detail explains the first unmet
// requirement for user-facing messages.
func (m *Manager) RequiredGate(ctx context.Context, th store.Thread, ch store.Channel) (bool, string) {
	var required []store.VerifyTask
	for _, t := range ch.EnabledVerifyTasks() {
		if t.Required {
			required = append(required, t)
		}
	}
	if len(required) == 0 {
		return true, ""
	}
	// Threads without a worktree workspace have nothing verifiable — same
	// skip rule as Trigger's "no workspace binding".
	if th.WorkspaceType != "worktree" || th.WorkspacePath == "" {
		return true, ""
	}

	exec, err := m.getExec(node.NormalizeNodeID(th.NodeID))
	if err != nil {
		return false, fmt.Sprintf("执行节点不可用，必需验证状态未知：%v", err)
	}

	// No code changes → nothing new to verify; plain Q&A threads pass.
	if diff, derr := exec.CollectDiffSummary(ctx, th.WorkspacePath, th.BaseRef); derr == nil && !hasWorkspaceChanges(diff) {
		return true, ""
	}

	// Version is authoritative: when it cannot be computed the gate blocks —
	// falling back to historical results could release a stale success.
	version, verr := exec.WorkspaceVersion(ctx, th.WorkspacePath)
	if verr != nil {
		return false, fmt.Sprintf("无法获取当前工作区版本，必需验证状态未知：%v", probeErrHint(verr))
	}

	runs, _ := m.store.WorkflowRunsForVersion(ctx, th.ID, version)
	cfgHash := configHash(ch.VerifyTasks)
	latest := make(map[string]store.WorkflowRun)
	for _, r := range runs {
		if r.ConfigHash != cfgHash {
			continue
		}
		if _, seen := latest[r.TaskName]; !seen {
			latest[r.TaskName] = r // newest first
		}
	}
	for _, t := range required {
		r, ok := latest[t.Name]
		if !ok {
			return false, fmt.Sprintf("必需验证「%s」尚未在当前工作区版本执行", t.Name)
		}
		switch r.Status {
		case "success":
			// ok
		case "queued", "running":
			return false, fmt.Sprintf("必需验证「%s」仍在执行中", t.Name)
		default:
			return false, fmt.Sprintf("必需验证「%s」未通过（%s）", t.Name, r.Status)
		}
	}
	return true, ""
}

// CancelThread cancels all in-flight verification runs for a thread: their
// exec contexts are cancelled and their records marked cancelled.
func (m *Manager) CancelThread(ctx context.Context, threadID string) {
	for _, id := range m.ActiveRunIDs(ctx, threadID) {
		m.CancelRuns([]string{id})
	}
	_ = m.store.CancelActiveWorkflowRuns(ctx, threadID, "thread stopped")
}

// CancelRuns cancels specific in-flight run contexts by ID.
func (m *Manager) CancelRuns(runIDs []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range runIDs {
		if cancel, ok := m.cancels[id]; ok {
			cancel()
		}
	}
}

// ActiveRunIDs returns the IDs of currently executing runs for a thread.
func (m *Manager) ActiveRunIDs(ctx context.Context, threadID string) []string {
	runs, err := m.store.ListActiveWorkflowRuns(ctx, threadID)
	if err != nil {
		return nil
	}
	var out []string
	for _, r := range runs {
		if r.Status == "queued" || r.Status == "running" {
			out = append(out, r.ID)
		}
	}
	return out
}

// Shutdown cancels all in-flight runs and waits (bounded by the caller's
// context) for goroutines to finish persisting terminal states.
func (m *Manager) Shutdown(ctx context.Context) {
	m.mu.Lock()
	for _, cancel := range m.cancels {
		cancel()
	}
	m.mu.Unlock()
	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
}
