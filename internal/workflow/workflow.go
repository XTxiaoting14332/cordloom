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
	"time"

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
	taskSem     map[string]chan struct{}      // task name -> instance semaphore
	wg          sync.WaitGroup
	onBatchDone func(ctx context.Context, threadID, summary string)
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
		taskSem: make(map[string]chan struct{}),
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
	Skipped string // reason nothing ran ("")
}

// configHash fingerprints the enabled task set so config edits invalidate
// cached results even when the workspace tree is unchanged.
func configHash(tasks []store.VerifyTask) string {
	var enabled []store.VerifyTask
	for _, t := range tasks {
		if t.Enabled {
			enabled = append(enabled, t)
		}
	}
	sort.Slice(enabled, func(i, j int) bool { return enabled[i].Name < enabled[j].Name })
	b, _ := json.Marshal(enabled)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])[:16]
}

// Trigger evaluates the channel's verification tasks for a handoff event and
// queues runs for tasks that have no successful result on the current
// workspace version. Node probing (diff/version) is a bounded metadata RPC —
// command execution itself always runs on background goroutines tracked by
// the manager's WaitGroup and never occupies an agent execution slot.
func (m *Manager) Trigger(ctx context.Context, th store.Thread, ch store.Channel, agentRunID, trigger string) TriggerResult {
	tasks := ch.EnabledVerifyTasks()
	if len(tasks) == 0 {
		return TriggerResult{Skipped: "no enabled verify tasks"}
	}
	if th.WorkspacePath == "" {
		return TriggerResult{Skipped: "thread has no workspace binding"}
	}

	nodeID := node.NormalizeNodeID(th.NodeID)
	exec, err := m.getExec(nodeID)
	if err != nil {
		return TriggerResult{Skipped: fmt.Sprintf("execution node %s unavailable: %v", nodeID, err)}
	}

	// Only run when the workspace actually changed relative to base — an
	// unchanged tree has nothing new to verify.
	diff, err := exec.CollectDiffSummary(ctx, th.WorkspacePath, th.BaseRef)
	if err != nil {
		return TriggerResult{Skipped: fmt.Sprintf("diff summary failed: %v", err)}
	}
	if strings.TrimSpace(diff.Commits) == "" && strings.TrimSpace(diff.Stat) == "" && !diff.Dirty {
		return TriggerResult{Skipped: "no code changes"}
	}

	version, err := exec.WorkspaceVersion(ctx, th.WorkspacePath)
	if err != nil {
		return TriggerResult{Skipped: fmt.Sprintf("workspace version failed: %v", err)}
	}

	cfgHash := configHash(ch.VerifyTasks)

	// Dedup 1: identical version+config already verified successfully —
	// reuse those results instead of re-running.
	prior, err := m.store.LatestSuccessfulWorkflowRunsForVersion(ctx, th.ID, version, cfgHash)
	if err != nil {
		m.logger.Warn("workflow dedup lookup failed", "component", "workflow", "thread_id", th.ID, "err", err)
	}

	// Dedup 2: runs already queued/running for this thread — do not stack
	// duplicate trigger batches.
	if active, aerr := m.store.HasActiveWorkflowRuns(ctx, th.ID); aerr == nil && active {
		return TriggerResult{Skipped: "verification already in flight"}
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
		switch t.Trigger {
		case "", "handoff":
			if trigger != "handoff" && trigger != "always" {
				continue
			}
		case "always":
		default:
			continue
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

	base := time.Now().UnixNano()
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
			continue
		}
		res.Started++
		m.launch(th, t, run, batchSem)
	}
	return res
}

// launch schedules one verification run on a background goroutine. The run
// context derives from the manager's lifetime (not the triggering turn), so
// progress outlives the handoff; cancellation comes from CancelThread or
// Manager.Shutdown.
func (m *Manager) launch(th store.Thread, task store.VerifyTask, run store.WorkflowRun, batchSem chan struct{}) {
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
			m.maybeNotifyBatchDone(context.Background(), th.ID, run.WorkspaceVersion, run.ConfigHash, run.Trigger)
		}()

		// Bound concurrent instances of the same task name manager-wide and
		// total in-flight tasks of this trigger batch.
		release := m.acquireTaskSlot(runCtx, task, batchSem)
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
		status := "success"
		switch {
		case errors.Is(err, context.Canceled):
			status = "cancelled"
		case errors.Is(err, context.DeadlineExceeded):
			status = "timeout"
		case err != nil:
			if isNodeDisconnect(err) {
				status = "interrupted"
			} else {
				status = "error"
			}
		case res.TimedOut:
			status = "timeout"
		case res.ExitCode != 0:
			status = "failed"
		}
		out := res.OutputTail
		if err != nil {
			if out == "" {
				out = err.Error()
			}
			if isUnsupportedWorkerErr(err) {
				out = "worker does not support automated verification (upgrade the worker node): " + out
			}
		}
		m.finish(run.ID, status, res.ExitCode, res.DurationMs, store.SanitizeWorkflowOutput(out, 4096))
	}()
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

// acquireTaskSlot enforces two bounds: the trigger batch semaphore
// (batchSem, sized by the channel's verify_max_concurrent) and the per-task
// MaxConcurrent cap (defaulting to the same bound when unset).
func (m *Manager) acquireTaskSlot(ctx context.Context, task store.VerifyTask, batchSem chan struct{}) func() {
	batchRelease := func() {}
	select {
	case batchSem <- struct{}{}:
		batchRelease = func() { <-batchSem }
	case <-ctx.Done():
	}

	cap := task.MaxConcurrent
	if cap <= 0 {
		cap = store.DefaultVerifyMaxConcurrent
	}
	key := task.Name
	m.mu.Lock()
	sem, ok := m.taskSem[key]
	if !ok {
		sem = make(chan struct{}, cap)
		m.taskSem[key] = sem
	}
	m.mu.Unlock()
	select {
	case sem <- struct{}{}:
	case <-ctx.Done():
	}
	return func() {
		select {
		case <-sem:
		default:
		}
		batchRelease()
	}
}

// maybeNotifyBatchDone fires the batch callback once every run sharing the
// trigger group's (version, config, trigger) key is terminal.
func (m *Manager) maybeNotifyBatchDone(ctx context.Context, threadID, version, cfgHash, trigger string) {
	m.mu.Lock()
	fn := m.onBatchDone
	m.mu.Unlock()
	if fn == nil {
		return
	}
	runs, err := m.store.WorkflowRunsForVersion(context.Background(), threadID, version)
	if err != nil {
		return
	}
	// Runs arrive newest-first; keep only the latest run per task name so a
	// retried batch's fresh results supersede earlier failures in the same
	// version+config+trigger group.
	latest := make(map[string]store.WorkflowRun)
	for _, r := range runs {
		if r.ConfigHash != cfgHash || r.Trigger != trigger {
			continue
		}
		if _, seen := latest[r.TaskName]; !seen {
			latest[r.TaskName] = r
		}
	}
	if len(latest) == 0 {
		return
	}
	group := make([]store.WorkflowRun, 0, len(latest))
	for _, r := range latest {
		group = append(group, r)
	}
	sort.Slice(group, func(i, j int) bool { return group[i].TaskName < group[j].TaskName })
	for _, r := range group {
		switch r.Status {
		case "queued", "running":
			return // still in flight
		}
	}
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
	byName := make(map[string]store.WorkflowRun, len(group))
	for _, r := range group {
		byName[r.TaskName] = r
	}
	var sb strings.Builder
	sb.WriteString("[系统: 自动化验证结果]\n")
	for _, t := range tasks {
		r, ok := byName[t.Name]
		if !ok {
			fmt.Fprintf(&sb, "- %s：未执行\n", t.Name)
			continue
		}
		icon := "✅"
		switch r.Status {
		case "success":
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
// before auto-push/final acceptance so required checks cannot be bypassed.
// detail explains the first unmet requirement for user-facing messages.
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

	version := ""
	if exec, err := m.getExec(node.NormalizeNodeID(th.NodeID)); err == nil {
		if v, verr := exec.WorkspaceVersion(ctx, th.WorkspacePath); verr == nil {
			version = v
		}
	}
	cfgHash := configHash(ch.VerifyTasks)

	var runs []store.WorkflowRun
	if version != "" {
		runs, _ = m.store.WorkflowRunsForVersion(ctx, th.ID, version)
	} else {
		// Version unknown (node offline): fall back to the latest group so a
		// recorded success can still satisfy the gate; absence still blocks.
		runs, _ = m.store.LatestWorkflowGroup(ctx, th.ID)
	}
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
	runs, err := m.store.ListWorkflowRuns(ctx, threadID, 50)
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
