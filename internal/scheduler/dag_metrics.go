package scheduler

import (
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// dagTurnTiming carries measured pre-turn stage timings from runTask or
// runTaskReview into executeTask or executeReviewTurn.
//
// Explicit stage boundaries (disjoint unless marked as a subset):
//   - queue_ms (RunMetrics.QueueMs): wall-clock wait inside acquireSlot for an
//     execution slot.
//   - ws_prepare_ms (log only): workspace preparation time.
//     - dag_task: prepareTaskWorktree + SetDagTaskWorkspace (when isolated).
//     - dag_review: PrepareTaskWorktree attempt (when eligible) + cross-node
//       nodeWorkspace lookup (when shared).
//   - ws_lock_wait_ms (log only, emitted iff wsLockUsed is true): time spent
//     waiting to acquire e.wsMu on the shared workspace path. Omitted on
//     isolated worktree runs so "not applicable" is never disguised as 0ms.
//   - session_prepare_ms (log only): time from executeTask/executeReviewTurn
//     entry up to startedAt (immediately before CreateRun).
//   - session_ensure_ms (log only, subset of session_prepare_ms): wall-clock
//     cost of ResumeSession/EnsureSession attempts.
//   - prompt_build_ms (log only, subset of session_prepare_ms): wall-clock
//     cost of dependency/context gathering and buildTaskPrompt or
//     buildTaskReviewPrompt (including git diff and verify-run lookups for
//     review).
//   - prepare_ms (RunMetrics.PrepareMs): wsPrepDur + sessionPrepDur.
//   - runtime_ms (RunMetrics.RuntimeMs == runs.duration_ms): startedAt (just
//     before CreateRun) to runEnd (just after RunTurn returns).
//   - approval_wait_ms (RunMetrics.ApprovalWaitMs, subset of runtime_ms):
//     cumulative OnApprovalWait duration, closed at runEnd if still active.
//   - first_event_ms / first_event_seen (RunMetrics): offset from runStart
//     (just before RunTurn) to the first "text" event. When false, no text
//     event was observed and first_text_ms / first_event_ms are omitted from
//     logs.
//   - first_stream_event_*, first_text_*, first_tool_*, last_tool_ms,
//     *_events (log only): offsets from runStart and event counts. Never
//     records prompt, diff, or tool content.
//   - handoff_ms (RunMetrics.HandoffMs): always 0 for dag_task/dag_review
//     because neither performs post-runtime handoff inside the run record.
//   - context_chars / system_chars / context_path / rebuild_reason: rune
//     counts of the assembled prompts; on "rebuild" (fresh EnsureSession),
//     context_chars includes system_chars; on "incremental" (successful
//     ResumeSession), context_chars covers only turnPrompt and rebuild_reason
//     is empty.
type dagTurnTiming struct {
	queueWait  time.Duration
	wsPrepDur  time.Duration
	wsIsolated bool
	wsLockUsed bool
	wsLockWait time.Duration
}

// dagTurnEvents records observable runtime stream event milestones relative
// to runStart without storing any prompt, diff, or tool payload.
//
// Runtimes emit opaque "tool" events without universal start/end pairs, so
// only first/last observed tool event offsets and counts are recorded — never
// synthetic tool execution durations.
type dagTurnEvents struct {
	mu            sync.Mutex
	firstAnySeen  bool
	firstAnyKind  string
	firstAnyMs    int64
	firstTextSeen bool
	firstTextMs   int64
	firstToolSeen bool
	firstToolMs   int64
	lastToolMs    int64
	textEvents    int
	toolEvents    int
	planEvents    int
	noticeEvents  int
}

type dagTurnEventsSnapshot struct {
	firstAnySeen  bool
	firstAnyKind  string
	firstAnyMs    int64
	firstTextSeen bool
	firstTextMs   int64
	firstToolSeen bool
	firstToolMs   int64
	lastToolMs    int64
	textEvents    int
	toolEvents    int
	planEvents    int
	noticeEvents  int
}

func (d *dagTurnEvents) record(ev runtime.Event, now, runStart time.Time) {
	switch ev.Kind {
	case "text", "tool", "plan", "notice":
	default:
		return
	}
	off := now.Sub(runStart).Milliseconds()
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.firstAnySeen {
		d.firstAnySeen = true
		d.firstAnyKind = ev.Kind
		d.firstAnyMs = off
	}
	switch ev.Kind {
	case "text":
		d.textEvents++
		if !d.firstTextSeen {
			d.firstTextSeen = true
			d.firstTextMs = off
		}
	case "tool":
		d.toolEvents++
		if !d.firstToolSeen {
			d.firstToolSeen = true
			d.firstToolMs = off
		}
		d.lastToolMs = off
	case "plan":
		d.planEvents++
	case "notice":
		d.noticeEvents++
	}
}

func (d *dagTurnEvents) snapshot() dagTurnEventsSnapshot {
	d.mu.Lock()
	defer d.mu.Unlock()
	return dagTurnEventsSnapshot{
		firstAnySeen:  d.firstAnySeen,
		firstAnyKind:  d.firstAnyKind,
		firstAnyMs:    d.firstAnyMs,
		firstTextSeen: d.firstTextSeen,
		firstTextMs:   d.firstTextMs,
		firstToolSeen: d.firstToolSeen,
		firstToolMs:   d.firstToolMs,
		lastToolMs:    d.lastToolMs,
		textEvents:    d.textEvents,
		toolEvents:    d.toolEvents,
		planEvents:    d.planEvents,
		noticeEvents:  d.noticeEvents,
	}
}

func (s dagTurnEventsSnapshot) logFields() []any {
	fields := []any{
		"first_stream_event_seen", s.firstAnySeen,
		"first_text_seen", s.firstTextSeen,
		"first_tool_seen", s.firstToolSeen,
		"text_events", s.textEvents,
		"tool_events", s.toolEvents,
		"plan_events", s.planEvents,
		"notice_events", s.noticeEvents,
	}
	if s.firstAnySeen {
		fields = append(fields,
			"first_stream_event_kind", s.firstAnyKind,
			"first_stream_event_ms", s.firstAnyMs,
		)
	}
	if s.firstTextSeen {
		fields = append(fields, "first_text_ms", s.firstTextMs)
	}
	if s.firstToolSeen {
		fields = append(fields,
			"first_tool_ms", s.firstToolMs,
			"last_tool_ms", s.lastToolMs,
		)
	}
	return fields
}

// setDagContextMetrics records rune-based context size and delivery path on
// mt, matching the serial scheduler's RunMetrics contract: on "rebuild"
// turns, context_chars includes the freshly sent system prompt; on
// "incremental" (resumed session) turns, only turnPrompt is counted.
func setDagContextMetrics(mt *turnMetrics, sysPrompt, turnPrompt, contextPath, rebuildReason string) {
	systemChars := int64(utf8.RuneCountInString(sysPrompt))
	contextChars := int64(utf8.RuneCountInString(turnPrompt))
	if contextPath == "rebuild" {
		contextChars += systemChars
	}
	mt.setContext(contextPath, rebuildReason, contextChars, systemChars)
}

// classifyDagRunError maps a run failure into a fixed, bounded category for
// performance logs so free-text error reasons (which may contain source code,
// prompt fragments, or review feedback) are never emitted to logs. Raw failure
// reasons remain persisted unchanged in the database.
func classifyDagRunError(status string, cancelled, pausing bool, errMsg string) string {
	if errMsg == "" {
		return ""
	}
	switch {
	case strings.HasPrefix(errMsg, "TASK_FAILED:"):
		return "task_failed"
	case status == "outcome_unknown":
		return "outcome_unknown"
	case pausing || status == "interrupted":
		return "interrupted"
	case cancelled:
		return "cancelled"
	default:
		return "runtime_error"
	}
}

func (s *Scheduler) logDagRunFinished(
	runKind string,
	threadID, graphID, taskID, runID string,
	agent store.Agent,
	taskNode string,
	status string,
	durationMs int64,
	cancelled, pausing bool,
	errMsg string,
	timing dagTurnTiming,
	sessionPrepDur, sessionEnsureDur, promptBuildDur time.Duration,
	snap store.RunMetrics,
	ev dagTurnEventsSnapshot,
) {
	if s.logger == nil {
		return
	}
	fields := []any{
		"component", "scheduler",
		"run_kind", runKind,
		"thread_id", threadID,
		"graph_id", graphID,
		"task_id", taskID,
		"run_id", runID,
		"agent_id", agent.ID,
		"runtime", agent.Runtime,
		"node_id", taskNode,
		"status", status,
		"cancelled", cancelled,
		"pausing", pausing,
		"duration_ms", durationMs,
		"queue_ms", snap.QueueMs,
		"prepare_ms", snap.PrepareMs,
		"ws_prepare_ms", timing.wsPrepDur.Milliseconds(),
		"ws_isolated", timing.wsIsolated,
		"session_prepare_ms", sessionPrepDur.Milliseconds(),
		"session_ensure_ms", sessionEnsureDur.Milliseconds(),
		"prompt_build_ms", promptBuildDur.Milliseconds(),
		"runtime_ms", snap.RuntimeMs,
		"approval_wait_ms", snap.ApprovalWaitMs,
		"first_event_seen", snap.FirstEventSeen,
		"mcp_cold_connects", snap.MCPColdConnects,
		"mcp_reuse_hits", snap.MCPReuseHits,
		"mcp_failures", snap.MCPFailures,
		"mcp_init_ms", snap.MCPInitMs,
		"context_chars", snap.ContextChars,
		"system_chars", snap.SystemChars,
		"context_path", snap.ContextPath,
	}
	if timing.wsLockUsed {
		fields = append(fields, "ws_lock_wait_ms", timing.wsLockWait.Milliseconds())
	}
	if snap.FirstEventSeen {
		fields = append(fields, "first_event_ms", snap.FirstEventMs)
	}
	if snap.RebuildReason != "" {
		fields = append(fields, "rebuild_reason", snap.RebuildReason)
	}
	fields = append(fields, ev.logFields()...)
	if errKind := classifyDagRunError(status, cancelled, pausing, errMsg); errKind != "" {
		fields = append(fields, "error_kind", errKind)
	}
	s.logger.Info("dag run finished", fields...)
}
