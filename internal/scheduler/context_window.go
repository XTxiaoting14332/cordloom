package scheduler

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"cordloom/internal/prompt"
	"cordloom/internal/runtime"
)

const (
	defaultSessionContextBudgetChars = 120000
	// contextBudgetEstimateReserveRunes is the conservative reserve added to
	// the formatted unseen-history estimate when deciding whether the next
	// incremental turn would cross session_context_budget_chars. It covers
	// identity/actions, dynamic memory/batch injections, handoff notes and
	// prompt scaffolding that are assembled after the history estimate.
	contextBudgetEstimateReserveRunes = 8192
)

// effectiveSessionContextBudget returns the cumulative per-(agent, thread)
// context budget in runes. The estimate is rune-based: ContextChars sums the
// rune count of every complete prompt payload delivered to the runtime
// session (turn prompt including identity/dynamic prefix; rebuild turns also
// count the system prompt once). A value of 0 disables proactive rebuilds.
func (s *Scheduler) effectiveSessionContextBudget(ctx context.Context) int {
	val, ok := s.store.GetSetting(ctx, "session_context_budget_chars")
	if !ok {
		return defaultSessionContextBudgetChars
	}
	n, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil {
		return defaultSessionContextBudgetChars
	}
	if n < 0 {
		return 0
	}
	return n
}

func (s *Scheduler) effectiveRebuildHistoryChars(ctx context.Context) int {
	val, ok := s.store.GetSetting(ctx, "session_rebuild_history_chars")
	if !ok {
		return prompt.DefaultRebuildHistoryRunes
	}
	n, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil || n <= 0 {
		return prompt.DefaultRebuildHistoryRunes
	}
	return n
}

func (s *Scheduler) effectiveRebuildHistoryMsgs(ctx context.Context) int {
	val, ok := s.store.GetSetting(ctx, "session_rebuild_history_msgs")
	if !ok {
		return prompt.DefaultRebuildHistoryMaxMsgs
	}
	n, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil || n <= 0 {
		return prompt.DefaultRebuildHistoryMaxMsgs
	}
	return n
}

func (s *Scheduler) effectiveRebuildHistoryScan(ctx context.Context, maxMsgs int) int {
	def := 200
	if maxMsgs*2 > def {
		def = maxMsgs * 2
	}
	val, ok := s.store.GetSetting(ctx, "session_rebuild_history_scan_msgs")
	if !ok {
		return def
	}
	n, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil || n <= 0 {
		return def
	}
	if n < maxMsgs {
		n = maxMsgs
	}
	return n
}

// sideEffectTurnError marks a failed turn that emitted tool activity before
// the error. Context-limit retries are only safe when the runtime rejected the
// prompt before any tool side effect could have run.
type sideEffectTurnError struct {
	err error
}

func (e *sideEffectTurnError) Error() string { return e.err.Error() }
func (e *sideEffectTurnError) Unwrap() error { return e.err }

func hasTurnSideEffect(err error) bool {
	var se *sideEffectTurnError
	return errors.As(err, &se)
}

// isContextLimitError reports explicit provider/runtime context-window
// rejections. It deliberately excludes cancellation, timeouts, auth failures
// and outcome-unknown errors, and requires request-size wording rather than a
// bare "context" match so ordinary errors are never replayed.
func isContextLimitError(err error) bool {
	if err == nil || ctxErrLike(err) {
		return false
	}
	if errors.Is(err, runtime.ErrAuthRequired) || isOutcomeUnknown(err) {
		return false
	}
	msg := strings.ToLower(err.Error())
	if strings.Contains(msg, "deadline") || strings.Contains(msg, "canceled") || strings.Contains(msg, "cancelled") {
		return false
	}
	patterns := []string{
		"context length",
		"context_length",
		"maximum context",
		"max context",
		"context window",
		"context size",
		"prompt is too long",
		"prompt too long",
		"request too large",
		"request entity too large",
		"input too long",
		"too many tokens",
		"token limit",
		"exceeds the maximum",
		"exceeds the model",
		"http 413",
		"status 413",
		" 413:",
	}
	for _, p := range patterns {
		if strings.Contains(msg, p) {
			return true
		}
	}
	return false
}

func ctxErrLike(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// contextLimitRetrySafe is true only for an explicit context-window rejection
// observed before any tool side effect. Unknown outcomes, cancellations,
// auth errors and ordinary failures must never be replayed automatically.
func contextLimitRetrySafe(err error) bool {
	return isContextLimitError(err) && !hasTurnSideEffect(err)
}
