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

// contextLimitPatterns are the request-side rejections that prove the
// provider refused the prompt because the input context exceeded the model
// window. Every entry names the request/input size explicitly; bare "limit",
// "maximum" or "token" wording is deliberately absent so output-parameter
// limits, rate limits and unrelated failures can never match.
var contextLimitPatterns = []string{
	"context length",
	"context_length",
	"context window",
	"context size",
	"context limit",
	"maximum context",
	"max context",
	"prompt is too long",
	"prompt too long",
	"prompt_too_long",
	"input is too long",
	"input too long",
	"input token count",
	"token count exceeds",
	"model token limit",
	"maximum allowed tokens",
	"request too large",
	"request_too_large",
	"request entity too large",
	"request exceeds the",
	"http 413",
	"status 413",
	"status code 413",
	" 413:",
}

// nonContextLimitMarkers veto the context-limit classification even when a
// request-size pattern is present. They cover the failure classes that must
// never be replayed as a context rebuild: output/generation parameter limits,
// rate limits and throttling, auth failures, cancellations and timeouts.
var nonContextLimitMarkers = []string{
	// cancellations and timeouts
	"deadline", "canceled", "cancelled", "timeout", "timed out",
	// auth and permission failures
	"unauthorized", "forbidden", "authentication", "api key", "apikey",
	"credential", "login required", "http 401", "http 403",
	"status 401", "status 403",
	// rate limits, throttling and quota exhaustion
	"rate limit", "rate_limit", "ratelimit", "too many requests",
	"tokens per min", "requests per min", "resource exhausted",
	"throttl", "quota", " 429", "http 429", "status 429",
	// output / generation parameter limits — not the request context
	"max_tokens", "max_completion_tokens", "max output",
	"output token", "output length", "response length",
}

// isContextLimitError reports explicit provider/runtime rejections of an
// over-large request context. It excludes cancellations, timeouts, auth
// failures, rate limits, output-parameter limits and outcome-unknown errors,
// and requires request-size wording rather than a bare "context" or "limit"
// match so ordinary errors are never replayed.
func isContextLimitError(err error) bool {
	if err == nil || ctxErrLike(err) {
		return false
	}
	if errors.Is(err, runtime.ErrAuthRequired) || isOutcomeUnknown(err) {
		return false
	}
	msg := strings.ToLower(err.Error())
	for _, p := range nonContextLimitMarkers {
		if strings.Contains(msg, p) {
			return false
		}
	}
	for _, p := range contextLimitPatterns {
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
