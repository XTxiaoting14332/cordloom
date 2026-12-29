package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// TestContextRetryClassifierBoundaries pins the tightened classifier: only
// explicit request-context rejections may be replayed. Output-parameter
// limits, rate limits, auth failures, cancellations, timeouts, outcome-unknown
// errors and bare "maximum/token/limit" wording must all be rejected.
func TestContextRetryClassifierBoundaries(t *testing.T) {
	safe := []string{
		"openai HTTP 400: maximum context length exceeded",
		"prompt is too long: 300000 tokens > 128000 maximum",
		"request entity too large",
		"Error 413: request too large",
		"anthropic: prompt_too_long",
		"context_length_exceeded",
		"The input token count (213462) exceeds the maximum number of tokens allowed (1048576)",
		"request_too_large",
		"Your request exceeded model token limit",
	}
	for _, s := range safe {
		if !contextLimitRetrySafe(errors.New(s)) {
			t.Fatalf("expected safe: %s", s)
		}
	}

	unsafe := []error{
		// ambiguous fragments that must not trigger a replay on their own
		errors.New("exceeds the maximum"),
		errors.New("exceeds the model"),
		errors.New("token limit"),
		errors.New("too many tokens"),
		errors.New("the response exceeds the maximum output length"),
		// generic request-size wording that does not name the context window
		errors.New("the request exceeds the allowed size"),
		errors.New("your request exceeds the maximum allowed payload size"),
		// output / generation parameter limits
		errors.New("openai HTTP 400: max_tokens is too large"),
		errors.New("max_completion_tokens exceeds the allowed maximum"),
		errors.New("output length limit exceeded for this model"),
		// rate limits and throttling
		errors.New("openai HTTP 429: rate limit exceeded"),
		errors.New("Rate limit reached for gpt-4 on tokens per min (TPM)"),
		errors.New("too many requests, slow down"),
		errors.New("resource exhausted: quota exceeded"),
		// auth failures
		errors.New("authentication failed"),
		errors.New("HTTP 401 unauthorized: invalid api key"),
		runtime.ErrAuthRequired,
		// cancellations and timeouts
		errors.New("context canceled"),
		errors.New("dial tcp: i/o timeout"),
		context.DeadlineExceeded,
		// outcome unknown — the prompt may already have run
		runtime.ErrOutcomeUnknown,
		node.ErrTurnOutcomeUnknown,
		// explicit context rejection after tool activity must not replay
		&sideEffectTurnError{err: errors.New("maximum context length exceeded")},
	}
	for _, err := range unsafe {
		if contextLimitRetrySafe(err) {
			t.Fatalf("expected unsafe: %v", err)
		}
	}
}

// TestContextLimitRetriesAtMostOnce verifies that two consecutive explicit
// context-limit rejections produce exactly one safe retry: the retried turn
// rebuilds the session once, and a second failure stops the chain instead of
// looping.
func TestContextLimitRetriesAtMostOnce(t *testing.T) {
	ctx := context.Background()
	var calls int32
	rt := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		atomic.AddInt32(&calls, 1)
		return "", errors.New("openai HTTP 400: maximum context length exceeded")
	})
	st, sched, _ := setupContextLayerTest(t, rt)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务", "m-r0"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("expected initial turn + exactly one retry (2 calls), got %d", got)
	}
	ensured, _, _, _ := rt.snapshot()
	if ensured != 2 {
		t.Fatalf("expected session rebuild on retry, ensured=%d", ensured)
	}
	runs, err := st.ListRuns(ctx, "th-1", 10)
	if err != nil {
		t.Fatal(err)
	}
	var sawLimit bool
	for _, r := range runs {
		if r.IsRepair || r.Metrics == nil {
			continue
		}
		if r.Metrics.RebuildReason == "context_limit" {
			sawLimit = true
		}
	}
	if !sawLimit {
		t.Fatal("expected context_limit rebuild metrics on the retried turn")
	}
}

// TestContextLimitAfterToolEventNotReplayed verifies that a context-limit
// error arriving after the runtime already emitted tool activity is never
// replayed: side effects may have run, so the turn fails closed.
func TestContextLimitAfterToolEventNotReplayed(t *testing.T) {
	ctx := context.Background()
	var calls int32
	rt := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, onEvent func(runtime.Event)) (string, error) {
		atomic.AddInt32(&calls, 1)
		if onEvent != nil {
			onEvent(runtime.Event{Kind: "tool", Text: "executing side effect"})
		}
		return "", errors.New("maximum context length exceeded")
	})
	_, sched, _ := setupContextLayerTest(t, rt)

	if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务", "m-t0"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("context-limit error after tool activity must not be replayed, got %d calls", got)
	}
}

// TestAmbiguousLimitErrorNotRetried is the scheduling-level counterpart of
// the tightened classifier: an error that merely mentions "maximum"/"token"
// without naming the request context must fail the turn without any retry.
func TestAmbiguousLimitErrorNotRetried(t *testing.T) {
	for _, msg := range []string{
		"the response exceeds the maximum",
		"token limit reached for output",
		"openai HTTP 429: rate limit exceeded",
	} {
		t.Run(msg, func(t *testing.T) {
			ctx := context.Background()
			var calls int32
			rt := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
				atomic.AddInt32(&calls, 1)
				return "", errors.New(msg)
			})
			_, sched, _ := setupContextLayerTest(t, rt)

			if err := sched.HandleHumanMessage(ctx, "th-1", "@执行者 任务", fmt.Sprintf("m-%d", time.Now().UnixNano())); err != nil {
				t.Fatal(err)
			}
			waitIdle(t, sched, "th-1")

			if got := atomic.LoadInt32(&calls); got != 1 {
				t.Fatalf("non-context-limit error must not be replayed, got %d calls", got)
			}
		})
	}
}
