package node

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/runtime"
)

// verdictSink collects RunTurnVerdict deliveries from the read loop. The
// callback fires synchronously before RunTurn returns, so a verdict
// observed after RunTurn returns was necessarily delivered beforehand.
type verdictSink struct {
	mu sync.Mutex
	vs []RunTurnVerdict
}

func (s *verdictSink) fn() func(RunTurnVerdict) {
	return func(v RunTurnVerdict) {
		s.mu.Lock()
		s.vs = append(s.vs, v)
		s.mu.Unlock()
	}
}

func (s *verdictSink) all() []RunTurnVerdict {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]RunTurnVerdict(nil), s.vs...)
}

// waitVerdict blocks until at least one verdict was delivered.
func (s *verdictSink) waitVerdict(t *testing.T, what string) RunTurnVerdict {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if vs := s.all(); len(vs) > 0 {
			return vs[0]
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
	return RunTurnVerdict{}
}

// verdictCtx installs a verdict sink and an optional turn meta run id.
func verdictCtx(sink *verdictSink, runID string) context.Context {
	ctx := WithRunTurnVerdict(context.Background(), sink.fn())
	if runID != "" {
		ctx = runtime.WithTurnMeta(ctx, runtime.TurnMeta{RunID: runID})
	}
	return ctx
}

// A worker's explicit error_code=outcome_unknown reply produces a verdict
// carrying the structured fields — conn generation, request id, run id,
// error code and text — before RunTurn returns, and OutcomeUnknown
// recognises it. auth_required, a plain business error quoting the same
// outcome-unknown wording, and a clean reply each produce their own
// verdict shape without false positives.
func TestRunTurnVerdictOnWorkerReplies(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	stop := startResponseHookWorker(t, wsURL, "node-rv", map[string]runtime.Runtime{
		"unknown": &stubTurnRuntime{err: fmt.Errorf("%w: proc died mid-turn", runtime.ErrOutcomeUnknown)},
		"auth":    &stubTurnRuntime{err: runtime.ErrAuthRequired},
		"plain":   &stubTurnRuntime{err: errors.New("turn outcome unknown: prompt may have been delivered")},
		"ok":      &fastRuntime{reply: "done-reply"},
	})
	defer stop()
	rn := waitNodeOnline(t, mgr, "node-rv", nil)

	cases := []struct {
		name      string
		rt        string
		runID     string
		wantCode  string
		wantErrIs []error
		wantReply string
		check     func(t *testing.T, v RunTurnVerdict)
	}{
		{
			name:     "worker outcome_unknown",
			rt:       "unknown",
			runID:    "run-unknown",
			wantCode: errCodeOutcomeUnknown,
			wantErrIs: []error{
				ErrTurnOutcomeUnknown,
			},
			check: func(t *testing.T, v RunTurnVerdict) {
				if !v.OutcomeUnknown() {
					t.Fatal("OutcomeUnknown() false for error_code=outcome_unknown")
				}
				if !strings.Contains(v.Error, "proc died mid-turn") {
					t.Fatalf("verdict lost the worker error text: %q", v.Error)
				}
			},
		},
		{
			name:     "auth required",
			rt:       "auth",
			runID:    "run-auth",
			wantCode: errCodeAuthRequired,
			wantErrIs: []error{
				runtime.ErrAuthRequired,
			},
			check: func(t *testing.T, v RunTurnVerdict) {
				if v.OutcomeUnknown() {
					t.Fatal("OutcomeUnknown() true for auth_required")
				}
			},
		},
		{
			// Same wording a real outcome_unknown carries, but no
			// structured error_code — a plain business error must not
			// be mistaken for the worker's attestation.
			name:     "plain error same text",
			rt:       "plain",
			runID:    "run-plain",
			wantCode: "",
			check: func(t *testing.T, v RunTurnVerdict) {
				if v.OutcomeUnknown() {
					t.Fatal("OutcomeUnknown() true for a plain error with matching text")
				}
				if !strings.Contains(v.Error, "outcome unknown") {
					t.Fatalf("verdict lost the error text: %q", v.Error)
				}
			},
		},
		{
			name:      "clean reply",
			rt:        "ok",
			runID:     "run-ok",
			wantCode:  "",
			wantReply: "done-reply",
			check: func(t *testing.T, v RunTurnVerdict) {
				if !v.HasPayload {
					t.Fatal("clean reply verdict missing payload flag")
				}
				if v.ErrorCode != "" || v.Error != "" {
					t.Fatalf("clean reply verdict carries error fields: %+v", v)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rt := remoteTurnRuntime(t, mgr, "node-rv", tc.rt)
			sink := &verdictSink{}
			reply, err := rt.RunTurn(verdictCtx(sink, tc.runID), "sess-1", "hi", nil)
			if tc.wantReply != "" {
				if err != nil {
					t.Fatalf("RunTurn failed: %v", err)
				}
				if reply != tc.wantReply {
					t.Fatalf("unexpected reply %q", reply)
				}
			} else if err == nil {
				t.Fatal("expected RunTurn error")
			} else {
				for _, want := range tc.wantErrIs {
					if !errors.Is(err, want) {
						t.Fatalf("error %v does not wrap %v", err, want)
					}
				}
				// The plain-error case must NOT look like a turn
				// outcome_unknown to callers either.
				if tc.name == "plain error same text" &&
					(errors.Is(err, ErrTurnOutcomeUnknown) || errors.Is(err, runtime.ErrOutcomeUnknown)) {
					t.Fatalf("plain error was misclassified as outcome unknown: %v", err)
				}
			}

			// The verdict must already be recorded — the callback ran
			// before the response was delivered, hence before return.
			vs := sink.all()
			if len(vs) != 1 {
				t.Fatalf("got %d verdicts, want exactly 1", len(vs))
			}
			v := vs[0]
			if v.ConnID != rn.connID {
				t.Fatalf("verdict conn_id %q, want %q", v.ConnID, rn.connID)
			}
			if !strings.HasPrefix(v.RequestID, rn.connID+"-req-") {
				t.Fatalf("verdict request id %q not bound to conn %q", v.RequestID, rn.connID)
			}
			if v.RunID != tc.runID {
				t.Fatalf("verdict run_id %q, want %q", v.RunID, tc.runID)
			}
			if v.ErrorCode != tc.wantCode {
				t.Fatalf("verdict error_code %q, want %q", v.ErrorCode, tc.wantCode)
			}
			if v.AtUnix <= 0 {
				t.Fatal("verdict missing receipt timestamp")
			}
			tc.check(t, v)
		})
	}
}

// The verdict is matched by conn generation and request id: responses
// with a foreign conn_id, an unrelated request id, or belonging to a
// different RPC never produce one — only the exact run_turn reply does,
// exactly once.
func TestRunTurnVerdictMatchesConnAndRequest(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialManualWorker(t, wsURL, "tok", "node-rv")
	defer peer.close()
	rn := waitNodeOnline(t, mgr, "node-rv", nil)
	rt := remoteTurnRuntime(t, mgr, "node-rv", "mock")

	sink := &verdictSink{}
	resCh := make(chan error, 1)
	go func() {
		_, err := rt.RunTurn(verdictCtx(sink, "run-match"), "sess-1", "hi", nil)
		resCh <- err
	}()

	req := peer.waitRequest(t, methodRuntimeRunTurn, 0)

	// A response stamped with a foreign conn generation is dropped.
	peer.writeRaw(Envelope{Type: msgTypeResp, ID: req.ID, ConnID: "conn-bogus",
		ErrorCode: errCodeOutcomeUnknown, Error: "stale"})
	// A response on the right conn but an unrelated request id is dropped.
	peer.send(Envelope{Type: msgTypeResp, ID: "conn-1-req-999999",
		ErrorCode: errCodeOutcomeUnknown, Error: "wrong id"})
	time.Sleep(300 * time.Millisecond)
	if got := len(sink.all()); got != 0 {
		t.Fatalf("verdict fired %d times for non-matching responses, want 0", got)
	}

	// A different RPC answered on the same connection must not count
	// either — the verdict binds to THIS request id only.
	var ctrlOut struct{}
	ctrlErrCh := make(chan error, 1)
	go func() {
		ctrlErrCh <- rn.call(context.Background(), methodWorkspaceInspect,
			inspectReq{RepoPath: "/tmp/x"}, &ctrlOut)
	}()
	ctrlReq := peer.waitRequest(t, methodWorkspaceInspect, 0)
	peer.send(Envelope{Type: msgTypeResp, ID: ctrlReq.ID})
	select {
	case err := <-ctrlErrCh:
		if err != nil {
			t.Fatalf("control call failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("control call did not return")
	}
	if got := len(sink.all()); got != 0 {
		t.Fatalf("verdict fired for another RPC's response (%d)", got)
	}

	// The matching reply — here the worker's explicit outcome_unknown —
	// is genuine receipt evidence.
	peer.send(Envelope{Type: msgTypeResp, ID: req.ID,
		ErrorCode: errCodeOutcomeUnknown, Error: "proc died mid-turn"})
	select {
	case err := <-resCh:
		if !errors.Is(err, ErrTurnOutcomeUnknown) {
			t.Fatalf("expected ErrTurnOutcomeUnknown chain, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after matching response")
	}

	v := sink.waitVerdict(t, "run_turn verdict")
	if v.ConnID != peer.connID || v.ConnID != rn.connID {
		t.Fatalf("verdict conn_id %q, want %q", v.ConnID, peer.connID)
	}
	if v.RequestID != req.ID {
		t.Fatalf("verdict request id %q, want %q", v.RequestID, req.ID)
	}
	if v.RunID != "run-match" {
		t.Fatalf("verdict run_id %q, want %q", v.RunID, "run-match")
	}
	if !v.OutcomeUnknown() || v.ErrorCode != errCodeOutcomeUnknown || v.Error != "proc died mid-turn" {
		t.Fatalf("unexpected verdict: %+v", v)
	}
	if v.HasPayload {
		t.Fatal("error verdict unexpectedly reports a payload")
	}

	// A duplicate response for the same request id cannot fire again.
	peer.send(Envelope{Type: msgTypeResp, ID: req.ID,
		ErrorCode: errCodeOutcomeUnknown, Error: "dup"})
	time.Sleep(300 * time.Millisecond)
	if got := len(sink.all()); got != 1 {
		t.Fatalf("verdict fired %d times after duplicate response, want 1", got)
	}
}

// A disconnect with no reply produces no verdict: the turn's
// ErrTurnOutcomeUnknown comes from the in-flight disconnect path, not
// from any worker attestation.
func TestRunTurnVerdictSilentOnDisconnect(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	gate := newGateRuntime("never")
	stop := startResponseHookWorker(t, wsURL, "node-rv", map[string]runtime.Runtime{
		"gate": gate,
	})
	defer func() { stop(); gate.unblock() }()
	rn := waitNodeOnline(t, mgr, "node-rv", nil)
	rt := remoteTurnRuntime(t, mgr, "node-rv", "gate")

	sink := &verdictSink{}
	resCh := make(chan error, 1)
	go func() {
		_, err := rt.RunTurn(verdictCtx(sink, "run-disc"), "sess-1", "slow", nil)
		resCh <- err
	}()
	select {
	case <-gate.started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never started the turn")
	}

	rn.close()
	select {
	case err := <-resCh:
		if !errors.Is(err, ErrTurnOutcomeUnknown) {
			t.Fatalf("expected ErrTurnOutcomeUnknown, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after disconnect")
	}
	time.Sleep(300 * time.Millisecond)
	if got := len(sink.all()); got != 0 {
		t.Fatalf("verdict fired %d times without a worker response", got)
	}
}

// A reply landing after the caller cancelled finds no registered verdict
// hook — the call already ended, so even an outcome_unknown-coded late
// reply stays silent.
func TestRunTurnVerdictSilentOnLateReplyAfterCancel(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialManualWorker(t, wsURL, "tok", "node-rv")
	defer peer.close()
	rn := waitNodeOnline(t, mgr, "node-rv", nil)
	rt := remoteTurnRuntime(t, mgr, "node-rv", "mock")

	sink := &verdictSink{}
	turnCtx, cancelTurn := context.WithCancel(verdictCtx(sink, "run-late"))
	resCh := make(chan error, 1)
	go func() {
		_, err := rt.RunTurn(turnCtx, "sess-1", "hi", nil)
		resCh <- err
	}()

	req := peer.waitRequest(t, methodRuntimeRunTurn, 0)

	// Cancelling relays runtime.cancel on a fresh context; answer it so
	// the cancelled call returns promptly.
	cancelTurn()
	cancelReq := peer.waitRequest(t, methodRuntimeCancel, 0)
	peer.send(Envelope{Type: msgTypeResp, ID: cancelReq.ID})

	select {
	case err := <-resCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after cancel")
	}

	// Only NOW does the worker's reply arrive — too late to count, even
	// though it carries the outcome_unknown code.
	peer.send(Envelope{Type: msgTypeResp, ID: req.ID,
		ErrorCode: errCodeOutcomeUnknown, Error: "late reply"})

	// A control request answered behind the late reply on the same
	// ordered connection proves the read loop already consumed that
	// frame before the assertion runs.
	var ctrlOut runTurnResp
	ctrlErrCh := make(chan error, 1)
	go func() {
		ctrlErrCh <- rn.call(context.Background(), methodRuntimeRunTurn, runTurnReq{
			Runtime: "mock", SessionID: "sess-1", RunID: "run-control",
		}, &ctrlOut)
	}()
	ctrlReq := peer.waitRequest(t, methodRuntimeRunTurn, 1)
	peer.send(Envelope{Type: msgTypeResp, ID: ctrlReq.ID})
	select {
	case err := <-ctrlErrCh:
		if err != nil {
			t.Fatalf("control call failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("control call did not return")
	}

	if got := len(sink.all()); got != 0 {
		t.Fatalf("verdict fired %d times for a post-cancel reply, want 0", got)
	}
}

// The verdict is captured at the same linearization point as the
// pending/hook dequeue, and a matched reply is owed to its caller even
// across close(): while the verdict callback is still running, closing
// the connection must NOT turn the reply into a "no response"
// disconnect — RunTurn waits for the in-flight delivery and then
// surfaces the genuine decoded response.
func TestRunTurnVerdictSurvivesConcurrentClose(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialManualWorker(t, wsURL, "tok", "node-rv")
	defer peer.close()
	rn := waitNodeOnline(t, mgr, "node-rv", nil)
	rt := remoteTurnRuntime(t, mgr, "node-rv", "mock")

	verdictEntered := make(chan struct{})
	releaseVerdict := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseVerdict) }) }
	defer release()

	var fired atomic.Int32
	var got atomic.Value
	hook := func(v RunTurnVerdict) {
		got.Store(v)
		close(verdictEntered)
		<-releaseVerdict
		fired.Add(1)
	}

	ctx := runtime.WithTurnMeta(WithRunTurnVerdict(context.Background(), hook),
		runtime.TurnMeta{RunID: "run-close-race"})
	resCh := make(chan error, 1)
	go func() {
		_, err := rt.RunTurn(ctx, "sess-1", "hi", nil)
		resCh <- err
	}()

	req := peer.waitRequest(t, methodRuntimeRunTurn, 0)
	peer.send(Envelope{Type: msgTypeResp, ID: req.ID,
		ErrorCode: errCodeOutcomeUnknown, Error: "proc died mid-turn"})

	// The read loop has dequeued the response and is inside the verdict
	// callback: receipt is already proven even though the reply has not
	// been delivered to the caller yet.
	select {
	case <-verdictEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("verdict callback was not invoked for the matching response")
	}

	// Closing the connection while the verdict callback is still
	// running must not surface a no-response disconnect: the reply was
	// already matched, so RunTurn owes its caller the genuine response
	// once the hooks finish. It has to keep waiting.
	rn.close()
	select {
	case err := <-resCh:
		t.Fatalf("RunTurn returned %v while the matched response was still mid-delivery", err)
	case <-time.After(300 * time.Millisecond):
	}

	// Releasing the callback lets the delivery complete: RunTurn now
	// decodes the actual worker reply — the outcome_unknown error —
	// not an in-flight disconnect.
	release()
	select {
	case err := <-resCh:
		var disc *InFlightDisconnectError
		if errors.As(err, &disc) {
			t.Fatalf("matched response was misreported as a disconnect: %v", err)
		}
		if !errors.Is(err, ErrTurnOutcomeUnknown) {
			t.Fatalf("expected ErrTurnOutcomeUnknown chain, got %v", err)
		}
		if !strings.Contains(err.Error(), "proc died mid-turn") {
			t.Fatalf("RunTurn lost the worker's error text: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after the verdict completed")
	}
	waitForHook(t, "blocked verdict to finish", func() bool { return fired.Load() == 1 })

	v, ok := got.Load().(RunTurnVerdict)
	if !ok {
		t.Fatal("verdict was not recorded")
	}
	if v.ConnID != rn.connID || v.RequestID != req.ID || v.RunID != "run-close-race" {
		t.Fatalf("verdict identity mismatch: %+v", v)
	}
	if !v.OutcomeUnknown() || v.ErrorCode != errCodeOutcomeUnknown {
		t.Fatalf("verdict lost the outcome_unknown attestation: %+v", v)
	}
}

// WithRunTurnVerdict composes with the legacy WithRunTurnResponse
// notification: both fire exactly once for the same genuine reply.
func TestRunTurnVerdictComposesWithReceiptHook(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialManualWorker(t, wsURL, "tok", "node-rv")
	defer peer.close()
	waitNodeOnline(t, mgr, "node-rv", nil)
	rt := remoteTurnRuntime(t, mgr, "node-rv", "mock")

	sink := &verdictSink{}
	var receiptFired atomic.Int32
	ctx := WithRunTurnResponse(verdictCtx(sink, "run-both"), func() { receiptFired.Add(1) })

	resCh := make(chan error, 1)
	go func() {
		_, err := rt.RunTurn(ctx, "sess-1", "hi", nil)
		resCh <- err
	}()
	req := peer.waitRequest(t, methodRuntimeRunTurn, 0)
	peer.send(Envelope{Type: msgTypeResp, ID: req.ID, Payload: mustMarshal(runTurnResp{Reply: "ok"})})

	select {
	case err := <-resCh:
		if err != nil {
			t.Fatalf("RunTurn failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return")
	}
	if got := receiptFired.Load(); got != 1 {
		t.Fatalf("receipt hook fired %d times, want 1", got)
	}
	if got := len(sink.all()); got != 1 {
		t.Fatalf("verdict fired %d times, want 1", got)
	}
	v := sink.all()[0]
	if v.RunID != "run-both" || !v.HasPayload || v.ErrorCode != "" {
		t.Fatalf("unexpected verdict: %+v", v)
	}
}

// A send that fails before any byte reaches the worker registers and then
// drops the verdict hook: nothing was delivered, so nothing can be
// received.
func TestRunTurnVerdictSilentOnSendFailure(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialFakeWorker(t, wsURL, "tok", "node-rv")
	defer peer.close()
	rn := waitNodeOnline(t, mgr, "node-rv", nil)
	rt := remoteTurnRuntime(t, mgr, "node-rv", "mock")

	// Kill the socket so the run_turn write fails after the hook was
	// registered; no response can ever arrive for it.
	_ = rn.conn.Close()

	sink := &verdictSink{}
	_, err := rt.RunTurn(verdictCtx(sink, "run-sendfail"), "sess-1", "hi", nil)
	if err == nil {
		t.Fatal("expected RunTurn to fail on closed connection")
	}
	time.Sleep(300 * time.Millisecond)
	if got := len(sink.all()); got != 0 {
		t.Fatalf("verdict fired %d times on send failure", got)
	}
}
