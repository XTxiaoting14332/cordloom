package node

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/runtime"
)

// verdictTurnCtx installs a blocking verdict hook plus turn meta on a
// context derived from ctx with the given timeout, returning the context
// and cancel func.
func verdictTurnCtx(ctx context.Context, hook func(RunTurnVerdict), runID string, timeout time.Duration) (context.Context, context.CancelFunc) {
	base := runtime.WithTurnMeta(WithRunTurnVerdict(ctx, hook), runtime.TurnMeta{RunID: runID})
	return context.WithTimeout(base, timeout)
}

// A turn timeout landing while a matched response is still mid-delivery
// (verdict hook blocked) must NOT preempt the structured reply: the
// caller keeps waiting for the in-flight delivery and RunTurn surfaces
// the worker's outcome_unknown attestation — never a plain
// deadline/cancel error.
func TestRunTurnVerdictMatchedTimeoutKeepsStructuredError(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialManualWorker(t, wsURL, "tok", "node-mt")
	defer peer.close()
	waitNodeOnline(t, mgr, "node-mt", nil)
	rt := remoteTurnRuntime(t, mgr, "node-mt", "mock")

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

	turnCtx, turnCancel := verdictTurnCtx(context.Background(), hook, "run-mt", 300*time.Millisecond)
	defer turnCancel()

	resCh := make(chan error, 1)
	go func() {
		_, err := rt.RunTurn(turnCtx, "sess-1", "hi", nil)
		resCh <- err
	}()

	req := peer.waitRequest(t, methodRuntimeRunTurn, 0)
	peer.send(Envelope{Type: msgTypeResp, ID: req.ID,
		ErrorCode: errCodeOutcomeUnknown, Error: "proc died mid-turn"})

	// The read loop dequeued the reply and is inside the blocked verdict
	// callback: receipt is proven, delivery still in flight.
	select {
	case <-verdictEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("verdict callback was not invoked for the matching response")
	}

	// Let the turn deadline fire while the verdict is still parked.
	deadline := time.Now().Add(2 * time.Second)
	for turnCtx.Err() == nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if turnCtx.Err() == nil {
		t.Fatal("turn context never timed out")
	}

	// The timeout must not preempt the matched delivery: RunTurn has to
	// keep waiting for the in-flight hooks instead of returning
	// context.DeadlineExceeded.
	select {
	case err := <-resCh:
		t.Fatalf("RunTurn returned %v while the matched response was still mid-delivery", err)
	case <-time.After(300 * time.Millisecond):
	}

	// Release the verdict: the delivery completes and RunTurn surfaces
	// the genuine worker reply. ctx.Err() != nil makes RunTurn relay
	// runtime.cancel on a fresh context — answer it so the call returns
	// promptly.
	release()
	cancelReq := peer.waitRequest(t, methodRuntimeCancel, 0)
	peer.send(Envelope{Type: msgTypeResp, ID: cancelReq.ID})

	select {
	case err := <-resCh:
		var disc *InFlightDisconnectError
		if errors.As(err, &disc) {
			t.Fatalf("matched response was misreported as a disconnect: %v", err)
		}
		if !errors.Is(err, ErrTurnOutcomeUnknown) {
			t.Fatalf("expected ErrTurnOutcomeUnknown chain, got %v", err)
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			t.Fatalf("turn timeout replaced the matched outcome_unknown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after the verdict completed")
	}
	waitForHook(t, "blocked verdict to finish", func() bool { return fired.Load() == 1 })

	v, ok := got.Load().(RunTurnVerdict)
	if !ok {
		t.Fatal("verdict was not recorded")
	}
	if v.RequestID != req.ID || !v.OutcomeUnknown() || v.ErrorCode != errCodeOutcomeUnknown {
		t.Fatalf("verdict lost the matched attestation: %+v", v)
	}
}

// Same matched-response guarantee across a connection close AND a turn
// timeout: closing the conn and letting the deadline fire while the
// verdict is parked must still deliver the structured reply once the
// hooks finish — not a no-response disconnect, not ctx.Err().
func TestRunTurnVerdictMatchedCloseAndTimeoutKeepsStructuredError(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialManualWorker(t, wsURL, "tok", "node-mt")
	defer peer.close()
	rn := waitNodeOnline(t, mgr, "node-mt", nil)
	rt := remoteTurnRuntime(t, mgr, "node-mt", "mock")

	verdictEntered := make(chan struct{})
	releaseVerdict := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseVerdict) }) }
	defer release()

	var fired atomic.Int32
	hook := func(v RunTurnVerdict) {
		close(verdictEntered)
		<-releaseVerdict
		fired.Add(1)
	}

	turnCtx, turnCancel := verdictTurnCtx(context.Background(), hook, "run-mct", 300*time.Millisecond)
	defer turnCancel()

	resCh := make(chan error, 1)
	go func() {
		_, err := rt.RunTurn(turnCtx, "sess-1", "hi", nil)
		resCh <- err
	}()

	req := peer.waitRequest(t, methodRuntimeRunTurn, 0)
	peer.send(Envelope{Type: msgTypeResp, ID: req.ID,
		ErrorCode: errCodeOutcomeUnknown, Error: "proc died mid-turn"})

	select {
	case <-verdictEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("verdict callback was not invoked for the matching response")
	}

	// Retire the connection AND let the turn deadline fire while the
	// verdict is still parked.
	rn.close()
	deadline := time.Now().Add(2 * time.Second)
	for turnCtx.Err() == nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if turnCtx.Err() == nil {
		t.Fatal("turn context never timed out")
	}

	// Neither the close nor the timeout may preempt the matched reply.
	select {
	case err := <-resCh:
		t.Fatalf("RunTurn returned %v while the matched response was still mid-delivery", err)
	case <-time.After(300 * time.Millisecond):
	}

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
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			t.Fatalf("turn timeout replaced the matched outcome_unknown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after the verdict completed")
	}
	waitForHook(t, "blocked verdict to finish", func() bool { return fired.Load() == 1 })
}

// The match/cancel boundary at the call layer: when the caller's
// context ends BEFORE the read loop dequeues the response, the call
// returns ctx.Err() promptly, the pending/hook entries are removed, and
// a late outcome_unknown reply finds nothing registered — no verdict,
// no receipt, clean maps.
func TestCallWithResponseHookCancelBeforeMatchStaysSilent(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialManualWorker(t, wsURL, "tok", "node-mt")
	defer peer.close()
	rn := waitNodeOnline(t, mgr, "node-mt", nil)

	var verdicts atomic.Int32
	var receipts atomic.Int32
	hooks := responseHooks{
		receipt: func() { receipts.Add(1) },
		verdict: func(RunTurnVerdict) { verdicts.Add(1) },
	}

	ctx, cancel := context.WithCancel(context.Background())
	resCh := make(chan error, 1)
	var out runTurnResp
	go func() {
		resCh <- rn.callWithResponseHook(ctx, methodRuntimeRunTurn, runTurnReq{
			Runtime: "mock", SessionID: "sess-1", RunID: "run-cbm",
		}, &out, hooks)
	}()

	// The request is on the wire but no response has been sent yet.
	req := peer.waitRequest(t, methodRuntimeRunTurn, 0)

	// Cancel completes first: the call must return ctx.Err() promptly —
	// it must not wait for a response that may never come.
	cancel()
	select {
	case err := <-resCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("call did not return after cancel")
	}

	// The worker's late reply — even carrying outcome_unknown — arrives
	// after the call ended: it must not fire either callback.
	peer.send(Envelope{Type: msgTypeResp, ID: req.ID,
		ErrorCode: errCodeOutcomeUnknown, Error: "late reply"})

	// A control request answered behind the late reply on the same
	// ordered connection proves the read loop already consumed that
	// frame before the assertions run.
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

	if verdicts.Load() != 0 || receipts.Load() != 0 {
		t.Fatalf("hooks fired for a post-cancel reply: verdicts=%d receipts=%d",
			verdicts.Load(), receipts.Load())
	}
	rn.mu.Lock()
	pendingN := len(rn.pending)
	hooksN := len(rn.respHooks)
	rn.mu.Unlock()
	if pendingN != 0 || hooksN != 0 {
		t.Fatalf("maps not clean after cancel: pending=%d respHooks=%d", pendingN, hooksN)
	}
}

// A clean matched reply still delivers normally: the verdict records the
// payload shape and RunTurn returns the worker's reply.
func TestRunTurnVerdictMatchedNormalReply(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialManualWorker(t, wsURL, "tok", "node-mt")
	defer peer.close()
	waitNodeOnline(t, mgr, "node-mt", nil)
	rt := remoteTurnRuntime(t, mgr, "node-mt", "mock")

	sink := &verdictSink{}
	resCh := make(chan error, 1)
	var reply string
	go func() {
		var err error
		reply, err = rt.RunTurn(verdictCtx(sink, "run-ok"), "sess-1", "hi", nil)
		resCh <- err
	}()

	req := peer.waitRequest(t, methodRuntimeRunTurn, 0)
	peer.send(Envelope{Type: msgTypeResp, ID: req.ID,
		Payload: mustMarshal(runTurnResp{Reply: "ok-reply"})})

	select {
	case err := <-resCh:
		if err != nil {
			t.Fatalf("RunTurn failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return")
	}
	if reply != "ok-reply" {
		t.Fatalf("unexpected reply %q", reply)
	}
	vs := sink.all()
	if len(vs) != 1 {
		t.Fatalf("got %d verdicts, want 1", len(vs))
	}
	if !vs[0].HasPayload || vs[0].ErrorCode != "" || vs[0].OutcomeUnknown() {
		t.Fatalf("unexpected verdict for clean reply: %+v", vs[0])
	}
}

// The matched-delivery wait is bounded: a response hook that never
// returns cannot park the caller forever. With matchedDeliveryTimeout
// shrunk for the test, a stuck verdict lets the ctx error surface after
// the bound even though the reply was genuinely matched — and the hook
// still fires once when finally released.
func TestCallWithResponseHookMatchedDeliveryIsBounded(t *testing.T) {
	old := matchedDeliveryTimeout
	matchedDeliveryTimeout = 200 * time.Millisecond
	defer func() { matchedDeliveryTimeout = old }()

	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialManualWorker(t, wsURL, "tok", "node-mt")
	defer peer.close()
	rn := waitNodeOnline(t, mgr, "node-mt", nil)

	verdictEntered := make(chan struct{})
	releaseVerdict := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseVerdict) }) }
	defer release()

	var fired atomic.Int32
	hook := func(RunTurnVerdict) {
		close(verdictEntered)
		<-releaseVerdict
		fired.Add(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resCh := make(chan error, 1)
	var out runTurnResp
	go func() {
		resCh <- rn.callWithResponseHook(ctx, methodRuntimeRunTurn, runTurnReq{
			Runtime: "mock", SessionID: "sess-1", RunID: "run-bound",
		}, &out, responseHooks{verdict: hook})
	}()

	req := peer.waitRequest(t, methodRuntimeRunTurn, 0)
	peer.send(Envelope{Type: msgTypeResp, ID: req.ID,
		ErrorCode: errCodeOutcomeUnknown, Error: "proc died mid-turn"})

	select {
	case <-verdictEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("verdict callback was not invoked for the matching response")
	}

	// Cancel while the verdict is parked: the matched delivery is owed,
	// but the wait is bounded — a stuck hook must not park forever.
	cancel()
	select {
	case err := <-resCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled after delivery bound, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("call parked forever on a stuck response hook")
	}

	// The hook still completes once released: the response WAS matched,
	// so the verdict fires exactly once even though the caller already
	// fell back to ctx.Err().
	release()
	waitForHook(t, "stuck verdict to finish", func() bool { return fired.Load() == 1 })
}
