package node

import (
	"context"
	"errors"
	"fmt"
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

// The ctx.Done branch must decide "matched vs cancel" and unregister
// the request in ONE critical section: the read loop dequeues under the
// same lock, so a reply whose dequeue is in flight when the caller's
// context ends is either observed as matched — hooks fire once and the
// structured reply is returned — or finds the entries already gone and
// stays silent behind ctx.Err(). Checking "not matched" first and
// deleting under a second lock would let the dequeue slip into the gap:
// the reply would be genuinely matched (hooks firing, verdict
// persisting) yet the caller would still report ctx.Err(), silently
// downgrading a structured response to a plain cancel.
//
// The test replays the race two ways and asserts the linearization
// contract on every round:
//
//   - held: rn.mu is held while the reply goes on the wire and ctx is
//     cancelled, so the read loop parks inside touch()'s rn.mu.Lock()
//     and the cancel cleanup queues on the same mutex — a dequeue is
//     genuinely pending when the check-and-remove runs;
//   - free: the reply and the cancel are issued back to back so the
//     dequeue and the cancel cleanup race without any artificial
//     ordering.
//
// Either way exactly one legal outcome holds per round:
//
//   - cancel wins: the call returns context.Canceled and the reply
//     stays silent — the verdict hook can never fire for an
//     unregistered request;
//   - dequeue wins: the verdict hook is entered, the call keeps
//     waiting for the in-flight delivery, and once released it surfaces
//     the structured outcome_unknown — never ctx.Err() or a disconnect.
//
// The inconsistent middle — hook fired AND ctx.Err() returned — is the
// regression this guards.
func TestCallWithResponseHookCancelNeverDowngradesMatchedReply(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialManualWorker(t, wsURL, "tok", "node-rh")
	defer peer.close()
	rn := waitNodeOnline(t, mgr, "node-rh", nil)

	pings := 0
	matchedWins, cancelWins := 0, 0

	runRound := func(i int, hold bool) {
		var enterOnce, releaseOnce sync.Once
		verdictEntered := make(chan struct{})
		releaseVerdict := make(chan struct{})
		release := func() { releaseOnce.Do(func() { close(releaseVerdict) }) }

		var fired atomic.Int32
		var gotVerdict atomic.Value
		hook := func(v RunTurnVerdict) {
			gotVerdict.Store(v)
			enterOnce.Do(func() { close(verdictEntered) })
			<-releaseVerdict
			fired.Add(1)
		}

		ctx, cancel := context.WithCancel(context.Background())
		resCh := make(chan error, 1)
		var out runTurnResp
		go func() {
			resCh <- rn.callWithResponseHook(ctx, methodRuntimeRunTurn, runTurnReq{
				Runtime: "mock", SessionID: "sess-1", RunID: fmt.Sprintf("run-atomic-%d", i),
			}, &out, responseHooks{verdict: hook})
		}()

		req := peer.waitRequest(t, methodRuntimeRunTurn, i)

		if hold {
			// Park the read loop inside touch() and the caller inside
			// its cancel cleanup on the same mutex: reply on the wire,
			// ctx done, both sides queued before the lock is released.
			rn.mu.Lock()
			peer.send(Envelope{Type: msgTypeResp, ID: req.ID,
				ErrorCode: errCodeOutcomeUnknown, Error: "proc died mid-turn"})
			cancel()
			time.Sleep(30 * time.Millisecond)
			rn.mu.Unlock()
		} else {
			peer.send(Envelope{Type: msgTypeResp, ID: req.ID,
				ErrorCode: errCodeOutcomeUnknown, Error: "proc died mid-turn"})
			cancel()
		}

		select {
		case err := <-resCh:
			// The call returned before the verdict hook was entered:
			// the cancel cleanup must have won the linearization, so the
			// only legal result is ctx.Err() — a matched reply can never
			// surface as a bare cancel, and vice versa.
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("iter %d: cancel-side outcome returned %v, want context.Canceled", i, err)
			}
			cancelWins++
			// Release the hook defensively: on a regression where the
			// dequeue slipped between the check and the delete the hook
			// would be parked on this channel — releasing lets it finish
			// so the fired assertion below catches it instead of
			// stalling the read loop behind the control ping.
			release()

			// Flush the read loop past the late reply with a control
			// round-trip on the same ordered connection, then prove the
			// hook stayed silent for the unregistered request.
			ctrlErrCh := make(chan error, 1)
			go func() {
				ctrlErrCh <- rn.call(context.Background(), "node.test_ping", struct{}{}, nil)
			}()
			ctrlReq := peer.waitRequest(t, "node.test_ping", pings)
			pings++
			peer.send(Envelope{Type: msgTypeResp, ID: ctrlReq.ID})
			select {
			case err := <-ctrlErrCh:
				if err != nil {
					t.Fatalf("iter %d: control call failed: %v", i, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("iter %d: control call did not return", i)
			}
			if got := fired.Load(); got != 0 {
				t.Fatalf("iter %d: verdict fired %d times for a post-cancel reply, want 0", i, got)
			}
		case <-verdictEntered:
			// The dequeue won: the reply is matched and owed to the
			// caller. Release the parked hook — the call must surface
			// the structured outcome_unknown, never ctx.Err().
			matchedWins++
			release()
			select {
			case err := <-resCh:
				var disc *InFlightDisconnectError
				if errors.As(err, &disc) {
					t.Fatalf("iter %d: matched response misreported as a disconnect: %v", i, err)
				}
				if !errors.Is(err, ErrTurnOutcomeUnknown) {
					t.Fatalf("iter %d: expected ErrTurnOutcomeUnknown chain, got %v", i, err)
				}
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("iter %d: matched reply downgraded to a ctx error: %v", i, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("iter %d: call did not return after the matched delivery completed", i)
			}
			waitForHook(t, "verdict to finish", func() bool { return fired.Load() == 1 })
			v, ok := gotVerdict.Load().(RunTurnVerdict)
			if !ok || v.RequestID != req.ID || !v.OutcomeUnknown() || v.ErrorCode != errCodeOutcomeUnknown {
				t.Fatalf("iter %d: verdict lost the matched attestation: %+v", i, v)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("iter %d: neither the cancel cleanup nor the matched delivery resolved", i)
		}
	}

	// runMatchedRound parks the verdict hook mid-delivery and only then
	// cancels: the reply was dequeued first, so it is owed to the caller
	// and the structured outcome_unknown must surface — never ctx.Err().
	runMatchedRound := func(i int) {
		var enterOnce, releaseOnce sync.Once
		verdictEntered := make(chan struct{})
		releaseVerdict := make(chan struct{})
		release := func() { releaseOnce.Do(func() { close(releaseVerdict) }) }
		defer release()

		var fired atomic.Int32
		var gotVerdict atomic.Value
		hook := func(v RunTurnVerdict) {
			gotVerdict.Store(v)
			enterOnce.Do(func() { close(verdictEntered) })
			<-releaseVerdict
			fired.Add(1)
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		resCh := make(chan error, 1)
		var out runTurnResp
		go func() {
			resCh <- rn.callWithResponseHook(ctx, methodRuntimeRunTurn, runTurnReq{
				Runtime: "mock", SessionID: "sess-1", RunID: fmt.Sprintf("run-matched-%d", i),
			}, &out, responseHooks{verdict: hook})
		}()

		req := peer.waitRequest(t, methodRuntimeRunTurn, i)
		peer.send(Envelope{Type: msgTypeResp, ID: req.ID,
			ErrorCode: errCodeOutcomeUnknown, Error: "proc died mid-turn"})

		select {
		case <-verdictEntered:
		case <-time.After(5 * time.Second):
			t.Fatalf("iter %d: verdict hook was not invoked for the matching response", i)
		}

		// The dequeue already won: cancel lands while the delivery is
		// mid-flight. The call must keep waiting, not report ctx.Err().
		cancel()
		select {
		case err := <-resCh:
			t.Fatalf("iter %d: call returned %v while the matched response was still mid-delivery", i, err)
		case <-time.After(200 * time.Millisecond):
		}

		release()
		select {
		case err := <-resCh:
			var disc *InFlightDisconnectError
			if errors.As(err, &disc) {
				t.Fatalf("iter %d: matched response misreported as a disconnect: %v", i, err)
			}
			if !errors.Is(err, ErrTurnOutcomeUnknown) {
				t.Fatalf("iter %d: expected ErrTurnOutcomeUnknown chain, got %v", i, err)
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("iter %d: matched reply downgraded to a ctx error: %v", i, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("iter %d: call did not return after the matched delivery completed", i)
		}
		waitForHook(t, "verdict to finish", func() bool { return fired.Load() == 1 })
		v, ok := gotVerdict.Load().(RunTurnVerdict)
		if !ok || v.RequestID != req.ID || !v.OutcomeUnknown() || v.ErrorCode != errCodeOutcomeUnknown {
			t.Fatalf("iter %d: verdict lost the matched attestation: %+v", i, v)
		}
		matchedWins++
	}

	// Held-lock rounds: a dequeue is genuinely pending on rn.mu when the
	// cancel cleanup runs.
	for i := 0; i < 6; i++ {
		runRound(i, true)
	}
	// Free-race rounds: reply and cancel issued back to back.
	for i := 6; i < 26; i++ {
		runRound(i, false)
	}
	// Matched rounds: the reply is dequeued and its verdict hook is
	// parked BEFORE the cancel lands — the caller must keep waiting for
	// the in-flight delivery and surface the structured reply.
	for i := 26; i < 30; i++ {
		runMatchedRound(i)
	}
	t.Logf("cancel wins: %d, matched wins: %d", cancelWins, matchedWins)

	rn.mu.Lock()
	pendingN := len(rn.pending)
	hooksN := len(rn.respHooks)
	deliveringN := len(rn.delivering)
	rn.mu.Unlock()
	if pendingN != 0 || hooksN != 0 || deliveringN != 0 {
		t.Fatalf("maps not clean after iterations: pending=%d respHooks=%d delivering=%d",
			pendingN, hooksN, deliveringN)
	}
}
