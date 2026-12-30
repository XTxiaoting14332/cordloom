package node

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"github.com/gorilla/websocket"
)

// writeRequestResult carries one writeRequest outcome back to the test.
type writeRequestResult struct {
	attempted bool
	err       error
}

// pendingRequestIDs snapshots the registered pending request IDs so a
// test can prove a second RPC (the cancel relay) was admitted.
func pendingRequestIDs(rn *RemoteNode) map[string]bool {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	out := make(map[string]bool, len(rn.pending))
	for id := range rn.pending {
		out[id] = true
	}
	return out
}

// waitForNewPending blocks until rn.pending holds a request ID absent
// from before — proof a follow-up RPC was admitted — or fails the test.
func waitForNewPending(t *testing.T, rn *RemoteNode, before map[string]bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		ids := pendingRequestIDs(rn)
		for id := range ids {
			if !before[id] {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("follow-up request never registered as pending")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitWriteLockHeld blocks until some goroutine holds rn.writeMu —
// proven by TryLock failing — or fails the test. The caller must not
// hold writeMu itself.
func waitWriteLockHeld(t *testing.T, rn *RemoteNode) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if !rn.writeMu.TryLock() {
			return
		}
		rn.writeMu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("writeMu was never held")
		}
		time.Sleep(time.Millisecond)
	}
}

// A caller context dying while writeRequest waits on rn.mu — after the
// writeMu fast-path ctx check already passed — must still abort before
// the send decision: the final recheck inside the rn.mu critical section
// returns the ctx cause with attempted=false, the delivery marker stays
// unset, and zero frames reach the peer.
func TestWriteRequestCtxDiesWhileWaitingOnNodeMuIsNotSent(t *testing.T) {
	var frames atomic.Int32
	rn := startTurnPeer(t, countPeerFrames(&frames))

	d := runtime.NewTurnDelivery()
	ctx, cancel := context.WithCancel(context.Background())

	// Hold rn.mu so writeRequest queues on it after acquiring writeMu
	// and passing the first ctx check.
	rn.mu.Lock()
	resCh := make(chan writeRequestResult, 1)
	go func() {
		attempted, err := rn.writeRequest(ctx, Envelope{
			Type:   msgTypeReq,
			Method: methodRuntimeRunTurn,
		}, d)
		resCh <- writeRequestResult{attempted, err}
	}()

	// Once writeRequest holds writeMu it is past the writeMu wait and
	// blocked on rn.mu (held here); kill the ctx while it queues there.
	waitWriteLockHeld(t, rn)
	time.Sleep(20 * time.Millisecond)
	cancel()
	rn.mu.Unlock()

	var res writeRequestResult
	select {
	case res = <-resCh:
	case <-time.After(5 * time.Second):
		t.Fatal("writeRequest did not return after rn.mu release")
	}
	if res.attempted {
		t.Fatal("writeRequest reported attempted after ctx died while queued on rn.mu")
	}
	if !errors.Is(res.err, context.Canceled) {
		t.Fatalf("ctx cause must be preserved, got %v", res.err)
	}
	if d.Sent() {
		t.Fatal("delivery marker must stay unset when ctx died while queued on rn.mu")
	}

	settlePeerFrames()
	if c := frames.Load(); c != 0 {
		t.Fatalf("peer received %d frames, want 0 (ctx-dead queued request must never reach the wire)", c)
	}
}

// Contrast for the rn.mu boundary: the identical queue-then-release
// sequence with a live context crosses the send decision — the frame is
// written, the marker is set, and the peer observes exactly one frame.
func TestWriteRequestCtxLiveWhileWaitingOnNodeMuSends(t *testing.T) {
	var frames atomic.Int32
	rn := startTurnPeer(t, countPeerFrames(&frames))

	d := runtime.NewTurnDelivery()

	rn.mu.Lock()
	resCh := make(chan writeRequestResult, 1)
	go func() {
		attempted, err := rn.writeRequest(context.Background(), Envelope{
			Type:   msgTypeReq,
			Method: methodRuntimeRunTurn,
		}, d)
		resCh <- writeRequestResult{attempted, err}
	}()

	waitWriteLockHeld(t, rn)
	rn.mu.Unlock()

	var res writeRequestResult
	select {
	case res = <-resCh:
	case <-time.After(5 * time.Second):
		t.Fatal("writeRequest did not return after rn.mu release")
	}
	if !res.attempted {
		t.Fatalf("writeRequest must attempt the write with a live ctx, got err=%v", res.err)
	}
	if res.err != nil {
		t.Fatalf("writeRequest write failed on a live connection: %v", res.err)
	}
	if !d.Sent() {
		t.Fatal("delivery marker must be set once the send boundary is crossed")
	}

	settlePeerFrames()
	if c := frames.Load(); c != 1 {
		t.Fatalf("peer received %d frames, want 1 (queued request must reach the wire)", c)
	}
}

// A delivered run_turn whose caller context dies while awaiting the
// response is settled by a confirmed cancel: a worker new enough to
// report cancelResp.cancelled acknowledges the runtime.cancel, so
// RunTurn keeps the normal ctx-error semantics — context.Canceled,
// never outcome_unknown and never not-sent.
func TestRunTurnConfirmedCancelKeepsCtxError(t *testing.T) {
	gotTurn := make(chan Envelope, 1)
	gotCancel := make(chan Envelope, 1)
	rn := startTurnPeer(t, func(c *websocket.Conn) {
		var turnEnv Envelope
		if err := c.ReadJSON(&turnEnv); err != nil {
			return
		}
		gotTurn <- turnEnv
		// Never answer run_turn; acknowledge the cancel relay with an
		// explicit cancelled confirmation.
		var cancelEnv Envelope
		if err := c.ReadJSON(&cancelEnv); err != nil {
			return
		}
		gotCancel <- cancelEnv
		_ = c.WriteJSON(Envelope{
			Type:    msgTypeResp,
			ID:      cancelEnv.ID,
			ConnID:  cancelEnv.ConnID,
			Payload: mustMarshal(cancelResp{Cancelled: true}),
		})
	})
	go rn.run()
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	ctx, cancel := context.WithCancel(runtime.WithTurnMeta(context.Background(), runtime.TurnMeta{
		RunID:        "run-confirm-cancel",
		TurnDelivery: d,
	}))
	defer cancel()

	resCh := make(chan queuedTurnResult, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, "sess-1", "hello", nil)
		resCh <- queuedTurnResult{reply, err}
	}()

	var turnEnv Envelope
	select {
	case turnEnv = <-gotTurn:
	case <-time.After(5 * time.Second):
		t.Fatal("peer never received run_turn")
	}
	if turnEnv.Method != methodRuntimeRunTurn {
		t.Fatalf("first frame method = %q, want %q", turnEnv.Method, methodRuntimeRunTurn)
	}
	if !d.Sent() {
		t.Fatal("delivery marker must be set once run_turn reaches the wire")
	}

	// The caller context dies while the turn response is still pending.
	cancel()

	var cancelEnv Envelope
	select {
	case cancelEnv = <-gotCancel:
	case <-time.After(5 * time.Second):
		t.Fatal("peer never received runtime.cancel")
	}
	if cancelEnv.Method != methodRuntimeCancel {
		t.Fatalf("second frame method = %q, want %q", cancelEnv.Method, methodRuntimeCancel)
	}
	var creq cancelReq
	if err := json.Unmarshal(cancelEnv.Payload, &creq); err != nil {
		t.Fatalf("cancel payload undecodable: %v", err)
	}
	if creq.RunID != "run-confirm-cancel" || creq.SessionID != "sess-1" {
		t.Fatalf("cancel req = %+v, want run_id/session_id propagated", creq)
	}

	var res queuedTurnResult
	select {
	case res = <-resCh:
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after confirmed cancel")
	}
	if res.reply != "" {
		t.Fatalf("expected empty reply, got %q", res.reply)
	}
	if !errors.Is(res.err, context.Canceled) {
		t.Fatalf("confirmed cancel must keep the ctx error, got %v", res.err)
	}
	if errors.Is(res.err, ErrTurnOutcomeUnknown) {
		t.Fatalf("a confirmed cancel must not be outcome_unknown, got %v", res.err)
	}
	if errors.Is(res.err, ErrTurnNotSent) {
		t.Fatalf("a delivered turn must never be not-sent, got %v", res.err)
	}
}

// cancelAckPeer is a turn peer that never answers run_turn and replies to
// runtime.cancel with the given raw payload — the scripted stand-in for
// whatever confirmation dialect the "worker" speaks.
func cancelAckPeer(t *testing.T, payload func() json.RawMessage) (*RemoteNode, <-chan struct{}, <-chan Envelope) {
	t.Helper()
	gotTurn := make(chan struct{}, 1)
	gotCancel := make(chan Envelope, 1)
	rn := startTurnPeer(t, func(c *websocket.Conn) {
		var turnEnv Envelope
		if err := c.ReadJSON(&turnEnv); err != nil {
			return
		}
		gotTurn <- struct{}{}
		var cancelEnv Envelope
		if err := c.ReadJSON(&cancelEnv); err != nil {
			return
		}
		gotCancel <- cancelEnv
		_ = c.WriteJSON(Envelope{
			Type:    msgTypeResp,
			ID:      cancelEnv.ID,
			ConnID:  cancelEnv.ConnID,
			Payload: payload(),
		})
	})
	return rn, gotTurn, gotCancel
}

// An old worker answers runtime.cancel with a bare success and no payload:
// the hub cannot tell whether anything was actually stopped, so a
// delivered-but-unresolved turn must stay ErrTurnOutcomeUnknown — never
// degrade to a plain ctx error that invites an unsafe requeue.
func TestRunTurnCancelOldProtocolAckIsOutcomeUnknown(t *testing.T) {
	rn, gotTurn, gotCancel := cancelAckPeer(t, func() json.RawMessage { return nil })
	go rn.run()
	rt := turnPeerRuntime(t, rn)

	// The peer only acks the cancel after run_turn arrives; drive the
	// sequence manually so the ctx dies while the turn is in flight.
	d := runtime.NewTurnDelivery()
	ctx, cancel := context.WithCancel(runtime.WithTurnMeta(context.Background(), runtime.TurnMeta{
		RunID:        "run-cancel-oldproto",
		TurnDelivery: d,
	}))
	defer cancel()

	resCh := make(chan queuedTurnResult, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, "sess-1", "hello", nil)
		resCh <- queuedTurnResult{reply, err}
	}()

	select {
	case <-gotTurn:
	case <-time.After(5 * time.Second):
		t.Fatal("peer never received run_turn")
	}
	if !d.Sent() {
		t.Fatal("delivery marker must be set once run_turn reaches the wire")
	}
	cancel()

	select {
	case <-gotCancel:
	case <-time.After(5 * time.Second):
		t.Fatal("peer never received runtime.cancel")
	}

	var res queuedTurnResult
	select {
	case res = <-resCh:
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after cancel ack")
	}
	if !errors.Is(res.err, ErrTurnOutcomeUnknown) {
		t.Fatalf("old-protocol cancel ack must stay outcome_unknown, got %v", res.err)
	}
	if errors.Is(res.err, ErrTurnNotSent) {
		t.Fatalf("a delivered turn must never be not-sent, got %v", res.err)
	}
}

// A new worker that explicitly reports cancelled:false — the cancel
// matched nothing (miss, already-finished turn, or runtime-level failure)
// — is equally unconfirmed: the delivered turn's outcome stays unknown.
func TestRunTurnCancelUnconfirmedFlagIsOutcomeUnknown(t *testing.T) {
	rn, gotTurn, gotCancel := cancelAckPeer(t, func() json.RawMessage {
		return mustMarshal(cancelResp{Cancelled: false})
	})
	go rn.run()
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	ctx, cancel := context.WithCancel(runtime.WithTurnMeta(context.Background(), runtime.TurnMeta{
		RunID:        "run-cancel-unconfirmed",
		TurnDelivery: d,
	}))
	defer cancel()

	resCh := make(chan queuedTurnResult, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, "sess-1", "hello", nil)
		resCh <- queuedTurnResult{reply, err}
	}()

	select {
	case <-gotTurn:
	case <-time.After(5 * time.Second):
		t.Fatal("peer never received run_turn")
	}
	cancel()

	select {
	case <-gotCancel:
	case <-time.After(5 * time.Second):
		t.Fatal("peer never received runtime.cancel")
	}

	var res queuedTurnResult
	select {
	case res = <-resCh:
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after cancel response")
	}
	if !errors.Is(res.err, ErrTurnOutcomeUnknown) {
		t.Fatalf("cancelled:false must stay outcome_unknown, got %v", res.err)
	}
	if errors.Is(res.err, ErrTurnNotSent) {
		t.Fatalf("a delivered turn must never be not-sent, got %v", res.err)
	}
}

// The original run_turn was delivered, the caller context dies, and the
// cancel relay queues on the write lock until its own 5s context expires
// — the cancel frame provably never reaches the wire. The cancel
// request's own not-sent state says nothing about the original turn,
// which was already attempted: the outcome must be ErrTurnOutcomeUnknown,
// never a plain ctx error that invites an unsafe requeue.
func TestRunTurnCancelQueuedOnWriteLockPastDeadlineIsOutcomeUnknown(t *testing.T) {
	gotTurn := make(chan struct{}, 1)
	var frames atomic.Int32
	rn := startTurnPeer(t, func(c *websocket.Conn) {
		var env Envelope
		if err := c.ReadJSON(&env); err != nil {
			return
		}
		frames.Add(1)
		gotTurn <- struct{}{}
		// run_turn is never answered; keep reading so a wrongly-sent
		// cancel would still be counted on the wire.
		_ = c.SetReadDeadline(time.Now().Add(15 * time.Second))
		for {
			var env Envelope
			if err := c.ReadJSON(&env); err != nil {
				return
			}
			frames.Add(1)
		}
	})
	go rn.run()
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	ctx, cancel := context.WithCancel(runtime.WithTurnMeta(context.Background(), runtime.TurnMeta{
		RunID:        "run-cancel-queued",
		TurnDelivery: d,
	}))

	resCh := make(chan queuedTurnResult, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, "sess-1", "hello", nil)
		resCh <- queuedTurnResult{reply, err}
	}()

	select {
	case <-gotTurn:
	case <-time.After(5 * time.Second):
		t.Fatal("peer never received run_turn")
	}
	if !d.Sent() {
		t.Fatal("delivery marker must be set once run_turn reaches the wire")
	}

	// Hold the write lock BEFORE the caller ctx dies so the cancel relay
	// is guaranteed to queue behind it.
	before := pendingRequestIDs(rn)
	rn.writeMu.Lock()
	cancel()

	// The cancel RPC is admitted (pending registered) and blocked on the
	// held writeMu; its 5s context starts now.
	waitForNewPending(t, rn, before)

	// Keep the lock past the cancel deadline so the queued request dies
	// before WriteJSON — provably unsent, with no ErrNodeOffline in its
	// error chain.
	time.Sleep(5500 * time.Millisecond)
	rn.writeMu.Unlock()

	var res queuedTurnResult
	select {
	case res = <-resCh:
	case <-time.After(10 * time.Second):
		t.Fatal("RunTurn did not return after write-lock release")
	}
	if res.reply != "" {
		t.Fatalf("expected empty reply, got %q", res.reply)
	}
	if !errors.Is(res.err, ErrTurnOutcomeUnknown) {
		t.Fatalf("expected ErrTurnOutcomeUnknown for delivered turn + unconfirmed cancel, got %v", res.err)
	}
	if errors.Is(res.err, ErrTurnNotSent) {
		t.Fatalf("a delivered turn must never be not-sent, got %v", res.err)
	}
	if !d.Sent() {
		t.Fatal("delivery marker must remain set: run_turn crossed the send boundary")
	}

	if pending, turns := inFlightCounts(rn); pending != 0 || turns != 0 {
		t.Fatalf("pending=%d turns=%d, want 0/0", pending, turns)
	}
	settlePeerFrames()
	if c := frames.Load(); c != 1 {
		t.Fatalf("peer received %d frames, want 1 (run_turn only — the queued cancel must never reach the wire)", c)
	}
}

// Same delivered-turn setup, but the cancel relay is written and the
// peer never answers it: the cancel context expires while awaiting the
// response. No response means no confirmation — the outcome stays
// unknown even though nothing ever disconnected.
func TestRunTurnCancelResponseTimeoutIsOutcomeUnknown(t *testing.T) {
	gotTurn := make(chan struct{}, 1)
	gotCancel := make(chan struct{}, 1)
	var frames atomic.Int32
	rn := startTurnPeer(t, func(c *websocket.Conn) {
		var env Envelope
		if err := c.ReadJSON(&env); err != nil {
			return
		}
		frames.Add(1)
		gotTurn <- struct{}{}
		var cancelEnv Envelope
		if err := c.ReadJSON(&cancelEnv); err != nil {
			return
		}
		frames.Add(1)
		gotCancel <- struct{}{}
		// Deliberately never respond to the cancel; keep the conn open.
		_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
		for {
			var env Envelope
			if err := c.ReadJSON(&env); err != nil {
				return
			}
		}
	})
	go rn.run()
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	ctx, cancel := context.WithCancel(runtime.WithTurnMeta(context.Background(), runtime.TurnMeta{
		RunID:        "run-cancel-unanswered",
		TurnDelivery: d,
	}))

	resCh := make(chan queuedTurnResult, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, "sess-1", "hello", nil)
		resCh <- queuedTurnResult{reply, err}
	}()

	select {
	case <-gotTurn:
	case <-time.After(5 * time.Second):
		t.Fatal("peer never received run_turn")
	}
	cancel()

	select {
	case <-gotCancel:
	case <-time.After(5 * time.Second):
		t.Fatal("peer never received runtime.cancel")
	}

	var res queuedTurnResult
	select {
	case res = <-resCh:
	case <-time.After(10 * time.Second):
		t.Fatal("RunTurn did not return after cancel response timeout")
	}
	if !errors.Is(res.err, ErrTurnOutcomeUnknown) {
		t.Fatalf("expected ErrTurnOutcomeUnknown for delivered turn + unanswered cancel, got %v", res.err)
	}
	if errors.Is(res.err, ErrTurnNotSent) {
		t.Fatalf("a delivered turn must never be not-sent, got %v", res.err)
	}
	if !d.Sent() {
		t.Fatal("delivery marker must remain set: run_turn crossed the send boundary")
	}

	settlePeerFrames()
	if c := frames.Load(); c != 2 {
		t.Fatalf("peer received %d frames, want 2 (run_turn + cancel)", c)
	}
}

// The cancel relay queues on the write lock while the connection closes
// underneath it: the queued cancel is provably unsent against a dead
// connection, and the already-delivered run_turn keeps the unknown
// outcome — the overlap must never degrade to a plain ctx error.
func TestRunTurnCancelQueuedThenConnectionClosedIsOutcomeUnknown(t *testing.T) {
	gotTurn := make(chan struct{}, 1)
	var frames atomic.Int32
	rn := startTurnPeer(t, func(c *websocket.Conn) {
		var env Envelope
		if err := c.ReadJSON(&env); err != nil {
			return
		}
		frames.Add(1)
		gotTurn <- struct{}{}
		// run_turn is never answered; a wrongly-sent cancel would be
		// counted before the connection dies.
		_ = c.SetReadDeadline(time.Now().Add(10 * time.Second))
		for {
			var env Envelope
			if err := c.ReadJSON(&env); err != nil {
				return
			}
			frames.Add(1)
		}
	})
	go rn.run()
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	ctx, cancel := context.WithCancel(runtime.WithTurnMeta(context.Background(), runtime.TurnMeta{
		RunID:        "run-cancel-close",
		TurnDelivery: d,
	}))

	resCh := make(chan queuedTurnResult, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, "sess-1", "hello", nil)
		resCh <- queuedTurnResult{reply, err}
	}()

	select {
	case <-gotTurn:
	case <-time.After(5 * time.Second):
		t.Fatal("peer never received run_turn")
	}

	before := pendingRequestIDs(rn)
	rn.writeMu.Lock()
	cancel()
	waitForNewPending(t, rn, before)

	// Close the connection while the cancel is still queued, then
	// release the write lock: writeRequest must observe closed under
	// rn.mu and abort before WriteJSON.
	rn.close()
	rn.writeMu.Unlock()

	var res queuedTurnResult
	select {
	case res = <-resCh:
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after write-lock release")
	}
	if !errors.Is(res.err, ErrTurnOutcomeUnknown) {
		t.Fatalf("expected ErrTurnOutcomeUnknown for delivered turn + closed-while-queued cancel, got %v", res.err)
	}
	if errors.Is(res.err, ErrTurnNotSent) {
		t.Fatalf("a delivered turn must never be not-sent, got %v", res.err)
	}
	if !d.Sent() {
		t.Fatal("delivery marker must remain set: run_turn crossed the send boundary")
	}

	settlePeerFrames()
	if c := frames.Load(); c != 1 {
		t.Fatalf("peer received %d frames, want 1 (run_turn only — the queued cancel must never reach the wire)", c)
	}
}

// Contrast: a run_turn that provably never reached the wire keeps the
// ErrTurnNotSent contract even with a dead caller context — and no
// cancel relay is ever attempted, so the peer observes zero frames.
func TestRunTurnNotSentNeverRelaysCancel(t *testing.T) {
	var mu sync.Mutex
	var methods []string
	rn := startTurnPeer(t, func(c *websocket.Conn) {
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		for {
			var env Envelope
			if err := c.ReadJSON(&env); err != nil {
				return
			}
			mu.Lock()
			methods = append(methods, env.Method)
			mu.Unlock()
		}
	})
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	ctx, cancel := context.WithCancel(turnMetaWithDelivery(d, nil))

	// Queue the turn behind the write lock, then kill the ctx while it
	// waits: the send boundary is never crossed.
	rn.writeMu.Lock()
	resCh := make(chan queuedTurnResult, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, "sess-1", "hello", nil)
		resCh <- queuedTurnResult{reply, err}
	}()
	waitPendingQueued(t, rn)
	cancel()
	rn.writeMu.Unlock()

	var res queuedTurnResult
	select {
	case res = <-resCh:
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after write-lock release")
	}
	if !errors.Is(res.err, ErrTurnNotSent) {
		t.Fatalf("expected ErrTurnNotSent for queued-then-cancelled turn, got %v", res.err)
	}
	if !errors.Is(res.err, context.Canceled) {
		t.Fatalf("cancel cause must be preserved, got %v", res.err)
	}
	if errors.Is(res.err, ErrTurnOutcomeUnknown) {
		t.Fatalf("a provably unsent turn must not be outcome_unknown, got %v", res.err)
	}
	if d.Sent() {
		t.Fatal("delivery marker must stay unset for a queued-then-cancelled turn")
	}

	settlePeerFrames()
	mu.Lock()
	got := append([]string(nil), methods...)
	mu.Unlock()
	if len(got) != 0 {
		t.Fatalf("peer observed methods %v, want none (unsent turn must not relay a cancel)", got)
	}
}
