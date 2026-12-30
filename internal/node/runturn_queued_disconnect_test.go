package node

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"github.com/gorilla/websocket"
)

// queuedTurnResult carries one async RunTurn outcome back to the test.
type queuedTurnResult struct {
	reply string
	err   error
}

// waitPendingQueued blocks until rn has at least one registered pending
// request — proof the run_turn call was admitted and is now queued on
// the held writeMu — or fails the test.
func waitPendingQueued(t *testing.T, rn *RemoteNode) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		rn.mu.Lock()
		queued := len(rn.pending) > 0
		rn.mu.Unlock()
		if queued {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("run_turn request never queued on the write lock")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// inFlightCounts returns the connection's pending and turn bookkeeping
// sizes for post-return cleanup assertions.
func inFlightCounts(rn *RemoteNode) (pending, turns int) {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return len(rn.pending), len(rn.turns)
}

// assertQueuedUnsentVerdict applies the shared provably-unsent
// contract to a RunTurn result whose request died while queued on the
// write lock: ErrTurnNotSent still matching ErrNodeOffline, never
// ErrTurnOutcomeUnknown and never an InFlightDisconnectError, the
// delivery marker unset, pending and turn bookkeeping cleaned, and
// zero frames on the wire.
func assertQueuedUnsentVerdict(t *testing.T, rn *RemoteNode, d *runtime.TurnDelivery, frames *atomic.Int32, res queuedTurnResult) {
	t.Helper()
	if res.reply != "" {
		t.Fatalf("expected empty reply, got %q", res.reply)
	}
	if !errors.Is(res.err, ErrTurnNotSent) {
		t.Fatalf("expected ErrTurnNotSent, got %v", res.err)
	}
	if !errors.Is(res.err, ErrNodeOffline) {
		t.Fatalf("ErrTurnNotSent must remain compatible with ErrNodeOffline checks, got %v", res.err)
	}
	if errors.Is(res.err, ErrTurnOutcomeUnknown) {
		t.Fatalf("a provably unsent turn must not be outcome_unknown, got %v", res.err)
	}
	var inFlight *InFlightDisconnectError
	if errors.As(res.err, &inFlight) {
		t.Fatalf("a queued-then-aborted request was never in flight, got %v", res.err)
	}
	if d.Sent() {
		t.Fatal("delivery marker must stay unset when the send was aborted while queued")
	}
	if pending, turns := inFlightCounts(rn); pending != 0 || turns != 0 {
		t.Fatalf("pending=%d turns=%d, want 0/0 (queued request must clean up)", pending, turns)
	}
	settlePeerFrames()
	if c := frames.Load(); c != 0 {
		t.Fatalf("peer received %d frames, want 0 (queued-then-aborted turn must never reach the wire)", c)
	}
}

// A connection closed while the run_turn request queues on the write
// lock must produce the provably-unsent verdict: ErrTurnNotSent still
// matching ErrNodeOffline, never ErrTurnOutcomeUnknown and never an
// InFlightDisconnectError, the delivery marker stays unset, pending and
// turn bookkeeping are cleaned, and zero frames reach the peer. Before
// the fix, writeRequest only re-checked ctx after acquiring writeMu, so
// a queued request on a just-closed connection was marked sent, had a
// frame write attempted against the dead socket, and surfaced as an
// uncertain in-flight outcome.
func TestRunTurnDisconnectWhileQueuedOnWriteLockIsNotSent(t *testing.T) {
	var frames atomic.Int32
	rn := startTurnPeer(t, countPeerFrames(&frames))
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	ctx := turnMetaWithDelivery(d, nil)

	// Hold the write lock so the request provably queues behind it after
	// its pending entry is registered.
	rn.writeMu.Lock()
	resCh := make(chan queuedTurnResult, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, "sess-1", "hello", nil)
		resCh <- queuedTurnResult{reply, err}
	}()
	waitPendingQueued(t, rn)

	// Close the connection while the request is still queued, then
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
	assertQueuedUnsentVerdict(t, rn, d, &frames, res)
}

// The same queued window with a caller deadline firing before the write
// lock is released keeps the pre-send timeout verdict: ErrTurnNotSent
// with the original context.DeadlineExceeded cause preserved, the
// delivery marker unset, and zero frames on the wire.
func TestRunTurnDeadlineWhileQueuedOnWriteLockIsNotSent(t *testing.T) {
	var frames atomic.Int32
	rn := startTurnPeer(t, countPeerFrames(&frames))
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	ctx, cancel := context.WithTimeout(turnMetaWithDelivery(d, nil), 200*time.Millisecond)
	defer cancel()

	rn.writeMu.Lock()
	resCh := make(chan queuedTurnResult, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, "sess-1", "hello", nil)
		resCh <- queuedTurnResult{reply, err}
	}()
	waitPendingQueued(t, rn)

	// Let the deadline expire while the request is still queued, then
	// release the write lock.
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		rn.writeMu.Unlock()
		t.Fatal("context deadline never fired while queued")
	}
	rn.writeMu.Unlock()

	var res queuedTurnResult
	select {
	case res = <-resCh:
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after write-lock release")
	}
	assertQueuedUnsentVerdict(t, rn, d, &frames, res)
	if !errors.Is(res.err, context.DeadlineExceeded) {
		t.Fatalf("deadline cause must be preserved, got %v", res.err)
	}
}

// The overlap the verdict ordering exists for: while the run_turn
// request queues on the write lock the connection closes FIRST and the
// turn deadline fires SECOND. When the lock is finally released the
// send decision must attribute the abort to the dead connection — the
// same conn-caused verdict callWithDelivery's admission check produces
// — never to the caller deadline that happened to expire in the same
// window. The wrap chain must carry no context cause so the
// scheduler's conn-caused requeue check (which rejects any
// DeadlineExceeded/Canceled in the chain) still sees a recoverable
// disconnect: a send genuinely killed by the turn's own deadline keeps
// its context cause and fails instead of looping claim→timeout→
// requeue. Before the fix, writeRequest checked ctx.Err() before
// rn.closed, so this ordering surfaced as ErrTurnNotSent wrapping
// context.DeadlineExceeded — a recoverable disconnect misreported as
// the turn's own timeout.
func TestRunTurnDisconnectThenDeadlineWhileQueuedOnWriteLockIsConnCaused(t *testing.T) {
	var frames atomic.Int32
	rn := startTurnPeer(t, countPeerFrames(&frames))
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	ctx, cancel := context.WithTimeout(turnMetaWithDelivery(d, nil), 300*time.Millisecond)
	defer cancel()

	rn.writeMu.Lock()
	resCh := make(chan queuedTurnResult, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, "sess-1", "hello", nil)
		resCh <- queuedTurnResult{reply, err}
	}()
	waitPendingQueued(t, rn)

	// Deterministic order: the connection dies while queued, THEN the
	// turn deadline expires, THEN the write lock is released.
	rn.close()
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		rn.writeMu.Unlock()
		t.Fatal("turn deadline never fired while queued")
	}
	rn.writeMu.Unlock()

	var res queuedTurnResult
	select {
	case res = <-resCh:
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after write-lock release")
	}
	assertQueuedUnsentVerdict(t, rn, d, &frames, res)
	if errors.Is(res.err, context.DeadlineExceeded) || errors.Is(res.err, context.Canceled) {
		t.Fatalf("conn-closed-first abort must not carry a ctx cause (scheduler reads it as turn timeout), got %v", res.err)
	}
}

// The same overlap with the causes reversed — the turn deadline expires
// while queued and the connection closes before the write lock is
// released — still reports the connection verdict: the send decision
// observes rn.closed before ctx.Err() under rn.mu, exactly like the
// admission check, so a request queued on a dead connection is never
// attributed to the caller's deadline no matter which fired first.
func TestRunTurnDeadlineThenDisconnectWhileQueuedOnWriteLockIsConnCaused(t *testing.T) {
	var frames atomic.Int32
	rn := startTurnPeer(t, countPeerFrames(&frames))
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	ctx, cancel := context.WithTimeout(turnMetaWithDelivery(d, nil), 300*time.Millisecond)
	defer cancel()

	rn.writeMu.Lock()
	resCh := make(chan queuedTurnResult, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, "sess-1", "hello", nil)
		resCh <- queuedTurnResult{reply, err}
	}()
	waitPendingQueued(t, rn)

	// Deterministic order: the turn deadline expires while queued,
	// THEN the connection dies, THEN the write lock is released.
	select {
	case <-ctx.Done():
	case <-time.After(5 * time.Second):
		rn.writeMu.Unlock()
		t.Fatal("turn deadline never fired while queued")
	}
	rn.close()
	rn.writeMu.Unlock()

	var res queuedTurnResult
	select {
	case res = <-resCh:
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after write-lock release")
	}
	assertQueuedUnsentVerdict(t, rn, d, &frames, res)
	if errors.Is(res.err, context.DeadlineExceeded) || errors.Is(res.err, context.Canceled) {
		t.Fatalf("queued-on-dead-connection abort must not carry a ctx cause, got %v", res.err)
	}
}

// Contrast case: the identical queue-then-release sequence on a
// connection that stays open crosses the send boundary — the frame
// reaches the peer, the delivery marker is set, and a disconnect after
// delivery keeps the conservative ErrTurnOutcomeUnknown verdict. This
// pins the boundary at the closed recheck: queued-and-closed is
// provably unsent, sent-then-dropped is genuinely unknown.
func TestRunTurnQueuedThenSentDisconnectIsOutcomeUnknown(t *testing.T) {
	var frames atomic.Int32
	rn := startTurnPeer(t, func(c *websocket.Conn) {
		var env Envelope
		if err := c.ReadJSON(&env); err != nil {
			return
		}
		frames.Add(1)
		_ = c.Close()
	})
	go rn.run()
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	ctx := turnMetaWithDelivery(d, nil)

	// Queue behind the write lock exactly like the not-sent cases, then
	// release without closing: the send boundary is crossed.
	rn.writeMu.Lock()
	resCh := make(chan queuedTurnResult, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, "sess-1", "hello", nil)
		resCh <- queuedTurnResult{reply, err}
	}()
	waitPendingQueued(t, rn)
	rn.writeMu.Unlock()

	var res queuedTurnResult
	select {
	case res = <-resCh:
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after in-flight disconnect")
	}
	if !errors.Is(res.err, ErrTurnOutcomeUnknown) {
		t.Fatalf("expected ErrTurnOutcomeUnknown for sent-then-dropped turn, got %v", res.err)
	}
	if errors.Is(res.err, ErrTurnNotSent) {
		t.Fatalf("a delivered-then-dropped turn must never be reported as not sent, got %v", res.err)
	}
	if !d.Sent() {
		t.Fatal("delivery marker must be set once the send boundary is crossed")
	}
	if c := frames.Load(); c != 1 {
		t.Fatalf("peer received %d frames, want 1 (run_turn must reach the wire)", c)
	}
}
