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

// countPeerFrames returns a peer script that counts every envelope the
// hub writes until the read fails or the deadline passes — the remote
// execution counter for "zero frames reached the wire" assertions.
func countPeerFrames(frames *atomic.Int32) func(*websocket.Conn) {
	return func(c *websocket.Conn) {
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		for {
			var env Envelope
			if err := c.ReadJSON(&env); err != nil {
				return
			}
			frames.Add(1)
		}
	}
}

// settlePeerFrames gives the peer read loop a moment to observe any
// frame the hub actually wrote before the test asserts the count.
func settlePeerFrames() { time.Sleep(200 * time.Millisecond) }

// A caller context already cancelled before RunTurn — while the
// connection is still live — must abort before the send boundary: the
// run_turn frame provably never reaches the peer, so RunTurn reports
// ErrTurnNotSent (still matching ErrNodeOffline and preserving the
// cancel cause) and never ErrTurnOutcomeUnknown. The delivery marker
// stays unset, and callers without a marker get the same verdict.
func TestRunTurnPreSendCancelIsNotSent(t *testing.T) {
	var frames atomic.Int32
	rn := startTurnPeer(t, countPeerFrames(&frames))
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	ctx, cancel := context.WithCancel(turnMetaWithDelivery(d, nil))
	cancel()

	reply, err := rt.RunTurn(ctx, "sess-1", "hello", nil)
	if reply != "" {
		t.Fatalf("expected empty reply, got %q", reply)
	}
	if !errors.Is(err, ErrTurnNotSent) {
		t.Fatalf("expected ErrTurnNotSent for pre-send cancel, got %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel cause must be preserved, got %v", err)
	}
	if !errors.Is(err, ErrNodeOffline) {
		t.Fatalf("ErrTurnNotSent must remain compatible with ErrNodeOffline checks, got %v", err)
	}
	if errors.Is(err, ErrTurnOutcomeUnknown) {
		t.Fatalf("a provably unsent turn must not be outcome_unknown, got %v", err)
	}
	if d.Sent() {
		t.Fatal("delivery marker must stay unset when the send is aborted pre-write")
	}

	// Callers without a delivery marker get the identical verdict.
	cancelled, cancel2 := context.WithCancel(context.Background())
	cancel2()
	if _, err := rt.RunTurn(cancelled, "sess-1", "hello again", nil); !errors.Is(err, ErrTurnNotSent) ||
		!errors.Is(err, context.Canceled) || errors.Is(err, ErrTurnOutcomeUnknown) {
		t.Fatalf("pre-send cancel without delivery marker: got %v", err)
	}

	// Non-turn RPCs on a cancelled ctx are likewise pulled back before
	// the wire and keep the cancel cause.
	if err := rn.call(cancelled, methodWorkspaceCleanup, cleanupReq{WSPath: "/tmp/x", WSType: "dir"}, nil); !errors.Is(err, errNotSent) ||
		!errors.Is(err, context.Canceled) {
		t.Fatalf("pre-cancelled call: got %v", err)
	}

	settlePeerFrames()
	if c := frames.Load(); c != 0 {
		t.Fatalf("peer received %d frames, want 0 (cancelled turn must never reach the wire)", c)
	}
}

// A context cancelled while the request queues on the write lock must
// still abort before WriteJSON: the pending entry is registered (the
// request was admitted) but no bytes are written, so the verdict is the
// same provably-unsent ErrTurnNotSent — not an uncertain in-flight
// outcome — and pending bookkeeping is cleaned up.
func TestRunTurnCancelWhileWaitingWriteLockIsNotSent(t *testing.T) {
	var frames atomic.Int32
	rn := startTurnPeer(t, countPeerFrames(&frames))
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	ctx, cancel := context.WithCancel(turnMetaWithDelivery(d, nil))

	// Hold the write lock so the request provably queues behind it.
	rn.writeMu.Lock()
	type result struct {
		reply string
		err   error
	}
	resCh := make(chan result, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, "sess-1", "hello", nil)
		resCh <- result{reply, err}
	}()

	// Wait until the request is admitted (pending registered) and
	// queued on the held write lock, then cancel and release.
	deadline := time.Now().Add(5 * time.Second)
	for {
		rn.mu.Lock()
		queued := len(rn.pending) > 0
		rn.mu.Unlock()
		if queued {
			break
		}
		if time.Now().After(deadline) {
			rn.writeMu.Unlock()
			t.Fatal("run_turn request never queued on the write lock")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	rn.writeMu.Unlock()

	var res result
	select {
	case res = <-resCh:
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after write-lock release")
	}
	if res.reply != "" {
		t.Fatalf("expected empty reply, got %q", res.reply)
	}
	if !errors.Is(res.err, ErrTurnNotSent) {
		t.Fatalf("expected ErrTurnNotSent for write-lock cancel, got %v", res.err)
	}
	if !errors.Is(res.err, context.Canceled) {
		t.Fatalf("cancel cause must be preserved, got %v", res.err)
	}
	if errors.Is(res.err, ErrTurnOutcomeUnknown) {
		t.Fatalf("a provably unsent turn must not be outcome_unknown, got %v", res.err)
	}
	if d.Sent() {
		t.Fatal("delivery marker must stay unset when the write is aborted at the lock")
	}

	rn.mu.Lock()
	pending := len(rn.pending)
	rn.mu.Unlock()
	if pending != 0 {
		t.Fatalf("pending entries = %d, want 0 (aborted request must be cleaned up)", pending)
	}

	settlePeerFrames()
	if c := frames.Load(); c != 0 {
		t.Fatalf("peer received %d frames, want 0 (cancelled turn must never reach the wire)", c)
	}
}
