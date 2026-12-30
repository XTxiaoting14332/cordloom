package node

import (
	"context"
	"errors"
	"testing"

	"cordloom/internal/runtime"
	"github.com/gorilla/websocket"
)

// turnMetaWithDelivery returns a context carrying a fresh TurnDelivery
// marker plus an optional PreDispatch hook — the same wiring the DAG
// engine installs for task/review turns.
func turnMetaWithDelivery(d *runtime.TurnDelivery, preDispatch func()) context.Context {
	return runtime.WithTurnMeta(context.Background(), runtime.TurnMeta{
		TurnDelivery: d,
		PreDispatch:  preDispatch,
	})
}

// A connection already closed before the request is attempted provably
// never carried the run_turn frame: the delivery marker must stay unset
// so the node-offline scan can keep treating the turn as pre-delivery.
func TestTurnDeliveryUnmarkedWhenClosedBeforeWrite(t *testing.T) {
	rn := startTurnPeer(t, func(*websocket.Conn) {})
	rt := turnPeerRuntime(t, rn)

	rn.close()

	d := runtime.NewTurnDelivery()
	_, err := rt.RunTurn(turnMetaWithDelivery(d, nil), "sess-1", "hello", nil)
	if !errors.Is(err, ErrTurnNotSent) {
		t.Fatalf("expected ErrTurnNotSent, got %v", err)
	}
	if d.Sent() {
		t.Fatal("delivery marker must stay unset when the closed check rejects the write")
	}
}

// The marker is set at the write boundary — after the closed check
// passes, before the frame is written. A send that was attempted but
// failed may have partially reached the peer, so the marker must be set
// even though the outcome stays unknown.
func TestTurnDeliveryMarkedOnAttemptedSend(t *testing.T) {
	rn := startTurnPeer(t, func(*websocket.Conn) {})
	rt := turnPeerRuntime(t, rn)

	// Kill the transport without marking the node closed, so the closed
	// check passes and the marker is set before writeEnvelope fails.
	_ = rn.conn.Close()

	d := runtime.NewTurnDelivery()
	_, err := rt.RunTurn(turnMetaWithDelivery(d, nil), "sess-1", "hello", nil)
	if !errors.Is(err, ErrTurnOutcomeUnknown) {
		t.Fatalf("expected ErrTurnOutcomeUnknown, got %v", err)
	}
	if !d.Sent() {
		t.Fatal("delivery marker must be set once the send boundary is crossed")
	}
}

// A definitive run_turn response means the request provably crossed the
// boundary: the marker stays set after RunTurn returns.
func TestTurnDeliveryMarkedOnSuccessfulSend(t *testing.T) {
	rn := startTurnPeer(t, func(c *websocket.Conn) {
		var env Envelope
		if err := c.ReadJSON(&env); err != nil {
			return
		}
		if env.Method != methodRuntimeRunTurn {
			return
		}
		_ = c.WriteJSON(Envelope{
			Type:    msgTypeResp,
			ID:      env.ID,
			ConnID:  env.ConnID,
			Payload: mustMarshal(runTurnResp{Reply: "peer-reply"}),
		})
	})
	go rn.run()
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	reply, err := rt.RunTurn(turnMetaWithDelivery(d, nil), "sess-1", "hello", nil)
	if err != nil {
		t.Fatalf("RunTurn failed: %v", err)
	}
	if reply != "peer-reply" {
		t.Fatalf("unexpected reply: %q", reply)
	}
	if !d.Sent() {
		t.Fatal("delivery marker must be set after a delivered run_turn")
	}
}

// The PreDispatch hook runs inside RunTurn after the turn is registered
// but before the transport's closed check: a disconnect completing in
// that window must leave the marker unset — the marker, not RunTurn
// entry, is what proves delivery.
func TestPreDispatchRunsBeforeClosedCheckWithUnsentMarker(t *testing.T) {
	rn := startTurnPeer(t, func(*websocket.Conn) {})
	rt := turnPeerRuntime(t, rn)

	d := runtime.NewTurnDelivery()
	var hookRan bool
	preDispatch := func() {
		hookRan = true
		if d.Sent() {
			t.Error("delivery marker must be unset inside PreDispatch")
		}
		// Same-generation disconnect completing its close bookkeeping
		// before the transport's closed check runs.
		rn.close()
	}

	_, err := rt.RunTurn(turnMetaWithDelivery(d, preDispatch), "sess-1", "hello", nil)
	if !hookRan {
		t.Fatal("PreDispatch hook never ran")
	}
	if !errors.Is(err, ErrTurnNotSent) {
		t.Fatalf("expected ErrTurnNotSent after in-window disconnect, got %v", err)
	}
	if d.Sent() {
		t.Fatal("delivery marker must stay unset: the closed check rejected the write")
	}
}
