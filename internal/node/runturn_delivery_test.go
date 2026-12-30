package node

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/workspace"
	"github.com/gorilla/websocket"
)

// startTurnPeer starts a minimal worker-side websocket peer and returns a
// RemoteNode wired to the hub end of the connection. The peer connection is
// handed to script inside the HTTP handler goroutine; nothing is read or
// written unless the script does it, and the RemoteNode read loop only runs
// when the test starts it explicitly — every delivery outcome is scripted,
// never timed.
func startTurnPeer(t *testing.T, script func(*websocket.Conn)) *RemoteNode {
	t.Helper()
	mgr := NewManager(NewLocalNode(workspace.NewManager(t.TempDir()), nil), nil, "", nil)
	ready := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := wsUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		ready <- c
		script(c)
	}))
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	hubConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		srv.Close()
		t.Fatalf("dial turn peer: %v", err)
	}
	var peerConn *websocket.Conn
	select {
	case peerConn = <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("turn peer did not accept the websocket")
	}
	rn := newRemoteNode(mgr, hubConn, "conn-test", NodeInfo{
		ID:       "w-turn-test",
		Name:     "w-turn-test",
		Online:   true,
		Runtimes: []string{"mock"},
	})
	t.Cleanup(func() {
		_ = peerConn.Close()
		_ = hubConn.Close()
		rn.close()
		srv.Close()
	})
	return rn
}

func turnPeerRuntime(t *testing.T, rn *RemoteNode) runtime.Runtime {
	t.Helper()
	rt, ok := rn.Runtime("mock")
	if !ok {
		t.Fatal("mock runtime not advertised")
	}
	return rt
}

// A connection already closed before the request is attempted provably never
// carried the run_turn frame: RunTurn must report ErrTurnNotSent (still
// matching ErrNodeOffline) and never ErrTurnOutcomeUnknown.
func TestRunTurnNotSentWhenConnectionClosedBeforeWrite(t *testing.T) {
	rn := startTurnPeer(t, func(*websocket.Conn) {})
	rt := turnPeerRuntime(t, rn)

	rn.close()

	reply, err := rt.RunTurn(context.Background(), "sess-1", "hello", nil)
	if reply != "" {
		t.Fatalf("expected empty reply, got %q", reply)
	}
	if !errors.Is(err, ErrTurnNotSent) {
		t.Fatalf("expected ErrTurnNotSent, got %v", err)
	}
	if !errors.Is(err, ErrNodeOffline) {
		t.Fatalf("ErrTurnNotSent must remain compatible with ErrNodeOffline checks, got %v", err)
	}
	if errors.Is(err, ErrTurnOutcomeUnknown) {
		t.Fatalf("a provably unsent turn must not be outcome_unknown, got %v", err)
	}

	// A cancelled caller context does not change the verdict: nothing was
	// ever written, so there is nothing to cancel remotely.
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := rt.RunTurn(cancelled, "sess-1", "hello again", nil); !errors.Is(err, ErrTurnNotSent) ||
		errors.Is(err, ErrTurnOutcomeUnknown) {
		t.Fatalf("closed-before-send with cancelled ctx: got %v", err)
	}
}

// A write that was attempted but failed may have partially reached the peer:
// delivery cannot be ruled out, so the outcome must stay unknown and must
// never be labelled as not sent.
func TestRunTurnSendFailureIsOutcomeUnknown(t *testing.T) {
	rn := startTurnPeer(t, func(*websocket.Conn) {})
	rt := turnPeerRuntime(t, rn)

	// Kill the transport without marking the node closed, so call() passes
	// the closed check and fails inside writeEnvelope.
	_ = rn.conn.Close()

	reply, err := rt.RunTurn(context.Background(), "sess-1", "hello", nil)
	if reply != "" {
		t.Fatalf("expected empty reply, got %q", reply)
	}
	if !errors.Is(err, ErrTurnOutcomeUnknown) {
		t.Fatalf("expected ErrTurnOutcomeUnknown for attempted-but-failed send, got %v", err)
	}
	if errors.Is(err, ErrTurnNotSent) {
		t.Fatalf("an attempted send must never be reported as not sent, got %v", err)
	}
}

// The request is fully received by the peer and the connection then drops
// before any response: the turn may be running remotely, so the outcome is
// unknown — never not-sent.
func TestRunTurnInFlightDisconnectIsOutcomeUnknown(t *testing.T) {
	rn := startTurnPeer(t, func(c *websocket.Conn) {
		var env Envelope
		if err := c.ReadJSON(&env); err != nil {
			return
		}
		_ = c.Close()
	})
	go rn.run()
	rt := turnPeerRuntime(t, rn)

	reply, err := rt.RunTurn(context.Background(), "sess-1", "hello", nil)
	if reply != "" {
		t.Fatalf("expected empty reply, got %q", reply)
	}
	if !errors.Is(err, ErrTurnOutcomeUnknown) {
		t.Fatalf("expected ErrTurnOutcomeUnknown for in-flight disconnect, got %v", err)
	}
	if errors.Is(err, ErrTurnNotSent) {
		t.Fatalf("an in-flight disconnect must never be reported as not sent, got %v", err)
	}
}

// A definitive run_turn response round-trips untouched.
func TestRunTurnDeliversResponse(t *testing.T) {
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

	reply, err := rt.RunTurn(context.Background(), "sess-1", "hello", nil)
	if err != nil {
		t.Fatalf("RunTurn failed: %v", err)
	}
	if reply != "peer-reply" {
		t.Fatalf("unexpected reply: %q", reply)
	}
}
