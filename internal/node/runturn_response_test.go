package node

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"github.com/gorilla/websocket"
)

// stubTurnRuntime returns a fixed RunTurn result without emitting events —
// the shape that proves receipt evidence cannot rely on event traffic.
type stubTurnRuntime struct {
	reply string
	err   error
}

func (s *stubTurnRuntime) EnsureSession(_ context.Context, _ store.Agent, _ store.Thread, _ string) (string, error) {
	return "stub-sess", nil
}

func (s *stubTurnRuntime) RunTurn(_ context.Context, _, _ string, _ func(runtime.Event)) (string, error) {
	return s.reply, s.err
}

func (s *stubTurnRuntime) Cancel(_ string) error { return nil }

// startResponseHookWorker runs a real Worker against the test hub with the
// given runtime map and returns its shutdown func.
func startResponseHookWorker(t *testing.T, wsURL, nodeID string, runtimes map[string]runtime.Runtime) func() {
	t.Helper()
	w, err := NewWorker(WorkerConfig{
		HubURL:        wsURL,
		Token:         "tok",
		NodeID:        nodeID,
		WorkspaceRoot: filepath.Join(t.TempDir(), "worker-ws"),
		Runtimes:      runtimes,
	})
	if err != nil {
		t.Fatal(err)
	}
	workerCtx, workerCancel := context.WithCancel(context.Background())
	workerDone := make(chan error, 1)
	go func() { workerDone <- w.Run(workerCtx) }()
	return func() {
		workerCancel()
		select {
		case <-workerDone:
		case <-time.After(3 * time.Second):
		}
		w.Shutdown()
	}
}

func waitForHook(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func remoteTurnRuntime(t *testing.T, mgr *Manager, nodeID, rtName string) runtime.Runtime {
	t.Helper()
	exec, err := mgr.Get(nodeID)
	if err != nil {
		t.Fatalf("node %s not online: %v", nodeID, err)
	}
	rt, ok := exec.Runtime(rtName)
	if !ok {
		t.Fatalf("runtime %q not advertised by node %s", rtName, nodeID)
	}
	return rt
}

// A clean run_turn reply that carries no runtime events still proves the
// request reached the executor: the receipt hook fires exactly once, and it
// has already run by the time RunTurn returns.
func TestRunTurnResponseHookFiresOnCleanReply(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	stop := startResponseHookWorker(t, wsURL, "node-rh", map[string]runtime.Runtime{
		"mock": &fastRuntime{reply: "ok-reply"},
	})
	defer stop()
	waitNodeOnline(t, mgr, "node-rh", nil)
	rt := remoteTurnRuntime(t, mgr, "node-rh", "mock")

	var fired atomic.Int32
	reply, err := rt.RunTurn(
		WithRunTurnResponse(context.Background(), func() { fired.Add(1) }),
		"sess-1", "hi", nil,
	)
	if err != nil {
		t.Fatalf("RunTurn failed: %v", err)
	}
	if reply != "ok-reply" {
		t.Fatalf("unexpected reply %q", reply)
	}
	// No sleep: the hook runs before the response is delivered, so it must
	// already have fired when RunTurn returns.
	if got := fired.Load(); got != 1 {
		t.Fatalf("receipt hook fired %d times, want exactly 1", got)
	}
}

// Error replies with no events — plain errors, auth_required and a
// worker-reported outcome_unknown — are all genuine responses and must
// fire the hook while preserving the existing error chain.
func TestRunTurnResponseHookFiresOnErrorReplies(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	stop := startResponseHookWorker(t, wsURL, "node-rh", map[string]runtime.Runtime{
		"plain":   &stubTurnRuntime{err: errors.New("worker exploded")},
		"auth":    &stubTurnRuntime{err: runtime.ErrAuthRequired},
		"unknown": &stubTurnRuntime{err: fmt.Errorf("%w: proc died mid-turn", runtime.ErrOutcomeUnknown)},
	})
	defer stop()
	waitNodeOnline(t, mgr, "node-rh", nil)

	cases := []struct {
		name string
		rt   string
		// check validates the returned error chain.
		check func(t *testing.T, err error)
	}{
		{"plain error", "plain", func(t *testing.T, err error) {
			if err == nil || !strings.Contains(err.Error(), "worker exploded") {
				t.Fatalf("expected plain worker error, got %v", err)
			}
			if errors.Is(err, ErrTurnOutcomeUnknown) || errors.Is(err, runtime.ErrAuthRequired) {
				t.Fatalf("error chain corrupted: %v", err)
			}
		}},
		{"auth required", "auth", func(t *testing.T, err error) {
			if !errors.Is(err, runtime.ErrAuthRequired) {
				t.Fatalf("expected auth_required chain, got %v", err)
			}
		}},
		{"worker outcome_unknown", "unknown", func(t *testing.T, err error) {
			if !errors.Is(err, ErrTurnOutcomeUnknown) {
				t.Fatalf("expected ErrTurnOutcomeUnknown chain, got %v", err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rt := remoteTurnRuntime(t, mgr, "node-rh", tc.rt)
			var fired atomic.Int32
			_, err := rt.RunTurn(
				WithRunTurnResponse(context.Background(), func() { fired.Add(1) }),
				"sess-1", "hi", nil,
			)
			tc.check(t, err)
			if got := fired.Load(); got != 1 {
				t.Fatalf("receipt hook fired %d times, want exactly 1", got)
			}
		})
	}
}

// manualWorkerPeer completes the hello handshake and records every request
// envelope without answering it, so a test controls exactly which response
// frames reach the hub and in which order.
type manualWorkerPeer struct {
	conn   *websocket.Conn
	connID string
	done   chan struct{}

	writeMu sync.Mutex
	mu      sync.Mutex
	reqs    []Envelope
}

func dialManualWorker(t *testing.T, wsURL, token, nodeID string) *manualWorkerPeer {
	t.Helper()
	header := http.Header{}
	header.Set("Authorization", "Bearer "+token)
	conn, resp, err := websocket.DefaultDialer.Dial(wsURL, header)
	if err != nil {
		if resp != nil {
			t.Fatalf("dial worker websocket: http %d: %v", resp.StatusCode, err)
		}
		t.Fatalf("dial worker websocket: %v", err)
	}
	conn.SetReadLimit(wsMaxMessageSize)

	info := NodeInfo{ID: nodeID, Name: nodeID, Runtimes: []string{"mock"}, Online: true}
	if err := conn.WriteJSON(Envelope{Type: msgTypeHello, Payload: mustMarshal(info)}); err != nil {
		t.Fatalf("send hello: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
	var ack Envelope
	if err := conn.ReadJSON(&ack); err != nil {
		t.Fatalf("read hello_ack: %v", err)
	}
	if ack.Type != msgTypeHelloAck || ack.Error != "" {
		t.Fatalf("hello rejected: type=%q error=%q", ack.Type, ack.Error)
	}
	if ack.ConnID == "" {
		t.Fatal("hello_ack missing conn_id")
	}

	p := &manualWorkerPeer{conn: conn, connID: ack.ConnID, done: make(chan struct{})}
	go p.readLoop()
	return p
}

func (p *manualWorkerPeer) readLoop() {
	defer close(p.done)
	for {
		_ = p.conn.SetReadDeadline(time.Now().Add(wsReadTimeout))
		var env Envelope
		if err := p.conn.ReadJSON(&env); err != nil {
			return
		}
		switch env.Type {
		case msgTypePing:
			p.writeRaw(Envelope{Type: msgTypePong, ConnID: p.connID})
		case msgTypeReq:
			p.mu.Lock()
			p.reqs = append(p.reqs, env)
			p.mu.Unlock()
		}
	}
}

// writeRaw writes one envelope verbatim (conn id included) under the peer's
// single-writer lock.
func (p *manualWorkerPeer) writeRaw(env Envelope) {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	_ = p.conn.WriteJSON(env)
}

// send answers with the peer's real connection id, like a worker frame.
func (p *manualWorkerPeer) send(env Envelope) {
	env.ConnID = p.connID
	p.writeRaw(env)
}

func (p *manualWorkerPeer) received() []Envelope {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]Envelope(nil), p.reqs...)
}

// waitRequest blocks until the peer has received more than prior request
// envelopes for method and returns the newest one.
func (p *manualWorkerPeer) waitRequest(t *testing.T, method string, prior int) Envelope {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		seen := 0
		var last Envelope
		for _, r := range p.received() {
			if r.Method == method {
				seen++
				last = r
			}
		}
		if seen > prior {
			return last
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("request %q never reached the peer", method)
	return Envelope{}
}

func (p *manualWorkerPeer) close() {
	_ = p.conn.Close()
	<-p.done
}

// The hook is bound to THIS turn's connection generation and request id:
// responses on a foreign conn_id or with an unrelated request id are
// dropped before they can count, and only the exact match fires — once.
func TestRunTurnResponseHookRequiresMatchingConnAndRequest(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialManualWorker(t, wsURL, "tok", "node-rh")
	defer peer.close()
	waitNodeOnline(t, mgr, "node-rh", nil)
	rt := remoteTurnRuntime(t, mgr, "node-rh", "mock")

	var fired atomic.Int32
	resCh := make(chan error, 1)
	go func() {
		_, err := rt.RunTurn(
			WithRunTurnResponse(context.Background(), func() { fired.Add(1) }),
			"sess-1", "hi", nil,
		)
		resCh <- err
	}()

	// Wait for the run_turn request to reach the peer and learn its id.
	var reqID string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && reqID == "" {
		for _, r := range peer.received() {
			if r.Method == methodRuntimeRunTurn {
				reqID = r.ID
			}
		}
		if reqID == "" {
			time.Sleep(10 * time.Millisecond)
		}
	}
	if reqID == "" {
		t.Fatal("run_turn request never reached the peer")
	}

	// A response stamped with a foreign conn generation must be dropped.
	peer.writeRaw(Envelope{Type: msgTypeResp, ID: reqID, ConnID: "conn-bogus", Error: "stale"})
	// A response on the right conn but with an unrelated request id must
	// not match either.
	peer.send(Envelope{Type: msgTypeResp, ID: "conn-1-req-999999", Error: "wrong id"})

	time.Sleep(300 * time.Millisecond)
	if got := fired.Load(); got != 0 {
		t.Fatalf("hook fired %d times for non-matching responses, want 0", got)
	}
	select {
	case err := <-resCh:
		t.Fatalf("RunTurn returned %v before the matching response", err)
	default:
	}

	// The matching response — here an error reply carrying no payload —
	// is genuine receipt evidence.
	peer.send(Envelope{Type: msgTypeResp, ID: reqID, Error: "boom"})
	select {
	case err := <-resCh:
		if err == nil || !strings.Contains(err.Error(), "boom") {
			t.Fatalf("expected worker error reply, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after matching response")
	}
	if got := fired.Load(); got != 1 {
		t.Fatalf("receipt hook fired %d times, want exactly 1", got)
	}

	// A duplicate response for the same request id cannot fire again.
	peer.send(Envelope{Type: msgTypeResp, ID: reqID, Error: "boom"})
	time.Sleep(300 * time.Millisecond)
	if got := fired.Load(); got != 1 {
		t.Fatalf("receipt hook fired %d times after duplicate response, want 1", got)
	}
}

// Receipt evidence requires an actual response frame while the call is
// still live: a request that is written and executing, a local
// cancellation (whose own runtime.cancel reply carries a different
// request id), a reply landing after the call ended, and a disconnect
// with no reply must all stay silent.
func TestRunTurnResponseHookSilentWithoutGenuineResponse(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	gateA := newGateRuntime("late-a")
	gateB := newGateRuntime("late-b")
	stop := startResponseHookWorker(t, wsURL, "node-rh", map[string]runtime.Runtime{
		"gate-a": gateA,
		"gate-b": gateB,
	})
	defer func() { stop(); gateA.unblock(); gateB.unblock() }()
	rn := waitNodeOnline(t, mgr, "node-rh", nil)

	rtA := remoteTurnRuntime(t, mgr, "node-rh", "gate-a")
	rtB := remoteTurnRuntime(t, mgr, "node-rh", "gate-b")

	// --- Turn A: local cancellation -------------------------------------
	var firedA atomic.Int32
	turnCtx, cancelTurn := context.WithCancel(context.Background())
	resChA := make(chan error, 1)
	go func() {
		_, err := rtA.RunTurn(
			WithRunTurnResponse(turnCtx, func() { firedA.Add(1) }),
			"sess-a", "slow", nil,
		)
		resChA <- err
	}()
	select {
	case <-gateA.started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never started turn A")
	}
	// The request is on the wire and executing — write success alone is
	// not receipt evidence.
	if firedA.Load() != 0 {
		t.Fatal("hook fired before any response arrived")
	}

	// An unrelated RPC answered on the same connection must not count.
	if _, err := rtA.EnsureSession(context.Background(), store.Agent{ID: "a"}, store.Thread{ID: "th"}, "sys"); err != nil {
		t.Fatalf("control RPC failed: %v", err)
	}
	if firedA.Load() != 0 {
		t.Fatal("hook fired for another RPC's response")
	}

	cancelTurn()
	// The worker's cancel confirmation waits for the turn to actually
	// stop; gateA ignores the turn context, so release it now — the
	// stop stays unconfirmed (cancelled:false) and the delivered turn
	// resolves as outcome_unknown rather than a plain cancel.
	gateA.unblock()
	select {
	case err := <-resChA:
		if !errors.Is(err, ErrTurnOutcomeUnknown) {
			t.Fatalf("expected ErrTurnOutcomeUnknown, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after cancel")
	}
	// The runtime.cancel reply lands on the same connection under a
	// different request id — still no turn receipt evidence.
	time.Sleep(300 * time.Millisecond)
	if firedA.Load() != 0 {
		t.Fatal("hook fired for local cancel / cancel response")
	}
	// Cancellation ended the call, so the receipt hook was dropped with
	// the pending entry: the worker's genuine but LATE run_turn reply —
	// released by the unblock above — must not fire it.
	time.Sleep(300 * time.Millisecond)
	if firedA.Load() != 0 {
		t.Fatal("hook fired for a response arriving after cancellation")
	}

	// --- Turn B: disconnect without any response -------------------------
	var firedB atomic.Int32
	resChB := make(chan error, 1)
	go func() {
		_, err := rtB.RunTurn(
			WithRunTurnResponse(context.Background(), func() { firedB.Add(1) }),
			"sess-b", "slow", nil,
		)
		resChB <- err
	}()
	select {
	case <-gateB.started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never started turn B")
	}
	rn.close()
	select {
	case err := <-resChB:
		if !errors.Is(err, ErrTurnOutcomeUnknown) {
			t.Fatalf("expected ErrTurnOutcomeUnknown, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after disconnect")
	}
	// No response ever arrived — outcome_unknown from a silent drop is not
	// receipt evidence.
	time.Sleep(300 * time.Millisecond)
	if firedB.Load() != 0 {
		t.Fatal("hook fired without a worker response")
	}
	gateB.unblock()
	time.Sleep(300 * time.Millisecond)
	if firedB.Load() != 0 {
		t.Fatal("hook fired for a response that never arrived")
	}
}

// A send that fails before any byte reaches the worker registers and then
// drops the hook: nothing was delivered, so nothing can be received.
func TestRunTurnResponseHookSilentOnSendFailure(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialFakeWorker(t, wsURL, "tok", "node-rh")
	defer peer.close()
	rn := waitNodeOnline(t, mgr, "node-rh", nil)
	rt := remoteTurnRuntime(t, mgr, "node-rh", "mock")

	// Kill the socket so the run_turn write fails after the hook was
	// registered; no response can ever arrive for it.
	_ = rn.conn.Close()

	var fired atomic.Int32
	_, err := rt.RunTurn(
		WithRunTurnResponse(context.Background(), func() { fired.Add(1) }),
		"sess-1", "hi", nil,
	)
	if err == nil {
		t.Fatal("expected RunTurn to fail on closed connection")
	}
	if fired.Load() != 0 {
		t.Fatal("hook fired on send failure")
	}
}

// A request that was genuinely written but whose caller cancelled before
// any reply must have BOTH maps cleaned: the worker reply released only
// after RunTurn returned finds no pending channel and no receipt hook, so
// the callback stays at zero. A control round-trip answered behind the
// late reply on the same ordered connection proves the read loop already
// consumed that frame before the assertion runs.
func TestRunTurnResponseHookCancelThenLateReplySilent(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialManualWorker(t, wsURL, "tok", "node-rh")
	defer peer.close()
	rn := waitNodeOnline(t, mgr, "node-rh", nil)
	rt := remoteTurnRuntime(t, mgr, "node-rh", "mock")

	var fired atomic.Int32
	turnCtx, cancelTurn := context.WithCancel(context.Background())
	resCh := make(chan error, 1)
	go func() {
		_, err := rt.RunTurn(
			WithRunTurnResponse(turnCtx, func() { fired.Add(1) }),
			"sess-1", "hi", nil,
		)
		resCh <- err
	}()

	// The run_turn request is really on the wire before we cancel.
	req := peer.waitRequest(t, methodRuntimeRunTurn, 0)

	// Cancelling makes RunTurn relay runtime.cancel on a fresh bounded
	// context; answer it so the cancelled call can return promptly.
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

	// Cancellation completed the call: the request id must be gone from
	// both the pending and receipt-hook maps — nothing may leak.
	rn.mu.Lock()
	_, pendingLeft := rn.pending[req.ID]
	pendingN := len(rn.pending)
	hooksN := len(rn.respHooks)
	rn.mu.Unlock()
	if pendingLeft || pendingN != 0 {
		t.Fatalf("pending map not cleaned after cancel: hasReq=%v len=%d", pendingLeft, pendingN)
	}
	if hooksN != 0 {
		t.Fatalf("respHooks leaked %d entries after cancel", hooksN)
	}

	// Only NOW does the worker's reply arrive — too late to count.
	peer.send(Envelope{Type: msgTypeResp, ID: req.ID, Error: "late reply"})

	// A control request answered behind the late reply on the same ordered
	// connection proves the read loop already consumed the late frame.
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

	if got := fired.Load(); got != 0 {
		t.Fatalf("receipt hook fired %d times for a post-cancel reply, want 0", got)
	}
}

// The read loop pops the hook under rn.mu before invoking it, so a
// response dequeued before the cancellation cleanup is genuine receipt
// evidence AND is owed to the caller: the matched reply is delivered
// even though the caller cancelled while the hook was still running.
// The call keeps waiting for the in-flight delivery — it does NOT
// return ctx.Err() — then surfaces the decoded response once the hooks
// finish, and a duplicate reply cannot fire the hook again.
func TestRunTurnResponseHookInFlightCallbackSurvivesCancel(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	peer := dialManualWorker(t, wsURL, "tok", "node-rh")
	defer peer.close()
	rn := waitNodeOnline(t, mgr, "node-rh", nil)

	hookEntered := make(chan struct{})
	releaseHook := make(chan struct{})
	var fired atomic.Int32
	hook := func() {
		close(hookEntered)
		<-releaseHook
		fired.Add(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	resCh := make(chan error, 1)
	var out runTurnResp
	go func() {
		resCh <- rn.callWithResponseHook(ctx, methodRuntimeRunTurn, runTurnReq{
			Runtime: "mock", SessionID: "sess-1", RunID: "run-hook-race",
		}, &out, responseHooks{receipt: hook})
	}()

	req := peer.waitRequest(t, methodRuntimeRunTurn, 0)
	// The matching response is read and its hook dequeued; the hook then
	// blocks on the read loop, holding the "already extracted" window
	// open while the caller cancels.
	peer.send(Envelope{Type: msgTypeResp, ID: req.ID})

	select {
	case <-hookEntered:
	case <-time.After(5 * time.Second):
		t.Fatal("hook was not invoked for the matching response")
	}

	cancel()
	// The response was already matched, so the call must keep waiting
	// for the in-flight delivery rather than reporting the cancel.
	select {
	case err := <-resCh:
		t.Fatalf("call returned %v while the matched response was still mid-delivery", err)
	case <-time.After(300 * time.Millisecond):
	}

	// Releasing the hook lets the already-dequeued receipt fire once and
	// the matched reply — an empty success envelope here — is delivered
	// to the caller as the decoded response, not ctx.Err().
	close(releaseHook)
	select {
	case err := <-resCh:
		if err != nil {
			t.Fatalf("expected matched response delivery, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("call did not return after the hook completed")
	}
	if fired.Load() != 1 {
		t.Fatalf("receipt hook fired %d times, want exactly 1", fired.Load())
	}

	// A duplicate reply for the same id cannot fire it again, and both
	// maps stay clean.
	peer.send(Envelope{Type: msgTypeResp, ID: req.ID, Error: "dup"})
	time.Sleep(300 * time.Millisecond)
	if got := fired.Load(); got != 1 {
		t.Fatalf("hook fired %d times, want exactly 1", got)
	}
	rn.mu.Lock()
	hooksN := len(rn.respHooks)
	pendingN := len(rn.pending)
	rn.mu.Unlock()
	if hooksN != 0 || pendingN != 0 {
		t.Fatalf("maps not clean after cancel: respHooks=%d pending=%d", hooksN, pendingN)
	}
}
