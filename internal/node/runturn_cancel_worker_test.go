package node

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"github.com/gorilla/websocket"
)

// gateTurnRuntime blocks inside RunTurn until the turn is released or its
// context dies, recording every invocation — the probe for whether a
// cancelled turn actually reached the runtime.
type gateTurnRuntime struct {
	mu          sync.Mutex
	runCalls    int
	runCtx      context.Context
	entered     chan struct{}
	release     chan struct{}
	releaseOnce sync.Once
	cancelErr   error
	cancelHits  int
}

func newGateTurnRuntime() *gateTurnRuntime {
	return &gateTurnRuntime{
		entered: make(chan struct{}, 1),
		release: make(chan struct{}),
	}
}

func (g *gateTurnRuntime) EnsureSession(_ context.Context, _ store.Agent, _ store.Thread, _ string) (string, error) {
	return "sess-gate", nil
}

func (g *gateTurnRuntime) RunTurn(ctx context.Context, _ string, _ string, _ func(runtime.Event)) (string, error) {
	g.mu.Lock()
	g.runCalls++
	g.runCtx = ctx
	g.mu.Unlock()
	select {
	case g.entered <- struct{}{}:
	default:
	}
	select {
	case <-g.release:
		return "gate-done", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (g *gateTurnRuntime) Cancel(string) error {
	g.mu.Lock()
	g.cancelHits++
	g.mu.Unlock()
	return g.cancelErr
}

func (g *gateTurnRuntime) calls() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.runCalls
}

func (g *gateTurnRuntime) turnCtx() context.Context {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.runCtx
}

func (g *gateTurnRuntime) cancels() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.cancelHits
}

func (g *gateTurnRuntime) finish() { g.releaseOnce.Do(func() { close(g.release) }) }

func (g *gateTurnRuntime) waitEntered(t *testing.T) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("runtime RunTurn was never entered")
	}
}

// workerConnFixture wires a real workerConn to one end of a websocket
// pair. Requests are driven through handleReq directly — the same entry
// point the read loop's per-request goroutines use — while responses are
// read back from the peer end. Driving handleReq sequentially gives
// tests deterministic control over handler ordering that the real
// goroutine dispatch cannot guarantee (a cancel may legitimately overtake
// run_turn's registration).
type workerConnFixture struct {
	wc   *workerConn
	peer *websocket.Conn
	resp chan Envelope
}

func newWorkerConnFixture(t *testing.T, rt runtime.Runtime) *workerConnFixture {
	t.Helper()
	peerCh := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := wsUpgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		peerCh <- c
	}))
	t.Cleanup(srv.Close)
	workerSide, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial worker conn fixture: %v", err)
	}
	var peer *websocket.Conn
	select {
	case peer = <-peerCh:
	case <-time.After(5 * time.Second):
		t.Fatal("fixture peer did not accept the websocket")
	}
	w := &Worker{
		runtimes: map[string]runtime.Runtime{"mock": rt},
		conns:    map[*workerConn]struct{}{},
	}
	wc := newWorkerConn(w, workerSide, context.Background(), func() {})
	wc.connID = "conn-fixture"
	f := &workerConnFixture{wc: wc, peer: peer, resp: make(chan Envelope, 16)}
	go func() {
		for {
			var env Envelope
			if err := peer.ReadJSON(&env); err != nil {
				return
			}
			f.resp <- env
		}
	}()
	t.Cleanup(func() {
		_ = peer.Close()
		_ = workerSide.Close()
		wc.close()
	})
	return f
}

func (f *workerConnFixture) sendReq(id, method string, payload any) {
	f.wc.handleReq(Envelope{
		Type:    msgTypeReq,
		ID:      id,
		Method:  method,
		Payload: mustMarshal(payload),
	})
}

func (f *workerConnFixture) sendReqAsync(id, method string, payload any) {
	go f.sendReq(id, method, payload)
}

func (f *workerConnFixture) awaitResp(t *testing.T, id string) Envelope {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case env := <-f.resp:
			if env.Type == msgTypeResp && env.ID == id {
				return env
			}
		case <-time.After(time.Until(deadline)):
			t.Fatalf("no response for request %q", id)
		}
	}
}

func decodeCancelResp(t *testing.T, env Envelope) cancelResp {
	t.Helper()
	var cr cancelResp
	if err := json.Unmarshal(env.Payload, &cr); err != nil {
		t.Fatalf("cancel response payload undecodable: %v", err)
	}
	return cr
}

func turnReqEnv(runID, sessionID string) runTurnReq {
	return runTurnReq{
		Runtime:   "mock",
		SessionID: sessionID,
		Prompt:    "hello",
		RunID:     runID,
	}
}

// A runtime.cancel whose handler goroutine overtakes run_turn's
// registration tombstones the run id: the late-arriving turn is refused
// before any runtime work starts, and the cancel reports a verifiable
// confirmation — the worker guarantees the run id will never execute.
func TestWorkerCancelBeforeRunTurnRegistrationAbortsTurn(t *testing.T) {
	rt := newGateTurnRuntime()
	f := newWorkerConnFixture(t, rt)

	// The cancel is processed while no turn is registered — exactly the
	// reorder the per-request goroutines allow on the wire.
	f.sendReq("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-1",
	})
	resp := f.awaitResp(t, "c1")
	if resp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", resp.Error)
	}
	if cr := decodeCancelResp(t, resp); !cr.Cancelled {
		t.Fatal("tombstoned cancel must confirm: the run id is guaranteed to abort on arrival")
	}
	if rt.cancels() != 0 {
		t.Fatal("rt.Cancel must not run for a cancel that matched no live turn")
	}

	// run_turn registers late: the tombstone is consumed and the runtime
	// is never invoked — the cancelled turn provably never executes.
	f.sendReqAsync("r1", methodRuntimeRunTurn, turnReqEnv("run-1", "sess-1"))
	resp = f.awaitResp(t, "r1")
	if resp.Error == "" {
		t.Fatal("pre-cancelled run_turn must be refused, got success")
	}
	if got := rt.calls(); got != 0 {
		t.Fatalf("runtime RunTurn invoked %d times for a pre-cancelled turn, want 0", got)
	}

	// The finished (refused) run id is now "done": a repeat cancel can no
	// longer claim it stopped anything.
	f.sendReq("c2", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-1",
	})
	resp = f.awaitResp(t, "c2")
	if cr := decodeCancelResp(t, resp); cr.Cancelled {
		t.Fatal("cancel for an already-finished run id must report unconfirmed")
	}
}

// A cancel naming a run id must match ONLY that run: the session slot can
// hold a different turn of the same session, and the old code's
// sessTurn fallback would have killed it. The miss tombstones the named
// run (confirmed — it can never execute) without touching the sibling.
func TestWorkerCancelRunIDMissDoesNotCancelSiblingTurn(t *testing.T) {
	rt := newGateTurnRuntime()
	f := newWorkerConnFixture(t, rt)
	defer rt.finish()

	// Turn A registers and blocks inside RunTurn on sess-1.
	f.sendReqAsync("rA", methodRuntimeRunTurn, turnReqEnv("run-A", "sess-1"))
	rt.waitEntered(t)

	// Cancel names run-B on the same session: no live match, so run-B is
	// tombstoned (cancelled:true — guaranteed non-execution) while turn
	// A keeps running and rt.Cancel is never reached.
	f.sendReq("cB", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-B",
	})
	resp := f.awaitResp(t, "cB")
	if resp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", resp.Error)
	}
	if cr := decodeCancelResp(t, resp); !cr.Cancelled {
		t.Fatal("tombstoned run-B cancel must confirm non-execution")
	}
	if rt.cancels() != 0 {
		t.Fatal("rt.Cancel must not run for a RunID miss — it would kill the sibling turn's session")
	}
	if ctx := rt.turnCtx(); ctx == nil || ctx.Err() != nil {
		t.Fatal("sibling turn A was cancelled by a RunID miss for run-B")
	}

	// run-B arrives late: the tombstone aborts it; the runtime still saw
	// only turn A.
	f.sendReqAsync("rB", methodRuntimeRunTurn, turnReqEnv("run-B", "sess-1"))
	resp = f.awaitResp(t, "rB")
	if resp.Error == "" {
		t.Fatal("tombstoned run-B must be refused, got success")
	}
	if got := rt.calls(); got != 1 {
		t.Fatalf("runtime RunTurn invoked %d times, want 1 (only turn A)", got)
	}
	if ctx := rt.turnCtx(); ctx == nil || ctx.Err() != nil {
		t.Fatal("sibling turn A was cancelled by run-B's aborted registration")
	}

	// A precise cancel for run-A hits the live turn: confirmed, the turn
	// context dies, and rt.Cancel runs for session cleanup.
	f.sendReq("cA", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-A",
	})
	resp = f.awaitResp(t, "cA")
	if resp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", resp.Error)
	}
	if cr := decodeCancelResp(t, resp); !cr.Cancelled {
		t.Fatal("live turn cancel must confirm")
	}
	deadline := time.Now().Add(5 * time.Second)
	for rt.turnCtx() == nil || rt.turnCtx().Err() == nil {
		if time.Now().After(deadline) {
			t.Fatal("run-A turn context was not cancelled")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if rt.cancels() != 1 {
		t.Fatalf("rt.Cancel calls = %d, want 1 (live match only)", rt.cancels())
	}
}

// A cancel for a run id whose turn already finished must report
// unconfirmed: the turn ran to completion and its outcome was delivered
// (or lost) — claiming "cancelled" would hide a possibly-completed turn.
// Legacy session-scoped cancels (no run id) keep working through
// sessTurn and still reach rt.Cancel for session cleanup.
func TestWorkerCancelFinishedTurnIsUnconfirmed(t *testing.T) {
	rt := newGateTurnRuntime()
	f := newWorkerConnFixture(t, rt)

	f.sendReqAsync("r1", methodRuntimeRunTurn, turnReqEnv("run-done", "sess-1"))
	rt.waitEntered(t)
	rt.finish()
	resp := f.awaitResp(t, "r1")
	if resp.Error != "" {
		t.Fatalf("run_turn failed: %s", resp.Error)
	}

	// Wait until the handler's defer has unregistered and marked the run
	// done — the response is written before the defer runs.
	deadline := time.Now().Add(5 * time.Second)
	for {
		f.wc.turnMu.Lock()
		_, live := f.wc.turns["run-done"]
		_, done := f.wc.turnDone["run-done"]
		f.wc.turnMu.Unlock()
		if !live && done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("finished run was never marked done")
		}
		time.Sleep(5 * time.Millisecond)
	}

	f.sendReq("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-done",
	})
	resp = f.awaitResp(t, "c1")
	if resp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", resp.Error)
	}
	if cr := decodeCancelResp(t, resp); cr.Cancelled {
		t.Fatal("cancel for a finished turn must report unconfirmed")
	}
	if rt.cancels() != 0 {
		t.Fatal("rt.Cancel must not run for a finished-turn RunID cancel")
	}

	// Legacy session-scoped cancel (no run id): no live turn remains, so
	// cancelled:false — but rt.Cancel still runs as session cleanup,
	// preserving pre-RunID behavior for old hubs.
	f.sendReq("c2", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
	})
	resp = f.awaitResp(t, "c2")
	if resp.Error != "" {
		t.Fatalf("session cancel RPC failed: %s", resp.Error)
	}
	if cr := decodeCancelResp(t, resp); cr.Cancelled {
		t.Fatal("session cancel with no live turn must report unconfirmed")
	}
	if rt.cancels() != 1 {
		t.Fatalf("rt.Cancel calls = %d, want 1 (legacy session cleanup)", rt.cancels())
	}
}

// A runtime-level Cancel failure must surface as an RPC error — never a
// bare success the hub could mistake for a confirmed stop. The turn's own
// context was still cancelled first, so the turn itself is stopping.
func TestWorkerCancelRuntimeFailureIsError(t *testing.T) {
	rt := newGateTurnRuntime()
	rt.cancelErr = errors.New("runtime cancel boom")
	f := newWorkerConnFixture(t, rt)
	defer rt.finish()

	f.sendReqAsync("r1", methodRuntimeRunTurn, turnReqEnv("run-err", "sess-1"))
	rt.waitEntered(t)

	f.sendReq("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-err",
	})
	resp := f.awaitResp(t, "c1")
	if resp.Error == "" {
		t.Fatal("rt.Cancel failure must surface as an RPC error, got success")
	}
	deadline := time.Now().Add(5 * time.Second)
	for rt.turnCtx() == nil || rt.turnCtx().Err() == nil {
		if time.Now().After(deadline) {
			t.Fatal("turn context was not cancelled before rt.Cancel ran")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// End-to-end through a real Worker and Hub Manager: a delivered run_turn
// whose caller context dies is settled by the worker's explicit
// cancelResp.confirmation — RunTurn keeps the normal ctx-error semantics,
// never outcome_unknown.
func TestHubWorkerConfirmedCancelKeepsCtxError(t *testing.T) {
	f := newBypassFixture(t)
	started, release := f.probe.arm()
	defer release()

	turnCtx, cancel := context.WithCancel(runtime.WithTurnMeta(f.ctx, runtime.TurnMeta{
		RunID:    "run-e2e-cancel",
		ThreadID: "th-bp",
	}))
	done := make(chan error, 1)
	go func() {
		_, err := f.rt.RunTurn(turnCtx, "sess-a1-th-bp", "go", nil)
		done <- err
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("remote turn never reached the worker runtime")
	}

	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("confirmed cancel must keep the ctx error, got %v", err)
		}
		if errors.Is(err, ErrTurnOutcomeUnknown) {
			t.Fatalf("a confirmed cancel must not be outcome_unknown, got %v", err)
		}
		if errors.Is(err, ErrTurnNotSent) {
			t.Fatalf("a delivered turn must never be not-sent, got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("RunTurn did not return after confirmed cancel")
	}
}
