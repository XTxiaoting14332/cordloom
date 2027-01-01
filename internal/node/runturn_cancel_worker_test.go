package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
		// The turn verifiably exited on its own cancelled context — a
		// real stop, so it carries the explicit cancellation proof.
		return "", runtime.ErrTurnStoppedByCancel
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

// scriptedTurnConfig controls how one RunID behaves after a cancel request.
type scriptedTurnConfig struct {
	// cancelDelay keeps the turn alive briefly after ctx.Done before
	// returning the context error — a cooperative but slow stop.
	cancelDelay time.Duration
	// ignoreCancel makes RunTurn wait for release even after ctx.Done —
	// the runtime observes cancellation but refuses to stop.
	ignoreCancel bool
	// cancelProof marks the cooperative ctx-exit as a PROVEN stop: the
	// returned error wraps runtime.ErrTurnStoppedByCancel, so the worker
	// may confirm the cancel (真实停止). Left false, the same exit
	// reports only the bare context error — the ambiguous "turn surfaced
	// ctx.Err() without proving it stopped on the signal" shape that must
	// stay unconfirmed.
	cancelProof bool
	// cancelErr replaces the context error when the turn stops after a
	// cancel — an unrelated failure cannot prove the cancel caused it.
	// Set it to runtime.ErrOutcomeUnknown for the cannot-confirm shape.
	cancelErr error
	reply     string
	err       error
}

type scriptedTurnCall struct {
	runID   string
	session string
	ctx     context.Context
	entered chan struct{}
	release chan struct{}
	reply   string
	err     error
	once    sync.Once
}

// scriptedTurnRuntime runs every turn until released or its context dies,
// keyed by the TurnMeta run id so tests can drive several same-session turns
// independently.
type scriptedTurnRuntime struct {
	mu         sync.Mutex
	configs    map[string]scriptedTurnConfig
	calls      map[string]*scriptedTurnCall
	cancelErr  error
	cancelHits int
}

func newScriptedTurnRuntime() *scriptedTurnRuntime {
	return &scriptedTurnRuntime{
		configs: make(map[string]scriptedTurnConfig),
		calls:   make(map[string]*scriptedTurnCall),
	}
}

func (s *scriptedTurnRuntime) configure(runID string, cfg scriptedTurnConfig) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.configs[runID] = cfg
}

func (s *scriptedTurnRuntime) EnsureSession(_ context.Context, _ store.Agent, _ store.Thread, _ string) (string, error) {
	return "sess-scripted", nil
}

func (s *scriptedTurnRuntime) RunTurn(ctx context.Context, sessionID, _ string, _ func(runtime.Event)) (string, error) {
	runID := runtime.TurnMetaFromContext(ctx).RunID
	s.mu.Lock()
	cfg := s.configs[runID]
	call := &scriptedTurnCall{
		runID:   runID,
		session: sessionID,
		ctx:     ctx,
		entered: make(chan struct{}),
		release: make(chan struct{}),
		reply:   cfg.reply,
		err:     cfg.err,
	}
	s.calls[runID] = call
	s.mu.Unlock()
	close(call.entered)

	select {
	case <-call.release:
		return call.reply, call.err
	case <-ctx.Done():
		if cfg.ignoreCancel {
			<-call.release
			return call.reply, call.err
		}
		if cfg.cancelDelay > 0 {
			timer := time.NewTimer(cfg.cancelDelay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-call.release:
				return call.reply, call.err
			}
		}
		if cfg.cancelErr != nil {
			return "", cfg.cancelErr
		}
		if cfg.cancelProof {
			return "", runtime.ErrTurnStoppedByCancel
		}
		return "", ctx.Err()
	}
}

func (s *scriptedTurnRuntime) Cancel(string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cancelHits++
	return s.cancelErr
}

func (s *scriptedTurnRuntime) waitCall(t *testing.T, runID string) *scriptedTurnCall {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		s.mu.Lock()
		call := s.calls[runID]
		s.mu.Unlock()
		if call != nil {
			select {
			case <-call.entered:
				return call
			case <-time.After(time.Until(deadline)):
				t.Fatalf("run %s entered channel never closed", runID)
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("runtime RunTurn never started for run %s", runID)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (s *scriptedTurnRuntime) finish(runID, reply string, err error) {
	s.mu.Lock()
	call := s.calls[runID]
	s.mu.Unlock()
	if call == nil {
		panic("scripted turn not started: " + runID)
	}
	call.reply = reply
	call.err = err
	call.once.Do(func() { close(call.release) })
}

func (s *scriptedTurnRuntime) cancels() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cancelHits
}

func (s *scriptedTurnRuntime) ctxErr(runID string) error {
	s.mu.Lock()
	call := s.calls[runID]
	s.mu.Unlock()
	if call == nil || call.ctx == nil {
		return nil
	}
	return call.ctx.Err()
}

// workerConnFixture wires a real workerConn to one end of a websocket
// pair. Requests are driven through handleReq directly — the same entry
// point the read loop's per-request goroutines use — while responses are
// read back from the peer end. Driving handleReq sequentially gives
// tests deterministic control over handler ordering that the real
// goroutine dispatch cannot guarantee (a cancel may legitimately overtake
// run_turn's registration).
type workerConnFixture struct {
	wc      *workerConn
	peer    *websocket.Conn
	resp    chan Envelope
	pending map[string]Envelope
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
	f := &workerConnFixture{wc: wc, peer: peer, resp: make(chan Envelope, 16), pending: map[string]Envelope{}}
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
	raw := mustMarshal(payload)
	// Mirror the read loop: a received runtime.run_turn is booked
	// (bypass snapshot + pending mark) before its handler runs, so
	// cancel-vs-registration ordering matches the wire.
	if method == methodRuntimeRunTurn {
		f.wc.noteRunTurnRequest(raw)
	}
	f.wc.handleReq(Envelope{
		Type:    msgTypeReq,
		ID:      id,
		Method:  method,
		Payload: raw,
	})
}

func (f *workerConnFixture) sendReqAsync(id, method string, payload any) {
	go f.sendReq(id, method, payload)
}

func (f *workerConnFixture) awaitResp(t *testing.T, id string) Envelope {
	t.Helper()
	if env, ok := f.pending[id]; ok {
		delete(f.pending, id)
		return env
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		select {
		case env := <-f.resp:
			if env.Type == msgTypeResp && env.ID == id {
				return env
			}
			if env.Type == msgTypeResp && env.ID != "" {
				f.pending[env.ID] = env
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

// waitTurnDone blocks until the run_turn handler has recorded the terminal
// state — which now happens before the response is written.
func waitTurnDone(t *testing.T, f *workerConnFixture, runID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		f.wc.turnMu.Lock()
		_, done := f.wc.turnDone[runID]
		f.wc.turnMu.Unlock()
		if done {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("run %s was never marked done", runID)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// A runtime.cancel whose handler goroutine overtakes run_turn's
// registration tombstones the run id — but only because the read loop
// already booked the run_turn as pending: the late-arriving turn is
// refused before any runtime work starts, and the cancel reports a
// verifiable confirmation — the worker guarantees the run id will never
// execute.
func TestWorkerCancelBeforeRunTurnRegistrationAbortsTurn(t *testing.T) {
	rt := newGateTurnRuntime()
	f := newWorkerConnFixture(t, rt)

	// The read loop already received run_turn for run-1 (pending mark),
	// but its handler has not registered — the reorder the per-request
	// goroutines allow between the read loop and handleReq.
	f.wc.noteRunTurnRequest(mustMarshal(turnReqEnv("run-1", "sess-1")))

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
		t.Fatal("cancel for a received-but-unregistered run must confirm: the run id is guaranteed to abort on arrival")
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
// run (confirmed — its received run_turn is guaranteed to abort) without
// touching the sibling.
func TestWorkerCancelRunIDMissDoesNotCancelSiblingTurn(t *testing.T) {
	rt := newGateTurnRuntime()
	f := newWorkerConnFixture(t, rt)
	defer rt.finish()

	// Turn A registers and blocks inside RunTurn on sess-1.
	f.sendReqAsync("rA", methodRuntimeRunTurn, turnReqEnv("run-A", "sess-1"))
	rt.waitEntered(t)

	// run-B's run_turn was received by the read loop (pending mark) but
	// its handler has not registered. Cancel names run-B on the same
	// session: no live match, so run-B is tombstoned (cancelled:true —
	// guaranteed non-execution) while turn A keeps running and rt.Cancel
	// is never reached.
	f.wc.noteRunTurnRequest(mustMarshal(turnReqEnv("run-B", "sess-1")))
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
		t.Fatal("cancel for a received-but-unregistered run-B must confirm non-execution")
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

	// A precise cancel for run-A hits only that turn's context: the turn
	// stops on its own cancelled context, and the session-scoped
	// rt.Cancel must NOT run — it could kill sibling turn B sharing
	// sess-1. The response is sent only after run-A's handler records the
	// cancellation-driven exit.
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
		t.Fatal("live turn cancel must confirm after the turn records its cancelled exit")
	}
	deadline := time.Now().Add(5 * time.Second)
	for rt.turnCtx() == nil || rt.turnCtx().Err() == nil {
		if time.Now().After(deadline) {
			t.Fatal("run-A turn context was not cancelled")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if rt.cancels() != 0 {
		t.Fatalf("rt.Cancel calls = %d, want 0 (RunID cancel must not touch the shared session)", rt.cancels())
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

	// finishTurn records the terminal state before the response is
	// written, so by the time the reply lands the run is already marked
	// done — the poll below just confirms the bookkeeping.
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

// A runtime-level Cancel failure on the legacy session-scoped path must
// surface as an RPC error — never a bare success the hub could mistake for
// a confirmed stop. The turn's own context was still cancelled first, so
// the turn itself is stopping even though the session cleanup failed.
func TestWorkerCancelRuntimeFailureIsError(t *testing.T) {
	rt := newGateTurnRuntime()
	rt.cancelErr = errors.New("runtime cancel boom")
	f := newWorkerConnFixture(t, rt)
	defer rt.finish()

	f.sendReqAsync("r1", methodRuntimeRunTurn, turnReqEnv("run-err", "sess-1"))
	rt.waitEntered(t)

	// No RunID: this is the legacy session-scoped cancel that still owns
	// rt.Cancel(sessionID) cleanup.
	f.sendReq("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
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

// A runtime that stops cooperatively but slowly still proves the cancel —
// the worker waits for the turn to actually exit before confirming.
func TestWorkerCancelWaitsForDelayedCancelledExit(t *testing.T) {
	rt := newScriptedTurnRuntime()
	rt.configure("run-slow-stop", scriptedTurnConfig{
		cancelDelay: 50 * time.Millisecond,
		cancelProof: true,
	})
	f := newWorkerConnFixture(t, rt)

	f.sendReqAsync("r1", methodRuntimeRunTurn, turnReqEnv("run-slow-stop", "sess-1"))
	rt.waitCall(t, "run-slow-stop")

	f.sendReq("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-slow-stop",
	})
	resp := f.awaitResp(t, "c1")
	if resp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", resp.Error)
	}
	if !decodeCancelResp(t, resp).Cancelled {
		t.Fatal("a turn that returned the stop proof must be confirmed")
	}
	rresp := f.awaitResp(t, "r1")
	if rresp.Error == "" {
		t.Fatal("run_turn should report the cancelled exit")
	}
}

// A runtime that ignores cancellation and finishes normally must stay
// unconfirmed — the cancel request alone is not proof of a stop.
func TestWorkerCancelIgnoredByRuntimeStaysUnconfirmed(t *testing.T) {
	rt := newScriptedTurnRuntime()
	rt.configure("run-ignore", scriptedTurnConfig{
		ignoreCancel: true,
		reply:        "late-reply",
	})
	f := newWorkerConnFixture(t, rt)

	f.sendReqAsync("r1", methodRuntimeRunTurn, turnReqEnv("run-ignore", "sess-1"))
	rt.waitCall(t, "run-ignore")

	f.sendReqAsync("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-ignore",
	})

	// While the runtime is still running there must be no cancel response.
	select {
	case env := <-f.resp:
		if env.Type == msgTypeResp && env.ID == "c1" {
			t.Fatalf("cancel was confirmed while the runtime was still running: %+v", env)
		}
		if env.Type == msgTypeResp && env.ID != "" {
			f.pending[env.ID] = env
		}
	case <-time.After(100 * time.Millisecond):
	}

	rt.finish("run-ignore", "late-reply", nil)
	cresp := f.awaitResp(t, "c1")
	if cresp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", cresp.Error)
	}
	if decodeCancelResp(t, cresp).Cancelled {
		t.Fatal("a normally completed turn must not be confirmed as cancelled")
	}
	rresp := f.awaitResp(t, "r1")
	if rresp.Error != "" {
		t.Fatalf("run_turn failed after ignored cancel: %s", rresp.Error)
	}
	var out runTurnResp
	if err := json.Unmarshal(rresp.Payload, &out); err != nil {
		t.Fatalf("decode run_turn payload: %v", err)
	}
	if out.Reply != "late-reply" {
		t.Fatalf("run_turn reply = %q, want late-reply", out.Reply)
	}
}

// A turn that exits with an unrelated error after the cancel request cannot
// prove the stop was caused by the cancel — stay unconfirmed.
func TestWorkerCancelRuntimeErrorAfterCancelStaysUnconfirmed(t *testing.T) {
	rt := newScriptedTurnRuntime()
	rt.configure("run-bad-exit", scriptedTurnConfig{
		cancelErr: errors.New("runtime exploded"),
	})
	f := newWorkerConnFixture(t, rt)

	f.sendReqAsync("r1", methodRuntimeRunTurn, turnReqEnv("run-bad-exit", "sess-1"))
	rt.waitCall(t, "run-bad-exit")

	f.sendReq("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-bad-exit",
	})
	resp := f.awaitResp(t, "c1")
	if resp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", resp.Error)
	}
	if decodeCancelResp(t, resp).Cancelled {
		t.Fatal("an unrelated runtime error must not confirm the cancel")
	}
	rresp := f.awaitResp(t, "r1")
	if rresp.Error == "" || !strings.Contains(rresp.Error, "runtime exploded") {
		t.Fatalf("run_turn should surface the runtime error, got %q", rresp.Error)
	}
}

// finishTurn is recorded before the run_turn response is written, so a
// cancel arriving in the reply-blocked window must see the turn as done —
// never as still running.
func TestWorkerCancelAfterRuntimeDoneBeforeReplyIsUnconfirmed(t *testing.T) {
	rt := newScriptedTurnRuntime()
	rt.configure("run-finished", scriptedTurnConfig{reply: "finished"})
	f := newWorkerConnFixture(t, rt)

	// Hold the write lock so the run_turn handler finishes the runtime work
	// and records the terminal state, then blocks writing its response.
	f.wc.writeMu.Lock()
	f.sendReqAsync("r1", methodRuntimeRunTurn, turnReqEnv("run-finished", "sess-1"))
	rt.waitCall(t, "run-finished")
	rt.finish("run-finished", "finished", nil)
	waitTurnDone(t, f, "run-finished")

	f.sendReqAsync("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-finished",
	})
	// Give the cancel handler time to reach its own blocked reply write.
	time.Sleep(100 * time.Millisecond)
	f.wc.writeMu.Unlock()

	cresp := f.awaitResp(t, "c1")
	if cresp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", cresp.Error)
	}
	if decodeCancelResp(t, cresp).Cancelled {
		t.Fatal("a completed turn must not be confirmed as cancelled")
	}
	rresp := f.awaitResp(t, "r1")
	if rresp.Error != "" {
		t.Fatalf("run_turn failed: %s", rresp.Error)
	}
}

// A RunID-scoped cancel must stop only that turn: the same-session sibling
// keeps running and keeps its registration.
func TestWorkerCancelRunIDLeavesSameSessionSiblingRunning(t *testing.T) {
	rt := newScriptedTurnRuntime()
	rt.configure("run-B", scriptedTurnConfig{cancelProof: true})
	f := newWorkerConnFixture(t, rt)

	f.sendReqAsync("rA", methodRuntimeRunTurn, turnReqEnv("run-A", "sess-1"))
	rt.waitCall(t, "run-A")
	f.sendReqAsync("rB", methodRuntimeRunTurn, turnReqEnv("run-B", "sess-1"))
	rt.waitCall(t, "run-B")

	f.sendReq("cB", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-B",
	})
	cresp := f.awaitResp(t, "cB")
	if cresp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", cresp.Error)
	}
	if !decodeCancelResp(t, cresp).Cancelled {
		t.Fatal("run-B returned the stop proof and must be confirmed")
	}
	if err := rt.ctxErr("run-A"); err != nil {
		t.Fatalf("sibling turn-A context was cancelled: %v", err)
	}
	if rt.cancels() != 0 {
		t.Fatalf("RunID-scoped cancel must not call rt.Cancel, got %d", rt.cancels())
	}

	rt.finish("run-A", "A-done", nil)
	rresp := f.awaitResp(t, "rA")
	if rresp.Error != "" {
		t.Fatalf("sibling run-A failed: %s", rresp.Error)
	}
}

// When one same-session turn finishes normally, its session registration
// must be removed without disturbing the surviving turn — a later
// session-scoped cancel still finds and stops it.
func TestWorkerSessionCancelFindsSurvivingSameSessionTurn(t *testing.T) {
	rt := newScriptedTurnRuntime()
	rt.configure("run-B", scriptedTurnConfig{cancelProof: true})
	f := newWorkerConnFixture(t, rt)

	f.sendReqAsync("rA", methodRuntimeRunTurn, turnReqEnv("run-A", "sess-1"))
	rt.waitCall(t, "run-A")
	f.sendReqAsync("rB", methodRuntimeRunTurn, turnReqEnv("run-B", "sess-1"))
	rt.waitCall(t, "run-B")

	rt.finish("run-A", "A-done", nil)
	if rresp := f.awaitResp(t, "rA"); rresp.Error != "" {
		t.Fatalf("run-A failed: %s", rresp.Error)
	}

	// Legacy session-scoped cancel: no RunID. Only run-B remains active in
	// the session, so its verified stop can be confirmed.
	f.sendReq("cS", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
	})
	cresp := f.awaitResp(t, "cS")
	if cresp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", cresp.Error)
	}
	if !decodeCancelResp(t, cresp).Cancelled {
		t.Fatal("the surviving same-session turn was cancelled and must be confirmed")
	}
	if err := rt.ctxErr("run-B"); !errors.Is(err, context.Canceled) {
		t.Fatalf("run-B context err = %v, want context.Canceled", err)
	}
	if rt.cancels() != 1 {
		t.Fatalf("session cancel must call rt.Cancel once, got %d", rt.cancels())
	}
	rresp := f.awaitResp(t, "rB")
	if rresp.Error == "" {
		t.Fatal("run-B should report the cancelled exit")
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

// turnTombstoned reports whether a cancel tombstone was recorded for runID.
func turnTombstoned(f *workerConnFixture, runID string) bool {
	f.wc.turnMu.Lock()
	defer f.wc.turnMu.Unlock()
	_, ok := f.wc.turnDead[runID]
	return ok
}

// A cancel for a run id the worker never received — no live turn, no
// pending registration, no done mark — proves nothing: it must report
// unconfirmed AND write no tombstone, so a later run_turn reusing the id
// still executes normally instead of being killed by a missing record.
func TestWorkerCancelUnknownRunIDIsUnconfirmedAndDoesNotTombstone(t *testing.T) {
	rt := newGateTurnRuntime()
	f := newWorkerConnFixture(t, rt)

	f.sendReq("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-ghost",
	})
	resp := f.awaitResp(t, "c1")
	if resp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", resp.Error)
	}
	if cr := decodeCancelResp(t, resp); cr.Cancelled {
		t.Fatal("cancel for a never-received run id must report unconfirmed")
	}
	if turnTombstoned(f, "run-ghost") {
		t.Fatal("unknown run id must not be tombstoned — a missing record is not proof of non-start")
	}

	// A later run_turn with the same id must run normally: the
	// unconfirmed cancel did not poison it.
	f.sendReqAsync("r1", methodRuntimeRunTurn, turnReqEnv("run-ghost", "sess-1"))
	rt.waitEntered(t)
	rt.finish()
	resp = f.awaitResp(t, "r1")
	if resp.Error != "" {
		t.Fatalf("run_turn after unconfirmed cancel failed: %s", resp.Error)
	}
	if got := rt.calls(); got != 1 {
		t.Fatalf("runtime RunTurn invoked %d times, want 1", got)
	}
}

// The finished-run bookkeeping is a bounded FIFO: once more than
// maxTurnDoneMarks turns complete, the oldest done marks are evicted.
// A cancel arriving after its target's done mark was evicted can no
// longer prove the turn finished — it must report unconfirmed, never
// fall back to tombstone+confirm for what is now an unverifiable id.
func TestWorkerCancelAfterDoneMarkEvictionIsUnconfirmed(t *testing.T) {
	rt := newGateTurnRuntime()
	f := newWorkerConnFixture(t, rt)

	// Evict run-old's done mark by finishing more than the bound's worth
	// of later turns — directly through the same bookkeeping the real
	// finishTurn path uses.
	f.wc.turnMu.Lock()
	f.wc.markTurnDoneLocked("run-old")
	for i := 0; i < maxTurnDoneMarks; i++ {
		f.wc.markTurnDoneLocked(fmt.Sprintf("run-fill-%d", i))
	}
	_, stillDone := f.wc.turnDone["run-old"]
	f.wc.turnMu.Unlock()
	if stillDone {
		t.Fatal("setup failed: run-old done mark should have been evicted")
	}

	f.sendReq("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-old",
	})
	resp := f.awaitResp(t, "c1")
	if resp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", resp.Error)
	}
	if cr := decodeCancelResp(t, resp); cr.Cancelled {
		t.Fatal("cancel for a run whose done mark was evicted must report unconfirmed — the worker cannot prove it finished")
	}
	if turnTombstoned(f, "run-old") {
		t.Fatal("evicted done mark must not be treated as never-registered: no tombstone may be written")
	}
}

// A run_turn the read loop booked as pending but whose handler rejects
// before registration (unknown runtime, undecodable payload) is no longer
// pending — a later cancel must report unconfirmed instead of confirming
// a turn that already errored out.
func TestWorkerCancelPendingRunTurnRejectedBeforeRegistrationIsUnconfirmed(t *testing.T) {
	rt := newGateTurnRuntime()
	f := newWorkerConnFixture(t, rt)

	// Unknown runtime: payload decodes, handler rejects before registerTurn.
	req := turnReqEnv("run-nort", "sess-1")
	req.Runtime = "nonexistent"
	f.sendReq("r1", methodRuntimeRunTurn, req)
	if resp := f.awaitResp(t, "r1"); resp.Error == "" {
		t.Fatal("run_turn with unknown runtime must fail")
	}

	f.sendReq("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-nort",
	})
	resp := f.awaitResp(t, "c1")
	if cr := decodeCancelResp(t, resp); cr.Cancelled {
		t.Fatal("cancel for a run_turn rejected before registration must report unconfirmed")
	}
	if turnTombstoned(f, "run-nort") {
		t.Fatal("rejected run_turn must not leave a pending mark for a later cancel to confirm")
	}

	// Undecodable payload: the read-loop probe still extracts run_id and
	// marks pending, but the handler's stricter decode fails — the
	// pending mark must be cleared the same way.
	bad := json.RawMessage(`{"runtime":"mock","session_id":"sess-1","prompt":"hi","run_id":"run-bad","git_co_author_enabled":"yes"}`)
	f.sendReq("r2", methodRuntimeRunTurn, bad)
	if resp := f.awaitResp(t, "r2"); resp.Error == "" {
		t.Fatal("run_turn with undecodable payload must fail")
	}

	f.sendReq("c2", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-bad",
	})
	resp = f.awaitResp(t, "c2")
	if cr := decodeCancelResp(t, resp); cr.Cancelled {
		t.Fatal("cancel for a run_turn that failed to decode must report unconfirmed")
	}
	if turnTombstoned(f, "run-bad") {
		t.Fatal("undecodable run_turn must not leave a pending mark for a later cancel to confirm")
	}
}

// A cooperative ctx-exit that reports only the bare context error is the
// ambiguous "the turn surfaced ctx.Err() without proving it stopped on the
// signal" shape: errors.Is(err, context.Canceled) alone is NOT the
// cancellation proof, so the worker must keep the cancel unconfirmed.
func TestWorkerCancelBareContextExitIsUnconfirmed(t *testing.T) {
	rt := newScriptedTurnRuntime()
	// Zero config: the ctx.Done exit returns bare ctx.Err(), no proof.
	rt.configure("run-bare", scriptedTurnConfig{})
	f := newWorkerConnFixture(t, rt)

	f.sendReqAsync("r1", methodRuntimeRunTurn, turnReqEnv("run-bare", "sess-1"))
	rt.waitCall(t, "run-bare")

	f.sendReq("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-bare",
	})
	resp := f.awaitResp(t, "c1")
	if resp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", resp.Error)
	}
	if decodeCancelResp(t, resp).Cancelled {
		t.Fatal("bare context.Canceled is not the stop proof: cancel must stay unconfirmed")
	}
	rresp := f.awaitResp(t, "r1")
	if rresp.Error == "" || !strings.Contains(rresp.Error, "context canceled") {
		t.Fatalf("run_turn should surface the bare ctx error, got %q", rresp.Error)
	}
}

// The turn survives the cancel, completes its work, and only THEN reports
// a plain context.Canceled — the cancel provably did not stop it, so the
// worker must stay unconfirmed even though the runtime exited on a
// context-flavoured error.
func TestWorkerCancelCompletedTurnReportingBareCancelIsUnconfirmed(t *testing.T) {
	rt := newScriptedTurnRuntime()
	rt.configure("run-done-cancel", scriptedTurnConfig{ignoreCancel: true})
	f := newWorkerConnFixture(t, rt)

	f.sendReqAsync("r1", methodRuntimeRunTurn, turnReqEnv("run-done-cancel", "sess-1"))
	rt.waitCall(t, "run-done-cancel")

	f.sendReqAsync("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-done-cancel",
	})

	// While the runtime keeps running there must be no cancel response.
	select {
	case env := <-f.resp:
		if env.Type == msgTypeResp && env.ID == "c1" {
			t.Fatalf("cancel was confirmed while the runtime was still running: %+v", env)
		}
		if env.Type == msgTypeResp && env.ID != "" {
			f.pending[env.ID] = env
		}
	case <-time.After(100 * time.Millisecond):
	}

	// The turn completes and reports only a bare context.Canceled.
	rt.finish("run-done-cancel", "", context.Canceled)
	cresp := f.awaitResp(t, "c1")
	if cresp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", cresp.Error)
	}
	if decodeCancelResp(t, cresp).Cancelled {
		t.Fatal("a completed turn reporting bare context.Canceled must stay unconfirmed")
	}
}

// A turn that cannot confirm its own outcome reports
// runtime.ErrOutcomeUnknown: the cancel stays unconfirmed AND the
// run_turn response keeps the outcome_unknown error code, so the hub
// preserves the unknown-outcome handling instead of degrading to a plain
// cancel/timeout verdict.
func TestWorkerCancelOutcomeUnknownTurnIsUnconfirmed(t *testing.T) {
	rt := newScriptedTurnRuntime()
	rt.configure("run-unknown", scriptedTurnConfig{cancelErr: runtime.ErrOutcomeUnknown})
	f := newWorkerConnFixture(t, rt)

	f.sendReqAsync("r1", methodRuntimeRunTurn, turnReqEnv("run-unknown", "sess-1"))
	rt.waitCall(t, "run-unknown")

	f.sendReq("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: "sess-1",
		RunID:     "run-unknown",
	})
	resp := f.awaitResp(t, "c1")
	if resp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", resp.Error)
	}
	if decodeCancelResp(t, resp).Cancelled {
		t.Fatal("an outcome-unknown turn must stay unconfirmed")
	}
	rresp := f.awaitResp(t, "r1")
	if rresp.ErrorCode != errCodeOutcomeUnknown {
		t.Fatalf("run_turn error code = %q, want %q", rresp.ErrorCode, errCodeOutcomeUnknown)
	}
}

// End-to-end through a real Worker and Hub Manager: a delivered turn
// whose caller context dies while the worker's runtime can only return a
// bare context error stays outcome_unknown — the unconfirmed cancel must
// never degrade into a plain ctx error that invites an unsafe requeue.
func TestHubWorkerUnconfirmedCancelIsOutcomeUnknown(t *testing.T) {
	ctx := context.Background()
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	rt := newScriptedTurnRuntime()
	// No cancelProof: the ctx.Done exit reports bare ctx.Err() — the turn
	// stopped on the signal but cannot prove it, so the cancel stays
	// unconfirmed.
	rt.configure("run-e2e-ambig", scriptedTurnConfig{})
	stop := startBlockingCancelWorker(t, mgr, wsURL, rt)
	defer stop()

	waitNodeOnline(t, mgr, "node-y", nil)
	exec, err := mgr.Get("node-y")
	if err != nil {
		t.Fatal(err)
	}
	remote, ok := exec.Runtime("mock")
	if !ok {
		t.Fatal("mock runtime not advertised")
	}
	sid, err := remote.EnsureSession(ctx, store.Agent{ID: "a"}, store.Thread{ID: "th"}, "sys")
	if err != nil {
		t.Fatal(err)
	}

	turnCtx, cancel := context.WithCancel(runtime.WithTurnMeta(ctx, runtime.TurnMeta{
		RunID: "run-e2e-ambig",
	}))
	done := make(chan error, 1)
	go func() {
		_, err := remote.RunTurn(turnCtx, sid, "go", nil)
		done <- err
	}()

	// Wait until the turn is genuinely executing on the worker, then
	// kill the caller context: the hub relays runtime.cancel, the worker
	// applies it, but the bare ctx exit cannot confirm the stop.
	rt.waitCall(t, "run-e2e-ambig")
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, ErrTurnOutcomeUnknown) {
			t.Fatalf("delivered turn + unconfirmed cancel must be outcome_unknown, got %v", err)
		}
		if errors.Is(err, ErrTurnNotSent) {
			t.Fatalf("a delivered turn must never be not-sent, got %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("RunTurn did not return after unconfirmed cancel")
	}
}
