package node

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// gateRuntime blocks RunTurn until released, ignoring context cancellation to
// simulate a remote turn whose result arrives after the connection dropped.
type gateRuntime struct {
	started chan struct{}
	release chan struct{}
	reply   string
	once    sync.Once
}

func newGateRuntime(reply string) *gateRuntime {
	return &gateRuntime{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
		reply:   reply,
	}
}

func (g *gateRuntime) unblock() {
	g.once.Do(func() { close(g.release) })
}

func (g *gateRuntime) EnsureSession(_ context.Context, _ store.Agent, _ store.Thread, _ string) (string, error) {
	return "gate-sess", nil
}

func (g *gateRuntime) RunTurn(_ context.Context, _, _ string, _ func(runtime.Event)) (string, error) {
	select {
	case g.started <- struct{}{}:
	default:
	}
	<-g.release
	return g.reply, nil
}

func (g *gateRuntime) Cancel(_ string) error { return nil }

// ctxGateRuntime gates RunTurn like gateRuntime but honours context
// cancellation, returning the explicit stop proof — a cooperative remote
// turn whose stop can actually be confirmed by the worker.
type ctxGateRuntime struct {
	release chan struct{}
	once    sync.Once
}

func newCtxGateRuntime() *ctxGateRuntime {
	return &ctxGateRuntime{release: make(chan struct{})}
}

func (g *ctxGateRuntime) unblock() {
	g.once.Do(func() { close(g.release) })
}

func (g *ctxGateRuntime) EnsureSession(_ context.Context, _ store.Agent, _ store.Thread, _ string) (string, error) {
	return "ctx-gate-sess", nil
}

func (g *ctxGateRuntime) RunTurn(ctx context.Context, _, _ string, _ func(runtime.Event)) (string, error) {
	select {
	case <-g.release:
		return "late", nil
	case <-ctx.Done():
		return "", runtime.ErrTurnStoppedByCancel
	}
}

func (g *ctxGateRuntime) Cancel(_ string) error { return nil }

type fastRuntime struct{ reply string }

func (f *fastRuntime) EnsureSession(_ context.Context, _ store.Agent, _ store.Thread, _ string) (string, error) {
	return "fast-sess", nil
}
func (f *fastRuntime) RunTurn(_ context.Context, _, _ string, _ func(runtime.Event)) (string, error) {
	return f.reply, nil
}
func (f *fastRuntime) Cancel(_ string) error { return nil }

func startTestHub(t *testing.T, workerToken string, workerTokens map[string]string) (*Manager, string, func()) {
	t.Helper()
	local := NewLocalNode(workspace.NewManager(t.TempDir()), map[string]runtime.Runtime{
		"mock": runtime.NewMockRuntime(nil),
	})
	mgr := NewManagerWithAuth(local, nil, workerToken, workerTokens, nil)
	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	cleanup := func() {
		srv.Close()
		mgr.Shutdown()
	}
	return mgr, wsURL, cleanup
}

func waitNodeOnline(t *testing.T, mgr *Manager, nodeID string, prev *RemoteNode) *RemoteNode {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		exec, err := mgr.Get(nodeID)
		if err == nil {
			if rn, ok := exec.(*RemoteNode); ok && rn != prev {
				return rn
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("node %s did not come online", nodeID)
	return nil
}

func TestLateReplyDoesNotCrossConnections(t *testing.T) {
	ctx := context.Background()
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	dir := t.TempDir()
	gate := newGateRuntime("late-reply")
	w, err := NewWorker(WorkerConfig{
		HubURL:        wsURL,
		Token:         "tok",
		NodeID:        "node-x",
		WorkspaceRoot: filepath.Join(dir, "worker-ws"),
		Runtimes: map[string]runtime.Runtime{
			"mock": gate,
			"fast": &fastRuntime{reply: "fresh-reply"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	workerCtx, workerCancel := context.WithCancel(ctx)
	defer workerCancel()
	workerDone := make(chan error, 1)
	go func() { workerDone <- w.Run(workerCtx) }()
	defer func() {
		workerCancel()
		select {
		case <-workerDone:
		case <-time.After(3 * time.Second):
		}
		gate.unblock() // unblock any lingering turn goroutine
	}()

	rn1 := waitNodeOnline(t, mgr, "node-x", nil)
	connID1 := rn1.connID

	exec, err := mgr.Get("node-x")
	if err != nil {
		t.Fatal(err)
	}
	rt, ok := exec.Runtime("mock")
	if !ok {
		t.Fatal("mock runtime not advertised")
	}
	sid, err := rt.EnsureSession(ctx, store.Agent{ID: "a"}, store.Thread{ID: "th"}, "sys")
	if err != nil {
		t.Fatal(err)
	}

	type turnResult struct {
		reply string
		err   error
	}
	resCh := make(chan turnResult, 1)
	go func() {
		reply, err := rt.RunTurn(runtime.WithTurnMeta(ctx, runtime.TurnMeta{RunID: "run-1"}), sid, "slow task", nil)
		resCh <- turnResult{reply, err}
	}()

	// Wait until the worker is actually executing the turn.
	select {
	case <-gate.started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never started the gated turn")
	}

	// Simulate the connection dropping mid-turn (hub side closes the socket).
	rn1.close()

	// The in-flight call must surface ErrTurnOutcomeUnknown, not a normal error.
	select {
	case res := <-resCh:
		if !errors.Is(res.err, ErrTurnOutcomeUnknown) {
			t.Fatalf("expected ErrTurnOutcomeUnknown, got reply=%q err=%v", res.reply, res.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after disconnect")
	}

	// Worker auto-reconnects with a fresh connection id.
	rn2 := waitNodeOnline(t, mgr, "node-x", rn1)
	if rn2.connID == connID1 {
		t.Fatal("expected a new conn_id after reconnect")
	}

	// Release the late reply: the worker writes it on the OLD closed
	// workerConn, so it must never reach the hub's new connection.
	gate.unblock()
	time.Sleep(300 * time.Millisecond)

	// A new turn on the new connection must work and return its own reply.
	exec2, err := mgr.Get("node-x")
	if err != nil {
		t.Fatal(err)
	}
	rt2, ok := exec2.Runtime("fast")
	if !ok {
		t.Fatal("fast runtime not advertised")
	}
	sid2, err := rt2.EnsureSession(ctx, store.Agent{ID: "a"}, store.Thread{ID: "th"}, "sys")
	if err != nil {
		t.Fatal(err)
	}
	reply, err := rt2.RunTurn(ctx, sid2, "fresh task", nil)
	if err != nil {
		t.Fatalf("turn on reconnected node failed: %v", err)
	}
	if reply != "fresh-reply" {
		t.Fatalf("unexpected reply on new connection: %q", reply)
	}
}

func TestWorkerTokenNodeBinding(t *testing.T) {
	mgr, wsURL, cleanup := startTestHub(t, "shared-tok", map[string]string{"node-a": "tok-a"})
	defer cleanup()

	dir := t.TempDir()
	newWorker := func(token, nodeID string) *Worker {
		w, err := NewWorker(WorkerConfig{
			HubURL:        wsURL,
			Token:         token,
			NodeID:        nodeID,
			WorkspaceRoot: filepath.Join(dir, "ws-"+nodeID),
			Runtimes:      map[string]runtime.Runtime{"mock": runtime.NewMockRuntime(nil)},
		})
		if err != nil {
			t.Fatal(err)
		}
		return w
	}

	// Dedicated token claiming a different node must be rejected.
	wBad := newWorker("tok-a", "node-b")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	err := wBad.connectAndServe(ctx)
	cancel()
	if err == nil || !strings.Contains(err.Error(), "bound to node") {
		t.Fatalf("expected node binding rejection, got %v", err)
	}

	// Shared token must not register a node that has a dedicated token.
	wShared := newWorker("shared-tok", "node-a")
	ctx2, cancel2 := context.WithTimeout(context.Background(), 3*time.Second)
	err = wShared.connectAndServe(ctx2)
	cancel2()
	if err == nil || !strings.Contains(err.Error(), "dedicated worker token") {
		t.Fatalf("expected dedicated-token rejection, got %v", err)
	}

	// Dedicated token + matching node registers successfully.
	wOK := newWorker("tok-a", "node-a")
	ctxOK, cancelOK := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() { serveErr <- wOK.connectAndServe(ctxOK) }()
	waitNodeOnline(t, mgr, "node-a", nil)
	cancelOK()
	select {
	case <-serveErr:
	case <-time.After(3 * time.Second):
	}

	// Shared token still works for nodes without a dedicated token (transition).
	wLegacy := newWorker("shared-tok", "node-c")
	ctxL, cancelL := context.WithCancel(context.Background())
	go func() { _ = wLegacy.connectAndServe(ctxL) }()
	waitNodeOnline(t, mgr, "node-c", nil)
	cancelL()
}

func TestFlushPendingCleanupsOnWorkerOnline(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.CheckpointAndClose()

	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	wsRoot := filepath.Join(dir, "worker-ws")
	target := filepath.Join(wsRoot, "ws-deleted")
	if err := os.MkdirAll(target, 0o755); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(target, "keep.txt")
	if err := os.WriteFile(marker, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := st.CreatePendingCleanup(ctx, store.PendingCleanup{
		ID:            "cln-flush",
		ThreadID:      "th-deleted",
		NodeID:        "node-x",
		WorkspacePath: target,
		WorkspaceType: "empty",
		LastError:     "node offline",
	}); err != nil {
		t.Fatal(err)
	}

	// While offline the flush is a no-op and the record survives.
	mgr.FlushPendingCleanups(ctx, st, "node-x")
	if _, err := st.GetPendingCleanup(ctx, "cln-flush"); err != nil {
		t.Fatalf("cleanup record lost while node offline: %v", err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatal("workspace touched while node offline")
	}

	w, err := NewWorker(WorkerConfig{
		HubURL:        wsURL,
		Token:         "tok",
		NodeID:        "node-x",
		WorkspaceRoot: wsRoot,
		Runtimes:      map[string]runtime.Runtime{"mock": runtime.NewMockRuntime(nil)},
	})
	if err != nil {
		t.Fatal(err)
	}
	workerCtx, workerCancel := context.WithCancel(ctx)
	defer workerCancel()
	workerDone := make(chan error, 1)
	go func() { workerDone <- w.Run(workerCtx) }()
	defer func() {
		workerCancel()
		select {
		case <-workerDone:
		case <-time.After(3 * time.Second):
		}
	}()

	waitNodeOnline(t, mgr, "node-x", nil)
	mgr.FlushPendingCleanups(ctx, st, "node-x")

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := st.GetPendingCleanup(ctx, "cln-flush"); errors.Is(err, store.ErrNotFound) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if _, err := st.GetPendingCleanup(ctx, "cln-flush"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("pending cleanup was not flushed after worker online: %v", err)
	}
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("expected workspace dir removed, stat err=%v", err)
	}
}

// blockingCancelRuntime gates RunTurn like gateRuntime — ignoring the turn
// context so the turn keeps running — but signals cancelHit the moment the
// worker delivers the cancel to the turn's context. That proves the
// runtime.cancel reached the live turn while its stop stays unconfirmed.
type blockingCancelRuntime struct {
	*gateRuntime
	cancelHit chan struct{}
}

func newBlockingCancelRuntime(reply string) *blockingCancelRuntime {
	return &blockingCancelRuntime{
		gateRuntime: newGateRuntime(reply),
		cancelHit:   make(chan struct{}, 1),
	}
}

func (b *blockingCancelRuntime) RunTurn(ctx context.Context, sessionID, prompt string, onEvent func(runtime.Event)) (string, error) {
	go func() {
		<-ctx.Done()
		select {
		case b.cancelHit <- struct{}{}:
		default:
		}
	}()
	return b.gateRuntime.RunTurn(ctx, sessionID, prompt, onEvent)
}

func startBlockingCancelWorker(t *testing.T, mgr *Manager, wsURL string, rt runtime.Runtime) func() {
	t.Helper()
	w, err := NewWorker(WorkerConfig{
		HubURL:        wsURL,
		Token:         "tok",
		NodeID:        "node-y",
		WorkspaceRoot: filepath.Join(t.TempDir(), "worker-ws"),
		Runtimes:      map[string]runtime.Runtime{"mock": rt},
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
	}
}

// A turn whose local context times out while the worker is still reachable
// must surface a plain cancellation, not an unknown outcome: the cancel RPC
// is confirmed and the remote turn is stopped.
func TestRunTurnTimeoutWithLiveWorkerIsNotUnknown(t *testing.T) {
	ctx := context.Background()
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	gate := newCtxGateRuntime()
	stop := startBlockingCancelWorker(t, mgr, wsURL, gate)
	defer func() { stop(); gate.unblock() }()

	waitNodeOnline(t, mgr, "node-y", nil)
	exec, err := mgr.Get("node-y")
	if err != nil {
		t.Fatal(err)
	}
	rt, ok := exec.Runtime("mock")
	if !ok {
		t.Fatal("mock runtime not advertised")
	}
	sid, err := rt.EnsureSession(ctx, store.Agent{ID: "a"}, store.Thread{ID: "th"}, "sys")
	if err != nil {
		t.Fatal(err)
	}

	turnCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	reply, err := rt.RunTurn(turnCtx, sid, "slow", nil)
	if err == nil {
		t.Fatalf("expected turn error, got reply=%q", reply)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline error, got %v", err)
	}
	if errors.Is(err, ErrTurnOutcomeUnknown) {
		t.Fatalf("live-worker timeout must not be outcome_unknown, got %v", err)
	}
	gate.unblock()
}

// Timeout followed by a worker disconnect before the cancel is confirmed:
// the remote turn may have executed, so the outcome must be unknown.
func TestRunTurnTimeoutThenDisconnectIsOutcomeUnknown(t *testing.T) {
	ctx := context.Background()
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	rt := newBlockingCancelRuntime("late")
	stop := startBlockingCancelWorker(t, mgr, wsURL, rt)
	defer func() { stop(); rt.gateRuntime.unblock() }()

	rn := waitNodeOnline(t, mgr, "node-y", nil)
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

	type turnResult struct {
		reply string
		err   error
	}
	resCh := make(chan turnResult, 1)
	turnCtx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	go func() {
		reply, err := remote.RunTurn(turnCtx, sid, "slow", nil)
		resCh <- turnResult{reply, err}
	}()

	// Turn is in flight on the worker; local ctx times out, the hub's
	// cancel reaches the worker and is applied to the turn's context —
	// but the runtime keeps running, so the stop stays unconfirmed.
	select {
	case <-rt.gateRuntime.started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never started the gated turn")
	}
	select {
	case <-rt.cancelHit:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never applied the cancel to the turn")
	}

	// Worker drops while the cancel is still unconfirmed.
	rn.close()

	select {
	case res := <-resCh:
		if !errors.Is(res.err, ErrTurnOutcomeUnknown) {
			t.Fatalf("expected ErrTurnOutcomeUnknown, got reply=%q err=%v", res.reply, res.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunTurn did not return after disconnect")
	}
}

// A delivered turn whose caller context dies is settled by the worker's
// cancel verdict: the runtime ignores the cancel and still completes
// successfully, so the worker answers cancelled:false and the Hub must
// keep ErrTurnOutcomeUnknown — the cancel provably did not stop the turn.
func TestRunTurnCancelIgnoredByRuntimeIsOutcomeUnknown(t *testing.T) {
	ctx := context.Background()
	mgr, wsURL, cleanup := startTestHub(t, "tok", nil)
	defer cleanup()

	gate := newGateRuntime("late")
	stop := startBlockingCancelWorker(t, mgr, wsURL, gate)
	defer func() { stop(); gate.unblock() }()

	waitNodeOnline(t, mgr, "node-y", nil)
	exec, err := mgr.Get("node-y")
	if err != nil {
		t.Fatal(err)
	}
	rt, ok := exec.Runtime("mock")
	if !ok {
		t.Fatal("mock runtime not advertised")
	}
	sid, err := rt.EnsureSession(ctx, store.Agent{ID: "a"}, store.Thread{ID: "th"}, "sys")
	if err != nil {
		t.Fatal(err)
	}

	type turnResult struct {
		reply string
		err   error
	}
	resCh := make(chan turnResult, 1)
	turnCtx, cancel := context.WithCancel(runtime.WithTurnMeta(ctx, runtime.TurnMeta{RunID: "run-unconfirmed"}))
	go func() {
		reply, err := rt.RunTurn(turnCtx, sid, "slow", nil)
		resCh <- turnResult{reply, err}
	}()

	// The turn is registered and running on the worker before the caller
	// context dies — the cancel must find a live turn, not a miss.
	select {
	case <-gate.started:
	case <-time.After(5 * time.Second):
		t.Fatal("worker never started the gated turn")
	}

	cancel()

	// Release the turn so it completes successfully despite the cancel:
	// whichever side of the cancel/finishTurn race the worker observes,
	// the stop is unconfirmed — never a bare cancelled:true.
	gate.unblock()

	select {
	case res := <-resCh:
		if !errors.Is(res.err, ErrTurnOutcomeUnknown) {
			t.Fatalf("expected ErrTurnOutcomeUnknown for delivered turn + unconfirmed cancel, got reply=%q err=%v", res.reply, res.err)
		}
		if errors.Is(res.err, ErrTurnNotSent) {
			t.Fatalf("a delivered turn must never be not-sent, got %v", res.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("RunTurn did not return after unconfirmed cancel")
	}
}
