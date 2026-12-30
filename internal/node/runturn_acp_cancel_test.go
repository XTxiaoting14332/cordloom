package node

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// acpEventBarrierRuntime wraps a real *runtime.ACPRuntime and parks the
// first forwarded turn event on a test gate. The ACP stdout read loop
// invokes onEvent synchronously — while holding the proc turn mutex —
// during session/update handling, so a blocked callback leaves every
// later wire line, including an already-written session/prompt response,
// unread AND keeps RunTurn's deferred cleanup parked on that mutex. That
// is the same wedge a slow hub-side event writer produces in production.
type acpEventBarrierRuntime struct {
	inner   *runtime.ACPRuntime
	entered chan struct{}
	release chan struct{}
	gate    sync.Once
	open    sync.Once
}

func newACPEventBarrierRuntime(inner *runtime.ACPRuntime) *acpEventBarrierRuntime {
	return &acpEventBarrierRuntime{
		inner:   inner,
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
}

func (b *acpEventBarrierRuntime) unblock() {
	b.open.Do(func() { close(b.release) })
}

func (b *acpEventBarrierRuntime) EnsureSession(ctx context.Context, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	return b.inner.EnsureSession(ctx, agent, thread, initPrompt)
}

func (b *acpEventBarrierRuntime) RunTurn(ctx context.Context, sessionID, prompt string, onEvent func(runtime.Event)) (string, error) {
	return b.inner.RunTurn(ctx, sessionID, prompt, func(ev runtime.Event) {
		b.gate.Do(func() {
			close(b.entered)
			<-b.release
		})
		if onEvent != nil {
			onEvent(ev)
		}
	})
}

func (b *acpEventBarrierRuntime) Cancel(sessionID string) error {
	return b.inner.Cancel(sessionID)
}

// fakeACPBlockedEventScript is a minimal ACP server. Its session/prompt
// branch writes a session/update notification followed by the prompt
// result in one flush — so the response is provably on the wire before
// the turn is cancelled — drops a marker once the flush completes, then
// idles until killed. A SIGTERM handler drops a second marker and
// re-raises so the process still dies BY the signal (the cancel proof
// requires a fatal SIGTERM/SIGKILL exit, not a clean one).
func fakeACPBlockedEventScript(writtenMarker, termedMarker string) string {
	return `import sys, json, os, time, signal

def on_term(signum, frame):
    open(` + termedMarker + `, "w").write("x")
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    os.kill(os.getpid(), signal.SIGTERM)

signal.signal(signal.SIGTERM, on_term)
seq = 0
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    msg = json.loads(raw)
    mid = msg.get("id")
    m = msg.get("method")
    if m == "initialize":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{"protocolVersion":1}}) + "\n")
    elif m == "session/new":
        seq += 1
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{"sessionId":"sid-acp-%d-%d" % (os.getpid(), seq)}}) + "\n")
    elif m == "session/resume" or m == "session/load":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{}}) + "\n")
    elif m == "session/prompt":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"x","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"blocked-reply"}}}}) + "\n")
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{"stopReason":"end_turn"}}) + "\n")
        sys.stdout.flush()
        open(` + writtenMarker + `, "w").write("x")
        while True:
            time.sleep(60)
    sys.stdout.flush()
`
}

// A RunID-scoped cancel that lands while the ACP turn's event forwarding
// is wedged must NOT be confirmed: the agent already wrote its
// session/prompt response, but the read loop is parked inside the blocked
// onEvent callback, so the response stays unread past the post-exit drain
// deadline. The worker killed the process on a signal, yet it never
// observed whether the turn completed — the only honest verdicts are
// cancelled:false and run_turn outcome_unknown. Confirming the stop (or
// degrading to a plain context error) would let recovery requeue or
// misreport a turn whose result was already on the wire.
//
// Ordering note: the cancel is issued asynchronously and the barrier is
// released only after the runtime's post-kill drain window has elapsed.
// RunTurn cannot return while the event callback is parked (its deferred
// cleanup needs the proc turn mutex the read loop is holding), so both
// responses necessarily arrive after the release.
func TestWorkerACPCancelBlockedEventForwardStaysOutcomeUnknown(t *testing.T) {
	ws := t.TempDir()
	dir := t.TempDir()
	writtenMarker := filepath.Join(dir, "prompt.written")
	termedMarker := filepath.Join(dir, "prompt.termed")
	script := filepath.Join(dir, "fake-acp-blocked.py")
	body := fakeACPBlockedEventScript(strconv.Quote(writtenMarker), strconv.Quote(termedMarker))
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}

	acp := runtime.NewACPRuntime(runtime.ACPOptions{
		Command:      "python3",
		Args:         []string{script},
		MaxIdleProcs: func() int { return 2 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(acp.Shutdown)
	barrier := newACPEventBarrierRuntime(acp)
	// Never leak a parked read loop on an early failure.
	defer barrier.unblock()

	f := newWorkerConnFixture(t, barrier)

	f.sendReq("s1", methodRuntimeEnsureSession, ensureSessionReq{
		Runtime: "mock",
		Agent:   store.Agent{ID: "a1"},
		Thread:  store.Thread{ID: "th-1", WorkspacePath: ws},
	})
	sresp := f.awaitResp(t, "s1")
	if sresp.Error != "" {
		t.Fatalf("ensure_session failed: %s", sresp.Error)
	}
	var sOut sessionResp
	if err := json.Unmarshal(sresp.Payload, &sOut); err != nil || sOut.SessionID == "" {
		t.Fatalf("ensure_session payload undecodable: %v (%s)", err, sresp.Payload)
	}

	f.sendReqAsync("r1", methodRuntimeRunTurn, turnReqEnv("run-acp-blocked", sOut.SessionID))

	// The barrier proves the read loop consumed the session/update
	// notification and is now parked inside onEvent; the marker proves
	// the prompt response was already flushed to the pipe. Both must hold
	// before the cancel lands so the drain deadline is exceeded with the
	// response still unread.
	select {
	case <-barrier.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("event forwarding barrier was never engaged")
	}
	waitForFile(t, writtenMarker, 10*time.Second)

	// Issue the cancel without waiting for its response: the turn's
	// verdict is computed while RunTurn is still parked on the turn mutex
	// held by the blocked event forwarder, so the reply can only be
	// written after the barrier is released below.
	f.sendReqAsync("c1", methodRuntimeCancel, cancelReq{
		Runtime:   "mock",
		SessionID: sOut.SessionID,
		RunID:     "run-acp-blocked",
	})

	// The termed marker proves the cancel's process-group kill delivered
	// SIGTERM; the runtime then waits out its post-exit drain window
	// (acpPromptDrainTimeout, 500ms) for the read loop — which stays
	// parked on the barrier — before reaching its verdict. Sleeping past
	// that window guarantees the verdict was reached while the written
	// response was still unread.
	waitForFile(t, termedMarker, 10*time.Second)
	time.Sleep(time.Second)
	barrier.unblock()

	cresp := f.awaitResp(t, "c1")
	if cresp.Error != "" {
		t.Fatalf("cancel RPC failed: %s", cresp.Error)
	}
	if decodeCancelResp(t, cresp).Cancelled {
		t.Fatal("cancel must stay unconfirmed: the prompt response was written but never observed, so the stop cannot be proven")
	}

	rresp := f.awaitResp(t, "r1")
	if rresp.ErrorCode != errCodeOutcomeUnknown {
		t.Fatalf("run_turn error code = %q, want %q (error %q)", rresp.ErrorCode, errCodeOutcomeUnknown, rresp.Error)
	}
}
