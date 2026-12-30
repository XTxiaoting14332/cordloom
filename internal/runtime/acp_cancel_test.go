package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cordloom/internal/store"
)

// fakeACPCancelScript answers initialize/session/* setup like a minimal
// ACP server; the session/prompt branch runs the caller-supplied snippet
// (with mid/seq in scope) so each scenario controls exactly when — and
// whether — the turn result is written.
func fakeACPCancelScript(promptSnippet string) string {
	return `import sys, json, os, time, signal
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
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{"sessionId":"sid-cancel-%d-%d" % (os.getpid(), seq)}}) + "\n")
    elif m == "session/resume" or m == "session/load":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{}}) + "\n")
    elif m == "session/prompt":
` + promptSnippet + `
    sys.stdout.flush()
`
}

func writeFakeACPScript(t *testing.T, body string) string {
	t.Helper()
	script := filepath.Join(t.TempDir(), "fake-acp-cancel.py")
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return script
}

func newFakeACPRuntime(t *testing.T, script string) *ACPRuntime {
	t.Helper()
	acp := NewACPRuntime(ACPOptions{
		Command:      "python3",
		Args:         []string{script},
		MaxIdleProcs: func() int { return 2 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(acp.Shutdown)
	return acp
}

type acpTurnResult struct {
	reply string
	err   error
}

func runACPTurn(ctx context.Context, acp *ACPRuntime, sid, prompt string) <-chan acpTurnResult {
	out := make(chan acpTurnResult, 1)
	go func() {
		reply, err := acp.RunTurn(ctx, sid, prompt, nil)
		out <- acpTurnResult{reply: reply, err: err}
	}()
	return out
}

func ensureACPSession(t *testing.T, acp *ACPRuntime, ws string) string {
	t.Helper()
	sid, err := acp.EnsureSession(context.Background(), store.Agent{ID: "a1"}, store.Thread{ID: "th-1", WorkspacePath: ws}, "")
	if err != nil {
		t.Fatal(err)
	}
	return sid
}

// A turn whose session/prompt response was already written before the
// cancel landed must keep its normal result: reporting it as stopped-by-
// cancel would let hard-pause recovery re-execute finished work.
func TestACPRuntimeLateCancelKeepsCompletedResult(t *testing.T) {
	ws := t.TempDir()
	marker := filepath.Join(t.TempDir(), "answered.marker")
	script := writeFakeACPScript(t, fakeACPCancelScript(fmt.Sprintf(`
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"x","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"answered-reply"}}}}) + "\n")
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{"stopReason":"end_turn"}}) + "\n")
        sys.stdout.flush()
        open(%q, "w").write("x")
        while True:
            time.sleep(60)
`, marker)))

	acp := newFakeACPRuntime(t, script)
	sid := ensureACPSession(t, acp, ws)

	ctx, cancel := context.WithCancel(context.Background())
	done := runACPTurn(ctx, acp, sid, "hi")
	waitForFile(t, marker, 10*time.Second)
	cancel()

	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("completed turn must keep its result, got err=%v", res.err)
		}
		if res.reply != "answered-reply" {
			t.Fatalf("expected answered-reply, got %q", res.reply)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("RunTurn did not return after cancel")
	}
}

// The agent may finish the turn while the cancel kill is still in
// flight: SIGTERM is trapped, the response is written only after the
// signal arrives, then the process exits cleanly. The post-exit drain
// must still observe the response and return the real result.
func TestACPRuntimeCancelDuringKillKeepsLateResult(t *testing.T) {
	ws := t.TempDir()
	seen := filepath.Join(t.TempDir(), "prompt.seen")
	script := writeFakeACPScript(t, fakeACPCancelScript(fmt.Sprintf(`
        open(%q, "a").write("x")
        sys.stdout.flush()
        state = {"term": False}
        def on_term(signum, frame):
            state["term"] = True
        signal.signal(signal.SIGTERM, on_term)
        deadline = time.time() + 10
        while not state["term"] and time.time() < deadline:
            time.sleep(0.01)
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"x","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"kill-window-reply"}}}}) + "\n")
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{"stopReason":"end_turn"}}) + "\n")
        sys.stdout.flush()
        os._exit(0)
`, seen)))

	acp := newFakeACPRuntime(t, script)
	sid := ensureACPSession(t, acp, ws)

	ctx, cancel := context.WithCancel(context.Background())
	done := runACPTurn(ctx, acp, sid, "hi")
	// Wait until the prompt provably reached the agent, then cancel: the
	// turn is in flight and only completes because the kill sequence
	// gives the agent its last window to answer.
	waitForFile(t, seen, 10*time.Second)
	cancel()

	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("turn completed during kill must keep its result, got err=%v", res.err)
		}
		if res.reply != "kill-window-reply" {
			t.Fatalf("expected kill-window-reply, got %q", res.reply)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("RunTurn did not return after cancel")
	}
}

// The agent writes its session/prompt response and exits in the same
// instant, so the bytes are still sitting unread in the pipe when the
// process dies. The response must still reach the turn: a pipe closed
// at process exit would silently discard it and turn a completed turn
// into a false cancel or unknown verdict.
func TestACPRuntimeResponseWrittenBeforeExitSurvivesDeath(t *testing.T) {
	ws := t.TempDir()
	// ~48KB of text keeps the pipe buffer busy so the reader is still
	// draining when the process exits.
	bigText := strings.Repeat("x", 48*1024)
	script := writeFakeACPScript(t, fakeACPCancelScript(fmt.Sprintf(`
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"x","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":%q}}}}) + "\n")
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{"stopReason":"end_turn"}}) + "\n")
        sys.stdout.flush()
        os._exit(0)
`, bigText)))

	acp := newFakeACPRuntime(t, script)
	sid := ensureACPSession(t, acp, ws)

	res := runACPTurn(context.Background(), acp, sid, "hi")
	select {
	case r := <-res:
		if r.err != nil {
			t.Fatalf("response written before exit must be delivered, got err=%v", r.err)
		}
		if r.reply != bigText {
			t.Fatalf("expected buffered reply, got %d bytes", len(r.reply))
		}
	case <-time.After(15 * time.Second):
		t.Fatal("RunTurn did not return after agent exit")
	}
}

// Same unread-at-exit timing raced against a cancel: whichever side the
// select takes, the already-written response must win over the cancel
// proof and the unknown-outcome fallback.
func TestACPRuntimeCancelRacingBufferedExitKeepsResult(t *testing.T) {
	ws := t.TempDir()
	seen := filepath.Join(t.TempDir(), "prompt.seen")
	script := writeFakeACPScript(t, fakeACPCancelScript(fmt.Sprintf(`
        open(%q, "a").write("x")
        sys.stdout.flush()
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"x","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"raced-reply"}}}}) + "\n")
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":mid,"result":{"stopReason":"end_turn"}}) + "\n")
        sys.stdout.flush()
        os._exit(0)
`, seen)))

	acp := newFakeACPRuntime(t, script)
	sid := ensureACPSession(t, acp, ws)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runACPTurn(ctx, acp, sid, "hi")
	waitForFile(t, seen, 10*time.Second)
	cancel()

	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("completed turn raced with cancel must keep its result, got err=%v", r.err)
		}
		if r.reply != "raced-reply" {
			t.Fatalf("expected raced-reply, got %q", r.reply)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("RunTurn did not return after cancel")
	}
}

// A process that dies on its own — not by the cancel kill — leaves the
// turn's outcome unknown: it must never be reported as stopped-by-cancel,
// and the synthetic exit notice is not an agent answer.
func TestACPRuntimeProcessDeathIsOutcomeUnknownNotProof(t *testing.T) {
	ws := t.TempDir()
	marker := filepath.Join(t.TempDir(), "prompt.seen")
	script := writeFakeACPScript(t, fakeACPCancelScript(fmt.Sprintf(`
        open(%q, "a").write("x")
        sys.stdout.flush()
        os._exit(1)
`, marker)))

	acp := newFakeACPRuntime(t, script)
	sid := ensureACPSession(t, acp, ws)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := runACPTurn(ctx, acp, sid, "hi")
	waitForFile(t, marker, 10*time.Second)
	// Give the exit + failAllPending path time to land, then cancel: the
	// turn already terminated on its own, so no cancel proof may appear.
	time.Sleep(300 * time.Millisecond)
	cancel()

	select {
	case res := <-done:
		if res.err == nil {
			t.Fatal("expected error for dead process, got result")
		}
		if errors.Is(res.err, ErrTurnStoppedByCancel) {
			t.Fatalf("natural process death must not prove cancel stop: %v", res.err)
		}
		if !errors.Is(res.err, ErrOutcomeUnknown) {
			t.Fatalf("expected outcome_unknown, got %v", res.err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("RunTurn did not return after process death")
	}
}
