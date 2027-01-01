package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cordloom/internal/store"
)

// fakePiCancelScript emulates `pi --mode rpc` for cancellation tests. It
// answers get_state/prompt/abort per FAKE_PI_MODE: ok | hang |
// hang-noabort | self-abort | settle-linger. FAKE_PI_MARKER is touched
// when a prompt RPC arrives (and ".settled" once the turn settled), so
// tests can cancel at a deterministic point in the turn lifecycle.
const fakePiCancelScript = `#!/usr/bin/env python3
import sys, json, os

mode = os.environ.get("FAKE_PI_MODE", "ok")
marker = os.environ.get("FAKE_PI_MARKER", "")

def emit(rec):
    sys.stdout.write(json.dumps(rec) + "\n")
    sys.stdout.flush()

def respond(rid, cmd, data=None, ok=True, err=""):
    rec = {"type": "response", "id": rid, "command": cmd, "success": ok}
    if data is not None:
        rec["data"] = data
    if err:
        rec["error"] = err
    emit(rec)

def normal_turn():
    emit({"type": "message_start", "message": {"role": "assistant"}})
    emit({"type": "message_update", "assistantMessageEvent":
          {"type": "text_delta", "contentIndex": 0, "delta": "Hello"}})
    emit({"type": "agent_settled", "aborted": False})

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    rid = msg.get("id")
    t = msg.get("type")
    if t == "get_state":
        respond(rid, t, {"sessionFile": os.path.join(os.getcwd(), "sess-pi.jsonl"),
                         "sessionId": "sid-1", "thinkingLevel": "medium",
                         "isStreaming": False})
    elif t in ("set_model", "set_thinking_level", "new_session"):
        respond(rid, t, {})
    elif t == "prompt":
        if marker:
            with open(marker, "w") as f:
                f.write("1")
        respond(rid, t, {"disposition": "started"})
        if mode == "self-abort":
            emit({"type": "message_end", "message": {"role": "assistant",
                  "stopReason": "aborted"}})
            emit({"type": "agent_end"})
        elif mode == "settle-linger":
            normal_turn()
            if marker:
                with open(marker + ".settled", "w") as f:
                    f.write("1")
        elif mode == "ok":
            normal_turn()
        # "hang" and "hang-noabort" never emit turn events.
    elif t == "abort":
        if mode == "hang":
            emit({"type": "message_end", "message": {"role": "assistant",
                  "stopReason": "aborted"}})
            emit({"type": "agent_end"})
        # "hang-noabort" acknowledges abort but never settles the turn.
        respond(rid, t, {})
    sys.stdout.flush()
`

func writeFakePiCancel(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fake-pi-cancel.py")
	if err := os.WriteFile(path, []byte(fakePiCancelScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func piCancelRuntime(t *testing.T, mode, marker string) (*PiRuntime, string) {
	t.Helper()
	script := writeFakePiCancel(t)
	t.Setenv("FAKE_PI_MODE", mode)
	if marker != "" {
		t.Setenv("FAKE_PI_MARKER", marker)
	}
	rt := NewPiRuntime(piTestOptions(script, ""))
	t.Cleanup(rt.Shutdown)
	sid, err := rt.EnsureSession(context.Background(),
		store.Agent{ID: "a1", Mode: "auto"},
		store.Thread{ID: "t1", WorkspacePath: t.TempDir()}, "")
	if err != nil {
		t.Fatalf("EnsureSession: %v", err)
	}
	return rt, sid
}

func waitForPiMarker(t *testing.T, path string) {
	t.Helper()
	waitForMarker(t, path)
}

// A running turn cancelled through its context: pi confirms the abort
// with real aborted terminal events, and RunTurn returns the explicit
// ErrTurnStoppedByCancel proof.
func TestPiRunTurnCtxCancelProof(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "prompt.marker")
	rt, sid := piCancelRuntime(t, "hang", marker)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resCh := make(chan error, 1)
	go func() {
		_, err := rt.RunTurn(ctx, sid, "hi", nil)
		resCh <- err
	}()

	waitForPiMarker(t, marker)
	cancel()

	select {
	case err := <-resCh:
		if !errors.Is(err, ErrTurnStoppedByCancel) {
			t.Fatalf("expected ErrTurnStoppedByCancel proof, got %v", err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("proof must stay in the context.Canceled class, got %v", err)
		}
		if errors.Is(err, ErrOutcomeUnknown) {
			t.Fatalf("cancel proof must not be outcome_unknown, got %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("RunTurn did not return after cancel")
	}
}

// When pi never settles after abort, the runtime escalates to killing the
// process group; the observed signal exit is the cancel proof.
func TestPiRunTurnKillEscalationProof(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "prompt.marker")
	rt, sid := piCancelRuntime(t, "hang-noabort", marker)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resCh := make(chan error, 1)
	go func() {
		_, err := rt.RunTurn(ctx, sid, "hi", nil)
		resCh <- err
	}()

	waitForPiMarker(t, marker)
	cancel()

	select {
	case err := <-resCh:
		if !errors.Is(err, ErrTurnStoppedByCancel) {
			t.Fatalf("expected ErrTurnStoppedByCancel proof, got %v", err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("proof must satisfy context.Canceled, got %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("RunTurn did not return after cancel")
	}
}

// A session-scoped Cancel() sends pi's abort RPC and marks the turn: a
// settled-aborted outcome is attributable to the cancel even though the
// turn context was never cancelled.
func TestPiRunTurnSessionCancelProof(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "prompt.marker")
	rt, sid := piCancelRuntime(t, "hang", marker)

	resCh := make(chan error, 1)
	go func() {
		_, err := rt.RunTurn(context.Background(), sid, "hi", nil)
		resCh <- err
	}()

	waitForPiMarker(t, marker)
	if err := rt.Cancel(sid); err != nil {
		t.Fatalf("Cancel: %v", err)
	}

	select {
	case err := <-resCh:
		if !errors.Is(err, ErrTurnStoppedByCancel) {
			t.Fatalf("expected ErrTurnStoppedByCancel proof, got %v", err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("proof must satisfy context.Canceled, got %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("RunTurn did not return after session cancel")
	}
}

// Deterministic race regression: the turn settles normally and the cancel
// lands while both turn.settled and ctx.Done are ready. Whichever select
// case wins, the completed turn must report its reply — the late cancel
// must not override it.
func TestPiRunTurnSettledTurnSurvivesLateCancel(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "prompt.marker")
	rt, sid := piCancelRuntime(t, "settle-linger", marker)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type result struct {
		reply string
		err   error
	}
	resCh := make(chan result, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, sid, "hi", nil)
		resCh <- result{reply, err}
	}()

	// ".settled" is written only after agent_settled was emitted, so the
	// turn's terminal event is already on the wire when we cancel.
	waitForPiMarker(t, marker+".settled")
	// Give the read loop a moment to close turn.settled before racing
	// the cancel against it.
	time.Sleep(200 * time.Millisecond)
	cancel()

	select {
	case res := <-resCh:
		if res.err != nil {
			t.Fatalf("settled turn must survive the late cancel: %v", res.err)
		}
		if res.reply != "Hello" {
			t.Fatalf("unexpected reply: %q", res.reply)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("RunTurn did not return after cancel")
	}
}

// A turn aborted by pi without any cancel evidence keeps the plain abort
// verdict — real aborted is not the same as stopped-by-cancel.
func TestPiRunTurnSelfAbortIsNotCancelProof(t *testing.T) {
	rt, sid := piCancelRuntime(t, "self-abort", "")

	_, err := rt.RunTurn(context.Background(), sid, "hi", nil)
	if err == nil {
		t.Fatal("expected abort error")
	}
	if errors.Is(err, ErrTurnStoppedByCancel) || errors.Is(err, context.Canceled) {
		t.Fatalf("unrequested abort must not be a cancel proof: %v", err)
	}
	if !strings.Contains(err.Error(), "aborted") {
		t.Fatalf("expected abort verdict, got %v", err)
	}
}

// A context already done before dispatch proves the prompt RPC was never
// written: the turn never started and carries the cancel proof.
func TestPiRunTurnPreCancelledProof(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "prompt.marker")
	rt, sid := piCancelRuntime(t, "ok", marker)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := rt.RunTurn(ctx, sid, "hi", nil)
	if !errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("expected ErrTurnStoppedByCancel proof, got %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("proof must satisfy context.Canceled, got %v", err)
	}
	if _, statErr := os.Stat(marker); !os.IsNotExist(statErr) {
		t.Fatalf("pre-cancelled turn must never reach the prompt RPC, marker stat: %v", statErr)
	}
}
