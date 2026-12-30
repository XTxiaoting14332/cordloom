package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"cordloom/internal/store"
)

// fakeCodexCancelScript emulates `codex exec --json -` for cancellation
// tests. It reads the prompt from stdin, emits thread.started, then acts
// per FAKE_CODEX_MODE: ok | hang | linger | fail | autherr.
const fakeCodexCancelScript = `#!/usr/bin/env python3
import sys, json, os, time

mode = os.environ.get("FAKE_CODEX_MODE", "ok")
marker = os.environ.get("FAKE_CODEX_MARKER", "")

def emit(rec):
    sys.stdout.write(json.dumps(rec) + "\n")
    sys.stdout.flush()

sys.stdin.read()
emit({"type": "thread.started", "thread_id": "cx-1"})

if mode == "hang":
    time.sleep(300)
elif mode == "linger":
    emit({"type": "item.completed", "item": {"type": "agent_message", "text": "done"}})
    emit({"type": "turn.completed", "usage": {"input": 1, "output": 1}})
    if marker:
        with open(marker, "w") as f:
            f.write("1")
    time.sleep(300)
elif mode == "fail":
    sys.exit(3)
elif mode == "autherr":
    emit({"type": "error", "error": {"message": "authentication required: bad token"}})
    sys.exit(1)
else:
    emit({"type": "item.completed", "item": {"type": "agent_message", "text": "done"}})
    emit({"type": "turn.completed", "usage": {"input": 1, "output": 1}})
    sys.exit(0)
`

func writeFakeCodexCancel(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fake-codex-cancel.py")
	if err := os.WriteFile(path, []byte(fakeCodexCancelScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func codexCancelRuntime(t *testing.T, mode, marker string) (*CodexRuntime, string) {
	t.Helper()
	script := writeFakeCodexCancel(t)
	t.Setenv("FAKE_CODEX_MODE", mode)
	if marker != "" {
		t.Setenv("FAKE_CODEX_MARKER", marker)
	}
	rt := NewCodexRuntime(script)
	t.Cleanup(rt.Shutdown)
	sid, err := rt.EnsureSession(context.Background(),
		store.Agent{ID: "a1", Mode: "accept-edits"},
		store.Thread{ID: "t1", WorkspacePath: t.TempDir()}, "")
	if err != nil {
		t.Fatalf("EnsureSession: %v", err)
	}
	return rt, sid
}

func waitForMarker(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("marker %s never appeared", path)
}

// A turn whose process is killed by its own context cancellation carries
// the explicit ErrTurnStoppedByCancel proof — not a bare ctx error and
// never an outcome_unknown.
func TestCodexRunTurnCtxCancelProof(t *testing.T) {
	rt, sid := codexCancelRuntime(t, "hang", "")

	ctx, cancel := context.WithCancel(context.Background())
	// Cancel deterministically once the turn's session record arrives —
	// the fake then hangs until the teardown kill lands.
	_, err := rt.RunTurn(ctx, sid, "hi", func(ev Event) {
		if ev.Kind == "session_id" {
			cancel()
		}
	})
	if !errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("expected ErrTurnStoppedByCancel proof, got %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("proof must stay in the context.Canceled class, got %v", err)
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("cancel proof gained foreign verdicts: %v", err)
	}
}

// A session-scoped Cancel() reaching the turn's process group is explicit
// abort evidence too: the signal-caused exit proves the stop even though
// the turn context was never cancelled.
func TestCodexRunTurnSessionCancelProof(t *testing.T) {
	rt, sid := codexCancelRuntime(t, "hang", "")

	_, err := rt.RunTurn(context.Background(), sid, "hi", func(ev Event) {
		if ev.Kind == "session_id" {
			// Async: Cancel's killProcessGroup waits on the turn's done
			// channel, which only closes after the scan loop returns.
			go func() {
				if cerr := rt.Cancel(sid); cerr != nil {
					t.Errorf("Cancel: %v", cerr)
				}
			}()
		}
	})
	if !errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("expected ErrTurnStoppedByCancel proof, got %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("proof must satisfy context.Canceled, got %v", err)
	}
}

// Deterministic race regression: turn.completed lands, then the cancel
// kill arrives during post-turn teardown. The completed turn must report
// its result — the late kill and ctx.Err() must not override it.
func TestCodexRunTurnCompletedTurnSurvivesLateCancel(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "done.marker")
	rt, sid := codexCancelRuntime(t, "linger", marker)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resCh := make(chan error, 1)
	go func() {
		reply, err := rt.RunTurn(ctx, sid, "hi", nil)
		if err == nil && reply != "done" {
			err = errors.New("unexpected reply: " + reply)
		}
		resCh <- err
	}()

	// The marker is written only after turn.completed was flushed, so
	// cancelling now guarantees the terminal record reached the scanner
	// while the teardown kill still lands inside the sleep window.
	waitForMarker(t, marker)
	cancel()

	select {
	case err := <-resCh:
		if err != nil {
			t.Fatalf("completed turn must survive the late cancel kill: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("RunTurn did not return after cancel")
	}
}

// A turn that was never dispatched — the context was already done before
// the process started — provably never reached the agent and carries the
// cancel proof.
func TestCodexRunTurnPreCancelledProof(t *testing.T) {
	rt, sid := codexCancelRuntime(t, "ok", "")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := rt.RunTurn(ctx, sid, "hi", nil)
	if !errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("expected ErrTurnStoppedByCancel proof, got %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("proof must satisfy context.Canceled, got %v", err)
	}
}

// An auth terminal record and an ordinary non-zero exit keep their own
// verdicts — neither is relabelled as a cancel stop.
func TestCodexRunTurnNonCancelFailuresAreNotProof(t *testing.T) {
	t.Run("exit status", func(t *testing.T) {
		rt, sid := codexCancelRuntime(t, "fail", "")
		_, err := rt.RunTurn(context.Background(), sid, "hi", nil)
		if err == nil || errors.Is(err, ErrTurnStoppedByCancel) || errors.Is(err, context.Canceled) {
			t.Fatalf("plain exec failure must not be a cancel proof: %v", err)
		}
	})

	t.Run("auth beats cancel", func(t *testing.T) {
		rt, sid := codexCancelRuntime(t, "autherr", "")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, err := rt.RunTurn(ctx, sid, "hi", func(ev Event) {
			if ev.Kind == "session_id" {
				// Let the fake finish emitting its auth record and
				// exiting before the teardown kill can land.
				time.Sleep(150 * time.Millisecond)
				cancel()
			}
		})
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected ErrAuthRequired, got %v", err)
		}
		if errors.Is(err, ErrTurnStoppedByCancel) {
			t.Fatalf("auth failure must not be a cancel proof: %v", err)
		}
	})
}
