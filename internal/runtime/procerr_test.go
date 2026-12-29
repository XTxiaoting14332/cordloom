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

// fakeCodexTurnScript emulates `codex exec --json -`: reads the prompt from
// stdin, emits JSONL events per FAKE_CODEX_TURN_MODE, then exits. Modes:
// ok | turnfailed (exit 3) | turnfailed0 (exit 0) | errevt (exit 2) |
// autherr (exit 1).
const fakeCodexTurnScript = `#!/usr/bin/env python3
import sys, json, os

sys.stdin.read()
mode = os.environ.get("FAKE_CODEX_TURN_MODE", "ok")

def emit(rec):
    sys.stdout.write(json.dumps(rec) + "\n")
    sys.stdout.flush()

emit({"type": "thread.started", "thread_id": "cx-1"})
if mode == "ok":
    emit({"type": "item.completed", "item": {"type": "agent_message", "text": "done"}})
    sys.exit(0)
elif mode == "turnfailed":
    emit({"type": "turn.failed", "error": {"message": "boom turn failed"}})
    sys.exit(3)
elif mode == "turnfailed0":
    emit({"type": "turn.failed", "message": "boom turn failed zero"})
    sys.exit(0)
elif mode == "errevt":
    emit({"type": "error", "message": "non-auth structured failure"})
    sys.exit(2)
elif mode == "autherr":
    emit({"type": "error", "error": {"message": "authentication required: bad token"}})
    sys.exit(1)
sys.exit(0)
`

func writeFakeCodexTurn(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fake-codex-turn.py")
	if err := os.WriteFile(path, []byte(fakeCodexTurnScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func codexTurnRuntime(t *testing.T, script string) (*CodexRuntime, string) {
	t.Helper()
	rt := NewCodexRuntime(script)
	sid, err := rt.EnsureSession(context.Background(),
		store.Agent{ID: "a1", Mode: "accept-edits"},
		store.Thread{ID: "t1", WorkspacePath: t.TempDir()}, "")
	if err != nil {
		t.Fatalf("EnsureSession: %v", err)
	}
	return rt, sid
}

func TestCodexRunTurnErrorDetails(t *testing.T) {
	ctx := context.Background()

	t.Run("turn.failed nonzero exit empty stderr", func(t *testing.T) {
		script := writeFakeCodexTurn(t)
		t.Setenv("FAKE_CODEX_TURN_MODE", "turnfailed")
		rt, sid := codexTurnRuntime(t, script)
		defer rt.Shutdown()
		_, err := rt.RunTurn(ctx, sid, "hi", nil)
		if err == nil {
			t.Fatal("expected error")
		}
		if !strings.Contains(err.Error(), "exit status 3") ||
			!strings.Contains(err.Error(), "boom turn failed") {
			t.Fatalf("error lost turn.failed detail: %v", err)
		}
		if strings.Contains(err.Error(), "()") {
			t.Fatalf("error contains empty parens: %v", err)
		}
	})

	t.Run("turn.failed zero exit no text", func(t *testing.T) {
		script := writeFakeCodexTurn(t)
		t.Setenv("FAKE_CODEX_TURN_MODE", "turnfailed0")
		rt, sid := codexTurnRuntime(t, script)
		defer rt.Shutdown()
		_, err := rt.RunTurn(ctx, sid, "hi", nil)
		if err == nil || !strings.Contains(err.Error(), "codex turn failed: boom turn failed zero") {
			t.Fatalf("expected codex turn failed, got %v", err)
		}
	})

	t.Run("non-auth error event", func(t *testing.T) {
		script := writeFakeCodexTurn(t)
		t.Setenv("FAKE_CODEX_TURN_MODE", "errevt")
		rt, sid := codexTurnRuntime(t, script)
		defer rt.Shutdown()
		_, err := rt.RunTurn(ctx, sid, "hi", nil)
		if err == nil {
			t.Fatal("expected error")
		}
		if !strings.Contains(err.Error(), "non-auth structured failure") {
			t.Fatalf("error lost structured error event: %v", err)
		}
		if errors.Is(err, ErrAuthRequired) {
			t.Fatalf("non-auth error misclassified: %v", err)
		}
	})

	t.Run("auth error event", func(t *testing.T) {
		script := writeFakeCodexTurn(t)
		t.Setenv("FAKE_CODEX_TURN_MODE", "autherr")
		rt, sid := codexTurnRuntime(t, script)
		defer rt.Shutdown()
		_, err := rt.RunTurn(ctx, sid, "hi", nil)
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected ErrAuthRequired, got %v", err)
		}
	})
}

// fakeACPExitScript answers the first stdin line then dies with a stderr
// marker, so the pending initialize RPC resolves through failAllPending.
const fakeACPExitScript = `#!/bin/sh
IFS= read -r _line
echo "${FAKE_ACP_STDERR:-acp died hard}" >&2
exit "${FAKE_ACP_EXIT:-1}"
`

func writeFakeACPExit(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fake-acp-exit.sh")
	if err := os.WriteFile(path, []byte(fakeACPExitScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestACPRuntimeProcessExitError(t *testing.T) {
	ctx := context.Background()

	t.Run("nonzero exit with stderr", func(t *testing.T) {
		script := writeFakeACPExit(t)
		t.Setenv("FAKE_ACP_STDERR", "acp fatal marker-123")
		rt := NewACPRuntime(ACPOptions{Command: script})
		defer rt.Shutdown()
		_, err := rt.EnsureSession(ctx, store.Agent{ID: "a1"},
			store.Thread{ID: "t1", WorkspacePath: t.TempDir()}, "")
		if err == nil {
			t.Fatal("expected error")
		}
		if !strings.Contains(err.Error(), "acp fatal marker-123") ||
			!strings.Contains(err.Error(), "exit status 1") {
			t.Fatalf("error lost exit status/stderr: %v", err)
		}
		if errors.Is(err, ErrAuthRequired) {
			t.Fatalf("non-auth stderr misclassified: %v", err)
		}
	})

	t.Run("auth stderr keeps ErrAuthRequired", func(t *testing.T) {
		script := writeFakeACPExit(t)
		t.Setenv("FAKE_ACP_STDERR", "authentication required: login expired")
		rt := NewACPRuntime(ACPOptions{Command: script})
		defer rt.Shutdown()
		_, err := rt.EnsureSession(ctx, store.Agent{ID: "a1"},
			store.Thread{ID: "t1", WorkspacePath: t.TempDir()}, "")
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected ErrAuthRequired, got %v", err)
		}
	})
}

func TestPiRuntimeProcessExitError(t *testing.T) {
	ctx := context.Background()

	run := func(t *testing.T, mode string) error {
		t.Helper()
		script := writeFakePi(t)
		t.Setenv("FAKE_PI_MODE", mode)
		rt := NewPiRuntime(piTestOptions(script, ""))
		defer rt.Shutdown()
		sid, err := rt.EnsureSession(ctx, store.Agent{ID: "a1", Mode: "auto"},
			store.Thread{ID: "t1", WorkspacePath: t.TempDir()}, "")
		if err != nil {
			t.Fatalf("EnsureSession: %v", err)
		}
		_, err = rt.RunTurn(ctx, sid, "hi", nil)
		return err
	}

	t.Run("nonzero exit with stderr", func(t *testing.T) {
		err := run(t, "exit-stderr")
		if err == nil {
			t.Fatal("expected error")
		}
		if !strings.Contains(err.Error(), "pi fatal stderr marker") ||
			!strings.Contains(err.Error(), "exit status 1") {
			t.Fatalf("error lost exit status/stderr: %v", err)
		}
	})

	t.Run("nonzero exit with turn error", func(t *testing.T) {
		err := run(t, "exit-turnerr")
		if err == nil {
			t.Fatal("expected error")
		}
		if !strings.Contains(err.Error(), "provider exploded hard") {
			t.Fatalf("error lost turn error: %v", err)
		}
	})

	t.Run("auth stderr keeps ErrAuthRequired", func(t *testing.T) {
		err := run(t, "exit-auth")
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected ErrAuthRequired, got %v", err)
		}
	})
}

func TestClaudeRuntimeProcessExitError(t *testing.T) {
	ctx := context.Background()

	run := func(t *testing.T, prompt string) error {
		t.Helper()
		script := writeFakeClaude(t)
		rt := NewClaudeRuntime(ClaudeOptions{Command: script})
		defer rt.Shutdown()
		sid, err := rt.EnsureSession(ctx, store.Agent{ID: "a1", Mode: "accept-edits"},
			store.Thread{ID: "t1", WorkspacePath: t.TempDir()}, "")
		if err != nil {
			t.Fatalf("EnsureSession: %v", err)
		}
		_, err = rt.RunTurn(ctx, sid, prompt, nil)
		return err
	}

	t.Run("nonzero exit with stderr", func(t *testing.T) {
		err := run(t, "DIE_STDERR now")
		if err == nil {
			t.Fatal("expected error")
		}
		if !errors.Is(err, ErrOutcomeUnknown) {
			t.Fatalf("expected ErrOutcomeUnknown, got %v", err)
		}
		if !strings.Contains(err.Error(), "claude fatal stderr marker") ||
			!strings.Contains(err.Error(), "exit status 1") {
			t.Fatalf("error lost exit status/stderr: %v", err)
		}
	})

	t.Run("auth stderr keeps ErrAuthRequired", func(t *testing.T) {
		err := run(t, "DIE_AUTH now")
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected ErrAuthRequired, got %v", err)
		}
	})
}

func TestCLISummarizeNonZeroExitParsesStdoutJSON(t *testing.T) {
	ctx := context.Background()

	t.Run("codex error event", func(t *testing.T) {
		script := writeSummaryFake(t, "fake-codex", fakeSummaryCodexScript)
		t.Setenv("FAKE_CODEX_EXTRA_FLAGS", "--tools")
		t.Setenv("FAKE_SUMMARY_MODE", "failjson")
		t.Setenv("FAKE_SUMMARY_RECORD", filepath.Join(t.TempDir(), "rec.jsonl"))
		rt := NewCodexRuntime(script)
		_, err := rt.Summarize(ctx, "", "资料", 100)
		if err == nil || !strings.Contains(err.Error(), "provider exploded") {
			t.Fatalf("expected stdout JSON error, got %v", err)
		}
		if strings.Contains(err.Error(), "()") {
			t.Fatalf("error contains empty parens: %v", err)
		}
	})

	t.Run("codex auth error event", func(t *testing.T) {
		script := writeSummaryFake(t, "fake-codex", fakeSummaryCodexScript)
		t.Setenv("FAKE_CODEX_EXTRA_FLAGS", "--tools")
		t.Setenv("FAKE_SUMMARY_MODE", "failjsonauth")
		t.Setenv("FAKE_SUMMARY_RECORD", filepath.Join(t.TempDir(), "rec.jsonl"))
		rt := NewCodexRuntime(script)
		_, err := rt.Summarize(ctx, "", "资料", 100)
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected ErrAuthRequired, got %v", err)
		}
	})

	t.Run("pi model error", func(t *testing.T) {
		script := writePiSummaryFake(t)
		t.Setenv("FAKE_SUMMARY_MODE", "failjson")
		t.Setenv("FAKE_SUMMARY_RECORD", filepath.Join(t.TempDir(), "rec.jsonl"))
		rt := NewPiRuntime(PiOptions{Command: script})
		_, err := rt.Summarize(ctx, "", "资料", 100)
		if err == nil || !strings.Contains(err.Error(), "provider exploded") {
			t.Fatalf("expected stdout JSON error, got %v", err)
		}
	})

	t.Run("pi auth error", func(t *testing.T) {
		script := writePiSummaryFake(t)
		t.Setenv("FAKE_SUMMARY_MODE", "failjsonauth")
		t.Setenv("FAKE_SUMMARY_RECORD", filepath.Join(t.TempDir(), "rec.jsonl"))
		rt := NewPiRuntime(PiOptions{Command: script})
		_, err := rt.Summarize(ctx, "", "资料", 100)
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected ErrAuthRequired, got %v", err)
		}
	})

	t.Run("claude result error", func(t *testing.T) {
		script := writeSummaryFake(t, "fake-claude", fakeSummaryClaudeScript)
		t.Setenv("FAKE_SUMMARY_MODE", "failjson")
		t.Setenv("FAKE_SUMMARY_RECORD", filepath.Join(t.TempDir(), "rec.jsonl"))
		rt := NewClaudeRuntime(ClaudeOptions{Command: script})
		_, err := rt.Summarize(ctx, "", "资料", 100)
		if err == nil || !strings.Contains(err.Error(), "provider exploded") {
			t.Fatalf("expected stdout JSON error, got %v", err)
		}
	})

	t.Run("claude auth result", func(t *testing.T) {
		script := writeSummaryFake(t, "fake-claude", fakeSummaryClaudeScript)
		t.Setenv("FAKE_SUMMARY_MODE", "failjsonauth")
		t.Setenv("FAKE_SUMMARY_RECORD", filepath.Join(t.TempDir(), "rec.jsonl"))
		rt := NewClaudeRuntime(ClaudeOptions{Command: script})
		_, err := rt.Summarize(ctx, "", "资料", 100)
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected ErrAuthRequired, got %v", err)
		}
	})
}

// fakeProbeExitScript answers the first stdin line with non-JSON stdout
// noise, then dies with a stderr marker — exercising the probe exit-detail
// path for ACP/JSON-RPC, pi RPC, and claude control probes alike.
const fakeProbeExitScript = `#!/bin/sh
IFS= read -r _line
echo "probe stdout noise line"
echo "${FAKE_PROBE_STDERR:-probe died hard}" >&2
exit "${FAKE_PROBE_EXIT:-1}"
`

func writeFakeProbeExit(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fake-probe-exit.sh")
	if err := os.WriteFile(path, []byte(fakeProbeExitScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestModelProbeProcessExitError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	script := writeFakeProbeExit(t)
	t.Setenv("FAKE_PROBE_STDERR", "probe fatal marker-456")
	d := NewModelDiscoverer(ModelDiscovererOptions{
		ACPCommand:    script,
		PiCommand:     script,
		ClaudeCommand: script,
		ProbeTimeout:  5 * time.Second,
	})

	for _, runtimeID := range []string{"acp", "pi", "claude"} {
		t.Run(runtimeID, func(t *testing.T) {
			_, err := d.Discover(ctx, runtimeID, true)
			if err == nil {
				t.Fatal("expected error")
			}
			if !strings.Contains(err.Error(), "exit status 1") ||
				!strings.Contains(err.Error(), "probe fatal marker-456") {
				t.Fatalf("error lost exit status/stderr: %v", err)
			}
			if !strings.Contains(err.Error(), "probe stdout noise line") {
				t.Fatalf("error lost non-JSON stdout tail: %v", err)
			}
		})
	}
}
