package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

var _ SummaryCapable = (*PiRuntime)(nil)

// fakeSummaryPiScript emulates `pi --help` and `pi -p --mode json ...`:
// it records argv/stdin/cwd for assertions, then emits the same JSONL event
// stream shape documented in pi's json.md (session header + agent events).
// FAKE_SUMMARY_HELP_MISSING drops help lines containing that substring
// (simulates an older CLI), and FAKE_SUMMARY_MODE selects
// ok|hang|fail|auth|authjson|empty|errorstop|partialretry.
const fakeSummaryPiScript = `#!/usr/bin/env python3
import json, sys, os, time

argv = sys.argv[1:]
if "--help" in argv:
    missing = os.environ.get("FAKE_SUMMARY_HELP_MISSING", "")
    flags = ["-p, --print", "--mode <mode>", "--model <pattern>",
             "--no-tools, -nt", "--no-extensions, -ne",
             "--no-skills, -ns", "--no-prompt-templates, -np",
             "--no-context-files, -nc", "--no-session",
             "--system-prompt <text>"]
    print("pi - AI coding assistant")
    print("Usage: pi [options] [@files...] [messages...]")
    for f in flags:
        if missing and missing in f:
            continue
        print("  " + f)
    sys.exit(0)

rec = os.environ.get("FAKE_SUMMARY_RECORD")
stdin_data = sys.stdin.read()
if rec:
    with open(rec, "a") as f:
        f.write(json.dumps({"argv": argv, "cwd": os.getcwd(),
                            "stdin": stdin_data}) + "\n")

mode = os.environ.get("FAKE_SUMMARY_MODE", "ok")
if mode == "hang":
    time.sleep(120)
elif mode == "fail":
    sys.stderr.write("boom")
    sys.exit(3)
elif mode == "failjson":
    print(json.dumps({"type": "message_end", "message": {
        "role": "assistant", "stopReason": "error",
        "errorMessage": "provider exploded",
        "content": []}}))
    sys.exit(1)
elif mode == "failjsonauth":
    print(json.dumps({"type": "message_end", "message": {
        "role": "assistant", "stopReason": "error",
        "errorMessage": "authentication required: login",
        "content": []}}))
    sys.exit(1)
elif mode == "auth":
    sys.stderr.write("No API key found for fakeprovider.\n")
    sys.exit(1)
elif mode == "authjson":
    print(json.dumps({"type": "session", "version": 3, "id": "s", "cwd": "/tmp"}))
    print(json.dumps({"type": "message_end", "message": {
        "role": "assistant", "stopReason": "error",
        "errorMessage": "authentication required: login",
        "content": []}}))
    sys.exit(0)
elif mode == "empty":
    print(json.dumps({"type": "message_end", "message": {
        "role": "assistant", "stopReason": "stop", "content": []}}))
    sys.exit(0)
elif mode == "errorstop":
    print(json.dumps({"type": "message_end", "message": {
        "role": "assistant", "stopReason": "error",
        "errorMessage": "provider exploded",
        "content": [{"type": "text", "text": "partial"}]}}))
    sys.exit(0)
elif mode == "partialretry":
    # A failed attempt emits error stopReason with partial text, then an
    # auto-retry produces the real summary. Only the successful text must
    # reach the caller.
    print(json.dumps({"type": "auto_retry_start", "attempt": 2, "maxAttempts": 3}))
    print(json.dumps({"type": "message_end", "message": {
        "role": "assistant", "stopReason": "error",
        "errorMessage": "rate limited",
        "content": [{"type": "text", "text": "PARTIAL-GARBAGE"}]}}))
    print(json.dumps({"type": "message_end", "message": {
        "role": "assistant", "stopReason": "stop",
        "content": [{"type": "text", "text": "pi-summary:" + stdin_data}]}}))
    sys.exit(0)
else:
    print(json.dumps({"type": "session", "version": 3, "id": "s1",
                      "timestamp": "2026-01-01T00:00:00Z", "cwd": "/tmp"}))
    print(json.dumps({"type": "agent_start"}))
    print(json.dumps({"type": "turn_start"}))
    print(json.dumps({"type": "message_start", "message": {
        "role": "assistant", "content": []}}))
    print(json.dumps({"type": "message_end", "message": {
        "role": "assistant", "stopReason": "stop",
        "content": [{"type": "text", "text": "pi-summary:" + stdin_data}]}}))
    print(json.dumps({"type": "agent_end", "messages": []}))
`

func writePiSummaryFake(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fake-pi")
	if err := os.WriteFile(path, []byte(fakeSummaryPiScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestPiSummaryArgsIsolation(t *testing.T) {
	rt := NewPiRuntime(PiOptions{Command: "pi"})
	args := rt.piSummaryArgs("deepseek/deepseek-v4-flash")
	for _, want := range []string{
		"-p", "--mode", "json", "--no-tools", "--no-extensions",
		"--no-skills", "--no-prompt-templates", "--no-context-files",
		"--no-session", "--system-prompt", summarizeSystemPrompt,
		"--model", "deepseek/deepseek-v4-flash",
	} {
		if !hasArg(args, want) {
			t.Fatalf("summary args missing %q: %v", want, args)
		}
	}
	// The summarizer must never carry agent-session flags.
	for _, banned := range []string{"--mode", "rpc", "--session", "--continue", "--resume", "--tools", "--append-system-prompt"} {
		if banned == "--mode" {
			continue // --mode json is required; check its value instead
		}
		if hasArg(args, banned) {
			t.Fatalf("summary args must not contain %q: %v", banned, args)
		}
	}
	for i, a := range args {
		if a == "--mode" && (i+1 >= len(args) || args[i+1] != "json") {
			t.Fatalf("--mode must be json, got %v", args)
		}
	}
	// No positional message args: the payload arrives on stdin.
	for _, a := range args {
		if !strings.HasPrefix(a, "-") && a != "json" && a != summarizeSystemPrompt &&
			a != "deepseek/deepseek-v4-flash" {
			t.Fatalf("unexpected positional arg %q in %v", a, args)
		}
	}
}

func TestPiRuntimeSummarize(t *testing.T) {
	script := writePiSummaryFake(t)
	recPath := filepath.Join(t.TempDir(), "rec.jsonl")
	t.Setenv("FAKE_SUMMARY_RECORD", recPath)

	rt := NewPiRuntime(PiOptions{Command: script})
	out, err := rt.Summarize(context.Background(), "deepseek/deepseek-v4-flash", "历史资料ABC", 200)
	if err != nil {
		t.Fatalf("Summarize failed: %v", err)
	}
	if !strings.HasPrefix(out, "pi-summary:历史资料ABC") {
		t.Fatalf("unexpected summary %q", out)
	}

	recs := readSummaryRecords(t, recPath)
	if len(recs) != 1 {
		t.Fatalf("expected 1 CLI invocation, got %d", len(recs))
	}
	r := recs[0]
	for _, want := range []string{"-p", "--mode", "json", "--no-tools", "--no-extensions",
		"--no-skills", "--no-prompt-templates", "--no-context-files", "--no-session",
		"--system-prompt", "--model"} {
		if !hasArg(r.Argv, want) {
			t.Fatalf("invocation missing %q: %v", want, r.Argv)
		}
	}
	// The system prompt must arrive via --system-prompt, not stdin.
	foundSys := false
	for i, a := range r.Argv {
		if a == "--system-prompt" && i+1 < len(r.Argv) && r.Argv[i+1] == summarizeSystemPrompt {
			foundSys = true
		}
	}
	if !foundSys {
		t.Fatalf("--system-prompt not set to summarizeSystemPrompt: %v", r.Argv)
	}
	if r.Stdin != "历史资料ABC" {
		t.Fatalf("stdin = %q, want raw input", r.Stdin)
	}
	// cwd must be a fresh temp dir, never an agent workspace.
	if !strings.HasPrefix(r.Cwd, os.TempDir()) || strings.Contains(r.Cwd, "workspace") {
		t.Fatalf("cwd %q is not an isolated temp dir", r.Cwd)
	}
}

func TestPiRuntimeSummarizeRuneLimit(t *testing.T) {
	script := writePiSummaryFake(t)
	t.Setenv("FAKE_SUMMARY_RECORD", filepath.Join(t.TempDir(), "rec.jsonl"))
	rt := NewPiRuntime(PiOptions{Command: script})
	out, err := rt.Summarize(context.Background(), "", strings.Repeat("汉", 30), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len([]rune(out)) > 10 || !strings.HasSuffix(out, "…") {
		t.Fatalf("summary not rune-bounded: %q", out)
	}
}

func TestPiRuntimeSummarizePartialRetry(t *testing.T) {
	script := writePiSummaryFake(t)
	t.Setenv("FAKE_SUMMARY_MODE", "partialretry")
	t.Setenv("FAKE_SUMMARY_RECORD", filepath.Join(t.TempDir(), "rec.jsonl"))
	rt := NewPiRuntime(PiOptions{Command: script})
	out, err := rt.Summarize(context.Background(), "", "资料", 500)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out, "PARTIAL-GARBAGE") {
		t.Fatalf("failed attempt text leaked into summary: %q", out)
	}
	if !strings.HasPrefix(out, "pi-summary:资料") {
		t.Fatalf("unexpected summary %q", out)
	}
}

func TestPiRuntimeSummarizeUnavailable(t *testing.T) {
	script := writePiSummaryFake(t)
	t.Setenv("FAKE_SUMMARY_HELP_MISSING", "--no-tools")
	recPath := filepath.Join(t.TempDir(), "rec.jsonl")
	t.Setenv("FAKE_SUMMARY_RECORD", recPath)

	rt := NewPiRuntime(PiOptions{Command: script})
	if rt.SummaryAvailable() {
		t.Fatal("expected unavailable without --no-tools")
	}
	if _, err := rt.Summarize(context.Background(), "", "资料", 100); err == nil {
		t.Fatal("expected error when summary unavailable")
	}
	if recs := readSummaryRecords(t, recPath); len(recs) != 0 {
		t.Fatalf("CLI must not be invoked when unavailable, got %d records", len(recs))
	}
	if rt.SummarizeInputBudget() != SummarizeMaxInputRunes {
		t.Fatalf("SummarizeInputBudget=%d", rt.SummarizeInputBudget())
	}
}

func TestPiRuntimeSummarizeErrors(t *testing.T) {
	newRT := func(t *testing.T, mode string) (*PiRuntime, string) {
		t.Helper()
		script := writePiSummaryFake(t)
		t.Setenv("FAKE_SUMMARY_MODE", mode)
		recPath := filepath.Join(t.TempDir(), "rec.jsonl")
		t.Setenv("FAKE_SUMMARY_RECORD", recPath)
		return NewPiRuntime(PiOptions{Command: script}), recPath
	}

	t.Run("empty input", func(t *testing.T) {
		rt, recPath := newRT(t, "ok")
		if _, err := rt.Summarize(context.Background(), "", "  ", 100); err == nil {
			t.Fatal("expected error for empty input")
		}
		if recs := readSummaryRecords(t, recPath); len(recs) != 0 {
			t.Fatal("CLI must not run for empty input")
		}
	})

	t.Run("oversized input", func(t *testing.T) {
		rt, recPath := newRT(t, "ok")
		big := strings.Repeat("汉", SummarizeMaxInputRunes+1)
		if _, err := rt.Summarize(context.Background(), "", big, 100); err == nil {
			t.Fatal("expected error for oversized input")
		}
		if recs := readSummaryRecords(t, recPath); len(recs) != 0 {
			t.Fatal("CLI must not run for oversized input")
		}
	})

	t.Run("nonzero exit", func(t *testing.T) {
		rt, _ := newRT(t, "fail")
		if _, err := rt.Summarize(context.Background(), "", "资料", 100); err == nil {
			t.Fatal("expected error on nonzero exit")
		}
	})

	t.Run("auth error on stderr", func(t *testing.T) {
		rt, _ := newRT(t, "auth")
		_, err := rt.Summarize(context.Background(), "", "资料", 100)
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected ErrAuthRequired, got %v", err)
		}
	})

	t.Run("auth error in event", func(t *testing.T) {
		rt, _ := newRT(t, "authjson")
		_, err := rt.Summarize(context.Background(), "", "资料", 100)
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected ErrAuthRequired, got %v", err)
		}
	})

	t.Run("empty response", func(t *testing.T) {
		rt, _ := newRT(t, "empty")
		if _, err := rt.Summarize(context.Background(), "", "资料", 100); err == nil {
			t.Fatal("expected error for empty response")
		}
	})

	t.Run("model error stopReason", func(t *testing.T) {
		rt, _ := newRT(t, "errorstop")
		_, err := rt.Summarize(context.Background(), "", "资料", 100)
		if err == nil || errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected model error, got %v", err)
		}
		if !strings.Contains(err.Error(), "provider exploded") {
			t.Fatalf("error should carry errorMessage, got %v", err)
		}
	})

	t.Run("canceled context", func(t *testing.T) {
		rt, _ := newRT(t, "hang")
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		_, err := rt.Summarize(ctx, "", "资料", 100)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", err)
		}
	})
}

// TestPiSummaryParseJSONL exercises the event parser directly, including
// non-JSON noise lines and multiple assistant blocks.
func TestPiSummaryParseJSONL(t *testing.T) {
	stdout := strings.Join([]string{
		`not json at all`,
		`{"type":"session","version":3,"id":"s","cwd":"/tmp"}`,
		`{"type":"message_end","message":{"role":"user","content":[{"type":"text","text":"ignored"}]}}`,
		`{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"part one"},{"type":"toolCall","name":"x"},{"type":"text","text":"part two"}]}}`,
	}, "\n")
	text, modelErr, authErr := parsePiSummaryJSONL([]byte(stdout))
	if modelErr != "" || authErr != "" {
		t.Fatalf("unexpected errors: %q %q", modelErr, authErr)
	}
	if text != "part one\n\npart two" {
		t.Fatalf("text = %q", text)
	}
}
