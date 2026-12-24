package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

var (
	_ SummaryCapable = (*APIRuntime)(nil)
	_ SummaryCapable = (*CodexRuntime)(nil)
	_ SummaryCapable = (*ClaudeRuntime)(nil)
)

// fakeSummaryClaudeScript emulates `claude --help` and `claude -p
// --output-format json`: it records argv/stdin/cwd for assertions, then
// answers with a single JSON result record. FAKE_SUMMARY_HELP_MISSING drops
// help lines containing that substring (simulates an older CLI), and
// FAKE_SUMMARY_MODE selects ok|hang|fail|auth|empty|notools.
const fakeSummaryClaudeScript = `#!/usr/bin/env python3
import json, sys, os, time

if "--help" in sys.argv:
    missing = os.environ.get("FAKE_SUMMARY_HELP_MISSING", "")
    flags = ["-p, --print", "--output-format <format>", "--tools <tools...>",
             "--system-prompt <prompt>", "--safe-mode", "--strict-mcp-config",
             "--no-session-persistence"]
    print("Usage: claude [options] [prompt]")
    for f in flags:
        if missing and missing in f:
            continue
        print("  " + f)
    sys.exit(0)

rec = os.environ.get("FAKE_SUMMARY_RECORD")
stdin_data = sys.stdin.read()
if rec:
    with open(rec, "a") as f:
        f.write(json.dumps({"argv": sys.argv[1:], "cwd": os.getcwd(),
                            "stdin": stdin_data}) + "\n")

mode = os.environ.get("FAKE_SUMMARY_MODE", "ok")
if mode == "hang":
    time.sleep(120)
elif mode == "fail":
    sys.stderr.write("boom")
    sys.exit(3)
elif mode == "failjson":
    print(json.dumps({"type": "result", "subtype": "success",
                      "is_error": True, "result": "provider exploded"}))
    sys.exit(3)
elif mode == "failjsonauth":
    print(json.dumps({"type": "result", "subtype": "success",
                      "is_error": True,
                      "result": "authentication required: login"}))
    sys.exit(1)
elif mode == "auth":
    print(json.dumps({"type": "result", "subtype": "success",
                      "is_error": True,
                      "result": "authentication required: login"}))
    sys.exit(0)
elif mode == "empty":
    print(json.dumps({"type": "result", "subtype": "success",
                      "is_error": False, "result": "   "}))
    sys.exit(0)
elif mode == "notools":
    print(json.dumps({"type": "assistant", "message": {"content": [
        {"type": "tool_use", "name": "Bash", "input": {"command": "id"}}]}}))
    print(json.dumps({"type": "result", "subtype": "success",
                      "is_error": False, "result": "should-not-happen"}))
    sys.exit(0)
else:
    print(json.dumps({"type": "result", "subtype": "success",
                      "is_error": False,
                      "result": "summary:" + stdin_data,
                      "usage": {"output_tokens": 3}}))
`

// fakeSummaryCodexScript emulates `codex exec --help` and `codex exec
// --json ... -`: same record/env conventions as the claude fake.
// FAKE_CODEX_EXTRA_FLAGS is appended to the --help output so tests can
// simulate a CLI new enough to advertise a tool-disable flag.
const fakeSummaryCodexScript = `#!/usr/bin/env python3
import json, sys, os, time

argv = sys.argv[1:]
if "exec" in argv and "--help" in argv:
    extra = os.environ.get("FAKE_CODEX_EXTRA_FLAGS", "")
    print("Usage: codex exec [OPTIONS] [PROMPT]")
    print("  --json   Print events to stdout as JSONL")
    print("  -c, --config <key=value>")
    print("  --ignore-user-config")
    print("  --ephemeral")
    print("  --skip-git-repo-check")
    print("  -s, --sandbox <SANDBOX_MODE>")
    if extra:
        print("  " + extra)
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
    print(json.dumps({"type": "error", "message": "provider exploded"}))
    sys.exit(3)
elif mode == "failjsonauth":
    print(json.dumps({"type": "error",
                      "error": {"message": "authentication required: login"}}))
    sys.exit(1)
elif mode == "auth":
    print(json.dumps({"type": "error", "message": "authentication required: login"}))
    sys.exit(0)

print(json.dumps({"type": "thread.started", "thread_id": "thr-1"}))
print(json.dumps({"type": "item.completed", "item": {
    "type": "agent_message",
    "text": "codex-summary:" + stdin_data[:60]}}))
print(json.dumps({"type": "turn.completed", "usage": {"input_tokens": 1}}))
`

func writeSummaryFake(t *testing.T, name, script string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

type summaryRecord struct {
	Argv  []string `json:"argv"`
	Cwd   string   `json:"cwd"`
	Stdin string   `json:"stdin"`
}

func readSummaryRecords(t *testing.T, path string) []summaryRecord {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var out []summaryRecord
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		if line == "" {
			continue
		}
		var r summaryRecord
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatalf("bad record %q: %v", line, err)
		}
		out = append(out, r)
	}
	return out
}

func hasArg(args []string, want string) bool {
	for _, a := range args {
		if a == want {
			return true
		}
	}
	return false
}

func TestClaudeSummaryArgsIsolation(t *testing.T) {
	cr := NewClaudeRuntime(ClaudeOptions{Command: "claude"})
	args := cr.claudeSummaryArgs("claude-haiku")
	for _, want := range []string{
		"-p", "--output-format", "json", "--tools", "",
		"--safe-mode", "--strict-mcp-config", "--no-session-persistence",
		"--system-prompt", summarizeSystemPrompt, "--model", "claude-haiku",
	} {
		if !hasArg(args, want) {
			t.Fatalf("summary args missing %q: %v", want, args)
		}
	}
	// --tools is variadic: the empty string must be immediately followed by
	// another flag so it cannot swallow positional arguments.
	for i, a := range args {
		if a == "--tools" && (i+1 >= len(args) || args[i+1] != "" || i+2 >= len(args) || !strings.HasPrefix(args[i+2], "-")) {
			t.Fatalf("--tools \"\" not safely positioned in %v", args)
		}
	}
}

func TestCodexSummaryArgsIsolation(t *testing.T) {
	cr := NewCodexRuntime("codex")
	args := cr.codexSummaryArgs("gpt-5")
	joined := strings.Join(args, " ")
	for _, want := range []string{
		"exec", "--json", "--tools", "", "--ignore-user-config",
		"--ephemeral", "--skip-git-repo-check", "-s", "read-only", "-m", "gpt-5", "-",
	} {
		if !hasArg(args, want) {
			t.Fatalf("summary args missing %q: %v", want, args)
		}
	}
	if !strings.Contains(joined, `approval_policy="never"`) {
		t.Fatalf("missing approval_policy override: %v", args)
	}
	if args[len(args)-1] != "-" {
		t.Fatalf("stdin prompt marker must be last: %v", args)
	}
}

func TestClaudeRuntimeSummarize(t *testing.T) {
	script := writeSummaryFake(t, "fake-claude", fakeSummaryClaudeScript)
	recPath := filepath.Join(t.TempDir(), "rec.jsonl")
	t.Setenv("FAKE_SUMMARY_RECORD", recPath)

	cr := NewClaudeRuntime(ClaudeOptions{Command: script})
	out, err := cr.Summarize(context.Background(), "claude-haiku", "历史资料ABC", 200)
	if err != nil {
		t.Fatalf("Summarize failed: %v", err)
	}
	if !strings.HasPrefix(out, "summary:历史资料ABC") {
		t.Fatalf("unexpected summary %q", out)
	}

	recs := readSummaryRecords(t, recPath)
	if len(recs) != 1 {
		t.Fatalf("expected 1 CLI invocation, got %d", len(recs))
	}
	r := recs[0]
	for _, want := range []string{"--tools", "", "--safe-mode", "--strict-mcp-config",
		"--no-session-persistence", "--output-format", "json", "-p"} {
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

func TestClaudeRuntimeSummarizeRuneLimit(t *testing.T) {
	script := writeSummaryFake(t, "fake-claude", fakeSummaryClaudeScript)
	t.Setenv("FAKE_SUMMARY_RECORD", filepath.Join(t.TempDir(), "rec.jsonl"))
	cr := NewClaudeRuntime(ClaudeOptions{Command: script})
	out, err := cr.Summarize(context.Background(), "", strings.Repeat("汉", 30), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len([]rune(out)) > 10 || !strings.HasSuffix(out, "…") {
		t.Fatalf("summary not rune-bounded: %q", out)
	}
}

func TestClaudeRuntimeSummarizeUnavailable(t *testing.T) {
	script := writeSummaryFake(t, "fake-claude", fakeSummaryClaudeScript)
	t.Setenv("FAKE_SUMMARY_HELP_MISSING", "--safe-mode")
	recPath := filepath.Join(t.TempDir(), "rec.jsonl")
	t.Setenv("FAKE_SUMMARY_RECORD", recPath)

	cr := NewClaudeRuntime(ClaudeOptions{Command: script})
	if cr.SummaryAvailable() {
		t.Fatal("expected unavailable without --safe-mode")
	}
	if _, err := cr.Summarize(context.Background(), "", "资料", 100); err == nil {
		t.Fatal("expected error when summary unavailable")
	}
	if recs := readSummaryRecords(t, recPath); len(recs) != 0 {
		t.Fatalf("CLI must not be invoked when unavailable, got %d records", len(recs))
	}
	if cr.SummarizeInputBudget() != SummarizeMaxInputRunes {
		t.Fatalf("SummarizeInputBudget=%d", cr.SummarizeInputBudget())
	}
}

func TestClaudeRuntimeSummarizeErrors(t *testing.T) {
	newRT := func(t *testing.T, mode string) (*ClaudeRuntime, string) {
		t.Helper()
		script := writeSummaryFake(t, "fake-claude", fakeSummaryClaudeScript)
		t.Setenv("FAKE_SUMMARY_MODE", mode)
		recPath := filepath.Join(t.TempDir(), "rec.jsonl")
		t.Setenv("FAKE_SUMMARY_RECORD", recPath)
		return NewClaudeRuntime(ClaudeOptions{Command: script}), recPath
	}

	t.Run("empty input", func(t *testing.T) {
		cr, recPath := newRT(t, "ok")
		if _, err := cr.Summarize(context.Background(), "", "  ", 100); err == nil {
			t.Fatal("expected error for empty input")
		}
		if recs := readSummaryRecords(t, recPath); len(recs) != 0 {
			t.Fatal("CLI must not run for empty input")
		}
	})

	t.Run("oversized input", func(t *testing.T) {
		cr, recPath := newRT(t, "ok")
		big := strings.Repeat("汉", SummarizeMaxInputRunes+1)
		if _, err := cr.Summarize(context.Background(), "", big, 100); err == nil {
			t.Fatal("expected error for oversized input")
		}
		if recs := readSummaryRecords(t, recPath); len(recs) != 0 {
			t.Fatal("CLI must not run for oversized input")
		}
	})

	t.Run("nonzero exit", func(t *testing.T) {
		cr, _ := newRT(t, "fail")
		if _, err := cr.Summarize(context.Background(), "", "资料", 100); err == nil {
			t.Fatal("expected error on nonzero exit")
		}
	})

	t.Run("auth error", func(t *testing.T) {
		cr, _ := newRT(t, "auth")
		_, err := cr.Summarize(context.Background(), "", "资料", 100)
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected ErrAuthRequired, got %v", err)
		}
	})

	t.Run("empty response", func(t *testing.T) {
		cr, _ := newRT(t, "empty")
		if _, err := cr.Summarize(context.Background(), "", "资料", 100); err == nil {
			t.Fatal("expected error for empty response")
		}
	})

	t.Run("canceled context", func(t *testing.T) {
		cr, _ := newRT(t, "hang")
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		_, err := cr.Summarize(ctx, "", "资料", 100)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", err)
		}
	})
}

func TestCodexRuntimeSummarize(t *testing.T) {
	script := writeSummaryFake(t, "fake-codex", fakeSummaryCodexScript)
	t.Setenv("FAKE_CODEX_EXTRA_FLAGS", "--tools")
	recPath := filepath.Join(t.TempDir(), "rec.jsonl")
	t.Setenv("FAKE_SUMMARY_RECORD", recPath)

	cr := NewCodexRuntime(script)
	if !cr.SummaryAvailable() {
		t.Fatal("expected available with --tools in exec help")
	}
	out, err := cr.Summarize(context.Background(), "gpt-5", "历史资料XYZ", 200)
	if err != nil {
		t.Fatalf("Summarize failed: %v", err)
	}
	if !strings.HasPrefix(out, "codex-summary:") || !strings.Contains(out, summarizeSystemPrompt[:20]) {
		t.Fatalf("unexpected summary %q", out)
	}

	recs := readSummaryRecords(t, recPath)
	if len(recs) != 1 {
		t.Fatalf("expected 1 CLI invocation, got %d", len(recs))
	}
	r := recs[0]
	for _, want := range []string{"exec", "--json", "--ignore-user-config", "--ephemeral",
		"--skip-git-repo-check", "-s", "read-only", "-"} {
		if !hasArg(r.Argv, want) {
			t.Fatalf("invocation missing %q: %v", want, r.Argv)
		}
	}
	if !strings.Contains(r.Stdin, summarizeSystemPrompt) || !strings.Contains(r.Stdin, "历史资料XYZ") {
		t.Fatalf("stdin must carry system prompt + input, got %.120q", r.Stdin)
	}
	if !strings.HasPrefix(r.Cwd, os.TempDir()) {
		t.Fatalf("cwd %q is not an isolated temp dir", r.Cwd)
	}
}

func TestCodexRuntimeSummarizeUnavailable(t *testing.T) {
	script := writeSummaryFake(t, "fake-codex", fakeSummaryCodexScript)
	recPath := filepath.Join(t.TempDir(), "rec.jsonl")
	t.Setenv("FAKE_SUMMARY_RECORD", recPath)

	cr := NewCodexRuntime(script)
	// codex-cli 0.177.4 exposes no tool-disable flag, so the fake's
	// default help (no --tools) must probe as unavailable.
	if cr.SummaryAvailable() {
		t.Fatal("expected unavailable without a tool-disable flag")
	}
	if _, err := cr.Summarize(context.Background(), "", "资料", 100); err == nil {
		t.Fatal("expected error when summary unavailable")
	}
	if recs := readSummaryRecords(t, recPath); len(recs) != 0 {
		t.Fatalf("CLI must not be invoked when unavailable, got %d records", len(recs))
	}
}

func TestCodexRuntimeSummarizeErrors(t *testing.T) {
	newRT := func(t *testing.T, mode string) *CodexRuntime {
		t.Helper()
		script := writeSummaryFake(t, "fake-codex", fakeSummaryCodexScript)
		t.Setenv("FAKE_CODEX_EXTRA_FLAGS", "--tools")
		t.Setenv("FAKE_SUMMARY_MODE", mode)
		t.Setenv("FAKE_SUMMARY_RECORD", filepath.Join(t.TempDir(), "rec.jsonl"))
		return NewCodexRuntime(script)
	}

	t.Run("nonzero exit", func(t *testing.T) {
		cr := newRT(t, "fail")
		if _, err := cr.Summarize(context.Background(), "", "资料", 100); err == nil {
			t.Fatal("expected error on nonzero exit")
		}
	})

	t.Run("auth error", func(t *testing.T) {
		cr := newRT(t, "auth")
		_, err := cr.Summarize(context.Background(), "", "资料", 100)
		if !errors.Is(err, ErrAuthRequired) {
			t.Fatalf("expected ErrAuthRequired, got %v", err)
		}
	})

	t.Run("canceled context", func(t *testing.T) {
		cr := newRT(t, "hang")
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		_, err := cr.Summarize(ctx, "", "资料", 100)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected DeadlineExceeded, got %v", err)
		}
	})
}
