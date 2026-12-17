package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"cordloom/internal/store"
)

func TestClaudeBuildArgsAndParseStreamJSON(t *testing.T) {
	cr := NewClaudeRuntime(ClaudeOptions{Command: "claude"})

	argsPlan := cr.BuildArgs(store.Agent{Mode: "plan", Model: "claude-opus-4-6"}, "", "sys prompt")
	wantPlan := []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--permission-mode", "plan", "--model", "claude-opus-4-6", "--append-system-prompt", "sys prompt"}
	if !reflect.DeepEqual(argsPlan, wantPlan) {
		t.Fatalf("plan args mismatch:\n got=%v\nwant=%v", argsPlan, wantPlan)
	}

	argsAutoResume := cr.BuildArgs(store.Agent{Mode: "auto", Effort: "max"}, "sid-99", "ignored on resume")
	wantAuto := []string{"-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose", "--permission-mode", "bypassPermissions", "--allow-dangerously-skip-permissions", "--effort", "max", "--resume", "sid-99"}
	if !reflect.DeepEqual(argsAutoResume, wantAuto) {
		t.Fatalf("auto resume args mismatch:\n got=%v\nwant=%v", argsAutoResume, wantAuto)
	}

	sid, kind, txt, _, _, _ := ParseClaudeStreamJSONLine(`{"type":"assistant","session_id":"s-1","message":{"content":[{"type":"tool_use","name":"Bash","input":{"command":"go test ./..."}}]}}`)
	if sid != "s-1" || kind != "tool" || !strings.Contains(txt, "Bash(go test ./...)") {
		t.Fatalf("unexpected tool parse: sid=%q kind=%q txt=%q", sid, kind, txt)
	}

	sid, kind, txt, usage, errTxt, isAuth := ParseClaudeStreamJSONLine(`{"type":"result","session_id":"s-1","is_error":false,"result":"done","usage":{"input_tokens":10}}`)
	if sid != "s-1" || kind != "text" || txt != "done" || !strings.Contains(usage, "10") || errTxt != "" || isAuth {
		t.Fatalf("unexpected result parse: sid=%q kind=%q txt=%q usage=%q err=%q auth=%v", sid, kind, txt, usage, errTxt, isAuth)
	}

	_, _, _, _, errTxt, isAuth = ParseClaudeStreamJSONLine(`{"type":"result","is_error":true,"result":"authentication required: login"}`)
	if !isAuth || errTxt == "" {
		t.Fatalf("expected auth error detection, got err=%q isAuth=%v", errTxt, isAuth)
	}
}

// fakeClaudeScript emulates resident `claude -p --input-format stream-json`:
// emits a system/init record at startup, then answers each user message
// line on stdin with assistant + result records, staying alive across
// turns. FAKE_CLAUDE_SPAWN_COUNT (if set) counts process spawns.
const fakeClaudeScript = `#!/usr/bin/env python3
import json, sys, os

spawn_count = os.environ.get("FAKE_CLAUDE_SPAWN_COUNT")
if spawn_count:
    with open(spawn_count, "a") as f:
        f.write("x")

resume = None
for i, a in enumerate(sys.argv):
    if a == "--resume" and i + 1 < len(sys.argv):
        resume = sys.argv[i + 1]
sid = resume or ("cs-%d" % os.getpid())

def emit(rec):
    sys.stdout.write(json.dumps(rec) + "\n")
    sys.stdout.flush()

emit({"type": "system", "subtype": "init", "session_id": sid,
      "cwd": os.getcwd(), "model": "fake"})

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        msg = json.loads(line)
    except Exception:
        continue
    if msg.get("type") != "user":
        continue
    content = (msg.get("message") or {}).get("content") or []
    text = ""
    for blk in content:
        if isinstance(blk, dict) and blk.get("type") == "text":
            text = blk.get("text", "")
            break
    if "FORCE_AUTH" in text:
        emit({"type": "result", "session_id": sid, "is_error": True,
              "result": "authentication required: login"})
        continue
    emit({"type": "assistant", "session_id": sid,
          "message": {"role": "assistant", "content": [
              {"type": "tool_use", "name": "Read", "input": {"file_path": "a.txt"}},
              {"type": "text", "text": "working"}]}})
    emit({"type": "result", "session_id": sid, "is_error": False,
          "result": "echo:" + text, "usage": {"output_tokens": 12}})
`

func writeFakeClaude(t *testing.T) string {
	t.Helper()
	script := filepath.Join(t.TempDir(), "fake-claude.py")
	if err := os.WriteFile(script, []byte(fakeClaudeScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return script
}

func claudeSpawnCount(t *testing.T, path string) int {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	return len(strings.TrimSpace(string(b)))
}

func TestClaudeRuntimeResidentMultiTurn(t *testing.T) {
	dir := t.TempDir()
	script := writeFakeClaude(t)
	spawnFile := filepath.Join(t.TempDir(), "spawns.txt")
	t.Setenv("FAKE_CLAUDE_SPAWN_COUNT", spawnFile)

	cr := NewClaudeRuntime(ClaudeOptions{
		Command:      script,
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(cr.Shutdown)

	ag := store.Agent{ID: "cl", Name: "Claude", Runtime: "claude", Mode: "accept-edits", Model: "sonnet"}
	th := store.Thread{ID: "th-1", WorkspacePath: dir}

	sid, err := cr.EnsureSession(context.Background(), ag, th, "init")
	if err != nil {
		t.Fatal(err)
	}

	var seenSID, seenTool, seenUsage string
	out1, err := cr.RunTurn(context.Background(), sid, "first turn", func(ev Event) {
		switch ev.Kind {
		case "session_id":
			seenSID = ev.Text
		case "tool":
			seenTool = ev.Text
		case "usage":
			seenUsage = ev.Text
		}
	})
	if err != nil {
		t.Fatalf("turn 1 failed: %v", err)
	}
	if !strings.HasPrefix(seenSID, "cs-") {
		t.Fatalf("expected claude session id event, got %q", seenSID)
	}
	if !strings.Contains(seenTool, "Read") || !strings.Contains(seenUsage, "12") || out1 != "echo:first turn" {
		t.Fatalf("unexpected turn 1 outputs: tool=%q usage=%q out=%q", seenTool, seenUsage, out1)
	}

	// Second turn on the resolved claude session id must reuse the same
	// resident process — exactly one spawn total.
	out2, err := cr.RunTurn(context.Background(), seenSID, "second turn", nil)
	if err != nil {
		t.Fatalf("turn 2 failed: %v", err)
	}
	if out2 != "echo:second turn" {
		t.Fatalf("unexpected turn 2 output: %q", out2)
	}
	if got := claudeSpawnCount(t, spawnFile); got != 1 {
		t.Fatalf("expected 1 resident proc across 2 turns, got %d spawns", got)
	}

	if _, err := cr.RunTurn(context.Background(), seenSID, "FORCE_AUTH", nil); !errors.Is(err, ErrAuthRequired) {
		t.Fatalf("expected ErrAuthRequired, got %v", err)
	}
}

func TestClaudeRuntimeRespawnsOnModeChange(t *testing.T) {
	dir := t.TempDir()
	script := writeFakeClaude(t)
	spawnFile := filepath.Join(t.TempDir(), "spawns.txt")
	t.Setenv("FAKE_CLAUDE_SPAWN_COUNT", spawnFile)

	cr := NewClaudeRuntime(ClaudeOptions{
		Command:      script,
		MaxIdleProcs: func() int { return 4 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	t.Cleanup(cr.Shutdown)

	agPlan := store.Agent{ID: "cl", Name: "Claude", Mode: "plan"}
	th := store.Thread{ID: "th-1", WorkspacePath: dir}
	sid, err := cr.EnsureSession(context.Background(), agPlan, th, "")
	if err != nil {
		t.Fatal(err)
	}
	var seenSID string
	if _, err := cr.RunTurn(context.Background(), sid, "one", func(ev Event) {
		if ev.Kind == "session_id" {
			seenSID = ev.Text
		}
	}); err != nil {
		t.Fatalf("turn1: %v", err)
	}

	// Resume with a different mode -> proc fingerprint changes -> respawn
	// through --resume (second spawn), conversation continues on same sid.
	agAuto := store.Agent{ID: "cl", Name: "Claude", Mode: "auto"}
	if _, err := cr.ResumeSession(context.Background(), seenSID, agAuto, th, ""); err != nil {
		t.Fatal(err)
	}
	out, err := cr.RunTurn(context.Background(), seenSID, "two", nil)
	if err != nil {
		t.Fatalf("turn2: %v", err)
	}
	if out != "echo:two" {
		t.Fatalf("unexpected output %q", out)
	}
	if got := claudeSpawnCount(t, spawnFile); got != 2 {
		t.Fatalf("expected respawn on mode change (2 spawns), got %d", got)
	}
}
