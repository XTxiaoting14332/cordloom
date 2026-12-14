package runtime

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"cordloom/internal/store"
)

func TestClaudeBuildArgsAndParseStreamJSON(t *testing.T) {
	cr := NewClaudeRuntime("claude")

	argsPlan := cr.BuildArgs(store.Agent{Mode: "plan", Model: "claude-opus-4-6"}, "", "sys prompt")
	wantPlan := []string{"-p", "--output-format", "stream-json", "--verbose", "--permission-mode", "plan", "--model", "claude-opus-4-6", "--append-system-prompt", "sys prompt"}
	if !reflect.DeepEqual(argsPlan, wantPlan) {
		t.Fatalf("plan args mismatch:\n got=%v\nwant=%v", argsPlan, wantPlan)
	}

	argsAutoResume := cr.BuildArgs(store.Agent{Mode: "auto", Effort: "max"}, "sid-99", "ignored on resume")
	wantAuto := []string{"-p", "--output-format", "stream-json", "--verbose", "--permission-mode", "bypassPermissions", "--allow-dangerously-skip-permissions", "--effort", "max", "--resume", "sid-99"}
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

func TestClaudeRuntimeFakeMultiTurnAndAuthError(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "fake-claude.py")
	py := `#!/usr/bin/env python3
import json, sys

prompt = sys.stdin.read().strip()
args = sys.argv[1:]
if "FORCE_AUTH" in prompt:
    sys.stdout.write(json.dumps({"type":"result","session_id":"cs-1","is_error":True,"result":"not logged in"}) + "\n")
    sys.exit(1)

resumed = "--resume" in args
sys.stdout.write(json.dumps({"type":"assistant","session_id":"cs-42","message":{"content":[{"type":"tool_use","name":"Read","input":{"file_path":"a.txt"}},{"type":"text","text":"working"}]}}) + "\n")
reply = f"resumed={resumed};prompt={prompt}"
sys.stdout.write(json.dumps({"type":"result","session_id":"cs-42","is_error":False,"result":reply,"usage":{"output_tokens":12}}) + "\n")
`
	if err := os.WriteFile(script, []byte(py), 0o755); err != nil {
		t.Fatal(err)
	}

	cr := NewClaudeRuntime(script)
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
	if seenSID != "cs-42" || !strings.Contains(seenTool, "Read") || !strings.Contains(seenUsage, "12") || out1 != "resumed=False;prompt=first turn" {
		t.Fatalf("unexpected turn 1 outputs: sid=%q tool=%q usage=%q out=%q", seenSID, seenTool, seenUsage, out1)
	}

	out2, err := cr.RunTurn(context.Background(), "cs-42", "second turn", nil)
	if err != nil {
		t.Fatalf("turn 2 failed: %v", err)
	}
	if out2 != "resumed=True;prompt=second turn" {
		t.Fatalf("expected resumed=True on turn 2, got %q", out2)
	}

	if _, err := cr.RunTurn(context.Background(), "cs-42", "FORCE_AUTH", nil); !errors.Is(err, ErrAuthRequired) {
		t.Fatalf("expected ErrAuthRequired, got %v", err)
	}
}
