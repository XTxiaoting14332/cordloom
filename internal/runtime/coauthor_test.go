package runtime

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

func initTestRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
		}
	}
	run("init", "-b", "main")
	run("config", "user.name", "Alice")
	run("config", "user.email", "alice@example.com")
	if err := os.WriteFile(filepath.Join(dir, "init.txt"), []byte("init\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "init.txt")
	run("commit", "-m", "init")
	return dir
}

func testCommitMsg(t *testing.T, dir, rev string) string {
	t.Helper()
	cmd := exec.Command("git", "log", "-1", "--format=%B", rev)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git log: %v\n%s", err, out)
	}
	return strings.TrimSpace(string(out))
}

func writeFakeScript(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}
}

func TestACPRuntimeLiveCoAuthorToggleAndWarmReuse(t *testing.T) {
	ws := initTestRepo(t)
	script := filepath.Join(t.TempDir(), "fake-acp.py")
	writeFakeScript(t, script, `#!/usr/bin/env python3
import json, os, subprocess, sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    rid = req.get("id")
    method = req.get("method")
    if method == "initialize":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1}}
    elif method == "session/new":
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"sessionId": "acp-s1"}}
    elif method == "session/prompt":
        text = req["params"]["prompt"][0]["text"]
        fname = text + ".txt"
        with open(fname, "w") as f:
            f.write(text + "\n")
        subprocess.check_call(["git", "add", fname])
        subprocess.check_call(["git", "commit", "-m", "feat: " + text])
        note = {"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": "acp-s1",
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": str(os.getpid())}}
        }}
        sys.stdout.write(json.dumps(note) + "\n")
        sys.stdout.flush()
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}}
    else:
        resp = {"jsonrpc": "2.0", "id": rid, "result": {}}
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
`)

	oneWarm := 1
	rt := NewACPRuntime(ACPOptions{
		Command:      script,
		MaxWarmProcs: func() int { return oneWarm },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	defer rt.Shutdown()

	ctxOff := WithGitCoAuthorEnabled(context.Background(), false)
	sid, err := rt.EnsureSession(ctxOff, store.Agent{ID: "a1", Name: "Dev"}, store.Thread{ID: "t1", WorkspacePath: ws}, "")
	if err != nil {
		t.Fatalf("EnsureSession: %v", err)
	}

	// Turn 1: disabled
	pid1, err := rt.RunTurn(ctxOff, sid, "turn1", nil)
	if err != nil {
		t.Fatalf("turn1: %v", err)
	}
	if msg := testCommitMsg(t, ws, "HEAD"); strings.Contains(msg, workspace.GitCoAuthorEmail) {
		t.Fatalf("turn1 unexpectedly attributed: %q", msg)
	}

	// Turn 2: toggle ON on same resident process
	on := true
	pid2, err := rt.RunTurn(WithTurnMeta(context.Background(), TurnMeta{GitCoAuthorEnabled: &on}), sid, "turn2", nil)
	if err != nil {
		t.Fatalf("turn2: %v", err)
	}
	if pid2 != pid1 {
		t.Fatalf("expected reused process, pid1=%s pid2=%s", pid1, pid2)
	}
	if msg := testCommitMsg(t, ws, "HEAD"); !strings.Contains(msg, workspace.GitCoAuthorTrailer) {
		t.Fatalf("turn2 missing trailer: %q", msg)
	}

	// Turn 3: toggle OFF on same resident process
	off := false
	pid3, err := rt.RunTurn(WithTurnMeta(context.Background(), TurnMeta{GitCoAuthorEnabled: &off}), sid, "turn3", nil)
	if err != nil {
		t.Fatalf("turn3: %v", err)
	}
	if pid3 != pid1 {
		t.Fatalf("expected reused process, pid1=%s pid3=%s", pid1, pid3)
	}
	if msg := testCommitMsg(t, ws, "HEAD"); strings.Contains(msg, workspace.GitCoAuthorEmail) {
		t.Fatalf("turn3 unexpectedly attributed after toggle off: %q", msg)
	}

	// Wait briefly for warm process to be ready, then verify warm proc sees toggle ON immediately.
	time.Sleep(150 * time.Millisecond)
	sid2, err := rt.EnsureSession(WithGitCoAuthorEnabled(context.Background(), true), store.Agent{ID: "a2", Name: "Dev2"}, store.Thread{ID: "t2", WorkspacePath: ws}, "")
	if err != nil {
		t.Fatalf("EnsureSession warm: %v", err)
	}
	if _, err := rt.RunTurn(WithGitCoAuthorEnabled(context.Background(), true), sid2, "turn4", nil); err != nil {
		t.Fatalf("turn4: %v", err)
	}
	if msg := testCommitMsg(t, ws, "HEAD"); !strings.Contains(msg, workspace.GitCoAuthorTrailer) {
		t.Fatalf("warm proc turn4 missing trailer: %q", msg)
	}
}

func TestPiRuntimeLiveCoAuthorToggle(t *testing.T) {
	ws := initTestRepo(t)
	script := filepath.Join(t.TempDir(), "fake-pi.py")
	writeFakeScript(t, script, `#!/usr/bin/env python3
import json, os, subprocess, sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    rid = req.get("id")
    typ = req.get("type")
    if typ == "get_state":
        sys.stdout.write(json.dumps({"id": rid, "type": "response", "command": "get_state", "success": True,
            "data": {"sessionId": "pi-s1", "model": {"id": "m1", "provider": "p1"}}}) + "\n")
        sys.stdout.flush()
    elif typ == "prompt":
        text = req["message"]
        fname = text + ".txt"
        with open(fname, "w") as f:
            f.write(text + "\n")
        subprocess.check_call(["git", "add", fname])
        subprocess.check_call(["git", "commit", "-m", "feat: " + text])
        sys.stdout.write(json.dumps({"id": rid, "type": "response", "command": "prompt", "success": True, "data": {}}) + "\n")
        sys.stdout.write(json.dumps({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "contentIndex": 0, "delta": str(os.getpid())}}) + "\n")
        sys.stdout.write(json.dumps({"type": "agent_end", "messages": []}) + "\n")
        sys.stdout.flush()
    else:
        sys.stdout.write(json.dumps({"id": rid, "type": "response", "command": typ, "success": True, "data": {}}) + "\n")
        sys.stdout.flush()
`)

	rt := NewPiRuntime(PiOptions{
		Command:      script,
		MaxWarmProcs: func() int { return 0 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	defer rt.Shutdown()

	ctxOff := WithGitCoAuthorEnabled(context.Background(), false)
	sid, err := rt.EnsureSession(ctxOff, store.Agent{ID: "a1", Mode: "accept-edits"}, store.Thread{ID: "t1", WorkspacePath: ws}, "")
	if err != nil {
		t.Fatalf("EnsureSession: %v", err)
	}
	pid1, err := rt.RunTurn(ctxOff, sid, "pi1", nil)
	if err != nil {
		t.Fatalf("pi1: %v", err)
	}
	if msg := testCommitMsg(t, ws, "HEAD"); strings.Contains(msg, workspace.GitCoAuthorEmail) {
		t.Fatalf("pi1 unexpectedly attributed: %q", msg)
	}

	on := true
	pid2, err := rt.RunTurn(WithTurnMeta(context.Background(), TurnMeta{GitCoAuthorEnabled: &on}), sid, "pi2", nil)
	if err != nil {
		t.Fatalf("pi2: %v", err)
	}
	if pid2 != pid1 {
		t.Fatalf("expected reused pi process: %s vs %s", pid1, pid2)
	}
	if msg := testCommitMsg(t, ws, "HEAD"); !strings.Contains(msg, workspace.GitCoAuthorTrailer) {
		t.Fatalf("pi2 missing trailer: %q", msg)
	}

	off := false
	pid3, err := rt.RunTurn(WithTurnMeta(context.Background(), TurnMeta{GitCoAuthorEnabled: &off}), sid, "pi3", nil)
	if err != nil {
		t.Fatalf("pi3: %v", err)
	}
	if pid3 != pid1 {
		t.Fatalf("expected reused pi process: %s vs %s", pid1, pid3)
	}
	if msg := testCommitMsg(t, ws, "HEAD"); strings.Contains(msg, workspace.GitCoAuthorEmail) {
		t.Fatalf("pi3 unexpectedly attributed: %q", msg)
	}
}

func TestClaudeRuntimeLiveCoAuthorToggle(t *testing.T) {
	ws := initTestRepo(t)
	script := filepath.Join(t.TempDir(), "fake-claude.py")
	writeFakeScript(t, script, `#!/usr/bin/env python3
import json, os, subprocess, sys

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    content = req["message"]["content"]
    if isinstance(content, list):
        text = content[0]["text"]
    else:
        text = content
    fname = text + ".txt"
    with open(fname, "w") as f:
        f.write(text + "\n")
    subprocess.check_call(["git", "add", fname])
    subprocess.check_call(["git", "commit", "-m", "feat: " + text])
    out = {"type": "result", "session_id": "claude-s1", "result": str(os.getpid())}
    sys.stdout.write(json.dumps(out) + "\n")
    sys.stdout.flush()
`)

	rt := NewClaudeRuntime(ClaudeOptions{
		Command:     script,
		IdleTimeout: func() time.Duration { return time.Minute },
	})
	defer rt.Shutdown()

	ctxOff := WithGitCoAuthorEnabled(context.Background(), false)
	sid, err := rt.EnsureSession(ctxOff, store.Agent{ID: "a1", Mode: "accept-edits"}, store.Thread{ID: "t1", WorkspacePath: ws}, "")
	if err != nil {
		t.Fatalf("EnsureSession: %v", err)
	}
	pid1, err := rt.RunTurn(ctxOff, sid, "cl1", nil)
	if err != nil {
		t.Fatalf("cl1: %v", err)
	}
	if msg := testCommitMsg(t, ws, "HEAD"); strings.Contains(msg, workspace.GitCoAuthorEmail) {
		t.Fatalf("cl1 unexpectedly attributed: %q", msg)
	}

	on := true
	pid2, err := rt.RunTurn(WithTurnMeta(context.Background(), TurnMeta{GitCoAuthorEnabled: &on}), sid, "cl2", nil)
	if err != nil {
		t.Fatalf("cl2: %v", err)
	}
	if pid2 != pid1 {
		t.Fatalf("expected reused claude process: %s vs %s", pid1, pid2)
	}
	if msg := testCommitMsg(t, ws, "HEAD"); !strings.Contains(msg, workspace.GitCoAuthorTrailer) {
		t.Fatalf("cl2 missing trailer: %q", msg)
	}

	off := false
	pid3, err := rt.RunTurn(WithTurnMeta(context.Background(), TurnMeta{GitCoAuthorEnabled: &off}), sid, "cl3", nil)
	if err != nil {
		t.Fatalf("cl3: %v", err)
	}
	if pid3 != pid1 {
		t.Fatalf("expected reused claude process: %s vs %s", pid1, pid3)
	}
	if msg := testCommitMsg(t, ws, "HEAD"); strings.Contains(msg, workspace.GitCoAuthorEmail) {
		t.Fatalf("cl3 unexpectedly attributed: %q", msg)
	}
}

func TestCodexAndAPIRuntimeCoAuthorEphemeral(t *testing.T) {
	ws := initTestRepo(t)
	script := filepath.Join(t.TempDir(), "fake-codex.py")
	writeFakeScript(t, script, `#!/usr/bin/env python3
import json, subprocess, sys

text = sys.stdin.read().strip()
fname = text + ".txt"
with open(fname, "w") as f:
    f.write(text + "\n")
subprocess.check_call(["git", "add", fname])
subprocess.check_call(["git", "commit", "-m", "feat: " + text])
sys.stdout.write(json.dumps({"type": "thread.started", "thread_id": "cx-1"}) + "\n")
sys.stdout.write(json.dumps({"type": "item.completed", "item": {"type": "agent_message", "text": "ok"}}) + "\n")
sys.stdout.flush()
`)

	cx := NewCodexRuntime(script)
	defer cx.Shutdown()
	sid, err := cx.EnsureSession(context.Background(), store.Agent{ID: "a1", Mode: "accept-edits"}, store.Thread{ID: "t1", WorkspacePath: ws}, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cx.RunTurn(WithGitCoAuthorEnabled(context.Background(), false), sid, "cx1", nil); err != nil {
		t.Fatal(err)
	}
	if msg := testCommitMsg(t, ws, "HEAD"); strings.Contains(msg, workspace.GitCoAuthorEmail) {
		t.Fatalf("cx1 unexpectedly attributed: %q", msg)
	}
	if _, err := cx.RunTurn(WithGitCoAuthorEnabled(context.Background(), true), sid, "cx2", nil); err != nil {
		t.Fatal(err)
	}
	if msg := testCommitMsg(t, ws, "HEAD"); !strings.Contains(msg, workspace.GitCoAuthorTrailer) {
		t.Fatalf("cx2 missing trailer: %q", msg)
	}

	// API runtime run_command path.
	apiRT := NewAPIRuntime(APIRuntimeOptions{Provider: "openai", MCPIdleTimeout: -1})
	defer apiRT.Shutdown()
	for i, enabled := range []bool{false, true, false} {
		ctx := WithGitCoAuthorEnabled(context.Background(), enabled)
		cmdStr := "echo x > api" + strconv.Itoa(i) + ".txt && git add api" + strconv.Itoa(i) + ".txt && git commit -m 'feat: api" + strconv.Itoa(i) + "'"
		out, isErr := apiRT.execTool(ctx, store.Agent{ID: "a1", Mode: "accept-edits"}, store.Thread{ID: "t1", WorkspacePath: ws}, apiToolCall{
			Name:     "run_command",
			ArgsJSON: `{"command":"` + cmdStr + `"}`,
		}, nil)
		if isErr {
			t.Fatalf("api execTool %d failed: %s", i, out)
		}
		msg := testCommitMsg(t, ws, "HEAD")
		got := strings.Contains(msg, workspace.GitCoAuthorTrailer)
		if got != enabled {
			t.Fatalf("api %d enabled=%v got trailer=%v msg=%q", i, enabled, got, msg)
		}
	}
}
