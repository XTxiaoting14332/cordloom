package node

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

func gitOut(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := osexec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestRemoteWorkerCoAuthorPropagationAndPush(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	bare := filepath.Join(dir, "origin.git")
	repo := filepath.Join(dir, "repo")
	gitOut(t, dir, "init", "--bare", bare)
	gitOut(t, dir, "clone", bare, repo)
	gitOut(t, repo, "checkout", "-b", "main")
	gitOut(t, repo, "config", "user.name", "Alice")
	gitOut(t, repo, "config", "user.email", "alice@example.com")
	if err := os.WriteFile(filepath.Join(repo, "init.txt"), []byte("init\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitOut(t, repo, "add", "init.txt")
	gitOut(t, repo, "commit", "-m", "init")
	gitOut(t, repo, "push", "-u", "origin", "main")

	// Prepare a fake ACP CLI that commits directly inside the worker's worktree
	// so we prove end-to-end Hub -> Worker -> resident CLI proc -> git commit -> bare push.
	fakeACP := filepath.Join(dir, "fake-acp.py")
	script := `#!/usr/bin/env python3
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
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"sessionId": "w-acp-1"}}
    elif method == "session/prompt":
        text = req["params"]["prompt"][0]["text"]
        fname = text + ".txt"
        with open(fname, "w") as f:
            f.write(text + "\n")
        subprocess.check_call(["git", "add", fname])
        subprocess.check_call(["git", "commit", "-m", "feat: " + text])
        note = {"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": "w-acp-1",
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": str(os.getpid())}}
        }}
        sys.stdout.write(json.dumps(note) + "\n")
        sys.stdout.flush()
        resp = {"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}}
    else:
        resp = {"jsonrpc": "2.0", "id": rid, "result": {}}
    sys.stdout.write(json.dumps(resp) + "\n")
    sys.stdout.flush()
`
	if err := os.WriteFile(fakeACP, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	st, err := store.Open(filepath.Join(dir, "hub.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.CheckpointAndClose()

	coord := approval.NewCoordinator(st, nil)
	local := NewLocalNode(workspace.NewManager(filepath.Join(dir, "hub-ws")), map[string]runtime.Runtime{})
	mgr := NewManager(local, coord, "tok", nil)
	defer mgr.Shutdown()

	srv := httptest.NewServer(http.HandlerFunc(mgr.HandleWorkerWS))
	defer srv.Close()

	workerACP := runtime.NewACPRuntime(runtime.ACPOptions{
		Command:      fakeACP,
		MaxWarmProcs: func() int { return 0 },
		IdleTimeout:  func() time.Duration { return time.Minute },
	})
	defer workerACP.Shutdown()

	worker, err := NewWorker(WorkerConfig{
		HubURL:        "ws" + strings.TrimPrefix(srv.URL, "http"),
		Token:         "tok",
		NodeID:        "worker-co",
		WorkspaceRoot: filepath.Join(dir, "worker-ws"),
		Runtimes:      map[string]runtime.Runtime{"acp": workerACP},
	})
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = worker.Run(ctx) }()

	var exec Executor
	for i := 0; i < 100; i++ {
		if e, gerr := mgr.Get("worker-co"); gerr == nil {
			exec = e
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if exec == nil {
		t.Fatal("worker did not connect")
	}

	prep, err := exec.PrepareWorkspace(ctx, "th-co", store.Channel{ID: "ch-co", RepoPath: repo})
	if err != nil {
		t.Fatalf("PrepareWorkspace: %v", err)
	}
	rt, ok := exec.Runtime("acp")
	if !ok {
		t.Fatal("missing remote acp runtime")
	}
	th := store.Thread{ID: "th-co", WorkspacePath: prep.WorkspacePath, BranchName: prep.BranchName}

	// Ensure session with attribution OFF.
	sid, err := rt.EnsureSession(runtime.WithGitCoAuthorEnabled(ctx, false), store.Agent{ID: "a1"}, th, "")
	if err != nil {
		t.Fatalf("EnsureSession: %v", err)
	}

	// Turn 1: OFF
	pid1, err := rt.RunTurn(runtime.WithGitCoAuthorEnabled(ctx, false), sid, "r1", nil)
	if err != nil {
		t.Fatalf("r1: %v", err)
	}
	if msg := gitOut(t, prep.WorkspacePath, "log", "-1", "--format=%B"); strings.Contains(msg, workspace.GitCoAuthorEmail) {
		t.Fatalf("r1 unexpectedly attributed: %q", msg)
	}

	// Turn 2: ON (same resident process!)
	on := true
	pid2, err := rt.RunTurn(runtime.WithTurnMeta(ctx, runtime.TurnMeta{GitCoAuthorEnabled: &on}), sid, "r2", nil)
	if err != nil {
		t.Fatalf("r2: %v", err)
	}
	if pid2 != pid1 {
		t.Fatalf("expected reused remote process, pid1=%s pid2=%s", pid1, pid2)
	}
	msg2 := gitOut(t, prep.WorkspacePath, "log", "-1", "--format=%B")
	if !strings.Contains(msg2, workspace.GitCoAuthorTrailer) {
		t.Fatalf("r2 missing trailer: %q", msg2)
	}
	if author := gitOut(t, prep.WorkspacePath, "log", "-1", "--format=%an <%ae>"); author != "Alice <alice@example.com>" {
		t.Fatalf("r2 author = %q", author)
	}

	// Turn 3: OFF (same resident process!)
	off := false
	if _, err := rt.RunTurn(runtime.WithTurnMeta(ctx, runtime.TurnMeta{GitCoAuthorEnabled: &off}), sid, "r3", nil); err != nil {
		t.Fatalf("r3: %v", err)
	}
	if msg3 := gitOut(t, prep.WorkspacePath, "log", "-1", "--format=%B"); strings.Contains(msg3, workspace.GitCoAuthorEmail) {
		t.Fatalf("r3 unexpectedly attributed: %q", msg3)
	}

	// Push branch to bare remote and verify trailer arrived intact.
	if err := exec.PushBranch(ctx, prep.WorkspacePath, prep.BranchName); err != nil {
		t.Fatalf("PushBranch: %v", err)
	}
	bareMsg := gitOut(t, bare, "log", "-1", "--format=%B", prep.BranchName+"~1")
	if !strings.Contains(bareMsg, workspace.GitCoAuthorTrailer) {
		t.Fatalf("bare remote missing trailer: %q", bareMsg)
	}
}
