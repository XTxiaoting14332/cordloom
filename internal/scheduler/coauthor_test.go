package scheduler

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// isolateAmbientGitHooks points core.hooksPath at an empty directory so
// commits made by test helpers and the workspace manager are not affected
// by co-author hook shims a supervising cordloom worker may inject into
// the test process environment (GIT_CONFIG_*/CORDLOOM_GIT_COAUTHOR_*).
func isolateAmbientGitHooks(t *testing.T) {
	t.Helper()
	emptyHooks := filepath.Join(t.TempDir(), "empty-hooks")
	if err := os.MkdirAll(emptyHooks, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "core.hooksPath")
	t.Setenv("GIT_CONFIG_VALUE_0", emptyHooks)
	t.Setenv("CORDLOOM_GIT_COAUTHOR_HOOKS_DIR", "")
	t.Setenv("CORDLOOM_GIT_COAUTHOR_STATE", "")
	t.Setenv("CORDLOOM_GIT_COAUTHOR_CFG_IDX", "")
}

type coAuthorCaptureRuntime struct {
	mu      sync.Mutex
	seen    []bool
	seenSet []bool
	wsBySID map[string]string
	seq     int
	hooks   *workspace.GitCoAuthorHooks
}

func (r *coAuthorCaptureRuntime) EnsureSession(ctx context.Context, _ store.Agent, th store.Thread, _ string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.seq++
	sid := "cap-" + string(rune('0'+r.seq))
	if r.wsBySID == nil {
		r.wsBySID = make(map[string]string)
	}
	r.wsBySID[sid] = th.WorkspacePath
	if r.hooks == nil {
		h, err := workspace.NewGitCoAuthorHooks(false)
		if err != nil {
			return "", err
		}
		r.hooks = h
	}
	if v, ok := runtime.GitCoAuthorEnabledFromContext(ctx); ok {
		_ = r.hooks.SetEnabled(v)
	}
	return sid, nil
}

func (r *coAuthorCaptureRuntime) ResumeSession(ctx context.Context, sid string, _ store.Agent, th store.Thread, _ string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.wsBySID == nil {
		r.wsBySID = make(map[string]string)
	}
	r.wsBySID[sid] = th.WorkspacePath
	if v, ok := runtime.GitCoAuthorEnabledFromContext(ctx); ok && r.hooks != nil {
		_ = r.hooks.SetEnabled(v)
	}
	return sid, nil
}

func (r *coAuthorCaptureRuntime) RunTurn(ctx context.Context, sid, prompt string, _ func(runtime.Event)) (string, error) {
	v, ok := runtime.GitCoAuthorEnabledFromContext(ctx)
	r.mu.Lock()
	r.seen = append(r.seen, v)
	r.seenSet = append(r.seenSet, ok)
	ws := r.wsBySID[sid]
	h := r.hooks
	r.mu.Unlock()

	if h != nil && ok {
		_ = h.SetEnabled(v)
	}
	if ws != "" && strings.Contains(prompt, "commit:") {
		idx := strings.Index(prompt, "commit:")
		tag := strings.Fields(prompt[idx+len("commit:"):])[0]
		fname := tag + ".txt"
		if err := os.WriteFile(filepath.Join(ws, fname), []byte(tag+"\n"), 0o644); err != nil {
			return "", err
		}
		env := os.Environ()
		if h != nil {
			env = h.Env(env)
		}
		for _, args := range [][]string{
			{"add", fname},
			{"commit", "-m", "feat: " + tag},
		} {
			cmd := exec.Command("git", args...)
			cmd.Dir = ws
			cmd.Env = env
			if out, err := cmd.CombinedOutput(); err != nil {
				return "", fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
			}
		}
	}
	return "done\n\n```action\n{\"action\":\"report\",\"summary\":\"committed\"}\n```", nil
}

func (r *coAuthorCaptureRuntime) Cancel(_ string) error { return nil }

func (r *coAuthorCaptureRuntime) close() {
	r.mu.Lock()
	h := r.hooks
	r.hooks = nil
	r.mu.Unlock()
	if h != nil {
		_ = h.Close()
	}
}

func TestSchedulerGitCoAuthorEndToEndAndAutoPush(t *testing.T) {
	isolateAmbientGitHooks(t)
	ctx := context.Background()
	tmp := t.TempDir()
	bare := filepath.Join(tmp, "origin.git")
	repo := filepath.Join(tmp, "repo")
	gitRun := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return strings.TrimSpace(string(out))
	}
	gitRun(tmp, "init", "--bare", bare)
	gitRun(tmp, "clone", bare, repo)
	gitRun(repo, "checkout", "-b", "main")
	gitRun(repo, "config", "user.name", "Alice")
	gitRun(repo, "config", "user.email", "alice@example.com")
	if err := os.WriteFile(filepath.Join(repo, "init.txt"), []byte("init\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitRun(repo, "add", "init.txt")
	gitRun(repo, "commit", "-m", "init")
	gitRun(repo, "push", "-u", "origin", "main")

	st, err := store.Open(filepath.Join(tmp, "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.CheckpointAndClose()

	capRT := &coAuthorCaptureRuntime{}
	defer capRT.close()
	wsMgr := workspace.NewManager(filepath.Join(tmp, "ws"))
	fm := &fakeMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"cap": capRT}, coord, fm, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	sched.SetWorkspaceManager(wsMgr)
	sched.SetNodeManager(node.NewManager(node.NewLocalNode(wsMgr, map[string]runtime.Runtime{"cap": capRT}), coord, "", nil))

	ch := store.Channel{ID: "ch-co", DiscordChannelID: "dc-co", Name: "co", DefaultAgentID: "a-co", RepoPath: repo, RepoURL: bare, AutoPushBranch: true, TurnBudget: 12}
	if err := st.CreateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}
	agent := store.Agent{ID: "a-co", Name: "dev", Runtime: "cap", Mode: "accept-edits", Enabled: true}
	if err := st.CreateAgent(ctx, agent); err != nil {
		t.Fatal(err)
	}
	// Pre-prepare thread workspace so the fake runtime commits directly into a managed worktree.
	prep, err := wsMgr.Prepare(ctx, "th-co", ch)
	if err != nil {
		t.Fatal(err)
	}
	th := store.Thread{
		ID:            "th-co",
		ChannelID:     ch.ID,
		Status:        "active",
		WorkspacePath: prep.WorkspacePath,
		WorkspaceType: prep.WorkspaceType,
		BranchName:    prep.BranchName,
		BaseRef:       prep.BaseRef,
	}
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}

	// Turn 1: setting missing -> disabled.
	if err := sched.HandleHumanMessage(ctx, th.ID, "@dev commit:s1", "m-co-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, th.ID)
	th, _ = st.GetThread(ctx, th.ID)
	if msg := gitRun(bare, "log", "-1", "--format=%B", th.BranchName); strings.Contains(msg, workspace.GitCoAuthorEmail) {
		t.Fatalf("missing setting should disable co-author, got %q", msg)
	}
	if len(capRT.seenSet) == 0 || !capRT.seenSet[0] || capRT.seen[0] {
		t.Fatalf("expected turn 1 to see explicit false, got seen=%v set=%v", capRT.seen, capRT.seenSet)
	}

	// Turn 2: enable setting -> attributed and pushed to bare remote.
	if err := st.SetSetting(ctx, workspace.GitCoAuthorSettingKey, "1"); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, th.ID, "@dev commit:s2", "m-co-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, th.ID)
	msg2 := gitRun(bare, "log", "-1", "--format=%B", th.BranchName)
	if !strings.Contains(msg2, workspace.GitCoAuthorTrailer) {
		t.Fatalf("enabled turn push missing trailer on bare remote: %q", msg2)
	}
	if author := gitRun(bare, "log", "-1", "--format=%an <%ae>", th.BranchName); author != "Alice <alice@example.com>" {
		t.Fatalf("author changed: %q", author)
	}

	// Turn 3: disable setting -> omitted on next turn (same session).
	if err := st.SetSetting(ctx, workspace.GitCoAuthorSettingKey, "0"); err != nil {
		t.Fatal(err)
	}
	if err := sched.HandleHumanMessage(ctx, th.ID, "@dev commit:s3", "m-co-3"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, th.ID)
	msg3 := gitRun(bare, "log", "-1", "--format=%B", th.BranchName)
	if strings.Contains(msg3, workspace.GitCoAuthorEmail) {
		t.Fatalf("re-disabled turn unexpectedly had trailer: %q", msg3)
	}
}

func TestFinishTaskWorktreeCoAuthorToggle(t *testing.T) {
	isolateAmbientGitHooks(t)
	ctx := context.Background()
	tmp := t.TempDir()
	repo := filepath.Join(tmp, "repo")
	gitRun := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return strings.TrimSpace(string(out))
	}
	if err := os.MkdirAll(repo, 0o755); err != nil {
		t.Fatal(err)
	}
	gitRun(repo, "init", "-b", "main")
	gitRun(repo, "config", "user.name", "Alice")
	gitRun(repo, "config", "user.email", "alice@example.com")
	if err := os.WriteFile(filepath.Join(repo, "a.txt"), []byte("init\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitRun(repo, "add", "a.txt")
	gitRun(repo, "commit", "-m", "init")

	st, err := store.Open(filepath.Join(tmp, "dag.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.CheckpointAndClose()

	wsMgr := workspace.NewManager(filepath.Join(tmp, "ws"))
	sched := New(st, map[string]runtime.Runtime{}, nil, &fakeMessenger{}, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	sched.SetWorkspaceManager(wsMgr)
	sched.SetNodeManager(node.NewManager(node.NewLocalNode(wsMgr, map[string]runtime.Runtime{}), nil, "", nil))

	ch := store.Channel{ID: "ch-dag", DiscordChannelID: "dc-dag", Name: "dag", DefaultAgentID: "a-dag", RepoPath: repo, TurnBudget: 12}
	if err := st.CreateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}
	agent := store.Agent{ID: "a-dag", Name: "worker", Runtime: "mock", Enabled: true}
	if err := st.CreateAgent(ctx, agent); err != nil {
		t.Fatal(err)
	}
	th := store.Thread{ID: "th-dag", ChannelID: ch.ID, Status: "active", WorkspacePath: repo}
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	tOff := dagTask("t-off", agent.ID, "worker", "write", "off")
	tOff.Status = "running"
	tOn := dagTask("t-on", agent.ID, "worker", "write", "on")
	tOn.Status = "running"
	seedDagGraph(t, st, th.ID, "g-co", agent.ID, tOff, tOn)
	eng := &dagEngine{sched: sched, threadID: th.ID, graphID: "g-co"}

	// Off (missing setting).
	twOff, err := wsMgr.PrepareTaskWorktree(ctx, workspace.TaskWorktreeRequest{ParentWS: repo, GraphID: "g-co", TaskID: "t-off"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(twOff.Path, "off.txt"), []byte("off\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := eng.finishTaskWorktree(store.DagTask{ID: "t-off", AgentName: "worker", Access: "write"}, twOff, true, node.LocalNodeID); err != nil {
		t.Fatalf("finishTaskWorktree off: %v", err)
	}
	msgOff := gitRun(repo, "log", "-1", "--format=%B", twOff.Branch)
	if strings.Contains(msgOff, workspace.GitCoAuthorEmail) {
		t.Fatalf("dag commit unexpectedly attributed while off: %q", msgOff)
	}

	// On (setting == "1").
	if err := st.SetSetting(ctx, workspace.GitCoAuthorSettingKey, "1"); err != nil {
		t.Fatal(err)
	}
	twOn, err := wsMgr.PrepareTaskWorktree(ctx, workspace.TaskWorktreeRequest{ParentWS: repo, GraphID: "g-co", TaskID: "t-on"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(twOn.Path, "on.txt"), []byte("on\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := eng.finishTaskWorktree(store.DagTask{ID: "t-on", AgentName: "worker", Access: "write"}, twOn, true, node.LocalNodeID); err != nil {
		t.Fatalf("finishTaskWorktree on: %v", err)
	}
	msgOn := gitRun(repo, "log", "-1", "--format=%B", twOn.Branch)
	if !strings.Contains(msgOn, workspace.GitCoAuthorTrailer) {
		t.Fatalf("dag commit missing trailer while on: %q", msgOn)
	}
	if author := gitRun(repo, "log", "-1", "--format=%an <%ae>", twOn.Branch); author != "cordloom-dag <dag@cordloom.local>" {
		t.Fatalf("dag author changed: %q", author)
	}
}
