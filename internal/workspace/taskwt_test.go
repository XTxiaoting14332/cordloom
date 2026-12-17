package workspace

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func gitCmd(t *testing.T, dir string, args ...string) string {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestPrepareTaskWorktreeLifecycle(t *testing.T) {
	ctx := context.Background()
	repo := initGitRepo(t)
	baseSHA := gitCmd(t, repo, "rev-parse", "HEAD")
	mgr := NewManager(t.TempDir())

	tw, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: repo, GraphID: "g1", TaskID: "t1",
	})
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	if tw.BaseSHA != baseSHA {
		t.Fatalf("base = %q, want %q", tw.BaseSHA, baseSHA)
	}
	if !strings.HasPrefix(tw.Branch, "dag-") {
		t.Fatalf("branch = %q", tw.Branch)
	}
	if !mgr.isManagedPath(tw.Path) {
		t.Fatalf("worktree path %q not managed", tw.Path)
	}
	// Worktree sees base content and is a separate dir.
	if b, err := os.ReadFile(filepath.Join(tw.Path, "a.txt")); err != nil || string(b) != "one" {
		t.Fatalf("worktree content: %q err=%v", b, err)
	}
	if tw.Path == repo {
		t.Fatal("worktree must not alias parent repo")
	}

	// Modify + commit inside the task worktree.
	if err := os.WriteFile(filepath.Join(tw.Path, "task.txt"), []byte("task work\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sha, err := mgr.CommitTaskWorktree(ctx, *tw, "dag task t1")
	if err != nil {
		t.Fatalf("commit: %v", err)
	}
	if sha == "" || sha == baseSHA {
		t.Fatalf("commit sha = %q", sha)
	}
	summary, err := mgr.TaskChangeSummary(ctx, *tw)
	if err != nil || !strings.Contains(summary, "task.txt") {
		t.Fatalf("summary = %q err=%v", summary, err)
	}

	// Clean+committed → release removes the worktree, keeps the branch.
	rel, err := mgr.ReleaseTaskWorktree(ctx, *tw)
	if err != nil {
		t.Fatalf("release: %v", err)
	}
	if !rel.Removed || rel.Kept {
		t.Fatalf("release = %+v", rel)
	}
	if _, err := os.Stat(tw.Path); !os.IsNotExist(err) {
		t.Fatalf("worktree dir still exists: %v", err)
	}
	if out := gitCmd(t, repo, "rev-parse", "--verify", tw.Branch); out != sha {
		t.Fatalf("branch %s = %q, want %q", tw.Branch, out, sha)
	}
	// Parent HEAD untouched.
	if head := gitCmd(t, repo, "rev-parse", "HEAD"); head != baseSHA {
		t.Fatalf("parent HEAD moved: %q", head)
	}
}

func TestReleaseTaskWorktreeKeepsDirty(t *testing.T) {
	ctx := context.Background()
	repo := initGitRepo(t)
	mgr := NewManager(t.TempDir())

	tw, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: repo, GraphID: "g2", TaskID: "t2",
	})
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	// Uncommitted change must survive release.
	if err := os.WriteFile(filepath.Join(tw.Path, "dirty.txt"), []byte("wip\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	rel, err := mgr.ReleaseTaskWorktree(ctx, *tw)
	if err != nil {
		t.Fatalf("release: %v", err)
	}
	if rel.Removed || !rel.Kept {
		t.Fatalf("dirty worktree must be kept: %+v", rel)
	}
	if _, err := os.Stat(filepath.Join(tw.Path, "dirty.txt")); err != nil {
		t.Fatalf("dirty file lost: %v", err)
	}
}

func TestPrepareTaskWorktreeNonGit(t *testing.T) {
	ctx := context.Background()
	mgr := NewManager(t.TempDir())
	plain := t.TempDir()
	_, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: plain, GraphID: "g3", TaskID: "t3",
	})
	if err == nil {
		t.Fatal("expected unsupported error for non-git workspace")
	}
}

func TestPrepareTaskWorktreeUniqueNames(t *testing.T) {
	ctx := context.Background()
	repo := initGitRepo(t)
	mgr := NewManager(t.TempDir())
	tw1, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{ParentWS: repo, GraphID: "g", TaskID: "same"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = mgr.ReleaseTaskWorktree(ctx, *tw1) }()
	tw2, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{ParentWS: repo, GraphID: "g", TaskID: "same2"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = mgr.ReleaseTaskWorktree(ctx, *tw2) }()
	if tw1.Path == tw2.Path || tw1.Branch == tw2.Branch {
		t.Fatalf("task worktrees must be unique: %+v vs %+v", tw1, tw2)
	}
}

func TestPrepareTaskWorktreeMergeConflict(t *testing.T) {
	ctx := context.Background()
	repo := initGitRepo(t)
	mgr := NewManager(t.TempDir())

	// Two task branches diverge on the same file.
	mk := func(taskID, content string) *TaskWorktree {
		tw, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{ParentWS: repo, GraphID: "gc", TaskID: taskID})
		if err != nil {
			t.Fatalf("prepare %s: %v", taskID, err)
		}
		if err := os.WriteFile(filepath.Join(tw.Path, "a.txt"), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.CommitTaskWorktree(ctx, *tw, "task "+taskID); err != nil {
			t.Fatalf("commit %s: %v", taskID, err)
		}
		return tw
	}
	twA := mk("a", "version-A\n")
	twB := mk("b", "version-B\n")
	defer func() { _, _ = mgr.ReleaseTaskWorktree(ctx, *twA) }()
	defer func() { _, _ = mgr.ReleaseTaskWorktree(ctx, *twB) }()

	// A dependent task merging both branches hits a real conflict.
	_, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: repo, GraphID: "gc", TaskID: "c",
		MergeBranches: []string{twA.Branch, twB.Branch},
	})
	if err == nil {
		t.Fatal("expected merge conflict")
	}
}

func TestPrepareTaskWorktreeMergeDeps(t *testing.T) {
	ctx := context.Background()
	repo := initGitRepo(t)
	mgr := NewManager(t.TempDir())

	twA, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{ParentWS: repo, GraphID: "gd", TaskID: "a"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(twA.Path, "new.txt"), []byte("from-a\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CommitTaskWorktree(ctx, *twA, "task a"); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = mgr.ReleaseTaskWorktree(ctx, *twA) }()

	// Dependent worktree merges the dep branch cleanly.
	twB, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: repo, GraphID: "gd", TaskID: "b", MergeBranches: []string{twA.Branch},
	})
	if err != nil {
		t.Fatalf("prepare with merge: %v", err)
	}
	defer func() { _, _ = mgr.ReleaseTaskWorktree(ctx, *twB) }()
	if b, err := os.ReadFile(filepath.Join(twB.Path, "new.txt")); err != nil || string(b) != "from-a\n" {
		t.Fatalf("merged content = %q err=%v", b, err)
	}
}

func TestIntegrateTaskGraphAndParentUpdate(t *testing.T) {
	ctx := context.Background()
	repo := initGitRepo(t)
	baseSHA := gitCmd(t, repo, "rev-parse", "HEAD")
	mgr := NewManager(t.TempDir())

	// Two task branches on different files.
	mk := func(taskID, file, content string) *TaskWorktree {
		tw, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{ParentWS: repo, GraphID: "gi", TaskID: taskID})
		if err != nil {
			t.Fatalf("prepare %s: %v", taskID, err)
		}
		if err := os.WriteFile(filepath.Join(tw.Path, file), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := mgr.CommitTaskWorktree(ctx, *tw, "task "+taskID); err != nil {
			t.Fatalf("commit %s: %v", taskID, err)
		}
		return tw
	}
	twA := mk("a", "fa.txt", "A\n")
	twB := mk("b", "fb.txt", "B\n")
	defer func() { _, _ = mgr.ReleaseTaskWorktree(ctx, *twA) }()
	defer func() { _, _ = mgr.ReleaseTaskWorktree(ctx, *twB) }()

	res, err := mgr.IntegrateTaskGraph(ctx, IntegrationRequest{
		ParentWS: repo, GraphID: "gi", BaseSHA: baseSHA,
		Branches: []string{twA.Branch, twB.Branch},
	})
	if err != nil {
		t.Fatalf("integrate: %v", err)
	}
	if res.Status != "integrated" || res.HEAD == "" {
		t.Fatalf("integration = %+v", res)
	}

	// Dirty parent blocks the update.
	if err := os.WriteFile(filepath.Join(repo, "dirty.tmp"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := mgr.UpdateParentWorkspace(ctx, repo, baseSHA, res.HEAD); err == nil {
		t.Fatal("expected dirty-parent refusal")
	}
	if err := os.Remove(filepath.Join(repo, "dirty.tmp")); err != nil {
		t.Fatal(err)
	}

	// HEAD drift blocks the update.
	gitCmd(t, repo, "commit", "--allow-empty", "-m", "drift")
	if err := mgr.UpdateParentWorkspace(ctx, repo, baseSHA, res.HEAD); err == nil {
		t.Fatal("expected drift refusal")
	}
	// Restore base for the success path.
	gitCmd(t, repo, "reset", "--hard", baseSHA)
	if err := mgr.UpdateParentWorkspace(ctx, repo, baseSHA, res.HEAD); err != nil {
		t.Fatalf("parent update: %v", err)
	}
	if head := gitCmd(t, repo, "rev-parse", "HEAD"); head != res.HEAD {
		t.Fatalf("parent HEAD = %q, want %q", head, res.HEAD)
	}
	if err := mgr.ReleaseIntegrationWorktree(ctx, res); err != nil {
		t.Fatalf("release integration: %v", err)
	}
}
