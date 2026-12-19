package workspace

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"cordloom/internal/store"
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

	// Tracked modification blocks the update.
	trackedPath := filepath.Join(repo, "a.txt")
	origTracked, err := os.ReadFile(trackedPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(trackedPath, append(append([]byte{}, origTracked...), []byte("dirty\n")...), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := mgr.UpdateParentWorkspace(ctx, repo, baseSHA, res.HEAD); err == nil {
		t.Fatal("expected tracked dirty-parent refusal")
	}
	if err := os.WriteFile(trackedPath, origTracked, 0o644); err != nil {
		t.Fatal(err)
	}

	// Colliding untracked file (same path as fa.txt in res.HEAD) is refused
	// natively by git merge --ff-only without overwriting the file.
	collidePath := filepath.Join(repo, "fa.txt")
	if err := os.WriteFile(collidePath, []byte("local-untracked\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := mgr.UpdateParentWorkspace(ctx, repo, baseSHA, res.HEAD); err == nil {
		t.Fatal("expected colliding untracked file refusal")
	}
	if got, err := os.ReadFile(collidePath); err != nil || string(got) != "local-untracked\n" {
		t.Fatalf("colliding untracked file modified: %q err=%v", got, err)
	}
	if err := os.Remove(collidePath); err != nil {
		t.Fatal(err)
	}

	// HEAD drift blocks the update.
	gitCmd(t, repo, "commit", "--allow-empty", "-m", "drift")
	if err := mgr.UpdateParentWorkspace(ctx, repo, baseSHA, res.HEAD); err == nil {
		t.Fatal("expected drift refusal")
	}
	// Restore base; a non-colliding untracked file must NOT block fast-forward
	// and must remain intact afterward.
	gitCmd(t, repo, "reset", "--hard", baseSHA)
	scratchPath := filepath.Join(repo, "scratch.tmp")
	if err := os.WriteFile(scratchPath, []byte("keep-me\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := mgr.UpdateParentWorkspace(ctx, repo, baseSHA, res.HEAD); err != nil {
		t.Fatalf("parent update with non-colliding untracked file: %v", err)
	}
	if got, err := os.ReadFile(scratchPath); err != nil || string(got) != "keep-me\n" {
		t.Fatalf("non-colliding untracked file lost or modified: %q err=%v", got, err)
	}
	if head := gitCmd(t, repo, "rev-parse", "HEAD"); head != res.HEAD {
		t.Fatalf("parent HEAD = %q, want %q", head, res.HEAD)
	}
	if err := mgr.ReleaseIntegrationWorktree(ctx, res); err != nil {
		t.Fatalf("release integration: %v", err)
	}
}

func TestPrepareTaskWorktreeLinksSharedDeps(t *testing.T) {
	ctx := context.Background()
	repo := initGitRepo(t)
	if err := os.MkdirAll(filepath.Join(repo, "web"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, ".gitignore"), []byte("node_modules/\nweb/node_modules/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "web", "package.json"), []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitCmd(t, repo, "add", ".gitignore", "web/package.json")
	gitCmd(t, repo, "commit", "-m", "add gitignore and web")

	depFile := filepath.Join(repo, "web", "node_modules", "pkg", "index.js")
	if err := os.MkdirAll(filepath.Dir(depFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(depFile, []byte("module.exports = 1;\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// venv is deliberately NOT in .gitignore so it must not be linked.
	venvBin := filepath.Join(repo, "venv", "bin", "python")
	if err := os.MkdirAll(filepath.Dir(venvBin), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(venvBin, []byte("py"), 0o644); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager(t.TempDir())
	tw, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: repo, GraphID: "g-deps", TaskID: "t1",
	})
	if err != nil {
		t.Fatalf("PrepareTaskWorktree: %v", err)
	}

	linkedNM := filepath.Join(tw.Path, "web", "node_modules")
	linfo, err := os.Lstat(linkedNM)
	if err != nil || linfo.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected web/node_modules symlink, lstat err=%v mode=%v", err, linfo)
	}
	data, err := os.ReadFile(filepath.Join(linkedNM, "pkg", "index.js"))
	if err != nil || string(data) != "module.exports = 1;\n" {
		t.Fatalf("read via symlink = %q err=%v", data, err)
	}
	if _, err := os.Lstat(filepath.Join(tw.Path, "venv")); !os.IsNotExist(err) {
		t.Fatalf("non-ignored venv should not be linked, err=%v", err)
	}
	if dirty, detail, err := CheckDirty(ctx, tw.Path); err != nil || dirty {
		t.Fatalf("worktree dirty=%v detail=%q err=%v", dirty, detail, err)
	}

	rel, err := mgr.ReleaseTaskWorktree(ctx, *tw)
	if err != nil || !rel.Removed {
		t.Fatalf("ReleaseTaskWorktree = %+v err=%v", rel, err)
	}
	if _, err := os.Stat(depFile); err != nil {
		t.Fatalf("source dep file must remain untouched after worktree release: %v", err)
	}
}

func TestPrepareWorktreeAndIntegrationLinkSharedDeps(t *testing.T) {
	ctx := context.Background()
	repo := initGitRepo(t)
	if err := os.MkdirAll(filepath.Join(repo, "web"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, ".gitignore"), []byte("web/node_modules/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "web", "package.json"), []byte("{}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitCmd(t, repo, "add", ".gitignore", "web/package.json")
	gitCmd(t, repo, "commit", "-m", "add web")

	depFile := filepath.Join(repo, "web", "node_modules", "vitest", "index.js")
	if err := os.MkdirAll(filepath.Dir(depFile), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(depFile, []byte("ok\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager(t.TempDir())
	prep, err := mgr.Prepare(ctx, "th-deps", store.Channel{RepoPath: repo})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	baseSHA := gitCmd(t, prep.WorkspacePath, "rev-parse", "HEAD")

	threadNM := filepath.Join(prep.WorkspacePath, "web", "node_modules")
	if info, err := os.Lstat(threadNM); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected thread worktree symlink, err=%v", err)
	}

	tw, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: prep.WorkspacePath, GraphID: "gi-deps", TaskID: "t1", BaseSHA: baseSHA,
	})
	if err != nil {
		t.Fatalf("PrepareTaskWorktree: %v", err)
	}
	defer func() { _, _ = mgr.ReleaseTaskWorktree(ctx, *tw) }()

	// Symlink target on task worktree must resolve directly to the real repo dir (not chained).
	taskNM := filepath.Join(tw.Path, "web", "node_modules")
	target, err := os.Readlink(taskNM)
	if err != nil {
		t.Fatalf("Readlink task web/node_modules: %v", err)
	}
	wantReal, _ := filepath.EvalSymlinks(filepath.Join(repo, "web", "node_modules"))
	if target != wantReal {
		t.Fatalf("task symlink target = %q, want direct real target %q", target, wantReal)
	}

	if err := os.WriteFile(filepath.Join(tw.Path, "out.txt"), []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.CommitTaskWorktree(ctx, *tw, "feat: add out"); err != nil {
		t.Fatalf("CommitTaskWorktree: %v", err)
	}

	res, err := mgr.IntegrateTaskGraph(ctx, IntegrationRequest{
		ParentWS: prep.WorkspacePath, GraphID: "gi-deps", BaseSHA: baseSHA,
		Branches: []string{tw.Branch},
	})
	if err != nil {
		t.Fatalf("IntegrateTaskGraph: %v", err)
	}
	if res.Status != "integrated" {
		t.Fatalf("integration status = %q reason=%q", res.Status, res.Reason)
	}
	intNM := filepath.Join(res.Path, "web", "node_modules")
	if info, err := os.Lstat(intNM); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected integration worktree symlink, err=%v", err)
	}
	if dirty, detail, err := CheckDirty(ctx, res.Path); err != nil || dirty {
		t.Fatalf("integration worktree dirty=%v detail=%q err=%v", dirty, detail, err)
	}
	if err := mgr.ReleaseIntegrationWorktree(ctx, res); err != nil {
		t.Fatalf("ReleaseIntegrationWorktree: %v", err)
	}
	if _, err := os.Stat(depFile); err != nil {
		t.Fatalf("source dep file must remain untouched after integration release: %v", err)
	}
}
