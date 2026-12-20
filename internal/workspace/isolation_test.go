package workspace

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cordloom/internal/store"
)

func assertPathNotExist(t *testing.T, path string) {
	t.Helper()
	if info, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatalf("expected %s not to exist, got err=%v mode=%v", path, err, func() os.FileMode {
			if info == nil {
				return 0
			}
			return info.Mode()
		}())
	}
}

func assertSymlink(t *testing.T, path string) string {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("lstat %s: %v", path, err)
	}
	if info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected %s to be a symlink, got mode=%v", path, info.Mode())
	}
	target, err := os.Readlink(path)
	if err != nil {
		t.Fatalf("readlink %s: %v", path, err)
	}
	return target
}

func assertDirSnapshotEqual(t *testing.T, label string, before, after map[string]string) {
	t.Helper()
	if fmt.Sprint(before) != fmt.Sprint(after) {
		t.Fatalf("%s was modified!\nbefore=%v\nafter=%v", label, before, after)
	}
}

func TestLocalSnapshotDoesNotExposeSourceDeps(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name   string
		unborn bool
	}{
		{name: "plain_dir", unborn: false},
		{name: "unborn_git", unborn: true},
	}

	depFiles := []string{
		"node_modules/pkg/index.js",
		".venv/bin/python",
		"venv/bin/pip",
		"web/node_modules/ui/index.js",
		"services/py/.venv/lib/mod.py",
		"services/alt/venv/lib/mod.py",
	}
	depDirs := []string{
		"node_modules",
		".venv",
		"venv",
		"web/node_modules",
		"services/py/.venv",
		"services/alt/venv",
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wsRoot := t.TempDir()
			mgr := NewManager(wsRoot)
			src := t.TempDir()
			if tc.unborn {
				if _, err := runGit(ctx, src, "init"); err != nil {
					t.Fatalf("git init: %v", err)
				}
			}
			mustWriteFile(t, filepath.Join(src, ".gitignore"), "node_modules/\n.venv/\nvenv/\n", 0o644)
			mustWriteFile(t, filepath.Join(src, "README.md"), "# isolation\n", 0o644)
			for _, rel := range depFiles {
				mustWriteFile(t, filepath.Join(src, filepath.FromSlash(rel)), "source-original\n", 0o644)
			}
			time.Sleep(15 * time.Millisecond)
			beforeSource := snapshotDirState(t, src)

			ch := store.Channel{ID: "ch-" + tc.name, RepoPath: src, LocalWorktreeEnabled: true}
			prep1, err := mgr.Prepare(ctx, "th-1-"+tc.name, ch)
			if err != nil {
				t.Fatalf("prepare th-1: %v", err)
			}
			prep2, err := mgr.Prepare(ctx, "th-2-"+tc.name, ch)
			if err != nil {
				t.Fatalf("prepare th-2: %v", err)
			}
			if !prep1.LocalSnapshot || !prep2.LocalSnapshot {
				t.Fatalf("expected LocalSnapshot=true, got prep1=%+v prep2=%+v", prep1, prep2)
			}

			// Shared Git object store is preserved across threads of the same source dir.
			common1, err := repoCommonDir(ctx, prep1.WorkspacePath)
			if err != nil {
				t.Fatalf("repoCommonDir prep1: %v", err)
			}
			common2, err := repoCommonDir(ctx, prep2.WorkspacePath)
			if err != nil {
				t.Fatalf("repoCommonDir prep2: %v", err)
			}
			if !sameGitDir(common1, common2) {
				t.Fatalf("expected shared _local_repos git dir: %s != %s", common1, common2)
			}
			if !mgr.isManagedLocalSnapshotCommonDir(common1) {
				t.Fatalf("expected commonDir under _local_repos: %s", common1)
			}
			if prep1.BaseRef != prep2.BaseRef {
				t.Fatalf("expected unchanged source to reuse snapshot commit: %s != %s", prep1.BaseRef, prep2.BaseRef)
			}

			// No dependency symlinks may expose source directories.
			for _, rel := range depDirs {
				assertPathNotExist(t, filepath.Join(prep1.WorkspacePath, filepath.FromSlash(rel)))
				assertPathNotExist(t, filepath.Join(prep2.WorkspacePath, filepath.FromSlash(rel)))
			}

			// Direct linkSharedDeps calls must also refuse managed local snapshot repos.
			if n := linkSharedDeps(ctx, src, prep1.WorkspacePath); n != 0 {
				t.Fatalf("expected linkSharedDeps(src -> snapshot) = 0, got %d", n)
			}
			if n := linkSharedDeps(ctx, prep1.WorkspacePath, prep2.WorkspacePath); n != 0 {
				t.Fatalf("expected linkSharedDeps(snapshot -> snapshot) = 0, got %d", n)
			}

			// Install/write/delete independent deps inside prep1; source and prep2 must stay untouched.
			for _, rel := range depFiles {
				mustWriteFile(t, filepath.Join(prep1.WorkspacePath, filepath.FromSlash(rel)), "worktree-independent\n", 0o644)
			}
			if err := os.RemoveAll(filepath.Join(prep1.WorkspacePath, "venv")); err != nil {
				t.Fatalf("remove worktree venv: %v", err)
			}
			mustWriteFile(t, filepath.Join(prep1.WorkspacePath, "node_modules", "extra.js"), "extra\n", 0o644)

			if dirty, status, err := CheckDirty(ctx, prep1.WorkspacePath); err != nil || dirty {
				t.Fatalf("expected independent ignored deps to stay clean in git status, dirty=%v status=%q err=%v", dirty, status, err)
			}
			for _, rel := range depDirs {
				assertPathNotExist(t, filepath.Join(prep2.WorkspacePath, filepath.FromSlash(rel)))
			}
			afterSource := snapshotDirState(t, src)
			assertDirSnapshotEqual(t, "source dir ("+tc.name+")", beforeSource, afterSource)
		})
	}
}

func TestLocalSnapshotDAGAndIntegrationIsolation(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)
	src := t.TempDir()

	depDirs := []string{"node_modules", ".venv", "venv", "web/node_modules"}
	mustWriteFile(t, filepath.Join(src, ".gitignore"), "node_modules/\n.venv/\nvenv/\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "app.txt"), "base\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "node_modules", "pkg", "index.js"), "src-nm\n", 0o644)
	mustWriteFile(t, filepath.Join(src, ".venv", "bin", "python"), "src-dotvenv\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "venv", "bin", "python"), "src-venv\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "web", "node_modules", "ui", "index.js"), "src-web-nm\n", 0o644)
	time.Sleep(15 * time.Millisecond)
	beforeSource := snapshotDirState(t, src)

	prep, err := mgr.Prepare(ctx, "th-dag-iso", store.Channel{ID: "ch-dag", RepoPath: src, LocalWorktreeEnabled: true})
	if err != nil {
		t.Fatalf("prepare parent snapshot: %v", err)
	}
	// Populate independent deps inside parent snapshot worktree.
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "node_modules", "pkg", "index.js"), "parent-nm\n", 0o644)
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, ".venv", "bin", "python"), "parent-dotvenv\n", 0o644)
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "venv", "bin", "python"), "parent-venv\n", 0o644)
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "web", "node_modules", "ui", "index.js"), "parent-web-nm\n", 0o644)
	time.Sleep(15 * time.Millisecond)
	beforeParentDeps := snapshotDirState(t, filepath.Join(prep.WorkspacePath, "node_modules"))

	tw1, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: prep.WorkspacePath,
		GraphID:  "g-iso",
		TaskID:   "t-1",
		BaseSHA:  prep.BaseRef,
	})
	if err != nil {
		t.Fatalf("PrepareTaskWorktree t-1: %v", err)
	}
	tw2, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: prep.WorkspacePath,
		GraphID:  "g-iso",
		TaskID:   "t-2",
		BaseSHA:  prep.BaseRef,
	})
	if err != nil {
		t.Fatalf("PrepareTaskWorktree t-2: %v", err)
	}

	parentCommon, _ := repoCommonDir(ctx, prep.WorkspacePath)
	if !sameGitDir(parentCommon, tw1.RepoDir) || !sameGitDir(parentCommon, tw2.RepoDir) {
		t.Fatalf("expected DAG worktrees to share local snapshot git dir: parent=%s t1=%s t2=%s", parentCommon, tw1.RepoDir, tw2.RepoDir)
	}

	for _, rel := range depDirs {
		assertPathNotExist(t, filepath.Join(tw1.Path, filepath.FromSlash(rel)))
		assertPathNotExist(t, filepath.Join(tw2.Path, filepath.FromSlash(rel)))
	}

	// Independent writes in t-1 must not touch t-2, parent, or source.
	mustWriteFile(t, filepath.Join(tw1.Path, "node_modules", "pkg", "index.js"), "t1-nm\n", 0o644)
	mustWriteFile(t, filepath.Join(tw1.Path, "t1.txt"), "from t1\n", 0o644)
	mustWriteFile(t, filepath.Join(tw2.Path, "t2.txt"), "from t2\n", 0o644)

	sha1, err := mgr.CommitTaskWorktree(ctx, *tw1, "task 1")
	if err != nil {
		t.Fatalf("commit t-1: %v", err)
	}
	sha2, err := mgr.CommitTaskWorktree(ctx, *tw2, "task 2")
	if err != nil {
		t.Fatalf("commit t-2: %v", err)
	}

	intRes, err := mgr.IntegrateTaskGraph(ctx, IntegrationRequest{
		ParentWS:      prep.WorkspacePath,
		GraphID:       "g-iso",
		BaseSHA:       prep.BaseRef,
		Branches:      []string{tw1.Branch, tw2.Branch},
		ExpectedHeads: map[string]string{tw1.Branch: sha1, tw2.Branch: sha2},
	})
	if err != nil || intRes.Status != "integrated" {
		t.Fatalf("IntegrateTaskGraph: res=%+v err=%v", intRes, err)
	}
	for _, rel := range depDirs {
		assertPathNotExist(t, filepath.Join(intRes.Path, filepath.FromSlash(rel)))
	}

	// Parent deps and original source remain completely untouched.
	afterParentDeps := snapshotDirState(t, filepath.Join(prep.WorkspacePath, "node_modules"))
	assertDirSnapshotEqual(t, "parent node_modules", beforeParentDeps, afterParentDeps)
	afterSource := snapshotDirState(t, src)
	assertDirSnapshotEqual(t, "source dir", beforeSource, afterSource)

	if err := mgr.UpdateParentWorkspace(ctx, prep.WorkspacePath, prep.BaseRef, intRes.HEAD); err != nil {
		t.Fatalf("UpdateParentWorkspace: %v", err)
	}
	_ = mgr.ReleaseIntegrationWorktree(ctx, intRes)
	_, _ = mgr.ReleaseTaskWorktree(ctx, *tw1)
	_, _ = mgr.ReleaseTaskWorktree(ctx, *tw2)

	afterSource = snapshotDirState(t, src)
	assertDirSnapshotEqual(t, "source dir after release", beforeSource, afterSource)
}

func TestLocalSnapshotReuseSanitizesHistoricalLinksWithoutTouchingTargets(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)
	src := t.TempDir()
	external := t.TempDir()

	mustWriteFile(t, filepath.Join(src, ".gitignore"), "node_modules/\n.venv/\nvenv/\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "README.md"), "ok\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "node_modules", "pkg", "index.js"), "src-nm\n", 0o644)
	mustWriteFile(t, filepath.Join(src, ".venv", "bin", "python"), "src-dotvenv\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "venv", "bin", "pip"), "src-venv\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "web", "node_modules", "ui", "index.js"), "src-web-nm\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "a", "b", "c", "venv", "marker.txt"), "deep-venv\n", 0o644)
	mustWriteFile(t, filepath.Join(external, "node_modules", "ext.js"), "external-nm\n", 0o644)
	time.Sleep(15 * time.Millisecond)

	beforeSource := snapshotDirState(t, src)
	beforeExternal := snapshotDirState(t, external)

	ch := store.Channel{ID: "ch-legacy", RepoPath: src, LocalWorktreeEnabled: true}
	prep, err := mgr.Prepare(ctx, "th-legacy", ch)
	if err != nil {
		t.Fatalf("prepare initial snapshot: %v", err)
	}
	ws := prep.WorkspacePath

	// Inject historical/unsafe symlinks (absolute, relative, nested, deep, external, dangling, chained).
	relDotVenv, err := filepath.Rel(ws, filepath.Join(src, ".venv"))
	if err != nil {
		t.Fatalf("rel .venv: %v", err)
	}
	mkLink := func(target, linkRel string) {
		t.Helper()
		linkAbs := filepath.Join(ws, filepath.FromSlash(linkRel))
		if err := os.MkdirAll(filepath.Dir(linkAbs), 0o755); err != nil {
			t.Fatalf("mkdir for %s: %v", linkRel, err)
		}
		if err := os.Symlink(target, linkAbs); err != nil {
			t.Fatalf("symlink %s -> %s: %v", linkRel, target, err)
		}
	}
	mkLink(filepath.Join(src, "node_modules"), "node_modules")
	mkLink(relDotVenv, ".venv")
	mkLink(filepath.Join(src, "venv"), "venv")
	mkLink(filepath.Join(src, "web", "node_modules"), "web/node_modules")
	mkLink(filepath.Join(src, "a", "b", "c", "venv"), "a/b/c/venv")
	mkLink(filepath.Join(external, "node_modules"), "api/node_modules")
	mkLink(filepath.Join(src, "gone", "node_modules"), "dangling/node_modules")
	mkLink("../node_modules", "chained/node_modules")

	// Independent real dep dir and internal safe symlink must be preserved.
	mustWriteFile(t, filepath.Join(ws, "real", "node_modules", "own.js"), "independent\n", 0o644)
	mkLink("../real/node_modules", "sub/node_modules")

	// Reuse existing worktree: must sanitize all unsafe historical symlinks without touching targets.
	reused, err := mgr.Prepare(ctx, "th-legacy", ch)
	if err != nil {
		t.Fatalf("reuse prepare: %v", err)
	}
	if reused.BaseRef != prep.BaseRef || !reused.LocalSnapshot {
		t.Fatalf("unexpected reused result: %+v (orig=%+v)", reused, prep)
	}

	for _, unsafeRel := range []string{
		"node_modules",
		".venv",
		"venv",
		"web/node_modules",
		"a/b/c/venv",
		"api/node_modules",
		"dangling/node_modules",
		"chained/node_modules",
	} {
		assertPathNotExist(t, filepath.Join(ws, filepath.FromSlash(unsafeRel)))
	}

	// Independent real dir and internal safe symlink remain intact.
	if b, err := os.ReadFile(filepath.Join(ws, "real", "node_modules", "own.js")); err != nil || string(b) != "independent\n" {
		t.Fatalf("independent real dir affected: %q err=%v", b, err)
	}
	assertSymlink(t, filepath.Join(ws, "sub", "node_modules"))

	assertDirSnapshotEqual(t, "source dir after reuse sanitize", beforeSource, snapshotDirState(t, src))
	assertDirSnapshotEqual(t, "external dir after reuse sanitize", beforeExternal, snapshotDirState(t, external))

	// If a parent worktree still carries historical symlinks (caller skipped Prepare reuse),
	// DAG task and integration worktrees created from it must NOT inherit those symlinks.
	mkLink(filepath.Join(src, "node_modules"), "node_modules")
	tw, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: ws,
		GraphID:  "g-legacy-parent",
		TaskID:   "t-1",
		BaseSHA:  prep.BaseRef,
	})
	if err != nil {
		t.Fatalf("PrepareTaskWorktree from legacy parent: %v", err)
	}
	assertPathNotExist(t, filepath.Join(tw.Path, "node_modules"))
	mustWriteFile(t, filepath.Join(tw.Path, "out.txt"), "ok\n", 0o644)
	sha, err := mgr.CommitTaskWorktree(ctx, *tw, "legacy parent task")
	if err != nil {
		t.Fatalf("commit task: %v", err)
	}
	intRes, err := mgr.IntegrateTaskGraph(ctx, IntegrationRequest{
		ParentWS:      ws,
		GraphID:       "g-legacy-parent",
		BaseSHA:       prep.BaseRef,
		Branches:      []string{tw.Branch},
		ExpectedHeads: map[string]string{tw.Branch: sha},
	})
	if err != nil || intRes.Status != "integrated" {
		t.Fatalf("IntegrateTaskGraph from legacy parent: res=%+v err=%v", intRes, err)
	}
	assertPathNotExist(t, filepath.Join(intRes.Path, "node_modules"))
	assertDirSnapshotEqual(t, "source dir after legacy parent DAG", beforeSource, snapshotDirState(t, src))

	// Tracked unsafe symlink must refuse reuse rather than silently deleting tracked content.
	trackedLinkRel := "bad/node_modules"
	mkLink(filepath.Join(src, "node_modules"), trackedLinkRel)
	if _, err := runGit(ctx, ws, "add", "-f", trackedLinkRel); err != nil {
		t.Fatalf("git add -f tracked symlink: %v", err)
	}
	if _, err := runGit(ctx, ws, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "track symlink"); err != nil {
		t.Fatalf("git commit tracked symlink: %v", err)
	}
	if _, err := mgr.Prepare(ctx, "th-legacy", ch); err == nil || !strings.Contains(err.Error(), "tracked dependency symlink") {
		t.Fatalf("expected error refusing tracked dependency symlink, got %v", err)
	}
	assertSymlink(t, filepath.Join(ws, filepath.FromSlash(trackedLinkRel)))
	assertDirSnapshotEqual(t, "source dir after tracked symlink refusal", beforeSource, snapshotDirState(t, src))
}

func TestPrepareTaskWorktreeCleansLeftoverSymlinkWithoutTouchingTarget(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)
	repo := initTestRepo(t)

	targetDir := t.TempDir()
	mustWriteFile(t, filepath.Join(targetDir, "index.js"), "keep-me\n", 0o644)
	time.Sleep(15 * time.Millisecond)
	beforeTarget := snapshotDirState(t, targetDir)

	if err := os.WriteFile(filepath.Join(repo, ".gitignore"), []byte("node_modules/\n"), 0o644); err != nil {
		t.Fatalf("write .gitignore: %v", err)
	}
	if _, err := runGit(ctx, repo, "add", ".gitignore"); err != nil {
		t.Fatalf("git add: %v", err)
	}
	if _, err := runGit(ctx, repo, "commit", "-m", "ignore node_modules"); err != nil {
		t.Fatalf("git commit: %v", err)
	}
	baseSHA, err := runGit(ctx, repo, "rev-parse", "HEAD")
	if err != nil {
		t.Fatalf("rev-parse: %v", err)
	}
	baseSHA = strings.TrimSpace(baseSHA)

	tw1, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: repo,
		GraphID:  "g-leftover",
		TaskID:   "t-1",
		BaseSHA:  baseSHA,
	})
	if err != nil {
		t.Fatalf("PrepareTaskWorktree first: %v", err)
	}
	// Inject a symlink pointing to targetDir inside the clean leftover task worktree,
	// with info/exclude matching what historical linkSharedDeps added for trailing-slash rules.
	if err := os.Symlink(targetDir, filepath.Join(tw1.Path, "node_modules")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if err := ensureGitExcludeEntry(ctx, tw1.Path, "/node_modules"); err != nil {
		t.Fatalf("ensureGitExcludeEntry: %v", err)
	}
	// Rename the branch checked out in the clean leftover worktree so a second
	// PrepareTaskWorktree exercises the leftover-worktree cleanup path.
	if _, err := runGit(ctx, tw1.Path, "branch", "-m", tw1.Branch, tw1.Branch+"-old"); err != nil {
		t.Fatalf("rename branch: %v", err)
	}
	tw2, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: repo,
		GraphID:  "g-leftover",
		TaskID:   "t-1",
		BaseSHA:  baseSHA,
	})
	if err != nil {
		t.Fatalf("PrepareTaskWorktree recreate: %v", err)
	}
	if tw2.Path != tw1.Path {
		t.Fatalf("expected same managed path %s, got %s", tw1.Path, tw2.Path)
	}
	assertPathNotExist(t, filepath.Join(tw2.Path, "node_modules"))
	assertDirSnapshotEqual(t, "external target after leftover cleanup", beforeTarget, snapshotDirState(t, targetDir))
}

func TestNormalGitWorktreeAndDirectModeCompat(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)

	// 1. Normal committed Git repo keeps shared dep symlinks across thread, DAG task, and integration worktrees.
	repo := initTestRepo(t)
	mustWriteFile(t, filepath.Join(repo, ".gitignore"), "node_modules/\n.venv/\nvenv/\n", 0o644)
	if _, err := runGit(ctx, repo, "add", ".gitignore"); err != nil {
		t.Fatalf("git add: %v", err)
	}
	if _, err := runGit(ctx, repo, "commit", "-m", "add gitignore"); err != nil {
		t.Fatalf("git commit: %v", err)
	}
	mustWriteFile(t, filepath.Join(repo, "node_modules", "pkg", "index.js"), "ok-nm\n", 0o644)
	mustWriteFile(t, filepath.Join(repo, ".venv", "bin", "python"), "ok-dotvenv\n", 0o644)
	mustWriteFile(t, filepath.Join(repo, "venv", "bin", "pip"), "ok-venv\n", 0o644)

	prep, err := mgr.Prepare(ctx, "th-normal-git", store.Channel{ID: "ch-git", RepoPath: repo, LocalWorktreeEnabled: true})
	if err != nil {
		t.Fatalf("prepare normal git: %v", err)
	}
	if prep.LocalSnapshot {
		t.Fatalf("expected normal git repo not to use LocalSnapshot")
	}
	for _, rel := range []string{"node_modules", ".venv", "venv"} {
		assertSymlink(t, filepath.Join(prep.WorkspacePath, rel))
	}

	baseSHA, err := runGit(ctx, prep.WorkspacePath, "rev-parse", "HEAD")
	if err != nil {
		t.Fatalf("rev-parse: %v", err)
	}
	baseSHA = strings.TrimSpace(baseSHA)

	tw, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: prep.WorkspacePath,
		GraphID:  "g-normal",
		TaskID:   "t-1",
		BaseSHA:  baseSHA,
	})
	if err != nil {
		t.Fatalf("PrepareTaskWorktree normal git: %v", err)
	}
	wantRealNM, _ := filepath.EvalSymlinks(filepath.Join(repo, "node_modules"))
	if got := assertSymlink(t, filepath.Join(tw.Path, "node_modules")); got != wantRealNM {
		t.Fatalf("expected direct symlink target %q, got %q", wantRealNM, got)
	}
	assertSymlink(t, filepath.Join(tw.Path, ".venv"))
	assertSymlink(t, filepath.Join(tw.Path, "venv"))

	mustWriteFile(t, filepath.Join(tw.Path, "feature.txt"), "hello\n", 0o644)
	sha, err := mgr.CommitTaskWorktree(ctx, *tw, "feature")
	if err != nil {
		t.Fatalf("commit normal task: %v", err)
	}
	intRes, err := mgr.IntegrateTaskGraph(ctx, IntegrationRequest{
		ParentWS:      prep.WorkspacePath,
		GraphID:       "g-normal",
		BaseSHA:       baseSHA,
		Branches:      []string{tw.Branch},
		ExpectedHeads: map[string]string{tw.Branch: sha},
	})
	if err != nil || intRes.Status != "integrated" {
		t.Fatalf("IntegrateTaskGraph normal git: res=%+v err=%v", intRes, err)
	}
	for _, rel := range []string{"node_modules", ".venv", "venv"} {
		assertSymlink(t, filepath.Join(intRes.Path, rel))
	}

	// 2. Plain directory with LocalWorktreeEnabled=false stays in direct mode with deps untouched.
	plain := t.TempDir()
	mustWriteFile(t, filepath.Join(plain, "node_modules", "pkg", "index.js"), "direct-nm\n", 0o644)
	mustWriteFile(t, filepath.Join(plain, ".venv", "bin", "python"), "direct-dotvenv\n", 0o644)
	mustWriteFile(t, filepath.Join(plain, "venv", "bin", "pip"), "direct-venv\n", 0o644)
	dirRes, err := mgr.Prepare(ctx, "th-direct-mode", store.Channel{ID: "ch-dir", RepoPath: plain, LocalWorktreeEnabled: false})
	if err != nil {
		t.Fatalf("prepare direct mode: %v", err)
	}
	if dirRes.WorkspaceType != "dir" || dirRes.LocalSnapshot || dirRes.WorkspacePath != filepath.Clean(plain) {
		t.Fatalf("unexpected direct mode result: %+v", dirRes)
	}
	for _, rel := range []string{"node_modules", ".venv", "venv"} {
		info, err := os.Lstat(filepath.Join(plain, rel))
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			t.Fatalf("expected direct mode real dir %s intact, got info=%v err=%v", rel, info, err)
		}
	}
}
