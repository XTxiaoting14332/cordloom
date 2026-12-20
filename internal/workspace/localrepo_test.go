package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/store"
)

func mustWriteFile(t *testing.T, path, content string, perm os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), perm); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func snapshotDirState(t *testing.T, root string) map[string]string {
	t.Helper()
	state := make(map[string]string)
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		if info.IsDir() {
			state[filepath.ToSlash(rel)+"/"] = "dir"
			return nil
		}
		b, rerr := os.ReadFile(path)
		if rerr != nil {
			return rerr
		}
		state[filepath.ToSlash(rel)] = fmt.Sprintf("%o:%d:%s", info.Mode().Perm(), info.ModTime().UnixNano(), string(b))
		return nil
	})
	if err != nil {
		t.Fatalf("snapshotDirState %s: %v", root, err)
	}
	return state
}

func TestInspectLocalPathWithOptions(t *testing.T) {
	ctx := context.Background()

	plainDir := t.TempDir()
	unbornGit := t.TempDir()
	if _, err := runGit(ctx, unbornGit, "init"); err != nil {
		t.Fatalf("git init: %v", err)
	}
	committedGit := initTestRepo(t)

	// Plain dir: default dir, enabled worktree.
	info := InspectLocalPath(ctx, plainDir)
	if info.Mode != "dir" || !info.CanLocalWorktree || info.LocalWorktreeEnabled {
		t.Fatalf("unexpected plain dir default inspect: %+v", info)
	}
	info = InspectLocalPathWithOptions(ctx, plainDir, true)
	if info.Mode != "worktree" || !info.CanLocalWorktree || !info.LocalWorktreeEnabled {
		t.Fatalf("unexpected plain dir enabled inspect: %+v", info)
	}

	// Unborn git: default dir, enabled worktree.
	info = InspectLocalPath(ctx, unbornGit)
	if info.Mode != "dir" || !info.CanLocalWorktree || info.LocalWorktreeEnabled {
		t.Fatalf("unexpected unborn git default inspect: %+v", info)
	}
	info = InspectLocalPathWithOptions(ctx, unbornGit, true)
	if info.Mode != "worktree" || !info.CanLocalWorktree || !info.LocalWorktreeEnabled {
		t.Fatalf("unexpected unborn git enabled inspect: %+v", info)
	}

	// Committed git: always native worktree, CanLocalWorktree=false.
	info = InspectLocalPathWithOptions(ctx, committedGit, true)
	if info.Mode != "worktree" || info.CanLocalWorktree || info.BaseRef == "" {
		t.Fatalf("unexpected committed git inspect: %+v", info)
	}
}

func TestLocalSnapshotPlainDirAndUnbornGitIsolation(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)

	// 1. Plain dir default mode remains direct "dir".
	plain := t.TempDir()
	mustWriteFile(t, filepath.Join(plain, "app.txt"), "hello\n", 0o644)
	resDir, err := mgr.Prepare(ctx, "th-plain-dir", store.Channel{ID: "ch-1", RepoPath: plain})
	if err != nil {
		t.Fatalf("prepare plain dir fallback: %v", err)
	}
	if resDir.WorkspaceType != "dir" || resDir.LocalSnapshot {
		t.Fatalf("expected dir fallback, got %+v", resDir)
	}

	// 2. Unborn Git repo with local_worktree_enabled=true must NOT modify source or source/.git.
	unborn := t.TempDir()
	if _, err := runGit(ctx, unborn, "init"); err != nil {
		t.Fatalf("git init: %v", err)
	}
	mustWriteFile(t, filepath.Join(unborn, "main.go"), "package main\n", 0o644)
	mustWriteFile(t, filepath.Join(unborn, ".git", "info", "exclude"), "custom-ignored.txt\n", 0o644)
	mustWriteFile(t, filepath.Join(unborn, "custom-ignored.txt"), "ignore me\n", 0o644)
	time.Sleep(15 * time.Millisecond)

	beforeSource := snapshotDirState(t, unborn)
	beforeGit := snapshotDirState(t, filepath.Join(unborn, ".git"))

	ch := store.Channel{ID: "ch-unborn", RepoPath: unborn, LocalWorktreeEnabled: true}
	prep, err := mgr.Prepare(ctx, "th-unborn-1", ch)
	if err != nil {
		t.Fatalf("prepare unborn snapshot: %v", err)
	}
	if prep.WorkspaceType != "worktree" || !prep.LocalSnapshot || prep.BaseRef == "" || !strings.HasPrefix(prep.BranchName, "agent-thread-") {
		t.Fatalf("unexpected prepare result: %+v", prep)
	}
	if _, err := os.Stat(filepath.Join(prep.WorkspacePath, "main.go")); err != nil {
		t.Fatalf("expected main.go in snapshot worktree: %v", err)
	}
	if _, err := os.Stat(filepath.Join(prep.WorkspacePath, "custom-ignored.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected custom-ignored.txt excluded by source .git/info/exclude")
	}

	// No remotes configured on managed repo.
	commonDir, err := repoCommonDir(ctx, prep.WorkspacePath)
	if err != nil {
		t.Fatalf("repoCommonDir: %v", err)
	}
	if !mgr.isManagedLocalSnapshotCommonDir(commonDir) {
		t.Fatalf("expected commonDir %s under _local_repos", commonDir)
	}
	if remotes, err := runGit(ctx, commonDir, "remote"); err != nil || strings.TrimSpace(remotes) != "" {
		t.Fatalf("expected no remotes, got %q (err=%v)", remotes, err)
	}

	// Modify inside worktree and commit; verify source and source/.git are untouched.
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "main.go"), "package main // edited\n", 0o644)
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "new.txt"), "added\n", 0o644)
	if _, err := runGit(ctx, prep.WorkspacePath, "add", "-A"); err != nil {
		t.Fatalf("git add: %v", err)
	}
	if _, err := runGit(ctx, prep.WorkspacePath, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "worktree edit"); err != nil {
		t.Fatalf("git commit: %v", err)
	}

	diff, err := CollectDiff(ctx, prep.WorkspacePath, prep.BaseRef, 64*1024)
	if err != nil {
		t.Fatalf("CollectDiff: %v", err)
	}
	if !diff.LocalSnapshot || !strings.Contains(diff.Patch, "new.txt") || !strings.Contains(diff.Patch, "edited") {
		t.Fatalf("unexpected diff: %+v", diff)
	}

	if err := PushBranch(ctx, prep.WorkspacePath, prep.BranchName); !errors.Is(err, ErrLocalSnapshotPushDisabled) {
		t.Fatalf("expected ErrLocalSnapshotPushDisabled, got %v", err)
	}

	afterSource := snapshotDirState(t, unborn)
	afterGit := snapshotDirState(t, filepath.Join(unborn, ".git"))
	if fmt.Sprint(beforeSource) != fmt.Sprint(afterSource) {
		t.Fatalf("source directory was modified!\nbefore=%v\nafter=%v", beforeSource, afterSource)
	}
	if fmt.Sprint(beforeGit) != fmt.Sprint(afterGit) {
		t.Fatalf("source .git was modified!\nbefore=%v\nafter=%v", beforeGit, afterGit)
	}

	// Cleanup removes worktree but keeps _local_repos and source untouched.
	if err := mgr.Cleanup(ctx, prep.WorkspacePath, prep.WorkspaceType); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
	if _, err := os.Stat(prep.WorkspacePath); !os.IsNotExist(err) {
		t.Fatalf("expected worktree removed")
	}
	if _, err := os.Stat(commonDir); err != nil {
		t.Fatalf("expected shared bare repo preserved: %v", err)
	}
}

func TestLocalSnapshotExclusionsRecursionAndSymlinks(t *testing.T) {
	ctx := context.Background()
	parent := t.TempDir()
	src := filepath.Join(parent, "project")
	wsRoot := filepath.Join(src, ".cordloom", "workspaces")
	if err := os.MkdirAll(wsRoot, 0o755); err != nil {
		t.Fatalf("mkdir nested wsRoot: %v", err)
	}
	outside := t.TempDir()
	mustWriteFile(t, filepath.Join(outside, "secret-outside.txt"), "TOP SECRET\n", 0o644)

	// Allowed files.
	mustWriteFile(t, filepath.Join(src, "README.md"), "# demo\n", 0o644)
	mustWriteFile(t, filepath.Join(src, ".env.example"), "FOO=bar\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "scripts", "run.sh"), "#!/bin/sh\necho hi\n", 0o755)
	// .gitignore with negation and nested .gitignore.
	mustWriteFile(t, filepath.Join(src, ".gitignore"), "*.log\n!keep.log\n!.env\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "drop.log"), "drop\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "keep.log"), "keep\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "sub", ".gitignore"), "*.tmp\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "sub", "skip.tmp"), "skip\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "sub", "ok.txt"), "ok\n", 0o644)

	// Hard-excluded deps, caches, builds, inbox, and sensitive files.
	excluded := []string{
		"node_modules/pkg/index.js",
		".venv/bin/python",
		"vendor/mod/a.go",
		"__pycache__/a.pyc",
		".cache/data",
		"dist/bundle.js",
		"build/out.bin",
		"target/app",
		".next/trace",
		InboxDirName + "/note.txt",
		".env",
		".env.local",
		"certs/server.key",
		"certs/cert.pem",
		".ssh/id_rsa",
		"config/secrets.json",
		"id_ed25519",
	}
	for _, rel := range excluded {
		mustWriteFile(t, filepath.Join(src, filepath.FromSlash(rel)), "sensitive-or-excluded\n", 0o644)
	}
	// Symlink escaping source dir must not be followed.
	if err := os.Symlink(filepath.Join(outside, "secret-outside.txt"), filepath.Join(src, "escape-link.txt")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if err := os.Symlink(outside, filepath.Join(src, "escape-dir")); err != nil {
		t.Fatalf("symlink dir: %v", err)
	}

	// Source inside workspace root must be rejected (prevents recursion).
	insideSrc := filepath.Join(wsRoot, "nested-src")
	if err := os.MkdirAll(insideSrc, 0o755); err != nil {
		t.Fatalf("mkdir insideSrc: %v", err)
	}
	mgr := NewManager(wsRoot)
	if _, err := mgr.Prepare(ctx, "th-recurse", store.Channel{ID: "ch-r", RepoPath: insideSrc, LocalWorktreeEnabled: true}); err == nil {
		t.Fatalf("expected error when source is inside workspace root")
	}

	prep, err := mgr.Prepare(ctx, "th-excl", store.Channel{ID: "ch-e", RepoPath: src, LocalWorktreeEnabled: true})
	if err != nil {
		t.Fatalf("Prepare with exclusions: %v", err)
	}

	tracked, err := runGit(ctx, prep.WorkspacePath, "ls-files")
	if err != nil {
		t.Fatalf("ls-files: %v", err)
	}
	for _, mustExist := range []string{"README.md", ".env.example", "scripts/run.sh", "keep.log", "sub/ok.txt"} {
		if _, err := os.Stat(filepath.Join(prep.WorkspacePath, filepath.FromSlash(mustExist))); err != nil {
			t.Fatalf("expected %s to exist in snapshot (tracked=%q): %v", mustExist, tracked, err)
		}
	}
	if info, err := os.Stat(filepath.Join(prep.WorkspacePath, "scripts", "run.sh")); err != nil || info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("expected executable bit preserved on scripts/run.sh, got %v err=%v", info, err)
	}

	// node_modules and .venv are linked by linkSharedDeps (as symlinks), NOT snapshotted into git!
	for _, rel := range []string{"node_modules", ".venv"} {
		linfo, lerr := os.Lstat(filepath.Join(prep.WorkspacePath, rel))
		if lerr == nil && linfo.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("expected %s to be shared dep symlink or absent, not real dir", rel)
		}
	}
	if dirty, status, err := CheckDirty(ctx, prep.WorkspacePath); err != nil || dirty {
		t.Fatalf("expected clean snapshot worktree with shared deps linked, dirty=%v status=%q err=%v", dirty, status, err)
	}

	// Check excluded items are NOT tracked in snapshot commit (exact line match so ".env.example" is allowed).
	trackedSet := make(map[string]bool)
	for _, line := range strings.Split(strings.TrimSpace(tracked), "\n") {
		if line != "" {
			trackedSet[line] = true
		}
	}
	for _, mustNotTrack := range append(excluded, "drop.log", "sub/skip.tmp", "escape-link.txt", "escape-dir", ".cordloom") {
		if trackedSet[mustNotTrack] {
			t.Fatalf("expected %q excluded from git snapshot, tracked:\n%s", mustNotTrack, tracked)
		}
	}
}

func TestLocalSnapshotUpdateReuseSharedStoreAndConcurrency(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)

	srcA := t.TempDir()
	srcB := t.TempDir()
	mustWriteFile(t, filepath.Join(srcA, "a.txt"), "v1\n", 0o644)
	mustWriteFile(t, filepath.Join(srcB, "b.txt"), "other\n", 0o644)

	symlinkA := filepath.Join(t.TempDir(), "srcA-link")
	if err := os.Symlink(srcA, symlinkA); err != nil {
		t.Fatalf("symlink srcA: %v", err)
	}

	chA := store.Channel{ID: "ch-a", RepoPath: srcA, LocalWorktreeEnabled: true}
	chALink := store.Channel{ID: "ch-al", RepoPath: symlinkA, LocalWorktreeEnabled: true}
	chB := store.Channel{ID: "ch-b", RepoPath: srcB, LocalWorktreeEnabled: true}

	// Thread 1 on srcA -> snapshot S1.
	prep1, err := mgr.Prepare(ctx, "th-1", chA)
	if err != nil {
		t.Fatalf("prepare th-1: %v", err)
	}
	// Make local uncommitted edit in th-1.
	mustWriteFile(t, filepath.Join(prep1.WorkspacePath, "a.txt"), "agent-dirty\n", 0o644)

	// Unchanged source reuses exact same snapshot commit SHA via symlink path.
	prep1Link, err := mgr.Prepare(ctx, "th-1-same-snap", chALink)
	if err != nil {
		t.Fatalf("prepare th-1-same-snap: %v", err)
	}
	if prep1Link.BaseRef != prep1.BaseRef {
		t.Fatalf("expected unchanged snapshot commit reuse: %s != %s", prep1Link.BaseRef, prep1.BaseRef)
	}
	common1, _ := repoCommonDir(ctx, prep1.WorkspacePath)
	common1Link, _ := repoCommonDir(ctx, prep1Link.WorkspacePath)
	if !sameGitDir(common1, common1Link) {
		t.Fatalf("expected canonical source symlink to share bare repo: %s != %s", common1, common1Link)
	}

	// Different source directory uses separate bare repo.
	prepB, err := mgr.Prepare(ctx, "th-b", chB)
	if err != nil {
		t.Fatalf("prepare th-b: %v", err)
	}
	commonB, _ := repoCommonDir(ctx, prepB.WorkspacePath)
	if sameGitDir(common1, commonB) {
		t.Fatalf("expected different source dirs to use distinct bare repos")
	}

	// Update source directory -> Thread 2 gets new snapshot S2, while idempotent Prepare for Thread 1 preserves S1 and dirty edit.
	mustWriteFile(t, filepath.Join(srcA, "a.txt"), "v2\n", 0o644)
	mustWriteFile(t, filepath.Join(srcA, "c.txt"), "new-in-v2\n", 0o644)

	prep2, err := mgr.Prepare(ctx, "th-2", chA)
	if err != nil {
		t.Fatalf("prepare th-2: %v", err)
	}
	if prep2.BaseRef == prep1.BaseRef {
		t.Fatalf("expected new snapshot commit for updated source")
	}
	if data, err := os.ReadFile(filepath.Join(prep2.WorkspacePath, "c.txt")); err != nil || string(data) != "new-in-v2\n" {
		t.Fatalf("expected c.txt in th-2 snapshot, got %q err=%v", data, err)
	}

	// Re-prepare Thread 1: idempotent, preserves edit and pinned BaseRef S1.
	prep1Again, err := mgr.Prepare(ctx, "th-1", chA)
	if err != nil {
		t.Fatalf("re-prepare th-1: %v", err)
	}
	if prep1Again.BaseRef != prep1.BaseRef {
		t.Fatalf("expected th-1 BaseRef pinned to %s, got %s", prep1.BaseRef, prep1Again.BaseRef)
	}
	if data, err := os.ReadFile(filepath.Join(prep1.WorkspacePath, "a.txt")); err != nil || string(data) != "agent-dirty\n" {
		t.Fatalf("expected th-1 dirty edit preserved, got %q err=%v", data, err)
	}

	// Concurrent prepare for multiple new threads and repeated same thread.
	var wg sync.WaitGroup
	errs := make(chan error, 12)
	for i := 0; i < 6; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			targetCh := chA
			if i%2 == 1 {
				targetCh = chALink
			}
			_, err := mgr.Prepare(ctx, fmt.Sprintf("th-conc-%d", i), targetCh)
			if err != nil {
				errs <- err
			}
		}()
	}
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := mgr.Prepare(ctx, "th-1", chA)
			if err != nil {
				errs <- err
				return
			}
			if res.BaseRef != prep1.BaseRef {
				errs <- fmt.Errorf("concurrent reuse BaseRef drifted: %s != %s", res.BaseRef, prep1.BaseRef)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent prepare error: %v", err)
	}
}

func TestLocalSnapshotEmptyDirAndDAG(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)
	emptySrc := t.TempDir()

	prep, err := mgr.Prepare(ctx, "th-empty-dag", store.Channel{ID: "ch-ed", RepoPath: emptySrc, LocalWorktreeEnabled: true})
	if err != nil {
		t.Fatalf("prepare empty dir snapshot: %v", err)
	}

	tw, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: prep.WorkspacePath,
		GraphID:  "g-local-1",
		TaskID:   "t-1",
		BaseSHA:  prep.BaseRef,
	})
	if err != nil {
		t.Fatalf("PrepareTaskWorktree on local snapshot: %v", err)
	}
	mustWriteFile(t, filepath.Join(tw.Path, "dag-out.txt"), "from dag task\n", 0o644)
	sha, err := mgr.CommitTaskWorktree(ctx, *tw, "dag task 1")
	if err != nil {
		t.Fatalf("CommitTaskWorktree: %v", err)
	}
	if _, err := mgr.ReleaseTaskWorktree(ctx, *tw); err != nil {
		t.Fatalf("ReleaseTaskWorktree: %v", err)
	}

	intRes, err := mgr.IntegrateTaskGraph(ctx, IntegrationRequest{
		ParentWS:      prep.WorkspacePath,
		GraphID:       "g-local-1",
		BaseSHA:       prep.BaseRef,
		Branches:      []string{tw.Branch},
		ExpectedHeads: map[string]string{tw.Branch: sha},
	})
	if err != nil || intRes.Status != "integrated" {
		t.Fatalf("IntegrateTaskGraph failed: res=%+v err=%v", intRes, err)
	}
	if err := mgr.UpdateParentWorkspace(ctx, prep.WorkspacePath, prep.BaseRef, intRes.HEAD); err != nil {
		t.Fatalf("UpdateParentWorkspace: %v", err)
	}
	_ = mgr.ReleaseIntegrationWorktree(ctx, intRes)

	if b, err := os.ReadFile(filepath.Join(prep.WorkspacePath, "dag-out.txt")); err != nil || string(b) != "from dag task\n" {
		t.Fatalf("expected dag-out.txt integrated into thread worktree, got %q err=%v", b, err)
	}
}

func TestLocalSnapshotApplyPreviewConfirmConflictAndRollback(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)
	src := t.TempDir()

	mustWriteFile(t, filepath.Join(src, "mod.txt"), "orig\n", 0o600)
	if err := os.Chmod(filepath.Join(src, "mod.txt"), 0o600); err != nil {
		t.Fatalf("chmod mod.txt: %v", err)
	}
	mustWriteFile(t, filepath.Join(src, "del.txt"), "bye\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "untouched.txt"), "stay\n", 0o644)

	prep, err := mgr.Prepare(ctx, "th-apply", store.Channel{ID: "ch-ap", RepoPath: src, LocalWorktreeEnabled: true})
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}

	// Non-snapshot workspace must fail.
	gitRepo := initTestRepo(t)
	if _, err := mgr.PreviewApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: gitRepo}); !errors.Is(err, ErrNotLocalSnapshotWorkspace) {
		t.Fatalf("expected ErrNotLocalSnapshotWorkspace, got %v", err)
	}

	// Dirty worktree must be flagged conflict.
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "mod.txt"), "updated\n", 0o644)
	dirtyPrev, err := mgr.PreviewApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef})
	if err != nil || !dirtyPrev.Dirty || dirtyPrev.Status != "conflict" {
		t.Fatalf("expected dirty conflict preview, got %+v err=%v", dirtyPrev, err)
	}

	// Commit add, modify, delete.
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "added", "new.sh"), "#!/bin/sh\necho ok\n", 0o755)
	if err := os.Remove(filepath.Join(prep.WorkspacePath, "del.txt")); err != nil {
		t.Fatalf("remove del.txt: %v", err)
	}
	if _, err := runGit(ctx, prep.WorkspacePath, "add", "-A"); err != nil {
		t.Fatalf("git add: %v", err)
	}
	if _, err := runGit(ctx, prep.WorkspacePath, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "changes"); err != nil {
		t.Fatalf("git commit: %v", err)
	}

	// Apply without confirm must fail.
	if _, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef, Confirm: false}); !errors.Is(err, ErrApplyConfirmRequired) {
		t.Fatalf("expected ErrApplyConfirmRequired, got %v", err)
	}

	// Preview must be read-only and report 3 changes.
	prev, err := mgr.PreviewApplyLocalChanges(ctx, ApplyLocalChangesRequest{WorkspacePath: prep.WorkspacePath, BaseRef: prep.BaseRef})
	if err != nil || prev.Status != "preview" || len(prev.Changes) != 3 || prev.PlanID == "" {
		t.Fatalf("unexpected preview: %+v err=%v", prev, err)
	}
	if b, _ := os.ReadFile(filepath.Join(src, "mod.txt")); string(b) != "orig\n" {
		t.Fatalf("preview modified source dir!")
	}

	// Stale ExpectedPlanID must fail safely.
	stale, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{
		WorkspacePath:  prep.WorkspacePath,
		BaseRef:        prep.BaseRef,
		Confirm:        true,
		ExpectedPlanID: "stale-plan",
	})
	if err != nil || stale.Status != "conflict" {
		t.Fatalf("expected stale plan conflict, got %+v err=%v", stale, err)
	}

	// Rollback test: inject failure on 3rd file write (mod.txt after added/new.sh and del.txt).
	writeCount := 0
	mgr.beforeApplyWrite = func(rel string) error {
		writeCount++
		if writeCount == 3 {
			return errors.New("simulated disk failure")
		}
		return nil
	}
	rbRes, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{
		WorkspacePath:  prep.WorkspacePath,
		BaseRef:        prep.BaseRef,
		Confirm:        true,
		ExpectedPlanID: prev.PlanID,
	})
	mgr.beforeApplyWrite = nil
	if err != nil || rbRes.Status != "failed" || rbRes.BackupDir != "" {
		t.Fatalf("expected clean rollback failure result, got %+v err=%v", rbRes, err)
	}
	if b, err := os.ReadFile(filepath.Join(src, "mod.txt")); err != nil || string(b) != "orig\n" {
		t.Fatalf("mod.txt not preserved after rollback: %q err=%v", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(src, "del.txt")); err != nil || string(b) != "bye\n" {
		t.Fatalf("del.txt not restored after rollback: %q err=%v", b, err)
	}
	if _, err := os.Stat(filepath.Join(src, "added")); !os.IsNotExist(err) {
		t.Fatalf("created dir added/ should be removed on rollback")
	}

	// External conflict: edit mod.txt in source -> must refuse overwrite!
	mustWriteFile(t, filepath.Join(src, "mod.txt"), "external-edit\n", 0o600)
	confRes, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{
		WorkspacePath: prep.WorkspacePath,
		BaseRef:       prep.BaseRef,
		Confirm:       true,
	})
	if err != nil || confRes.Status != "conflict" || len(confRes.Conflicts) != 1 || confRes.Conflicts[0].Path != "mod.txt" {
		t.Fatalf("expected conflict on mod.txt, got %+v err=%v", confRes, err)
	}
	if b, _ := os.ReadFile(filepath.Join(src, "mod.txt")); string(b) != "external-edit\n" {
		t.Fatalf("external edit was overwritten!")
	}

	// Revert external edit (preserving 0600) and apply cleanly!
	mustWriteFile(t, filepath.Join(src, "mod.txt"), "orig\n", 0o600)
	if err := os.Chmod(filepath.Join(src, "mod.txt"), 0o600); err != nil {
		t.Fatalf("chmod mod.txt: %v", err)
	}
	applied, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{
		WorkspacePath:  prep.WorkspacePath,
		BaseRef:        prep.BaseRef,
		Confirm:        true,
		ExpectedPlanID: prev.PlanID,
	})
	if err != nil || applied.Status != "applied" || applied.AppliedCount != 3 {
		t.Fatalf("expected applied success, got %+v err=%v", applied, err)
	}
	if b, err := os.ReadFile(filepath.Join(src, "mod.txt")); err != nil || string(b) != "updated\n" {
		t.Fatalf("mod.txt not updated: %q err=%v", b, err)
	}
	if info, err := os.Stat(filepath.Join(src, "mod.txt")); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("mod.txt lost 0600 permission: %v err=%v", info, err)
	}
	if info, err := os.Stat(filepath.Join(src, "added", "new.sh")); err != nil || info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("added/new.sh missing or lost exec bit: %v err=%v", info, err)
	}
	if _, err := os.Stat(filepath.Join(src, "del.txt")); !os.IsNotExist(err) {
		t.Fatalf("del.txt should be deleted")
	}
	if b, err := os.ReadFile(filepath.Join(src, "untouched.txt")); err != nil || string(b) != "stay\n" {
		t.Fatalf("untouched.txt changed: %q err=%v", b, err)
	}

	// Double-apply must report conflict (source already moved past baseRef).
	again, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{
		WorkspacePath: prep.WorkspacePath,
		BaseRef:       prep.BaseRef,
		Confirm:       true,
	})
	if err != nil || again.Status != "conflict" {
		t.Fatalf("expected conflict on double-apply, got %+v err=%v", again, err)
	}
}

func TestLocalSnapshotApplyRejectsSymlinksAndExcludedPaths(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)
	src := t.TempDir()
	outside := t.TempDir()
	outsideFile := filepath.Join(outside, "victim.txt")
	mustWriteFile(t, outsideFile, "do-not-touch\n", 0o644)
	mustWriteFile(t, filepath.Join(src, "normal.txt"), "v1\n", 0o644)

	prep, err := mgr.Prepare(ctx, "th-sym", store.Channel{ID: "ch-sym", RepoPath: src, LocalWorktreeEnabled: true})
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}

	// 1. Committed symlink in thread branch + force-added .env + change inside symlinked ancestor.
	if err := os.Symlink(outsideFile, filepath.Join(prep.WorkspacePath, "evil-link")); err != nil {
		t.Fatalf("symlink in wt: %v", err)
	}
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, ".env"), "BAD=1\n", 0o644)
	mustWriteFile(t, filepath.Join(prep.WorkspacePath, "sub", "target.txt"), "x\n", 0o644)
	if _, err := runGit(ctx, prep.WorkspacePath, "add", "-f", "evil-link", ".env", "sub/target.txt"); err != nil {
		t.Fatalf("git add -f: %v", err)
	}
	if _, err := runGit(ctx, prep.WorkspacePath, "-c", "user.name=t", "-c", "user.email=t@t", "commit", "-m", "unsafe changes"); err != nil {
		t.Fatalf("git commit: %v", err)
	}
	// Replace src/sub with symlink to outside.
	if err := os.Symlink(outside, filepath.Join(src, "sub")); err != nil {
		t.Fatalf("symlink src/sub: %v", err)
	}

	res, err := mgr.ApplyLocalChanges(ctx, ApplyLocalChangesRequest{
		WorkspacePath: prep.WorkspacePath,
		BaseRef:       prep.BaseRef,
		Confirm:       true,
	})
	if err != nil || res.Status != "conflict" || len(res.Conflicts) != 3 {
		t.Fatalf("expected all 3 unsafe paths conflicted, got %+v err=%v", res, err)
	}
	if b, _ := os.ReadFile(outsideFile); string(b) != "do-not-touch\n" {
		t.Fatalf("outside victim file was modified!")
	}
	if _, err := os.Stat(filepath.Join(outside, "target.txt")); !os.IsNotExist(err) {
		t.Fatalf("wrote through symlinked ancestor directory!")
	}
}
