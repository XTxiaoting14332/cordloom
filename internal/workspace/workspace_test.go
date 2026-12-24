package workspace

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
	"unicode/utf8"

	"cordloom/internal/activity"
	"cordloom/internal/store"
)

func initTestRepo(t testing.TB) string {
	t.Helper()
	dir := t.TempDir()
	cmds := [][]string{
		{"git", "init", "-b", "main"},
		{"git", "config", "user.email", "test@example.com"},
		{"git", "config", "user.name", "Test"},
	}
	for _, c := range cmds {
		cmd := exec.Command(c[0], c[1:]...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v failed: %v %s", c, err, out)
		}
	}
	if err := os.WriteFile(filepath.Join(dir, "README.md"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, c := range [][]string{{"git", "add", "."}, {"git", "commit", "-m", "init"}} {
		cmd := exec.Command(c[0], c[1:]...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v failed: %v %s", c, err, out)
		}
	}
	return dir
}

func TestValidatePathInWorkspace(t *testing.T) {
	root := t.TempDir()
	ws := filepath.Join(root, "ws")
	outside := filepath.Join(root, "outside")
	if err := os.MkdirAll(ws, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(outside, 0o755); err != nil {
		t.Fatal(err)
	}

	got, err := ValidatePathInWorkspace(ws, "newdir/sub/file.go")
	if err != nil {
		t.Fatalf("expected valid new nested path, got %v", err)
	}
	if !strings.HasSuffix(got, filepath.Join("ws", "newdir", "sub", "file.go")) {
		t.Fatalf("unexpected resolved path: %s", got)
	}

	if _, err := ValidatePathInWorkspace(ws, "../outside/secret.txt"); err == nil {
		t.Fatalf("expected traversal error")
	}

	symDir := filepath.Join(ws, "escape")
	if err := os.Symlink(outside, symDir); err != nil {
		t.Fatal(err)
	}
	if _, err := ValidatePathInWorkspace(ws, "escape/new.txt"); err == nil {
		t.Fatalf("expected symlink escape error")
	}
}

func TestGitWorktreeConcurrentAndInboxExclude(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)

	ch := store.Channel{ID: "ch-1", RepoPath: repo}
	var wg sync.WaitGroup
	errs := make(chan error, 3)
	for _, tid := range []string{"th-aaa", "th-bbb", "th-ccc"} {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			res, err := mgr.Prepare(ctx, id, ch)
			if err != nil {
				errs <- err
				return
			}
			if res.WorkspaceType != "worktree" || !strings.HasPrefix(res.BranchName, "agent-thread-") || res.BaseRef != "main" {
				errs <- os.ErrInvalid
				return
			}
			inboxAbs, _, err := InboxPath(res.WorkspacePath, "999", "../../evil name.png")
			if err != nil {
				errs <- err
				return
			}
			if err := os.WriteFile(inboxAbs, []byte("png"), 0o644); err != nil {
				errs <- err
				return
			}
			dirty, _, err := CheckDirty(ctx, res.WorkspacePath)
			if err != nil || dirty {
				errs <- os.ErrInvalid
				return
			}
			if err := mgr.Cleanup(ctx, res.WorkspacePath, res.WorkspaceType); err != nil {
				errs <- err
			}
		}(tid)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("concurrent worktree test failed: %v", err)
		}
	}
}

func TestBranchNamesDoNotCollideForSameTimestampPrefix(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	mgr := NewManager(t.TempDir())
	ch := store.Channel{ID: "ch-collision", RepoPath: repo}
	threadIDs := []string{"th-1797330341117568007", "th-1797330342117568007"}
	if threadIDs[0][:12] != threadIDs[1][:12] {
		t.Fatalf("test thread IDs must share the legacy 12-character prefix")
	}

	results := make([]PrepareResult, len(threadIDs))
	errs := make(chan error, len(threadIDs))
	var wg sync.WaitGroup
	for i, tid := range threadIDs {
		wg.Add(1)
		go func(i int, id string) {
			defer wg.Done()
			res, err := mgr.Prepare(ctx, id, ch)
			if err != nil {
				errs <- err
				return
			}
			results[i] = res
		}(i, tid)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("prepare colliding-prefix thread: %v", err)
		}
	}

	if results[0].BranchName == "" || results[0].BranchName == results[1].BranchName {
		t.Fatalf("expected distinct branch names, got %q and %q", results[0].BranchName, results[1].BranchName)
	}
	for _, res := range results {
		if _, err := runGit(ctx, repo, "rev-parse", "--verify", "refs/heads/"+res.BranchName); err != nil {
			t.Fatalf("expected branch %q to exist: %v", res.BranchName, err)
		}
		if err := mgr.Cleanup(ctx, res.WorkspacePath, res.WorkspaceType); err != nil {
			t.Fatalf("cleanup %q: %v", res.WorkspacePath, err)
		}
	}
}

func TestPrepareFailureRollbackAndRetry(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	root := t.TempDir()
	mgr := NewManager(root)
	threadID := "th-setup-fails"
	branchName := threadBranchName(threadID)
	wsPath := filepath.Join(root, threadID)

	if _, err := mgr.Prepare(ctx, threadID, store.Channel{
		ID: "ch-fail", RepoPath: repo, SetupCmd: "echo partial > marker; exit 1",
	}); err == nil {
		t.Fatalf("expected setup_cmd failure")
	}
	if _, err := os.Stat(wsPath); !os.IsNotExist(err) {
		t.Fatalf("expected failed workspace removed, stat err=%v", err)
	}
	if _, err := runGit(ctx, repo, "rev-parse", "--verify", "refs/heads/"+branchName); err == nil {
		t.Fatalf("expected failed branch %q removed", branchName)
	}

	res, err := mgr.Prepare(ctx, threadID, store.Channel{
		ID: "ch-fail", RepoPath: repo, SetupCmd: "echo ready > .setup-ok",
	})
	if err != nil {
		t.Fatalf("expected retry with same thread ID to succeed: %v", err)
	}
	if res.BranchName != branchName {
		t.Fatalf("expected retry branch %q, got %q", branchName, res.BranchName)
	}
	if err := mgr.Cleanup(ctx, res.WorkspacePath, res.WorkspaceType); err != nil {
		t.Fatal(err)
	}
}

func TestPrepareWorktreeAddFailurePreservesPreexistingBranch(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	root := t.TempDir()
	mgr := NewManager(root)
	threadID := "th-branch-conflict"
	branchName := threadBranchName(threadID)
	wsPath := filepath.Join(root, threadID)

	if _, err := runGit(ctx, repo, "branch", branchName, "main"); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(wsPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wsPath, "stale.txt"), []byte("stale\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Prepare(ctx, threadID, store.Channel{ID: "ch-conflict", RepoPath: repo}); err == nil {
		t.Fatalf("expected worktree add failure for preexisting branch")
	}
	// A non-empty directory that is not our managed worktree must never
	// be deleted — it may hold user or agent data.
	if data, err := os.ReadFile(filepath.Join(wsPath, "stale.txt")); err != nil || string(data) != "stale\n" {
		t.Fatalf("expected preexisting directory preserved, read err=%v", err)
	}
	if _, err := runGit(ctx, repo, "rev-parse", "--verify", "refs/heads/"+branchName); err != nil {
		t.Fatalf("expected preexisting branch %q preserved: %v", branchName, err)
	}
}

func TestCollectDiffIncludesCommittedStagedUnstagedAndUntracked(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	mgr := NewManager(t.TempDir())
	res, err := mgr.Prepare(ctx, "th-diff-mixed", store.Channel{ID: "ch-diff", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mgr.Cleanup(ctx, res.WorkspacePath, res.WorkspaceType) }()

	if err := os.WriteFile(filepath.Join(res.WorkspacePath, "README.md"), []byte("hello\nworld\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, c := range [][]string{{"git", "add", "README.md"}, {"git", "commit", "-m", "update readme"}} {
		cmd := exec.Command(c[0], c[1:]...)
		cmd.Dir = res.WorkspacePath
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v failed: %v %s", c, err, out)
		}
	}
	if err := os.WriteFile(filepath.Join(res.WorkspacePath, "README.md"), []byte("hello\nworld\nunstaged\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(res.WorkspacePath, "staged.txt"), []byte("staged content\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, res.WorkspacePath, "add", "staged.txt"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(res.WorkspacePath, "notes.txt"), []byte("untracked content\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	diff, err := CollectDiff(ctx, res.WorkspacePath, res.BaseRef, 64*1024)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"+world", "+unstaged", "+staged content", "+untracked content"} {
		if !strings.Contains(diff.Patch, want) {
			t.Fatalf("expected patch to contain %q, got:\n%s", want, diff.Patch)
		}
	}
	for _, want := range []string{"README.md", "staged.txt", "notes.txt"} {
		if !strings.Contains(diff.Stat, want) {
			t.Fatalf("expected stat to contain %q, got:\n%s", want, diff.Stat)
		}
	}
	if !strings.Contains(diff.Commits, "update readme") || !diff.Dirty {
		t.Fatalf("expected commit log and dirty state, got %+v", diff)
	}
	head, err := runGit(ctx, res.WorkspacePath, "rev-parse", "HEAD")
	if err != nil {
		t.Fatal(err)
	}
	if diff.HeadSHA != strings.TrimSpace(head) {
		t.Fatalf("expected head sha %q, got %q", strings.TrimSpace(head), diff.HeadSHA)
	}
}

func TestCollectDiffSummaryMatchesFullDiff(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	mgr := NewManager(t.TempDir())
	res, err := mgr.Prepare(ctx, "th-diff-summary", store.Channel{ID: "ch-ds", RepoPath: repo})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mgr.Cleanup(ctx, res.WorkspacePath, res.WorkspaceType) }()

	// Mixed state: committed, unstaged, staged, and two untracked files.
	if err := os.WriteFile(filepath.Join(res.WorkspacePath, "README.md"), []byte("hello\nworld\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, c := range [][]string{{"git", "add", "README.md"}, {"git", "commit", "-m", "update readme"}} {
		cmd := exec.Command(c[0], c[1:]...)
		cmd.Dir = res.WorkspacePath
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v failed: %v %s", c, err, out)
		}
	}
	if err := os.WriteFile(filepath.Join(res.WorkspacePath, "README.md"), []byte("hello\nworld\nunstaged\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(res.WorkspacePath, "staged.txt"), []byte("staged content\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, res.WorkspacePath, "add", "staged.txt"); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"notes-a.txt", "notes-b.txt"} {
		if err := os.WriteFile(filepath.Join(res.WorkspacePath, name), []byte("untracked "+name+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	full, err := CollectDiff(ctx, res.WorkspacePath, res.BaseRef, 64*1024)
	if err != nil {
		t.Fatal(err)
	}
	summary, err := CollectDiffSummary(ctx, res.WorkspacePath, res.BaseRef)
	if err != nil {
		t.Fatal(err)
	}
	if full.Patch == "" {
		t.Fatal("expected full diff to contain a patch for comparison")
	}
	if summary.Patch != "" || summary.LineCount != 0 || summary.Truncated {
		t.Fatalf("summary must not contain patch data: %+v", summary)
	}
	for _, pair := range [][2]string{
		{summary.Stat, full.Stat},
		{summary.Commits, full.Commits},
		{summary.DirtyStatus, full.DirtyStatus},
		{summary.HeadSHA, full.HeadSHA},
	} {
		if pair[0] != pair[1] {
			t.Fatalf("summary field mismatch:\nsummary=%q\nfull=%q", pair[0], pair[1])
		}
	}
	if summary.Dirty != full.Dirty {
		t.Fatalf("dirty mismatch: summary=%v full=%v", summary.Dirty, full.Dirty)
	}
	for _, want := range []string{"README.md", "staged.txt", "notes-a.txt", "notes-b.txt", "update readme"} {
		if !strings.Contains(summary.Stat+summary.Commits+summary.DirtyStatus, want) {
			t.Fatalf("expected summary to cover %q, got %+v", want, summary)
		}
	}
}

func benchmarkCollectDiff(b *testing.B, full bool) {
	ctx := context.Background()
	repo := initTestRepo(b)
	mgr := NewManager(b.TempDir())
	res, err := mgr.Prepare(ctx, "th-bench-diff", store.Channel{ID: "ch-bench", RepoPath: repo})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = mgr.Cleanup(ctx, res.WorkspacePath, res.WorkspaceType) }()

	// Uncommitted churn plus several untracked files so patch generation and
	// per-file no-index diffs are both measurably expensive.
	for i := 0; i < 8; i++ {
		name := "untracked-" + string(rune('a'+i)) + ".txt"
		if err := os.WriteFile(filepath.Join(res.WorkspacePath, name), []byte(strings.Repeat("line\n", 200)), 0o644); err != nil {
			b.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(res.WorkspacePath, "README.md"), []byte(strings.Repeat("changed\n", 100)), 0o644); err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		if full {
			_, err = CollectDiff(ctx, res.WorkspacePath, res.BaseRef, 64*1024)
		} else {
			_, err = CollectDiffSummary(ctx, res.WorkspacePath, res.BaseRef)
		}
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCollectDiff(b *testing.B)        { benchmarkCollectDiff(b, true) }
func BenchmarkCollectDiffSummary(b *testing.B) { benchmarkCollectDiff(b, false) }

func TestCollectDiffEmptyRepositoryIncludesUntracked(t *testing.T) {
	ctx := context.Background()
	repo := t.TempDir()
	cmd := exec.Command("git", "init", "-b", "main")
	cmd.Dir = repo
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git init failed: %v %s", err, out)
	}
	if err := os.WriteFile(filepath.Join(repo, "new.txt"), []byte("new content\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	diff, err := CollectDiff(ctx, repo, "", 64*1024)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(diff.Patch, "+new content") {
		t.Fatalf("expected untracked patch in empty repository, got:\n%s", diff.Patch)
	}
}

func TestCopyFilesSetupCmdAndCollectDiff(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	if err := os.WriteFile(filepath.Join(repo, ".env"), []byte("PORT=8080\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Invalid traversal in copy_files must fail
	mgr := NewManager(t.TempDir())
	if _, err := mgr.Prepare(ctx, "th-bad", store.Channel{
		ID: "ch-bad", RepoPath: repo, CopyFiles: "../etc/passwd",
	}); err == nil {
		t.Fatalf("expected traversal copy_files error")
	}

	res, err := mgr.Prepare(ctx, "th-ok", store.Channel{
		ID:        "ch-ok",
		RepoPath:  repo,
		CopyFiles: ".env,missing.env",
		SetupCmd:  "echo ready > .setup-ok",
	})
	if err != nil {
		t.Fatalf("prepare with copy_files+setup_cmd failed: %v", err)
	}
	if b, err := os.ReadFile(filepath.Join(res.WorkspacePath, ".env")); err != nil || string(b) != "PORT=8080\n" {
		t.Fatalf("expected .env copied, got %q err=%v", b, err)
	}
	if b, err := os.ReadFile(filepath.Join(res.WorkspacePath, ".setup-ok")); err != nil || strings.TrimSpace(string(b)) != "ready" {
		t.Fatalf("expected setup_cmd marker, got %q err=%v", b, err)
	}

	// Commit a change and verify CollectDiff
	if err := os.WriteFile(filepath.Join(res.WorkspacePath, "README.md"), []byte("hello\nworld\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, c := range [][]string{{"git", "add", "README.md"}, {"git", "commit", "-m", "update readme"}} {
		cmd := exec.Command(c[0], c[1:]...)
		cmd.Dir = res.WorkspacePath
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v failed: %v %s", c, err, out)
		}
	}
	diff, err := CollectDiff(ctx, res.WorkspacePath, res.BaseRef, 64*1024)
	if err != nil {
		t.Fatalf("CollectDiff failed: %v", err)
	}
	if !strings.Contains(diff.Commits, "update readme") || !strings.Contains(diff.Stat, "README.md") || !strings.Contains(diff.Patch, "+world") {
		t.Fatalf("unexpected diff summary: %+v", diff)
	}
}

func TestGitHubCompareURLAndChannelMemory(t *testing.T) {
	if got := GitHubCompareURL("https://github.com/acme/demo.git", "main", "agent-thread-1"); got != "https://github.com/acme/demo/compare/main...agent-thread-1" {
		t.Fatalf("unexpected https compare url: %s", got)
	}
	if got := GitHubCompareURL("git@github.com:acme/demo.git", "main", "agent-thread-1"); got != "https://github.com/acme/demo/compare/main...agent-thread-1" {
		t.Fatalf("unexpected ssh compare url: %s", got)
	}
	if got := GitHubCompareURL("https://gitlab.com/acme/demo.git", "main", "b"); got != "" {
		t.Fatalf("expected empty for non-github, got %s", got)
	}

	mgr := NewManager(t.TempDir())
	if err := mgr.AppendChannelMemory("ch-1", "first rule", 80); err != nil {
		t.Fatal(err)
	}
	if err := mgr.AppendChannelMemory("ch-1", "second much longer rule that trims the oldest entry", 80); err != nil {
		t.Fatal(err)
	}
	mem, err := mgr.ReadChannelMemory("ch-1", 4096)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(mem, "first rule") || !strings.Contains(mem, "second much longer rule") {
		t.Fatalf("expected oldest entry trimmed under 80 bytes, got %q", mem)
	}
}

func TestReadChannelMemoryUTF8Boundary(t *testing.T) {
	mgr := NewManager(t.TempDir())
	// Multi-byte content whose tail cut can land mid-rune must still read
	// back as valid UTF-8.
	content := strings.Repeat("汉字规则", 600) // 2400 runes, 7200 bytes > 4096
	if err := mgr.WriteChannelMemory("ch-1", content); err != nil {
		t.Fatal(err)
	}
	for _, max := range []int{4096, 100, 7, 1} {
		mem, err := mgr.ReadChannelMemory("ch-1", max)
		if err != nil {
			t.Fatal(err)
		}
		if !utf8.ValidString(mem) {
			t.Fatalf("maxBytes=%d produced invalid UTF-8: %q", max, mem)
		}
	}
}

func TestPushBranchGuard(t *testing.T) {
	ctx := context.Background()
	if err := PushBranch(ctx, t.TempDir(), "main"); err == nil {
		t.Fatalf("expected PushBranch to reject main")
	}
}

func TestDirectDirFallbackAndCleanupGuard(t *testing.T) {
	ctx := context.Background()
	wsRoot := t.TempDir()
	mgr := NewManager(wsRoot)

	// 1. Plain non-Git local directory falls back to "dir" mode and Cleanup never deletes it.
	plainDir := t.TempDir()
	marker := filepath.Join(plainDir, "keep.txt")
	if err := os.WriteFile(marker, []byte("precious"), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := mgr.Prepare(ctx, "th-plain", store.Channel{ID: "ch-plain", RepoPath: plainDir})
	if err != nil {
		t.Fatalf("expected plain dir fallback to succeed, got %v", err)
	}
	if res.WorkspaceType != "dir" || res.WorkspacePath != plainDir {
		t.Fatalf("unexpected prepare result: %+v", res)
	}
	if err := mgr.Cleanup(ctx, res.WorkspacePath, res.WorkspaceType); err != nil {
		t.Fatalf("cleanup dir failed: %v", err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("expected plain dir marker preserved after dir cleanup, got %v", err)
	}
	// Even if Cleanup is called with a non-"dir" type on an external path, boundary check must protect it.
	if err := mgr.Cleanup(ctx, plainDir, "empty"); err != nil {
		t.Fatalf("cleanup external path failed: %v", err)
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("expected external dir protected by root boundary guard, got %v", err)
	}

	// 2. Empty `git init` repo with 0 commits also falls back to "dir" mode cleanly.
	unbornGit := t.TempDir()
	cmd := exec.Command("git", "init", "-b", "main")
	cmd.Dir = unbornGit
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git init failed: %v %s", err, out)
	}
	res2, err := mgr.Prepare(ctx, "th-unborn", store.Channel{ID: "ch-unborn", RepoPath: unbornGit})
	if err != nil {
		t.Fatalf("expected unborn git repo fallback to succeed, got %v", err)
	}
	if res2.WorkspaceType != "dir" || res2.WorkspacePath != unbornGit {
		t.Fatalf("unexpected unborn git prepare result: %+v", res2)
	}

	// 3. InspectLocalPath covers worktree, dir (plain & unborn git), empty, and invalid.
	gitRepo := initTestRepo(t)
	if info := InspectLocalPath(ctx, gitRepo); info.Mode != "worktree" || info.BaseRef != "main" {
		t.Fatalf("expected worktree mode, got %+v", info)
	}
	if info := InspectLocalPath(ctx, plainDir); info.Mode != "dir" {
		t.Fatalf("expected dir mode for plain dir, got %+v", info)
	}
	if info := InspectLocalPath(ctx, unbornGit); info.Mode != "dir" {
		t.Fatalf("expected dir mode for unborn git repo, got %+v", info)
	}
	if info := InspectLocalPath(ctx, ""); info.Mode != "empty" {
		t.Fatalf("expected empty mode, got %+v", info)
	}
	if info := InspectLocalPath(ctx, filepath.Join(plainDir, "does-not-exist")); info.Mode != "invalid" {
		t.Fatalf("expected invalid mode for missing path, got %+v", info)
	}
	if info := InspectLocalPath(ctx, marker); info.Mode != "invalid" {
		t.Fatalf("expected invalid mode for file path, got %+v", info)
	}
}

// TestPrepareIdempotentConcurrentSameThread proves Prepare is safe to
// call repeatedly for the same thread — several DAG tasks scheduled to
// one node all funnel through exec.PrepareWorkspace. Concurrent callers
// must converge on the SAME managed worktree instead of racing
// `worktree add -b` into failures.
func TestPrepareIdempotentConcurrentSameThread(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	mgr := NewManager(t.TempDir())
	ch := store.Channel{ID: "ch-idem", RepoPath: repo}
	threadID := "th-idem"

	const callers = 4
	results := make([]PrepareResult, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i], errs[i] = mgr.Prepare(ctx, threadID, ch)
		}(i)
	}
	wg.Wait()
	for i := range results {
		if errs[i] != nil {
			t.Fatalf("caller %d: %v", i, errs[i])
		}
		if results[i].WorkspacePath != results[0].WorkspacePath ||
			results[i].BranchName != results[0].BranchName ||
			results[i].WorkspaceType != "worktree" {
			t.Fatalf("caller %d diverged: %+v vs %+v", i, results[i], results[0])
		}
	}

	// Dirty state must survive a re-prepare: reuse returns the existing
	// worktree and never wipes uncommitted work.
	dirty := filepath.Join(results[0].WorkspacePath, "agent-notes.txt")
	if err := os.WriteFile(dirty, []byte("in-progress\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	again, err := mgr.Prepare(ctx, threadID, ch)
	if err != nil {
		t.Fatalf("re-prepare: %v", err)
	}
	if again.WorkspacePath != results[0].WorkspacePath {
		t.Fatalf("re-prepare moved workspace: %q vs %q", again.WorkspacePath, results[0].WorkspacePath)
	}
	if data, err := os.ReadFile(dirty); err != nil || string(data) != "in-progress\n" {
		t.Fatalf("dirty file lost on re-prepare: %v", err)
	}
}

// TestPrepareRejectsForeignOccupiedPath proves a directory at the
// workspace path that is NOT this thread's managed worktree — valid,
// dirty, or of unknown origin — is never deleted or adopted.
func TestPrepareRejectsForeignOccupiedPath(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	root := t.TempDir()
	mgr := NewManager(root)
	threadID := "th-foreign"
	wsPath := filepath.Join(root, threadID)

	// Case 1: non-empty plain directory.
	if err := os.MkdirAll(wsPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wsPath, "keep.txt"), []byte("data\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Prepare(ctx, threadID, store.Channel{ID: "ch-f", RepoPath: repo}); err == nil {
		t.Fatal("expected refusal for foreign directory")
	}
	if data, err := os.ReadFile(filepath.Join(wsPath, "keep.txt")); err != nil || string(data) != "data\n" {
		t.Fatalf("foreign directory was modified: %v", err)
	}

	// Case 2: a worktree checked out on a DIFFERENT branch.
	if err := os.RemoveAll(wsPath); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(root, "other-wt")
	if _, err := runGit(ctx, repo, "worktree", "add", other, "-b", "other-branch", "main"); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(other, wsPath); err != nil {
		t.Fatal(err)
	}
	if _, err := mgr.Prepare(ctx, threadID, store.Channel{ID: "ch-f", RepoPath: repo}); err == nil {
		t.Fatal("expected refusal for foreign-branch worktree")
	}
	if _, err := runGit(ctx, wsPath, "rev-parse", "--abbrev-ref", "HEAD"); err != nil {
		t.Fatalf("foreign worktree damaged: %v", err)
	}
}

// TestPrepareDifferentReposSameThreadPath proves target-path
// serialization plus repo-ownership verification: two DIFFERENT repos
// preparing the same thread path must not race check-then-create into
// deleting each other's worktree — exactly one wins, the loser is
// refused, and the winner's worktree stays intact.
func TestPrepareDifferentReposSameThreadPath(t *testing.T) {
	ctx := context.Background()
	repoA := initTestRepo(t)
	repoB := initTestRepo(t)
	root := t.TempDir()
	mgr := NewManager(root)
	threadID := "th-shared-path"
	wsPath := filepath.Join(root, threadID)

	// Sequential first: repoA owns the path; repoB must be refused
	// because the existing worktree belongs to a different repository —
	// branch name alone is NOT proof of ownership.
	resA, err := mgr.Prepare(ctx, threadID, store.Channel{ID: "ch-a", RepoPath: repoA})
	if err != nil {
		t.Fatalf("repoA prepare: %v", err)
	}
	if _, err := mgr.Prepare(ctx, threadID, store.Channel{ID: "ch-b", RepoPath: repoB}); err == nil ||
		!strings.Contains(err.Error(), "different repository") {
		t.Fatalf("repoB prepare = %v, want different-repository refusal", err)
	}
	// repoA's worktree must be untouched.
	if common, err := runGit(ctx, wsPath, "rev-parse", "--git-common-dir"); err != nil ||
		!sameGitDir(strings.TrimSpace(common), filepath.Join(repoA, ".git")) {
		t.Fatalf("winner worktree damaged: common=%q err=%v", common, err)
	}
	if err := mgr.Cleanup(ctx, resA.WorkspacePath, resA.WorkspaceType); err != nil {
		t.Fatal(err)
	}

	// Concurrent: a FRESH thread id (fresh branch names, no leftover
	// branches from the sequential phase), both repos race — the path
	// lock serializes them and exactly one may win.
	threadID = "th-shared-path-2"
	wsPath = filepath.Join(root, threadID)
	type outcome struct {
		idx int
		res PrepareResult
		err error
	}
	out := make([]outcome, 2)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, repo := range []string{repoA, repoB} {
		wg.Add(1)
		go func(i int, repo string) {
			defer wg.Done()
			<-start
			res, err := mgr.Prepare(ctx, threadID, store.Channel{ID: fmt.Sprintf("ch-r%d", i), RepoPath: repo})
			out[i] = outcome{idx: i, res: res, err: err}
		}(i, repo)
	}
	close(start)
	wg.Wait()

	wins := 0
	for _, o := range out {
		if o.err == nil {
			wins++
			defer func(res PrepareResult) {
				_ = mgr.Cleanup(ctx, res.WorkspacePath, res.WorkspaceType)
			}(o.res)
		} else if !strings.Contains(o.err.Error(), "different repository") {
			t.Fatalf("loser error = %v, want different-repository refusal", o.err)
		}
	}
	if wins != 1 {
		t.Fatalf("concurrent prepares: %d successes, want exactly 1 (%+v)", wins, out)
	}
	// The surviving worktree belongs to the winning repo.
	winner := out[0]
	if out[1].err == nil {
		winner = out[1]
	}
	wantRepo := repoA
	if winner.idx == 1 {
		wantRepo = repoB
	}
	common, err := runGit(ctx, wsPath, "rev-parse", "--git-common-dir")
	if err != nil || !sameGitDir(strings.TrimSpace(common), filepath.Join(wantRepo, ".git")) {
		t.Fatalf("concurrent winner worktree belongs to wrong repo: common=%q err=%v", common, err)
	}
}

// Mutating workspace operations must register as in-flight business work
// for the update idle probe — including ops too fast for a 5s sample —
// while the activity clock is touched on entry and exit.
func TestManagerInFlightTracksMutatingOps(t *testing.T) {
	mgr := NewManager(t.TempDir())
	ctx := context.Background()

	if got := mgr.InFlight(); got != 0 {
		t.Fatalf("InFlight=%d want 0 on idle manager", got)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		// Empty workspace + slow setup hook keeps Prepare in flight long
		// enough to observe the counter deterministically.
		_, _ = mgr.Prepare(ctx, "th-slow", store.Channel{
			ID: "ch-slow", SetupCmd: "sleep 0.4",
		})
	}()

	deadline := time.Now().Add(3 * time.Second)
	for mgr.InFlight() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := mgr.InFlight(); got != 1 {
		t.Fatalf("InFlight=%d want 1 during Prepare", got)
	}
	<-done
	if got := mgr.InFlight(); got != 0 {
		t.Fatalf("InFlight=%d want 0 after Prepare", got)
	}
	if activity.Last().IsZero() || time.Since(activity.Last()) > 10*time.Second {
		t.Fatal("workspace mutation did not touch the activity clock")
	}
}

func TestCollectDiffPopulatesUpstreamSHAAfterPush(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	bare := filepath.Join(t.TempDir(), "remote.git")
	if _, err := runGit(ctx, "", "clone", "--bare", repo, bare); err != nil {
		t.Fatalf("clone bare: %v", err)
	}
	if _, err := runGit(ctx, repo, "remote", "add", "origin", bare); err != nil {
		t.Fatalf("remote add origin: %v", err)
	}

	mgr := NewManager(t.TempDir())
	prep, err := mgr.Prepare(ctx, "th-up", store.Channel{ID: "ch-up", RepoPath: repo})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Cleanup(ctx, prep.WorkspacePath, prep.WorkspaceType) })

	if err := os.WriteFile(filepath.Join(prep.WorkspacePath, "f.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, prep.WorkspacePath, "add", "f.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, prep.WorkspacePath, "commit", "-m", "add f"); err != nil {
		t.Fatal(err)
	}

	before, err := CollectDiff(ctx, prep.WorkspacePath, prep.BaseRef, 64*1024)
	if err != nil {
		t.Fatalf("CollectDiff before push: %v", err)
	}
	if before.HeadSHA == "" {
		t.Fatal("expected non-empty HeadSHA")
	}
	if before.UpstreamSHA != "" {
		t.Fatalf("expected empty UpstreamSHA before push, got %q", before.UpstreamSHA)
	}

	if err := PushBranch(ctx, prep.WorkspacePath, prep.BranchName); err != nil {
		t.Fatalf("PushBranch: %v", err)
	}

	after, err := CollectDiff(ctx, prep.WorkspacePath, prep.BaseRef, 64*1024)
	if err != nil {
		t.Fatalf("CollectDiff after push: %v", err)
	}
	if after.UpstreamSHA != after.HeadSHA {
		t.Fatalf("expected UpstreamSHA (%q) == HeadSHA (%q) after push", after.UpstreamSHA, after.HeadSHA)
	}
}

func TestCollectDiffUpstreamFallsBackToOriginBranch(t *testing.T) {
	ctx := context.Background()
	repo := initTestRepo(t)
	bare := filepath.Join(t.TempDir(), "remote.git")
	if _, err := runGit(ctx, "", "clone", "--bare", repo, bare); err != nil {
		t.Fatalf("clone bare: %v", err)
	}
	if _, err := runGit(ctx, repo, "remote", "add", "origin", bare); err != nil {
		t.Fatalf("remote add origin: %v", err)
	}

	mgr := NewManager(t.TempDir())
	prep, err := mgr.Prepare(ctx, "th-up-fallback", store.Channel{ID: "ch-up-fb", RepoPath: repo})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Cleanup(ctx, prep.WorkspacePath, prep.WorkspaceType) })

	if err := os.WriteFile(filepath.Join(prep.WorkspacePath, "f.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, prep.WorkspacePath, "add", "f.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, prep.WorkspacePath, "commit", "-m", "add f"); err != nil {
		t.Fatal(err)
	}
	sha, err := runGit(ctx, prep.WorkspacePath, "rev-parse", "HEAD")
	if err != nil {
		t.Fatal(err)
	}
	sha = strings.TrimSpace(sha)

	// Push without -u and fetch so refs/remotes/origin/<branch> exists while
	// @{u} remains unconfigured.
	if _, err := runGit(ctx, prep.WorkspacePath, "push", "origin", prep.BranchName); err != nil {
		t.Fatalf("push: %v", err)
	}
	if _, err := runGit(ctx, prep.WorkspacePath, "fetch", "origin"); err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if _, err := runGit(ctx, prep.WorkspacePath, "rev-parse", "--verify", "@{u}"); err == nil {
		t.Fatal("expected @{u} to be unconfigured after push without -u")
	}
	if _, err := runGit(ctx, prep.WorkspacePath, "rev-parse", "--verify", "refs/remotes/origin/"+prep.BranchName); err != nil {
		t.Fatalf("expected refs/remotes/origin/%s to exist: %v", prep.BranchName, err)
	}

	diff, err := CollectDiff(ctx, prep.WorkspacePath, prep.BaseRef, 64*1024)
	if err != nil {
		t.Fatalf("CollectDiff: %v", err)
	}
	if diff.UpstreamSHA != sha {
		t.Fatalf("expected UpstreamSHA fallback to origin/%s = %s, got %q", prep.BranchName, sha, diff.UpstreamSHA)
	}

	// Detached HEAD: no branch name, so no origin/<branch> fallback.
	if _, err := runGit(ctx, prep.WorkspacePath, "checkout", "--detach", "HEAD"); err != nil {
		t.Fatalf("detach: %v", err)
	}
	diff, err = CollectDiff(ctx, prep.WorkspacePath, prep.BaseRef, 64*1024)
	if err != nil {
		t.Fatalf("CollectDiff detached: %v", err)
	}
	if diff.UpstreamSHA != "" {
		t.Fatalf("expected empty UpstreamSHA on detached HEAD, got %q", diff.UpstreamSHA)
	}
}
