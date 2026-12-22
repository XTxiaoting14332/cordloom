package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"cordloom/internal/store"
)

func setupPushTransportFixture(t *testing.T, threadID string) (bareDir string, prep PrepareResult, sha1 string) {
	t.Helper()
	// Isolate tests from any ambient core.hooksPath (e.g. co-author hooks
	// injected into the process environment).
	emptyHooks := filepath.Join(t.TempDir(), "empty-hooks")
	if err := os.MkdirAll(emptyHooks, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "core.hooksPath")
	t.Setenv("GIT_CONFIG_VALUE_0", emptyHooks)

	ctx := context.Background()
	root := t.TempDir()
	bareDir = filepath.Join(root, "remote.git")
	repoDir := filepath.Join(root, "seed")
	wsRoot := filepath.Join(root, "ws")

	if _, err := runGit(ctx, "", "init", "--bare", bareDir); err != nil {
		t.Fatalf("init bare: %v", err)
	}
	if _, err := runGit(ctx, "", "init", repoDir); err != nil {
		t.Fatalf("init seed: %v", err)
	}
	if _, err := runGit(ctx, repoDir, "config", "user.name", "Test"); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, repoDir, "config", "user.email", "test@example.com"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repoDir, "README.md"), []byte("init\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, repoDir, "add", "README.md"); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, repoDir, "commit", "-m", "init"); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, repoDir, "remote", "add", "origin", bareDir); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, repoDir, "push", "-u", "origin", "HEAD:refs/heads/main"); err != nil {
		t.Fatal(err)
	}

	mgr := NewManager(wsRoot)
	var err error
	prep, err = mgr.Prepare(ctx, threadID, store.Channel{ID: "ch-push", RepoPath: repoDir})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Cleanup(ctx, prep.WorkspacePath, prep.WorkspaceType) })

	sha1 = commitFileInWS(t, prep.WorkspacePath, "work.txt", "v1\n", "commit v1")
	return bareDir, prep, sha1
}

func commitFileInWS(t *testing.T, wsPath, name, content, msg string) string {
	t.Helper()
	ctx := context.Background()
	if err := os.WriteFile(filepath.Join(wsPath, name), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, wsPath, "add", name); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, wsPath, "-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", msg); err != nil {
		t.Fatal(err)
	}
	out, err := runGit(ctx, wsPath, "rev-parse", "HEAD")
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(out)
}

func writePrePushHook(t *testing.T, _ string, body string) string {
	t.Helper()
	hooksDir := filepath.Join(t.TempDir(), "hooks")
	if err := os.MkdirAll(hooksDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "core.hooksPath")
	t.Setenv("GIT_CONFIG_VALUE_0", hooksDir)
	hookPath := filepath.Join(hooksDir, "pre-push")
	if err := os.WriteFile(hookPath, []byte("#!/bin/sh\n"+body+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	return hookPath
}

func TestQueryRemoteBranchDistinguishesAbsentMatchAndFailure(t *testing.T) {
	ctx := context.Background()
	bareDir, prep, sha1 := setupPushTransportFixture(t, "th-ls-remote")

	// 1. Branch does not exist on bare remote.
	st, err := QueryRemoteBranch(ctx, RemoteBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
	})
	if err != nil {
		t.Fatalf("expected nil error for absent branch, got %v", err)
	}
	if st.Exists || st.SHA != "" || st.TargetRef != "refs/heads/"+prep.BranchName {
		t.Fatalf("unexpected absent status: %+v", st)
	}

	// 2. Push commit and verify exact match via ls-remote.
	res, err := PushBranchChecked(ctx, PushBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
		ExpectedSHA:   sha1,
	})
	if err != nil {
		t.Fatalf("PushBranchChecked: %v", err)
	}
	if res.PushedSHA != sha1 || !res.TrackingConfigured {
		t.Fatalf("unexpected push result: %+v", res)
	}
	st, err = QueryRemoteBranch(ctx, RemoteBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
	})
	if err != nil {
		t.Fatalf("QueryRemoteBranch after push: %v", err)
	}
	if !st.Exists || st.SHA != sha1 {
		t.Fatalf("expected Exists=true SHA=%s, got %+v", sha1, st)
	}

	// 3. Delete branch on bare remote while leaving local refs/remotes/origin/<branch>
	// stale — QueryRemoteBranch MUST report absent, never stale local cache.
	if _, err := runGit(ctx, bareDir, "update-ref", "-d", "refs/heads/"+prep.BranchName); err != nil {
		t.Fatalf("delete remote ref: %v", err)
	}
	if localCache, err := runGit(ctx, prep.WorkspacePath, "rev-parse", "--verify", "refs/remotes/origin/"+prep.BranchName); err != nil || strings.TrimSpace(localCache) != sha1 {
		t.Fatalf("expected stale local cache %s, got %q err=%v", sha1, localCache, err)
	}
	st, err = QueryRemoteBranch(ctx, RemoteBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
	})
	if err != nil {
		t.Fatalf("QueryRemoteBranch after remote delete: %v", err)
	}
	if st.Exists || st.SHA != "" {
		t.Fatalf("expected absent branch despite stale local cache, got %+v", st)
	}

	// 4. Advance remote branch directly to a new SHA without fetching locally.
	// QueryRemoteBranch MUST return the real remote SHA (sha2), not stale sha1.
	sha2 := commitFileInWS(t, prep.WorkspacePath, "remote.txt", "v2\n", "commit v2")
	if _, err := runGit(ctx, prep.WorkspacePath, "push", "--no-verify", bareDir, sha2+":refs/heads/"+prep.BranchName); err != nil {
		t.Fatal(err)
	}
	// Force stale local remote-tracking ref back to sha1.
	if _, err := runGit(ctx, prep.WorkspacePath, "update-ref", "refs/remotes/origin/"+prep.BranchName, sha1); err != nil {
		t.Fatal(err)
	}
	st, err = QueryRemoteBranch(ctx, RemoteBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
	})
	if err != nil {
		t.Fatalf("QueryRemoteBranch after remote advance: %v", err)
	}
	if !st.Exists || st.SHA != sha2 {
		t.Fatalf("expected real remote SHA %s, got %+v", sha2, st)
	}

	// 5. Honoring remote.origin.pushurl over broken fetch URL.
	brokenDir := filepath.Join(t.TempDir(), "does-not-exist.git")
	if _, err := runGit(ctx, prep.WorkspacePath, "remote", "set-url", "origin", brokenDir); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, prep.WorkspacePath, "remote", "set-url", "--push", "origin", bareDir); err != nil {
		t.Fatal(err)
	}
	st, err = QueryRemoteBranch(ctx, RemoteBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
	})
	if err != nil || !st.Exists || st.SHA != sha2 {
		t.Fatalf("expected QueryRemoteBranch to use pushurl %s, got %+v err=%v", bareDir, st, err)
	}

	// 6. Broken push target returns ErrRemoteQueryFailed (NOT absent).
	if _, err := runGit(ctx, prep.WorkspacePath, "remote", "set-url", "--push", "origin", brokenDir); err != nil {
		t.Fatal(err)
	}
	if _, err := QueryRemoteBranch(ctx, RemoteBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
	}); !errors.Is(err, ErrRemoteQueryFailed) {
		t.Fatalf("expected ErrRemoteQueryFailed for broken remote, got %v", err)
	}

	// 7. Ambiguous multiple pushurls return ErrRemoteQueryFailed.
	if _, err := runGit(ctx, prep.WorkspacePath, "remote", "set-url", "--add", "--push", "origin", bareDir); err != nil {
		t.Fatal(err)
	}
	if _, err := QueryRemoteBranch(ctx, RemoteBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
	}); !errors.Is(err, ErrRemoteQueryFailed) {
		t.Fatalf("expected ErrRemoteQueryFailed for multiple pushurls, got %v", err)
	}

	// 8. Branch guards.
	for _, bad := range []string{"", "main", "agent-thread-", "agent-thread-a:b", "agent-thread-a..b", " agent-thread-x"} {
		if _, err := QueryRemoteBranch(ctx, RemoteBranchRequest{
			WorkspacePath: prep.WorkspacePath,
			BranchName:    bad,
		}); !errors.Is(err, ErrInvalidPushBranch) {
			t.Fatalf("branch %q: expected ErrInvalidPushBranch, got %v", bad, err)
		}
	}
}

func TestParseExactRemoteRefRejectsUnexpectedOutput(t *testing.T) {
	const shaA = "1111111111111111111111111111111111111111"
	const shaB = "2222222222222222222222222222222222222222"
	const target = "refs/heads/agent-thread-demo"

	if sha, found, err := parseExactRemoteRef(shaA+"\t"+target+"\n", target); err != nil || !found || sha != shaA {
		t.Fatalf("expected valid match, got sha=%q found=%v err=%v", sha, found, err)
	}
	if _, _, err := parseExactRemoteRef("garbage", target); err == nil {
		t.Fatal("expected error for malformed line")
	}
	if _, _, err := parseExactRemoteRef(shaA+"\trefs/heads/other\n", target); err == nil {
		t.Fatal("expected error for unexpected ref")
	}
	if _, _, err := parseExactRemoteRef("notasha\t"+target+"\n", target); err == nil {
		t.Fatal("expected error for invalid SHA")
	}
	if _, _, err := parseExactRemoteRef(shaA+"\t"+target+"\n"+shaB+"\t"+target+"\n", target); err == nil {
		t.Fatal("expected error for conflicting SHAs")
	}
}

func TestPushBranchCheckedBindingTrackingAndNoRetry(t *testing.T) {
	ctx := context.Background()
	bareDir, prep, sha1 := setupPushTransportFixture(t, "th-push-bind")

	countFile := filepath.Join(t.TempDir(), "hook-count")
	writePrePushHook(t, prep.WorkspacePath, fmt.Sprintf("echo x >> %q\ncat > /dev/null\n", countFile))

	countHooks := func() int {
		b, err := os.ReadFile(countFile)
		if err != nil {
			return 0
		}
		return strings.Count(string(b), "x")
	}

	// Reject empty/short expectedSHA before invoking git push.
	for _, badSHA := range []string{"", "HEAD", sha1[:12], "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz"} {
		if _, err := PushBranchChecked(ctx, PushBranchRequest{
			WorkspacePath: prep.WorkspacePath,
			BranchName:    prep.BranchName,
			ExpectedSHA:   badSHA,
		}); !errors.Is(err, ErrPushCommitMismatch) {
			t.Fatalf("expectedSHA=%q: expected ErrPushCommitMismatch, got %v", badSHA, err)
		}
	}

	// Advance local branch after approval -> pushing old sha1 MUST be rejected with no hook/push run.
	sha2 := commitFileInWS(t, prep.WorkspacePath, "second.txt", "v2\n", "commit v2")
	if _, err := PushBranchChecked(ctx, PushBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
		ExpectedSHA:   sha1,
	}); !errors.Is(err, ErrPushCommitMismatch) {
		t.Fatalf("expected ErrPushCommitMismatch after branch advanced, got %v", err)
	}
	if n := countHooks(); n != 0 {
		t.Fatalf("expected pre-push hook not invoked on mismatch, got %d", n)
	}
	st, err := QueryRemoteBranch(ctx, RemoteBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
	})
	if err != nil || st.Exists {
		t.Fatalf("expected remote branch still absent after mismatch, got %+v err=%v", st, err)
	}

	// Push matching expectedSHA -> succeeds once and configures upstream tracking (@{u}).
	res, err := PushBranchChecked(ctx, PushBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
		ExpectedSHA:   sha2,
	})
	if err != nil {
		t.Fatalf("PushBranchChecked sha2: %v", err)
	}
	if res.PushedSHA != sha2 || !res.TrackingConfigured {
		t.Fatalf("unexpected push result: %+v", res)
	}
	if n := countHooks(); n != 1 {
		t.Fatalf("expected exactly 1 push attempt, got %d", n)
	}
	upstream, err := runGit(ctx, prep.WorkspacePath, "rev-parse", "--verify", "@{u}")
	if err != nil || strings.TrimSpace(upstream) != sha2 {
		t.Fatalf("expected @{u} == %s, got %q err=%v", sha2, upstream, err)
	}
	diff, err := CollectDiffSummary(ctx, prep.WorkspacePath, prep.BaseRef)
	if err != nil {
		t.Fatalf("CollectDiffSummary: %v", err)
	}
	if diff.UpstreamSHA != sha2 || diff.HeadSHA != sha2 {
		t.Fatalf("expected HeadSHA==UpstreamSHA==%s, got head=%s upstream=%s", sha2, diff.HeadSHA, diff.UpstreamSHA)
	}

	// Diverge remote branch directly -> non-fast-forward MUST fail cleanly with NO second push.
	otherWS := filepath.Join(t.TempDir(), "other")
	if _, err := runGit(ctx, "", "clone", bareDir, otherWS); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(ctx, otherWS, "checkout", "-b", prep.BranchName, "origin/"+prep.BranchName); err != nil {
		t.Fatal(err)
	}
	shaRemote := commitFileInWS(t, otherWS, "conflict.txt", "remote\n", "remote diverge")
	if _, err := runGit(ctx, otherWS, "push", "--no-verify", "origin", prep.BranchName); err != nil {
		t.Fatal(err)
	}
	sha3 := commitFileInWS(t, prep.WorkspacePath, "local.txt", "local\n", "local diverge")
	beforeReject := countHooks()
	_, pushErr := PushBranchChecked(ctx, PushBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
		ExpectedSHA:   sha3,
	})
	if pushErr == nil {
		t.Fatal("expected non-fast-forward push to fail")
	}
	if errors.Is(pushErr, ErrPushOutcomeUnknown) {
		t.Fatalf("expected clean rejection (not ErrPushOutcomeUnknown), got %v", pushErr)
	}
	if n := countHooks(); n != beforeReject+1 {
		t.Fatalf("expected exactly 1 push attempt on rejection (no retry), got %d (before=%d)", n, beforeReject)
	}
	st, err = QueryRemoteBranch(ctx, RemoteBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
	})
	if err != nil || !st.Exists || st.SHA != shaRemote {
		t.Fatalf("expected remote untouched at %s, got %+v err=%v", shaRemote, st, err)
	}

	// Non-thread branch rejected.
	if _, err := PushBranchChecked(ctx, PushBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    "main",
		ExpectedSHA:   sha3,
	}); !errors.Is(err, ErrInvalidPushBranch) {
		t.Fatalf("expected ErrInvalidPushBranch for main, got %v", err)
	}
}

func TestPushBranchCheckedLocalSnapshotRejected(t *testing.T) {
	ctx := context.Background()
	srcDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(srcDir, "a.txt"), []byte("hello\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mgr := NewManager(t.TempDir())
	prep, err := mgr.Prepare(ctx, "th-snap-push", store.Channel{
		ID:                   "ch-snap",
		RepoPath:             srcDir,
		LocalWorktreeEnabled: true,
	})
	if err != nil {
		t.Fatalf("Prepare snapshot: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Cleanup(ctx, prep.WorkspacePath, prep.WorkspaceType) })

	sha := commitFileInWS(t, prep.WorkspacePath, "b.txt", "world\n", "snap commit")
	if _, err := QueryRemoteBranch(ctx, RemoteBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
	}); !errors.Is(err, ErrLocalSnapshotPushDisabled) {
		t.Fatalf("expected ErrLocalSnapshotPushDisabled for QueryRemoteBranch, got %v", err)
	}
	if _, err := PushBranchChecked(ctx, PushBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
		ExpectedSHA:   sha,
	}); !errors.Is(err, ErrLocalSnapshotPushDisabled) {
		t.Fatalf("expected ErrLocalSnapshotPushDisabled for PushBranchChecked, got %v", err)
	}
}

func TestPushBranchCheckedCancelAndTimeoutCleanup(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses POSIX sh pre-push hook and process groups")
	}
	_, prep, sha1 := setupPushTransportFixture(t, "th-push-cancel")

	// Pre-cancelled context must fail fast WITHOUT ErrPushOutcomeUnknown or running hook.
	hookCount := filepath.Join(t.TempDir(), "count")
	marker := filepath.Join(t.TempDir(), "started")
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	writePrePushHook(t, prep.WorkspacePath, fmt.Sprintf(`
echo x >> %q
sleep 60 &
child=$!
echo "$child" > %q
echo ready > %q
wait "$child"
`, hookCount, pidFile, marker))

	preCtx, preCancel := context.WithCancel(context.Background())
	preCancel()
	if _, err := PushBranchChecked(preCtx, PushBranchRequest{
		WorkspacePath: prep.WorkspacePath,
		BranchName:    prep.BranchName,
		ExpectedSHA:   sha1,
	}); !errors.Is(err, context.Canceled) || errors.Is(err, ErrPushOutcomeUnknown) {
		t.Fatalf("pre-cancelled push should return pure context.Canceled, got %v", err)
	}
	if _, err := os.Stat(hookCount); err == nil {
		t.Fatal("pre-push hook should not have run for pre-cancelled ctx")
	}

	// Subtest A: caller cancellation kills hook + background child holding pipes.
	t.Run("cancel kills process group", func(t *testing.T) {
		_ = os.Remove(marker)
		_ = os.Remove(pidFile)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, err := PushBranchChecked(ctx, PushBranchRequest{
				WorkspacePath: prep.WorkspacePath,
				BranchName:    prep.BranchName,
				ExpectedSHA:   sha1,
				TimeoutSec:    60,
			})
			done <- err
		}()
		waitForFile(t, marker)
		pid := readPIDFile(t, pidFile)
		start := time.Now()
		cancel()
		err := <-done
		elapsed := time.Since(start)
		if elapsed > 3*time.Second {
			t.Fatalf("cancel took too long (%s), err=%v", elapsed, err)
		}
		if !errors.Is(err, ErrPushOutcomeUnknown) || !errors.Is(err, context.Canceled) {
			t.Fatalf("expected ErrPushOutcomeUnknown + context.Canceled, got %v", err)
		}
		waitProcessGone(t, pid)
	})

	// Subtest B: worker-side timeout fallback kills hook + background child.
	t.Run("timeout kills process group", func(t *testing.T) {
		_ = os.Remove(marker)
		_ = os.Remove(pidFile)
		start := time.Now()
		_, err := PushBranchChecked(context.Background(), PushBranchRequest{
			WorkspacePath: prep.WorkspacePath,
			BranchName:    prep.BranchName,
			ExpectedSHA:   sha1,
			TimeoutSec:    1,
		})
		elapsed := time.Since(start)
		if elapsed > 4*time.Second {
			t.Fatalf("timeout took too long (%s), err=%v", elapsed, err)
		}
		if !errors.Is(err, ErrPushOutcomeUnknown) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected ErrPushOutcomeUnknown + context.DeadlineExceeded, got %v", err)
		}
		pid := readPIDFile(t, pidFile)
		waitProcessGone(t, pid)
	})

	// Subtest C: detached grandchild holding stdout/stderr still returns promptly via WaitDelay.
	t.Run("detached child bounded by wait delay", func(t *testing.T) {
		detachedMarker := filepath.Join(t.TempDir(), "detached-started")
		detachedPID := filepath.Join(t.TempDir(), "detached.pid")
		writePrePushHook(t, prep.WorkspacePath, fmt.Sprintf(`
setsid sleep 30 &
dpid=$!
echo "$dpid" > %q
echo ready > %q
wait "$dpid"
`, detachedPID, detachedMarker))

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, err := PushBranchChecked(ctx, PushBranchRequest{
				WorkspacePath: prep.WorkspacePath,
				BranchName:    prep.BranchName,
				ExpectedSHA:   sha1,
				TimeoutSec:    60,
			})
			done <- err
		}()
		waitForFile(t, detachedMarker)
		dpid := readPIDFile(t, detachedPID)
		t.Cleanup(func() { _ = syscall.Kill(dpid, syscall.SIGKILL) })

		start := time.Now()
		cancel()
		err := <-done
		elapsed := time.Since(start)
		if elapsed > 5*time.Second {
			t.Fatalf("detached pipe cancel hung for %s, err=%v", elapsed, err)
		}
		if !errors.Is(err, ErrPushOutcomeUnknown) || !errors.Is(err, context.Canceled) {
			t.Fatalf("expected ErrPushOutcomeUnknown + context.Canceled, got %v", err)
		}
	})
}

func TestQueryRemoteBranchCancel(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("uses POSIX sh GIT_SSH_COMMAND")
	}
	_, prep, _ := setupPushTransportFixture(t, "th-ref-cancel")

	marker := filepath.Join(t.TempDir(), "ssh-started")
	sshScript := filepath.Join(t.TempDir(), "fake-ssh.sh")
	// Ensure the fake ssh script exits promptly on SIGTERM/SIGKILL and check timing.
	if err := os.WriteFile(sshScript, []byte(fmt.Sprintf("#!/bin/sh\necho ready > %q\nsleep 60\n", marker)), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := runGit(context.Background(), prep.WorkspacePath, "remote", "set-url", "--push", "origin", "ssh://example.invalid/repo.git"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GIT_SSH_COMMAND", sshScript)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := QueryRemoteBranch(ctx, RemoteBranchRequest{
			WorkspacePath: prep.WorkspacePath,
			BranchName:    prep.BranchName,
			TimeoutSec:    60,
		})
		done <- err
	}()
	waitForFile(t, marker)
	start := time.Now()
	cancel()
	err := <-done
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("QueryRemoteBranch cancel took too long: %s", elapsed)
	}
	if !errors.Is(err, ErrRemoteQueryFailed) || !errors.Is(err, context.Canceled) {
		t.Fatalf("expected ErrRemoteQueryFailed + context.Canceled, got %v", err)
	}
}

func waitForFile(t *testing.T, path string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(path); err == nil && len(b) > 0 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", path)
}

func readPIDFile(t *testing.T, path string) int {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read pid file %s: %v", path, err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(b)))
	if err != nil {
		t.Fatalf("parse pid %q: %v", string(b), err)
	}
	return pid
}

func waitProcessGone(t *testing.T, pid int) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(pid, 0); err != nil {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	_ = syscall.Kill(pid, syscall.SIGKILL)
	t.Fatalf("process %d still alive after cancellation", pid)
}
