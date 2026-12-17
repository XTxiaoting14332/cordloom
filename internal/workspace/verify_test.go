package workspace

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func initGitRepo(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	run := func(args ...string) {
		t.Helper()
		cmd := execCommand(dir, args...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	run("init", "-b", "main")
	run("config", "user.email", "test@example.com")
	run("config", "user.name", "test")
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("one"), 0o644); err != nil {
		t.Fatal(err)
	}
	run("add", "-A")
	run("commit", "-m", "init")
	return dir
}

func execCommand(dir string, args ...string) *exec.Cmd {
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	return cmd
}

func TestWorkspaceVersion_StableAndSensitive(t *testing.T) {
	dir := initGitRepo(t)
	ctx := context.Background()

	v1, err := WorkspaceVersion(ctx, dir)
	if err != nil {
		t.Fatalf("WorkspaceVersion: %v", err)
	}
	if !strings.HasPrefix(v1, "tree:") {
		t.Fatalf("unexpected version %q", v1)
	}

	// Same state → same version.
	v2, err := WorkspaceVersion(ctx, dir)
	if err != nil || v2 != v1 {
		t.Fatalf("version not stable: %q vs %q (%v)", v1, v2, err)
	}

	// Tracked modification → different version.
	if err := os.WriteFile(filepath.Join(dir, "a.txt"), []byte("two"), 0o644); err != nil {
		t.Fatal(err)
	}
	v3, err := WorkspaceVersion(ctx, dir)
	if err != nil || v3 == v1 {
		t.Fatalf("modified file did not change version: %q", v3)
	}

	// Untracked file → different version.
	if err := os.WriteFile(filepath.Join(dir, "b.txt"), []byte("new"), 0o644); err != nil {
		t.Fatal(err)
	}
	v4, err := WorkspaceVersion(ctx, dir)
	if err != nil || v4 == v3 {
		t.Fatalf("untracked file did not change version: %q", v4)
	}

	// Untracked content change → different version.
	if err := os.WriteFile(filepath.Join(dir, "b.txt"), []byte("changed"), 0o644); err != nil {
		t.Fatal(err)
	}
	v5, err := WorkspaceVersion(ctx, dir)
	if err != nil || v5 == v4 {
		t.Fatalf("untracked content change did not change version")
	}

	// The real index must be untouched: status still shows the same dirty set.
	out, err := runGit(ctx, dir, "status", "--porcelain")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out, "a.txt") || !strings.Contains(out, "b.txt") {
		t.Fatalf("workspace status changed unexpectedly: %q", out)
	}
}

func TestWorkspaceVersion_IgnoresGitignored(t *testing.T) {
	dir := initGitRepo(t)
	if err := os.WriteFile(filepath.Join(dir, ".gitignore"), []byte("ignored/\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	v1, err := WorkspaceVersion(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "ignored"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ignored", "x.bin"), []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	v2, err := WorkspaceVersion(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	if v1 != v2 {
		t.Fatal("gitignored file changed the workspace version")
	}
}

func TestWorkspaceVersion_NotARepo(t *testing.T) {
	if _, err := WorkspaceVersion(context.Background(), t.TempDir()); err == nil {
		t.Fatal("expected error for non-git directory")
	}
}

func TestRunCommand_ExitCodeAndOutput(t *testing.T) {
	dir := t.TempDir()
	res, err := RunCommand(context.Background(), dir, "echo hello && exit 3", 30)
	if err != nil {
		t.Fatalf("RunCommand: %v", err)
	}
	if res.ExitCode != 3 {
		t.Fatalf("exit code = %d, want 3", res.ExitCode)
	}
	if !strings.Contains(res.OutputTail, "hello") {
		t.Fatalf("output missing: %q", res.OutputTail)
	}
	if res.TimedOut {
		t.Fatal("unexpected timeout")
	}
}

func TestRunCommand_TimeoutKillsProcess(t *testing.T) {
	dir := t.TempDir()
	start := time.Now()
	res, err := RunCommand(context.Background(), dir, "sleep 30", 1)
	if err != nil {
		t.Fatalf("RunCommand: %v", err)
	}
	if !res.TimedOut {
		t.Fatal("expected TimedOut")
	}
	if res.ExitCode != -1 {
		t.Fatalf("exit code = %d, want -1", res.ExitCode)
	}
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("timeout did not kill process promptly: %v", elapsed)
	}
}

func TestRunCommand_CtxCancel(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(200 * time.Millisecond)
		cancel()
	}()
	_, err := RunCommand(ctx, dir, "sleep 30", 60)
	if err == nil {
		t.Fatal("expected context.Canceled error")
	}
}

func TestRunCommand_TailBounded(t *testing.T) {
	dir := t.TempDir()
	res, err := RunCommand(context.Background(), dir, "seq 1 200000", 60)
	if err != nil {
		t.Fatalf("RunCommand: %v", err)
	}
	if len(res.OutputTail) > maxCommandOutput+64 {
		t.Fatalf("output tail not bounded: %d bytes", len(res.OutputTail))
	}
	if !strings.HasSuffix(strings.TrimSpace(res.OutputTail), "200000") {
		t.Fatalf("tail should end with last line, got %q", res.OutputTail[len(res.OutputTail)-40:])
	}
}
