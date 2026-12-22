package workspace

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// CommandResult is the outcome of one verification command execution on a
// node. OutputTail holds the sanitized tail of combined stdout+stderr.
type CommandResult struct {
	ExitCode   int    `json:"exit_code"`
	TimedOut   bool   `json:"timed_out"`
	DurationMs int64  `json:"duration_ms"`
	OutputTail string `json:"output_tail"`
}

// maxCommandOutput bounds the retained output tail per verification run.
const maxCommandOutput = 64 * 1024

// tailBuffer keeps only the last maxBytes of written data so verbose commands
// cannot exhaust memory; the head is discarded as it streams.
type tailBuffer struct {
	mu        sync.Mutex
	buf       []byte
	limit     int
	truncated bool
}

func newTailBuffer(limit int) *tailBuffer {
	return &tailBuffer{limit: limit}
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.buf = append(t.buf, p...)
	if len(t.buf) > t.limit {
		t.buf = append([]byte(nil), t.buf[len(t.buf)-t.limit:]...)
		t.truncated = true
	}
	return len(p), nil
}

func (t *tailBuffer) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return string(t.buf)
}

func (t *tailBuffer) Truncated() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.truncated
}

// RunCommand executes a shell command inside wsPath on this machine with a
// hard timeout and process-group cleanup. It is used by the workflow runner
// for channel-configured verification tasks; the command string itself is
// trusted admin configuration, never agent output.
func RunCommand(ctx context.Context, wsPath, command string, timeoutSec int) (CommandResult, error) {
	command = strings.TrimSpace(command)
	if command == "" {
		return CommandResult{}, fmt.Errorf("empty command")
	}
	if timeoutSec <= 0 {
		timeoutSec = DefaultVerifyTimeoutSec
	}
	if timeoutSec > 3600 {
		timeoutSec = 3600
	}

	runCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutSec)*time.Second)
	defer cancel()

	cmd := exec.CommandContext(runCtx, "sh", "-c", command)
	cmd.Dir = wsPath
	setProcGroup(cmd)
	out := newTailBuffer(maxCommandOutput)
	cmd.Stdout = out
	cmd.Stderr = out

	start := time.Now()
	if err := cmd.Start(); err != nil {
		return CommandResult{}, fmt.Errorf("start command: %w", err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()

	var res CommandResult
	select {
	case err := <-done:
		res.DurationMs = time.Since(start).Milliseconds()
		res.OutputTail = out.String()
		if err == nil {
			res.ExitCode = 0
			return res, nil
		}
		if exitErr, ok := err.(*exec.ExitError); ok {
			res.ExitCode = exitErr.ExitCode()
			return res, nil
		}
		return res, fmt.Errorf("command failed: %w", err)
	case <-runCtx.Done():
		killProcGroup(cmd.Process.Pid)
		<-done
		res.DurationMs = time.Since(start).Milliseconds()
		res.OutputTail = out.String()
		if ctx.Err() != nil {
			// Parent context cancelled (shutdown/thread stop), not our timeout.
			return res, ctx.Err()
		}
		res.TimedOut = true
		res.ExitCode = -1
		return res, nil
	}
}

// DefaultVerifyTimeoutSec mirrors store.DefaultVerifyTimeoutSec without
// importing store (workspace is a lower layer).
const DefaultVerifyTimeoutSec = 300

// WorkspaceVersion returns a content-addressed fingerprint of the working
// tree state: the git tree hash of HEAD plus all tracked modifications,
// staged/unstaged changes and untracked (non-ignored) files. It is computed
// through a temporary index so the real index and working tree are untouched.
// Two different working states never share a version; identical states do,
// which is what makes verification-result dedup safe.
func WorkspaceVersion(ctx context.Context, wsPath string) (string, error) {
	if _, err := runGit(ctx, wsPath, "rev-parse", "--is-inside-work-tree"); err != nil {
		return "", fmt.Errorf("not a git work tree: %w", err)
	}

	tmpDir, err := os.MkdirTemp("", "cordloom-verify-idx-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmpDir)
	indexFile := filepath.Join(tmpDir, "index")

	run := func(args ...string) (string, error) {
		cmd := exec.CommandContext(ctx, "git", args...)
		cmd.Dir = wsPath
		cmd.Env = append(os.Environ(), "GIT_INDEX_FILE="+indexFile)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			return "", fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
		}
		return stdout.String(), nil
	}

	// Seed the temp index from HEAD (empty tree when HEAD is unborn), then
	// stage the entire working state — tracked changes and untracked files —
	// and hash the resulting tree. .gitignore rules still apply, so build
	// artifacts and other ignored files do not invalidate the version.
	if _, err := run("read-tree", "HEAD"); err != nil {
		if _, err2 := run("read-tree", "--empty"); err2 != nil {
			return "", err
		}
	}
	if _, err := run("add", "-A"); err != nil {
		return "", err
	}
	tree, err := run("write-tree")
	if err != nil {
		return "", err
	}
	return "tree:" + strings.TrimSpace(tree), nil
}
