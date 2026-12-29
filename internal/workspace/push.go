package workspace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

const (
	// DefaultRemoteQueryTimeoutSec bounds remote ls-remote queries when the
	// caller does not specify a timeout (worker-side fallback).
	DefaultRemoteQueryTimeoutSec = 30
	// DefaultPushTimeoutSec bounds git push executions when the caller does
	// not specify a timeout (worker-side fallback).
	DefaultPushTimeoutSec = 120
	// MaxPushTimeoutSec is the hard upper bound for push and remote query
	// timeouts accepted from callers.
	MaxPushTimeoutSec = 600

	maxGitOutputBytes = 64 * 1024
	gitCmdWaitDelay   = 2 * time.Second
)

var (
	// ErrInvalidPushBranch indicates the branch name is not an allowed
	// agent-thread-* branch or is not a valid git ref name.
	ErrInvalidPushBranch = errors.New("invalid push branch")
	// ErrPushCommitMismatch indicates expected_sha is missing/invalid or the
	// local branch tip does not match expected_sha; no push was performed.
	ErrPushCommitMismatch = errors.New("branch commit does not match expected commit")
	// ErrRemoteQueryFailed indicates git ls-remote failed (network, auth,
	// timeout, cancellation, invalid remote, or unexpected output). It is
	// distinct from RemoteBranchStatus{Exists: false}, which returns nil error.
	ErrRemoteQueryFailed = errors.New("remote branch query failed")
	// ErrPushOutcomeUnknown indicates a git push may already have reached the
	// remote before cancellation, timeout, disconnect, or process kill.
	// Callers MUST NOT auto-retry a second push; query the remote branch first.
	ErrPushOutcomeUnknown = errors.New("git push outcome unknown; reconcile remote branch before retrying")
)

// RemoteBranchRequest asks a node to query the real remote ref
// refs/heads/<BranchName> on origin's push target via git ls-remote.
type RemoteBranchRequest struct {
	WorkspacePath string `json:"ws_path"`
	BranchName    string `json:"branch_name"`
	TimeoutSec    int    `json:"timeout_sec,omitempty"`
}

// RemoteBranchStatus reports the real remote state of refs/heads/<BranchName>.
// Exists == false with a nil error means the remote was reached and confirmed
// the branch does not exist; any failure to reach or parse the remote returns
// ErrRemoteQueryFailed instead.
type RemoteBranchStatus struct {
	BranchName string `json:"branch_name"`
	TargetRef  string `json:"target_ref"`
	Exists     bool   `json:"exists"`
	SHA        string `json:"sha,omitempty"`
	DurationMs int64  `json:"duration_ms,omitempty"`
}

// PushBranchRequest asks a node to push exactly ExpectedSHA to
// refs/heads/<BranchName> on origin with bounded execution and cleanup.
type PushBranchRequest struct {
	WorkspacePath string `json:"ws_path"`
	BranchName    string `json:"branch_name"`
	ExpectedSHA   string `json:"expected_sha"`
	TimeoutSec    int    `json:"timeout_sec,omitempty"`
}

// PushBranchResult describes a completed checked push.
type PushBranchResult struct {
	BranchName         string `json:"branch_name"`
	TargetRef          string `json:"target_ref"`
	PushedSHA          string `json:"pushed_sha"`
	TrackingConfigured bool   `json:"tracking_configured"`
	DurationMs         int64  `json:"duration_ms,omitempty"`
}

type boundedGitResult struct {
	stdout          string
	stderr          string
	stdoutTruncated bool
	exitCode        int
	timedOut        bool
	canceled        bool
	waitDelayHit    bool
	durationMs      int64
	err             error
}

func normalizePushTimeout(timeoutSec, defaultSec int) int {
	if timeoutSec <= 0 {
		return defaultSec
	}
	if timeoutSec > MaxPushTimeoutSec {
		return MaxPushTimeoutSec
	}
	return timeoutSec
}

func nonInteractiveGitEnv(base []string) []string {
	env := make([]string, 0, len(base)+2)
	for _, entry := range base {
		if strings.HasPrefix(entry, "GIT_TERMINAL_PROMPT=") || strings.HasPrefix(entry, "GCM_INTERACTIVE=") {
			continue
		}
		env = append(env, entry)
	}
	return append(env, "GIT_TERMINAL_PROMPT=0", "GCM_INTERACTIVE=never")
}

func isValidFullHexSHA(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func runBoundedGit(ctx context.Context, dir string, timeoutSec int, args ...string) boundedGitResult {
	if err := ctx.Err(); err != nil {
		return boundedGitResult{canceled: true, err: err}
	}
	runCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutSec)*time.Second)
	defer cancel()

	cmd := exec.CommandContext(runCtx, "git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Stdin = nil
	cmd.Env = nonInteractiveGitEnv(os.Environ())
	setProcGroup(cmd)
	cmd.Cancel = func() error {
		if cmd.Process != nil {
			killProcGroup(cmd.Process.Pid)
		}
		return nil
	}
	cmd.WaitDelay = gitCmdWaitDelay

	stdout := newTailBuffer(maxGitOutputBytes)
	stderr := newTailBuffer(maxGitOutputBytes)
	cmd.Stdout = stdout
	cmd.Stderr = stderr

	start := time.Now()
	err := cmd.Run()
	res := boundedGitResult{
		stdout:          stdout.String(),
		stderr:          stderr.String(),
		stdoutTruncated: stdout.Truncated(),
		durationMs:      time.Since(start).Milliseconds(),
		err:             err,
	}
	if err == nil {
		res.exitCode = 0
		return res
	}
	if ctx.Err() != nil {
		res.canceled = true
		res.exitCode = -1
		res.err = ctx.Err()
		return res
	}
	if runCtx.Err() == context.DeadlineExceeded {
		res.timedOut = true
		res.exitCode = -1
		res.err = context.DeadlineExceeded
		return res
	}
	if errors.Is(err, exec.ErrWaitDelay) {
		res.waitDelayHit = true
	}
	if exitErr, ok := err.(*exec.ExitError); ok {
		res.exitCode = exitErr.ExitCode()
	} else {
		res.exitCode = -1
	}
	return res
}

func validatePushBranch(ctx context.Context, branchName string) error {
	if branchName == "" || strings.TrimSpace(branchName) != branchName {
		return fmt.Errorf("%w: refusing empty or whitespace-padded branch %q", ErrInvalidPushBranch, branchName)
	}
	if !strings.HasPrefix(branchName, "agent-thread-") || branchName == "agent-thread-" {
		return fmt.Errorf("%w: refusing to push non-thread branch %q", ErrInvalidPushBranch, branchName)
	}
	if strings.ContainsAny(branchName, ":\x00\r\n\t ") {
		return fmt.Errorf("%w: refusing invalid branch %q", ErrInvalidPushBranch, branchName)
	}
	targetRef := "refs/heads/" + branchName
	res := runBoundedGit(ctx, "", DefaultRemoteQueryTimeoutSec, "check-ref-format", targetRef)
	if res.canceled {
		return res.err
	}
	if res.timedOut {
		return res.err
	}
	if res.err != nil {
		return fmt.Errorf("%w: %q is not a valid ref name", ErrInvalidPushBranch, branchName)
	}
	return nil
}

// resolveOriginPushTarget resolves the single effective push URL for origin
// (honoring remote.origin.pushurl and pushInsteadOf/insteadOf rewrites).
func resolveOriginPushTarget(ctx context.Context, wsPath string, timeoutSec int) (string, error) {
	res := runBoundedGit(ctx, wsPath, timeoutSec, "remote", "get-url", "--push", "--all", "origin")
	if res.canceled || res.timedOut {
		return "", res.err
	}
	if res.err != nil {
		return "", fmt.Errorf("resolve origin push url: %s", formatGitFailure(res))
	}
	if res.stdoutTruncated {
		return "", errors.New("resolve origin push url output truncated")
	}
	var urls []string
	for _, line := range strings.Split(res.stdout, "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" {
			urls = append(urls, trimmed)
		}
	}
	if len(urls) == 0 {
		return "", errors.New("origin has no push url")
	}
	if len(urls) > 1 {
		return "", fmt.Errorf("origin has %d push urls; ambiguous push target", len(urls))
	}
	return urls[0], nil
}

func formatGitFailure(res boundedGitResult) string {
	detail := strings.TrimSpace(res.stderr)
	if detail == "" {
		detail = strings.TrimSpace(res.stdout)
	}
	if detail == "" && res.err != nil {
		detail = res.err.Error()
	}
	if detail == "" {
		detail = fmt.Sprintf("exit %d", res.exitCode)
	}
	return detail
}

// QueryRemoteBranch queries the actual push target for refs/heads/<BranchName>
// using `git ls-remote --exit-code --refs`. It never reads local upstream
// tracking caches.
func QueryRemoteBranch(ctx context.Context, req RemoteBranchRequest) (RemoteBranchStatus, error) {
	if err := ctx.Err(); err != nil {
		return RemoteBranchStatus{}, err
	}
	if _, _, ok := detectLocalSnapshotRepo(ctx, req.WorkspacePath); ok {
		return RemoteBranchStatus{}, ErrLocalSnapshotPushDisabled
	}
	if err := validatePushBranch(ctx, req.BranchName); err != nil {
		return RemoteBranchStatus{}, err
	}

	timeoutSec := normalizePushTimeout(req.TimeoutSec, DefaultRemoteQueryTimeoutSec)
	targetRef := "refs/heads/" + req.BranchName

	targetURL, err := resolveOriginPushTarget(ctx, req.WorkspacePath, timeoutSec)
	if err != nil {
		return RemoteBranchStatus{}, fmt.Errorf("%w: %w", ErrRemoteQueryFailed, err)
	}

	res := runBoundedGit(ctx, req.WorkspacePath, timeoutSec, "ls-remote", "--exit-code", "--refs", "--", targetURL, targetRef)
	if res.canceled {
		return RemoteBranchStatus{}, fmt.Errorf("%w: %w", ErrRemoteQueryFailed, res.err)
	}
	if res.timedOut {
		return RemoteBranchStatus{}, fmt.Errorf("%w: timed out after %ds: %w", ErrRemoteQueryFailed, timeoutSec, context.DeadlineExceeded)
	}
	if res.err != nil {
		// git ls-remote --exit-code exits 2 with empty stdout strictly when
		// the remote responded and no matching ref exists.
		if res.exitCode == 2 && strings.TrimSpace(res.stdout) == "" {
			return RemoteBranchStatus{
				BranchName: req.BranchName,
				TargetRef:  targetRef,
				Exists:     false,
				DurationMs: res.durationMs,
			}, nil
		}
		return RemoteBranchStatus{}, fmt.Errorf("%w: git ls-remote failed (exit %d): %s", ErrRemoteQueryFailed, res.exitCode, formatGitFailure(res))
	}
	if res.stdoutTruncated {
		return RemoteBranchStatus{}, fmt.Errorf("%w: git ls-remote output truncated", ErrRemoteQueryFailed)
	}

	sha, found, err := parseExactRemoteRef(res.stdout, targetRef)
	if err != nil {
		return RemoteBranchStatus{}, fmt.Errorf("%w: %v", ErrRemoteQueryFailed, err)
	}
	return RemoteBranchStatus{
		BranchName: req.BranchName,
		TargetRef:  targetRef,
		Exists:     found,
		SHA:        sha,
		DurationMs: res.durationMs,
	}, nil
}

func parseExactRemoteRef(stdout, targetRef string) (sha string, found bool, err error) {
	for _, raw := range strings.Split(stdout, "\n") {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		if len(parts) != 2 {
			return "", false, fmt.Errorf("unexpected ls-remote line format")
		}
		lineSHA := strings.ToLower(strings.TrimSpace(parts[0]))
		lineRef := strings.TrimSpace(parts[1])
		if lineRef != targetRef {
			return "", false, fmt.Errorf("unexpected ref %q in ls-remote output (want %q)", lineRef, targetRef)
		}
		if !isValidFullHexSHA(lineSHA) {
			return "", false, fmt.Errorf("invalid commit SHA %q in ls-remote output", parts[0])
		}
		if found && sha != lineSHA {
			return "", false, fmt.Errorf("conflicting SHAs for %s in ls-remote output", targetRef)
		}
		sha = lineSHA
		found = true
	}
	return sha, found, nil
}

// PushBranchChecked pushes exactly ExpectedSHA to refs/heads/<BranchName> on
// origin in a single bounded git push invocation (never retried automatically).
// It verifies local branch tip matches ExpectedSHA before pushing, pushes the
// explicit SHA refspec so concurrent branch updates cannot smuggle unverified
// commits, and configures local upstream tracking without issuing a second push.
func PushBranchChecked(ctx context.Context, req PushBranchRequest) (PushBranchResult, error) {
	if err := ctx.Err(); err != nil {
		return PushBranchResult{}, err
	}
	if _, _, ok := detectLocalSnapshotRepo(ctx, req.WorkspacePath); ok {
		return PushBranchResult{}, ErrLocalSnapshotPushDisabled
	}
	if err := validatePushBranch(ctx, req.BranchName); err != nil {
		return PushBranchResult{}, err
	}

	expectedSHA := strings.ToLower(strings.TrimSpace(req.ExpectedSHA))
	if !isValidFullHexSHA(expectedSHA) {
		return PushBranchResult{}, fmt.Errorf("%w: expected_sha must be a full commit SHA, got %q", ErrPushCommitMismatch, req.ExpectedSHA)
	}

	timeoutSec := normalizePushTimeout(req.TimeoutSec, DefaultPushTimeoutSec)
	targetRef := "refs/heads/" + req.BranchName

	// Verify local branch tip matches expectedSHA before touching the remote.
	tipRes := runBoundedGit(ctx, req.WorkspacePath, DefaultRemoteQueryTimeoutSec, "rev-parse", "--verify", targetRef+"^{commit}")
	if tipRes.canceled || tipRes.timedOut {
		return PushBranchResult{}, tipRes.err
	}
	if tipRes.err != nil {
		return PushBranchResult{}, fmt.Errorf("%w: local branch %s not found: %s", ErrPushCommitMismatch, req.BranchName, formatGitFailure(tipRes))
	}
	localSHA := strings.ToLower(strings.TrimSpace(tipRes.stdout))
	if localSHA != expectedSHA {
		return PushBranchResult{}, fmt.Errorf("%w: local branch %s is at %s, expected %s", ErrPushCommitMismatch, req.BranchName, localSHA, expectedSHA)
	}

	// Ensure origin push target is unambiguous before attempting push.
	if _, err := resolveOriginPushTarget(ctx, req.WorkspacePath, DefaultRemoteQueryTimeoutSec); err != nil {
		return PushBranchResult{}, fmt.Errorf("%w: %w", ErrRemoteQueryFailed, err)
	}

	// Push the exact SHA refspec so even a concurrent move of refs/heads/<branch>
	// between the rev-parse check above and git push can never push an unverified commit.
	refspec := expectedSHA + ":" + targetRef
	res := runBoundedGit(ctx, req.WorkspacePath, timeoutSec, "push", "origin", refspec)
	if res.canceled {
		return PushBranchResult{}, fmt.Errorf("%w: push cancelled: %w", ErrPushOutcomeUnknown, res.err)
	}
	if res.timedOut {
		return PushBranchResult{}, fmt.Errorf("%w: push timed out after %ds: %w", ErrPushOutcomeUnknown, timeoutSec, context.DeadlineExceeded)
	}
	if res.waitDelayHit {
		return PushBranchResult{}, fmt.Errorf("%w: push subprocess wait expired after termination: %w", ErrPushOutcomeUnknown, res.err)
	}
	if res.err != nil {
		if res.exitCode < 0 {
			return PushBranchResult{}, fmt.Errorf("%w: push terminated abnormally: %s", ErrPushOutcomeUnknown, formatGitFailure(res))
		}
		return PushBranchResult{}, fmt.Errorf("git push origin %s failed (exit %d): %s", refspec, res.exitCode, formatGitFailure(res))
	}

	// Push succeeded; configure upstream tracking locally without a second push.
	tracked := ensureBranchTracking(ctx, req.WorkspacePath, req.BranchName)
	return PushBranchResult{
		BranchName:         req.BranchName,
		TargetRef:          targetRef,
		PushedSHA:          expectedSHA,
		TrackingConfigured: tracked,
		DurationMs:         res.durationMs,
	}, nil
}

// ensureBranchTracking sets branch.<branch>.remote=origin and
// branch.<branch>.merge=refs/heads/<branch> locally after pushing an explicit
// SHA refspec (which updates refs/remotes/origin/<branch> when fetch refspec
// matches, but does not configure branch tracking config the way `push -u` does).
func ensureBranchTracking(ctx context.Context, wsPath, branchName string) bool {
	if ctx.Err() != nil {
		return false
	}
	targetRef := "refs/heads/" + branchName
	remoteKey := "branch." + branchName + ".remote"
	mergeKey := "branch." + branchName + ".merge"

	if res := runBoundedGit(ctx, wsPath, 5, "config", remoteKey, "origin"); res.err != nil {
		return false
	}
	if res := runBoundedGit(ctx, wsPath, 5, "config", mergeKey, targetRef); res.err != nil {
		return false
	}
	return true
}

func pushBranchBounded(ctx context.Context, wsPath, branchName string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, _, ok := detectLocalSnapshotRepo(ctx, wsPath); ok {
		return ErrLocalSnapshotPushDisabled
	}
	if err := validatePushBranch(ctx, branchName); err != nil {
		return err
	}
	res := runBoundedGit(ctx, wsPath, DefaultPushTimeoutSec, "push", "-u", "origin", branchName)
	if res.canceled {
		return fmt.Errorf("%w: push cancelled: %w", ErrPushOutcomeUnknown, res.err)
	}
	if res.timedOut {
		return fmt.Errorf("%w: push timed out after %ds: %w", ErrPushOutcomeUnknown, DefaultPushTimeoutSec, context.DeadlineExceeded)
	}
	if res.waitDelayHit {
		return fmt.Errorf("%w: push subprocess wait expired after termination: %w", ErrPushOutcomeUnknown, res.err)
	}
	if res.err != nil {
		if res.exitCode < 0 {
			return fmt.Errorf("%w: push terminated abnormally: %s", ErrPushOutcomeUnknown, formatGitFailure(res))
		}
		return fmt.Errorf("git push -u origin %s failed (exit %d): %s", branchName, res.exitCode, formatGitFailure(res))
	}
	return nil
}
