package workspace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

func sha256Sum(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

// Task worktrees give each DAG write task an isolated git worktree and
// branch rooted at a fixed base commit, so same-node agents can modify
// the repository in parallel without touching the parent workspace or
// each other's uncommitted state.
//
// All names are generated from graph/task ids — callers never supply
// paths or branch names, and nothing is re-cloned: a task worktree is a
// `git worktree add` against the parent workspace's own repository.

// ErrTaskWorktreeUnsupported marks workspaces where task isolation is
// impossible (non-git directories, missing repos, unsupported workers).
// Callers must degrade explicitly — never fall through to running
// isolated-looking writes in the shared parent workspace silently.
var ErrTaskWorktreeUnsupported = errors.New("task worktree unsupported")

// ErrTaskMergeConflict marks a task whose dependency branches cannot be
// merged into its worktree — the prerequisites genuinely collide. The
// task must FAIL (dependents skip), never degrade to a shared workspace
// that lacks the dependency artifacts.
var ErrTaskMergeConflict = errors.New("task dependency merge conflict")

// TaskWorktreeRequest asks a node to prepare an isolated worktree for
// one DAG task. ParentWS is the thread's workspace path ON THAT NODE;
// an empty BaseSHA resolves to the parent workspace's committed HEAD.
// MergeBranches lists already-integrated dependency branches (generated
// dag-* names only) that are merged into the new worktree in order, so
// dependent tasks start from a tree containing their prerequisites'
// artifacts.
type TaskWorktreeRequest struct {
	ParentWS      string   `json:"parent_ws"`
	GraphID       string   `json:"graph_id"`
	TaskID        string   `json:"task_id"`
	BaseSHA       string   `json:"base_sha,omitempty"`
	MergeBranches []string `json:"merge_branches,omitempty"`
	// ExpectedHeads maps each merge branch to the result SHA recorded
	// for it at commit time. A branch whose tip no longer matches is
	// drift — the prepare fails rather than silently merging whatever
	// the branch happens to point at now. Old workers ignore the field
	// and merge unchecked (same as before this field existed).
	ExpectedHeads map[string]string `json:"expected_heads,omitempty"`
}

// TaskWorktree describes a managed per-task worktree. RepoDir is the
// git common dir (may differ from the worktree's own .git file target)
// used for worktree bookkeeping.
type TaskWorktree struct {
	Path    string `json:"path"`
	Branch  string `json:"branch"`
	BaseSHA string `json:"base_sha"`
	RepoDir string `json:"repo_dir"`
}

// TaskCommitResult is the outcome of committing a task worktree: the
// resulting commit SHA and a bounded change summary.
type TaskCommitResult struct {
	SHA     string `json:"sha"`
	Summary string `json:"summary"`
}

// TaskWorktreeRelease reports what happened to a task worktree.
// Kept=true means the worktree was deliberately preserved because it
// still holds uncommitted changes or commits not known to be integrated
// — those artifacts must survive for human recovery.
type TaskWorktreeRelease struct {
	Removed bool   `json:"removed"`
	Kept    bool   `json:"kept"`
	Reason  string `json:"reason,omitempty"`
	HEAD    string `json:"head,omitempty"`
}

// TaskBranchName derives a safe, unique branch name for a task. Model
// supplied ids are hashed, never used verbatim.
func TaskBranchName(graphID, taskID string) string {
	sum := sha256Sum(graphID + "\x00" + taskID)
	return "dag-" + sum[:12]
}

// taskWorktreeDir returns the managed directory for a task worktree
// under the workspace root: root/_dag/<graph>/<task>, each component
// sanitized and hash-suffixed for uniqueness.
func taskWorktreeDir(root, graphID, taskID string) string {
	return filepath.Join(root, "_dag", safeTaskComponent(graphID), safeTaskComponent(taskID))
}

func safeTaskComponent(id string) string {
	trimmed := strings.TrimSpace(id)
	sum := sha256Sum(trimmed)
	cleaned := unsafeFilenameRe.ReplaceAllString(trimmed, "")
	runes := []rune(cleaned)
	if len(runes) > 24 {
		cleaned = string(runes[:24])
	}
	if cleaned == "" {
		return "t-" + sum[:8]
	}
	return cleaned + "-" + sum[:8]
}

// repoCommonDir resolves the git common dir for a workspace path —
// works for normal repos, linked worktrees (.git file), and bare repos.
func repoCommonDir(ctx context.Context, wsPath string) (string, error) {
	out, err := runGit(ctx, wsPath, "rev-parse", "--git-common-dir")
	if err != nil {
		return "", ErrTaskWorktreeUnsupported
	}
	dir := strings.TrimSpace(out)
	if dir == "" {
		return "", ErrTaskWorktreeUnsupported
	}
	if !filepath.IsAbs(dir) {
		dir = filepath.Join(wsPath, dir)
	}
	return filepath.Clean(dir), nil
}

// PrepareTaskWorktree creates a managed worktree for one DAG task at a
// fixed base commit. baseSHA empty means the parent workspace's
// committed HEAD (resolved on the node, so remote workers use their own
// checkout). The branch name and path are generated — callers cannot
// inject arbitrary paths.
func (m *Manager) PrepareTaskWorktree(ctx context.Context, req TaskWorktreeRequest) (*TaskWorktree, error) {
	defer m.track()()
	parentWS := strings.TrimSpace(req.ParentWS)
	if parentWS == "" || strings.TrimSpace(req.GraphID) == "" || strings.TrimSpace(req.TaskID) == "" {
		return nil, fmt.Errorf("%w: incomplete task worktree request", ErrTaskWorktreeUnsupported)
	}
	repoDir, err := repoCommonDir(ctx, parentWS)
	if err != nil {
		return nil, err
	}
	// repoDir from --git-common-dir is the .git dir itself.
	baseSHA := strings.TrimSpace(req.BaseSHA)
	if baseSHA == "" || baseSHA == "HEAD" {
		out, err := runGit(ctx, parentWS, "rev-parse", "HEAD")
		if err != nil {
			return nil, fmt.Errorf("%w: parent workspace has no committed HEAD", ErrTaskWorktreeUnsupported)
		}
		baseSHA = strings.TrimSpace(out)
	}
	// Validate the base is a real commit in this repository.
	if _, err := runGit(ctx, repoDir, "rev-parse", "--verify", baseSHA+"^{commit}"); err != nil {
		return nil, fmt.Errorf("%w: base %s is not a commit", ErrTaskWorktreeUnsupported, baseSHA)
	}

	if err := os.MkdirAll(m.root, 0o755); err != nil {
		return nil, fmt.Errorf("create workspace root: %w", err)
	}
	wsPath := taskWorktreeDir(m.root, req.GraphID, req.TaskID)
	branch := TaskBranchName(req.GraphID, req.TaskID)

	unlock := m.lockRepo("repo:" + repoDir)
	defer unlock()

	// A leftover worktree dir from a crashed run must not silently merge
	// with the new one — remove only when it is a clean managed path we
	// created, otherwise refuse.
	if _, err := os.Stat(wsPath); err == nil {
		if !m.isManagedPath(wsPath) {
			return nil, fmt.Errorf("task worktree path %s is not managed", wsPath)
		}
		if dirty, _, derr := CheckDirty(ctx, wsPath); derr == nil && !dirty {
			m.worktreeMu.Lock()
			unlinkSharedDeps(wsPath)
			_, _ = runGit(ctx, repoDir, "worktree", "remove", wsPath)
			_ = os.RemoveAll(wsPath)
			_, _ = runGit(ctx, repoDir, "worktree", "prune")
			m.worktreeMu.Unlock()
		} else {
			return nil, fmt.Errorf("task worktree %s already exists with uncommitted state; refusing to reuse", wsPath)
		}
	}

	m.worktreeMu.Lock()
	_, addErr := runGit(ctx, repoDir, "worktree", "add", wsPath, "-b", branch, baseSHA)
	m.worktreeMu.Unlock()
	if addErr != nil {
		_ = os.RemoveAll(wsPath)
		_, _ = runGit(ctx, repoDir, "worktree", "prune")
		return nil, fmt.Errorf("git worktree add for dag task: %w", addErr)
	}

	// Merge dependency branches in order so the task starts from a
	// deterministic tree containing its prerequisites' artifacts. A
	// conflict here means the deps genuinely collide — surface it as a
	// prepare failure (task fails with the conflict), never auto-resolve.
	for _, dep := range req.MergeBranches {
		if !validTaskBranchName(dep) {
			m.rollbackTaskWorktree(ctx, repoDir, wsPath, branch)
			return nil, fmt.Errorf("%w: unsafe merge branch %q", ErrTaskWorktreeUnsupported, dep)
		}
		// Merge the VERIFIED immutable commit, not the mutable branch
		// name: between the drift check and the merge the branch could
		// move, but a SHA can never change. Branches without a recorded
		// expectation merge by name (legacy callers).
		mergeRef := dep
		if want := strings.TrimSpace(req.ExpectedHeads[dep]); want != "" {
			tip, terr := runGit(ctx, wsPath, "rev-parse", dep)
			if terr != nil || strings.TrimSpace(tip) != want {
				m.rollbackTaskWorktree(ctx, repoDir, wsPath, branch)
				return nil, fmt.Errorf("task branch %s drifted: recorded %s, found %q", dep, want, strings.TrimSpace(tip))
			}
			mergeRef = want
		}
		if _, err := runGit(ctx, wsPath, "-c", "user.name=cordloom-dag", "-c", "user.email=dag@cordloom.local",
			"merge", "--no-ff", "--no-edit", mergeRef); err != nil {
			_, _ = runGit(ctx, wsPath, "merge", "--abort")
			m.rollbackTaskWorktree(ctx, repoDir, wsPath, branch)
			return nil, fmt.Errorf("%w: merge %s: %v", ErrTaskMergeConflict, dep, err)
		}
	}
	if !m.isLocalSnapshotRepoDir(repoDir) {
		linkSharedDeps(ctx, parentWS, wsPath)
	}
	return &TaskWorktree{Path: wsPath, Branch: branch, BaseSHA: baseSHA, RepoDir: repoDir}, nil
}

// validTaskBranchName accepts only the generated dag-<hex> shape (plus
// ordinary ref-safe chars as a fallback) — never model supplied refs.
func validTaskBranchName(b string) bool {
	if b == "" || strings.Contains(b, "..") || strings.HasPrefix(b, "-") || strings.HasSuffix(b, "/") {
		return false
	}
	for _, r := range b {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' ||
			r == '-' || r == '_' || r == '.' || r == '/') {
			return false
		}
	}
	return true
}

// rollbackTaskWorktree removes a just-created task worktree and its
// branch after a failed prepare (e.g. dependency merge conflict). Only
// used before the worktree is handed to a task, so force-removal of the
// empty merge state is safe.
func (m *Manager) rollbackTaskWorktree(ctx context.Context, repoDir, wsPath, branch string) {
	m.worktreeMu.Lock()
	defer m.worktreeMu.Unlock()
	unlinkSharedDeps(wsPath)
	_, _ = runGit(ctx, repoDir, "worktree", "remove", "--force", wsPath)
	_ = os.RemoveAll(wsPath)
	_, _ = runGit(ctx, repoDir, "worktree", "prune")
	_, _ = runGit(ctx, repoDir, "branch", "-D", branch)
}

// TaskWorktreeState reports the worktree's HEAD, dirty flag, and how many
// commits the task branch has beyond its base.
func (m *Manager) TaskWorktreeState(ctx context.Context, tw TaskWorktree) (head string, dirty bool, ahead int, err error) {
	if tw.Path == "" {
		return "", false, 0, fmt.Errorf("empty task worktree")
	}
	out, err := runGit(ctx, tw.Path, "rev-parse", "HEAD")
	if err != nil {
		return "", false, 0, err
	}
	head = strings.TrimSpace(out)
	dirty, _, err = CheckDirty(ctx, tw.Path)
	if err != nil {
		return "", false, 0, err
	}
	out, err = runGit(ctx, tw.Path, "rev-list", "--count", tw.BaseSHA+"..HEAD")
	if err != nil {
		return head, dirty, 0, err
	}
	ahead, _ = strconv.Atoi(strings.TrimSpace(out))
	return head, dirty, ahead, nil
}

// CommitTaskWorktree commits all current changes on the task branch so
// the result has a definite SHA and authorship trail. Returns the new
// HEAD. An already-clean tree is a no-op success.
func (m *Manager) CommitTaskWorktree(ctx context.Context, tw TaskWorktree, message string) (string, error) {
	defer m.track()()
	head, dirty, _, err := m.TaskWorktreeState(ctx, tw)
	if err != nil {
		return "", err
	}
	if !dirty {
		return head, nil
	}
	if _, err := runGit(ctx, tw.Path, "add", "-A"); err != nil {
		return "", fmt.Errorf("stage task changes: %w", err)
	}
	if _, err := runGit(ctx, tw.Path, "-c", "user.name=cordloom-dag", "-c", "user.email=dag@cordloom.local",
		"commit", "-m", message); err != nil {
		return "", fmt.Errorf("commit task changes: %w", err)
	}
	out, err := runGit(ctx, tw.Path, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(out), nil
}

// TaskChangeSummary renders a bounded human-readable summary of what the
// task branch changed relative to its base: diff stat plus the touched
// file list (capped).
func (m *Manager) TaskChangeSummary(ctx context.Context, tw TaskWorktree) (string, error) {
	stat, err := runGit(ctx, tw.Path, "diff", "--stat", tw.BaseSHA+"..HEAD")
	if err != nil {
		return "", err
	}
	names, err := runGit(ctx, tw.Path, "diff", "--name-only", tw.BaseSHA+"..HEAD")
	if err != nil {
		return "", err
	}
	var b strings.Builder
	b.WriteString(strings.TrimSpace(stat))
	b.WriteString("\nfiles:")
	count := 0
	for _, line := range strings.Split(strings.TrimSpace(names), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if count >= 50 {
			b.WriteString("\n…")
			break
		}
		b.WriteString("\n- " + line)
		count++
	}
	return boundTaskSummary(b.String()), nil
}

func boundTaskSummary(s string) string {
	const max = 2000
	if len(s) <= max {
		return s
	}
	// Trim on a rune boundary.
	for len(s) > max {
		s = s[:len(s)-1]
	}
	for !isUTF8Boundary(s) {
		s = s[:len(s)-1]
	}
	return s
}

func isUTF8Boundary(s string) bool {
	if s == "" {
		return true
	}
	return s[len(s)-1]&0xC0 != 0x80
}

// ReleaseTaskWorktree removes the worktree directory only when it is
// provably safe: fully committed (no uncommitted changes). The task
// branch is always kept — its commits are the task's artifacts and are
// needed for integration or human recovery. Dirty worktrees and
// worktrees with commits beyond base are KEPT and reported, never
// force-removed.
func (m *Manager) ReleaseTaskWorktree(ctx context.Context, tw TaskWorktree) (TaskWorktreeRelease, error) {
	defer m.track()()
	rel := TaskWorktreeRelease{}
	if tw.Path == "" || !m.isManagedPath(tw.Path) {
		rel.Kept = true
		rel.Reason = "path not managed"
		return rel, nil
	}
	head, dirty, ahead, err := m.TaskWorktreeState(ctx, tw)
	if err != nil {
		// Cannot prove safety — keep everything.
		rel.Kept = true
		rel.Reason = "state unknown: " + err.Error()
		return rel, nil
	}
	rel.HEAD = head
	if dirty {
		rel.Kept = true
		rel.Reason = "uncommitted changes"
		return rel, nil
	}
	m.worktreeMu.Lock()
	defer m.worktreeMu.Unlock()
	unlinkSharedDeps(tw.Path)
	// Plain `worktree remove` refuses dirty trees; we already verified
	// clean, and never pass --force here.
	if _, err := runGit(ctx, tw.RepoDir, "worktree", "remove", tw.Path); err != nil {
		rel.Kept = true
		rel.Reason = "worktree remove failed: " + err.Error()
		return rel, nil
	}
	_ = os.RemoveAll(tw.Path)
	_, _ = runGit(ctx, tw.RepoDir, "worktree", "prune")
	rel.Removed = true
	_ = ahead // commits stay reachable via the kept branch
	return rel, nil
}

// SweepTaskWorktrees is the restart-recovery pass: it walks every managed
// DAG task/integration worktree under the root and removes only the ones
// that are provably clean (fully committed). Dirty worktrees, merge
// conflicts, and anything unreadable are KEPT — un-preserved artifacts
// are never force-removed. Returns (removed, kept).
func (m *Manager) SweepTaskWorktrees(ctx context.Context) (removed, kept int) {
	defer m.track()()
	for _, base := range []string{
		filepath.Join(m.root, "_dag"),
		filepath.Join(m.root, "_dag-merge"),
	} {
		graphs, err := os.ReadDir(base)
		if err != nil {
			continue
		}
		for _, g := range graphs {
			if !g.IsDir() {
				continue
			}
			gdir := filepath.Join(base, g.Name())
			// _dag/<graph>/<task>; _dag-merge/<graph> is itself a worktree.
			entries, err := os.ReadDir(gdir)
			if err != nil {
				kept++
				continue
			}
			if len(entries) == 0 {
				continue
			}
			isWorktreeDir := func(dir string) bool {
				if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
					return false
				}
				_, err := repoCommonDir(ctx, dir)
				return err == nil
			}
			if base == filepath.Join(m.root, "_dag-merge") || isWorktreeDir(gdir) {
				// _dag-merge/<graph> is directly a worktree.
				if rel, err := m.sweepOne(ctx, gdir); err == nil {
					if rel {
						removed++
					} else {
						kept++
					}
				} else {
					kept++
				}
				continue
			}
			for _, task := range entries {
				if !task.IsDir() {
					continue
				}
				dir := filepath.Join(gdir, task.Name())
				if !isWorktreeDir(dir) {
					continue
				}
				if rel, err := m.sweepOne(ctx, dir); err == nil && rel {
					removed++
				} else {
					kept++
				}
			}
			// Drop emptied graph dirs.
			if ents, err := os.ReadDir(gdir); err == nil && len(ents) == 0 {
				_ = os.Remove(gdir)
			}
		}
	}
	return removed, kept
}

// sweepOne removes dir as a worktree iff it is clean; reports whether it
// was removed. Never force-removes.
func (m *Manager) sweepOne(ctx context.Context, dir string) (bool, error) {
	repoDir, err := repoCommonDir(ctx, dir)
	if err != nil {
		return false, err
	}
	dirty, _, err := CheckDirty(ctx, dir)
	if err != nil || dirty {
		return false, nil
	}
	m.worktreeMu.Lock()
	defer m.worktreeMu.Unlock()
	unlinkSharedDeps(dir)
	if _, err := runGit(ctx, repoDir, "worktree", "remove", dir); err != nil {
		return false, err
	}
	_ = os.RemoveAll(dir)
	_, _ = runGit(ctx, repoDir, "worktree", "prune")
	return true, nil
}
