package workspace

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Integration merges a DAG graph's task branches into one deterministic
// result inside a managed integration worktree, verifies the merged
// tree, and only then fast-forwards the parent workspace — never
// force-pushing, never auto-picking a conflict side, never touching a
// dirty or drifted parent.

// IntegrationRequest describes one graph integration. Branches must be
// task branch names in deterministic dependency (topological) order.
type IntegrationRequest struct {
	ParentWS string   `json:"parent_ws"`
	GraphID  string   `json:"graph_id"`
	BaseSHA  string   `json:"base_sha"`
	Branches []string `json:"branches"`
	// ExpectedHeads maps each branch to the result SHA recorded when
	// its task committed. A tip that no longer matches means the
	// artifact drifted after the task finished — integration stops
	// instead of merging an unverified commit. Old workers ignore the
	// field and merge unchecked.
	ExpectedHeads map[string]string `json:"expected_heads,omitempty"`
}

// IntegrationResult reports the outcome. Status is one of:
//   - "integrated"  — all branches merged cleanly, HEAD is the result
//   - "no_changes"  — nothing to merge (HEAD == BaseSHA)
//   - "conflict"    — a merge conflicted; Conflicts lists files, the
//     integration worktree and branch are preserved for humans
//   - "exists"      — a previous integration workspace for this graph is
//     still present (crash recovery); preserved, not reused blindly
//   - "failed"      — infrastructure error; Reason explains
type IntegrationResult struct {
	Status    string   `json:"status"`
	Path      string   `json:"path,omitempty"`
	Branch    string   `json:"branch,omitempty"`
	RepoDir   string   `json:"repo_dir,omitempty"`
	HEAD      string   `json:"head,omitempty"`
	BaseSHA   string   `json:"base_sha,omitempty"`
	Conflicts []string `json:"conflicts,omitempty"`
	Reason    string   `json:"reason,omitempty"`
}

func integrationDir(root, graphID string) string {
	return filepath.Join(root, "_dag-merge", safeTaskComponent(graphID))
}

func integrationBranch(graphID string) string {
	return "dag-merge-" + sha256Sum(graphID)[:12]
}

// IntegrateTaskGraph creates (or refuses to reuse) a managed integration
// worktree at BaseSHA and merges Branches in order. On conflict the
// merge is aborted and everything is preserved.
func (m *Manager) IntegrateTaskGraph(ctx context.Context, req IntegrationRequest) (*IntegrationResult, error) {
	defer m.track()()
	res := &IntegrationResult{BaseSHA: req.BaseSHA}
	parentWS := strings.TrimSpace(req.ParentWS)
	if parentWS == "" || strings.TrimSpace(req.GraphID) == "" || strings.TrimSpace(req.BaseSHA) == "" {
		return nil, fmt.Errorf("%w: incomplete integration request", ErrTaskWorktreeUnsupported)
	}
	repoDir, err := repoCommonDir(ctx, parentWS)
	if err != nil {
		return nil, err
	}
	res.RepoDir = repoDir
	if _, err := runGit(ctx, repoDir, "rev-parse", "--verify", req.BaseSHA+"^{commit}"); err != nil {
		return nil, fmt.Errorf("%w: base %s is not a commit", ErrTaskWorktreeUnsupported, req.BaseSHA)
	}
	for _, b := range req.Branches {
		if !validTaskBranchName(b) {
			return nil, fmt.Errorf("%w: unsafe branch %q", ErrTaskWorktreeUnsupported, b)
		}
		// Artifact drift check runs before any worktree exists: a branch
		// whose tip no longer matches its recorded result SHA must stop
		// integration cleanly, not leave a half-built merge workspace.
		if want := strings.TrimSpace(req.ExpectedHeads[b]); want != "" {
			tip, terr := runGit(ctx, repoDir, "rev-parse", b)
			if terr != nil || strings.TrimSpace(tip) != want {
				res.Status = "failed"
				res.Reason = fmt.Sprintf("branch %s drifted: recorded %s, found %q", b, want, strings.TrimSpace(tip))
				return res, nil
			}
		}
	}

	if err := os.MkdirAll(m.root, 0o755); err != nil {
		return nil, err
	}
	wsPath := integrationDir(m.root, req.GraphID)
	branch := integrationBranch(req.GraphID)
	res.Path, res.Branch = wsPath, branch

	if _, err := os.Stat(wsPath); err == nil {
		// A leftover integration workspace means a previous run stopped
		// mid-integration. Preserve it for humans rather than merging
		// into unknown state.
		res.Status = "exists"
		res.Reason = "previous integration workspace preserved at " + wsPath
		return res, nil
	}

	unlock := m.lockRepo("repo:" + repoDir)
	defer unlock()
	m.worktreeMu.Lock()
	_, addErr := runGit(ctx, repoDir, "worktree", "add", wsPath, "-b", branch, req.BaseSHA)
	m.worktreeMu.Unlock()
	if addErr != nil {
		_ = os.RemoveAll(wsPath)
		_, _ = runGit(ctx, repoDir, "worktree", "prune")
		res.Status = "failed"
		res.Reason = "worktree add: " + addErr.Error()
		return res, nil
	}

	for _, dep := range req.Branches {
		// Merge the VERIFIED immutable commit when a result SHA was
		// recorded — the upfront drift check already proved the branch
		// tip equals it, and a SHA cannot move between check and merge.
		// Branches without an expectation merge by name (legacy).
		mergeRef := dep
		if want := strings.TrimSpace(req.ExpectedHeads[dep]); want != "" {
			mergeRef = want
		}
		// Skip branches already contained in the result (shared
		// ancestors from dependency merges must not be reintroduced).
		if _, err := runGit(ctx, wsPath, "merge-base", "--is-ancestor", mergeRef, "HEAD"); err == nil {
			continue
		}
		if _, err := runGit(ctx, wsPath, "-c", "user.name=cordloom-dag", "-c", "user.email=dag@cordloom.local",
			"merge", "--no-ff", "--no-edit", mergeRef); err != nil {
			// Collect conflicted files BEFORE aborting — abort clears them.
			conflicts, _ := runGit(ctx, wsPath, "diff", "--name-only", "--diff-filter=U")
			_, _ = runGit(ctx, wsPath, "merge", "--abort")
			res.Status = "conflict"
			res.Reason = "merge " + dep + " conflicted"
			for _, f := range strings.Split(strings.TrimSpace(conflicts), "\n") {
				if f = strings.TrimSpace(f); f != "" {
					res.Conflicts = append(res.Conflicts, f)
				}
			}
			return res, nil
		}
	}

	head, err := runGit(ctx, wsPath, "rev-parse", "HEAD")
	if err != nil {
		res.Status = "failed"
		res.Reason = "rev-parse HEAD: " + err.Error()
		return res, nil
	}
	res.HEAD = strings.TrimSpace(head)
	if res.HEAD == req.BaseSHA {
		res.Status = "no_changes"
	} else {
		res.Status = "integrated"
		if !m.isLocalSnapshotRepoDir(repoDir) {
			linkSharedDeps(ctx, req.ParentWS, wsPath)
		}
	}
	return res, nil
}

// UpdateParentWorkspace fast-forwards the parent workspace's checked-out
// branch to targetSHA — but only when the parent is clean and its HEAD
// still equals expectedHEAD. Any drift or dirt stops the update; the
// caller keeps the integration worktree for humans.
func (m *Manager) UpdateParentWorkspace(ctx context.Context, parentWS, expectedHEAD, targetSHA string) error {
	defer m.track()()
	dirty, detail, err := CheckTrackedDirty(ctx, parentWS)
	if err != nil {
		return fmt.Errorf("check parent workspace: %w", err)
	}
	if dirty {
		return fmt.Errorf("parent workspace has uncommitted changes; refusing to update (%s)", detail)
	}
	head, err := runGit(ctx, parentWS, "rev-parse", "HEAD")
	if err != nil {
		return fmt.Errorf("parent HEAD: %w", err)
	}
	if strings.TrimSpace(head) != strings.TrimSpace(expectedHEAD) {
		return fmt.Errorf("parent HEAD drifted: expected %s, found %s", expectedHEAD, strings.TrimSpace(head))
	}
	if _, err := runGit(ctx, parentWS, "merge", "--ff-only", targetSHA); err != nil {
		return fmt.Errorf("fast-forward parent to %s: %w", targetSHA, err)
	}
	return nil
}

// ReleaseIntegrationWorktree removes a clean integration worktree after
// a successful parent update. The integration branch is always kept for
// audit. Dirty/conflicted workspaces are kept by the caller — this only
// removes what `git worktree remove` itself accepts.
func (m *Manager) ReleaseIntegrationWorktree(ctx context.Context, res *IntegrationResult) error {
	defer m.track()()
	if res == nil || res.Path == "" || !m.isManagedPath(res.Path) {
		return nil
	}
	dirty, _, err := CheckDirty(ctx, res.Path)
	if err != nil || dirty {
		return nil // keep for humans
	}
	m.worktreeMu.Lock()
	defer m.worktreeMu.Unlock()
	unlinkSharedDeps(res.Path)
	if _, err := runGit(ctx, res.RepoDir, "worktree", "remove", res.Path); err != nil {
		return err
	}
	_ = os.RemoveAll(res.Path)
	_, _ = runGit(ctx, res.RepoDir, "worktree", "prune")
	return nil
}

// IsIntegrationWorkspace reports whether a kept path is a managed DAG
// integration workspace (used by cleanup/recovery paths).
func (m *Manager) IsIntegrationWorkspace(path string) bool {
	if m.root == "" || path == "" {
		return false
	}
	rootAbs, _ := filepath.Abs(m.root)
	targetAbs, _ := filepath.Abs(path)
	rel, err := filepath.Rel(rootAbs, targetAbs)
	return err == nil && strings.HasPrefix(rel, "_dag-merge"+string(filepath.Separator))
}
