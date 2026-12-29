package workspace

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"cordloom/internal/activity"
	"cordloom/internal/store"
)

const (
	InboxDirName     = ".agent-channel-inbox"
	DefaultMemoryMax = 4096
	setupTimeout     = 2 * time.Minute
)

var unsafeFilenameRe = regexp.MustCompile(`[^a-zA-Z0-9._\-\p{Han}]`)

type PrepareResult struct {
	WorkspacePath string
	WorkspaceType string // "empty" | "worktree" | "dir"
	BranchName    string
	BaseRef       string
	LocalSnapshot bool   `json:"local_snapshot,omitempty"`
	SourcePath    string `json:"source_path,omitempty"`
}

type LocalPathInfo struct {
	Path                 string `json:"path"`
	Exists               bool   `json:"exists"`
	IsDir                bool   `json:"is_dir"`
	Mode                 string `json:"mode"` // "empty" | "worktree" | "dir" | "invalid"
	BaseRef              string `json:"base_ref,omitempty"`
	Reason               string `json:"reason,omitempty"`
	CanLocalWorktree     bool   `json:"can_local_worktree,omitempty"`
	LocalWorktreeEnabled bool   `json:"local_worktree_enabled,omitempty"`
}

// InspectLocalPath checks whether rawPath is a valid local directory and whether it can run in
// git worktree mode or should fall back to direct local directory ("dir") mode.
func InspectLocalPath(ctx context.Context, rawPath string) LocalPathInfo {
	return InspectLocalPathWithOptions(ctx, rawPath, false)
}

// InspectLocalPathWithOptions inspects rawPath and reflects whether managed local snapshot
// worktree isolation is explicitly enabled for non-git or unborn-git directories.
func InspectLocalPathWithOptions(ctx context.Context, rawPath string, localWorktreeEnabled bool) LocalPathInfo {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" {
		return LocalPathInfo{
			Mode:                 "empty",
			Reason:               "未设置本地路径，将使用隔离空目录",
			LocalWorktreeEnabled: localWorktreeEnabled,
		}
	}
	cleaned := filepath.Clean(trimmed)
	info, err := os.Stat(cleaned)
	if err != nil {
		reason := err.Error()
		if os.IsNotExist(err) {
			reason = "路径不存在"
		}
		return LocalPathInfo{
			Path:                 cleaned,
			Exists:               false,
			IsDir:                false,
			Mode:                 "invalid",
			Reason:               reason,
			LocalWorktreeEnabled: localWorktreeEnabled,
		}
	}
	if !info.IsDir() {
		return LocalPathInfo{
			Path:                 cleaned,
			Exists:               true,
			IsDir:                false,
			Mode:                 "invalid",
			Reason:               "路径不是目录",
			LocalWorktreeEnabled: localWorktreeEnabled,
		}
	}
	if ref, err := resolveLocalBaseRef(ctx, cleaned); err == nil {
		return LocalPathInfo{
			Path:                 cleaned,
			Exists:               true,
			IsDir:                true,
			Mode:                 "worktree",
			BaseRef:              ref,
			Reason:               fmt.Sprintf("Git 仓库（基准 %s），将以隔离 Worktree 模式运行，支持 Diff 与自动推送", ref),
			CanLocalWorktree:     false,
			LocalWorktreeEnabled: localWorktreeEnabled,
		}
	}
	if _, err := runGit(ctx, cleaned, "rev-parse", "--is-inside-work-tree"); err == nil {
		if localWorktreeEnabled {
			return LocalPathInfo{
				Path:                 cleaned,
				Exists:               true,
				IsDir:                true,
				Mode:                 "worktree",
				Reason:               "空 Git 仓库（尚无提交），已启用托管快照隔离模式（独立分支，支持 Diff/提交/DAG，不修改原目录或其 .git，不建立远程）",
				CanLocalWorktree:     true,
				LocalWorktreeEnabled: true,
			}
		}
		return LocalPathInfo{
			Path:                 cleaned,
			Exists:               true,
			IsDir:                true,
			Mode:                 "dir",
			Reason:               "空 Git 仓库（尚无提交），将自动降级为本地目录直连模式（可显式开启托管快照隔离模式）",
			CanLocalWorktree:     true,
			LocalWorktreeEnabled: false,
		}
	}
	if localWorktreeEnabled {
		return LocalPathInfo{
			Path:                 cleaned,
			Exists:               true,
			IsDir:                true,
			Mode:                 "worktree",
			Reason:               "普通本地目录（非 Git 仓库），已启用托管快照隔离模式（独立分支，支持 Diff/提交/DAG，不修改原目录，不建立远程）",
			CanLocalWorktree:     true,
			LocalWorktreeEnabled: true,
		}
	}
	return LocalPathInfo{
		Path:                 cleaned,
		Exists:               true,
		IsDir:                true,
		Mode:                 "dir",
		Reason:               "普通本地目录（非 Git 仓库），将以本地目录直连模式运行（可显式开启托管快照隔离模式）",
		CanLocalWorktree:     true,
		LocalWorktreeEnabled: false,
	}
}

type DiffSummary struct {
	Stat          string `json:"stat"`
	Commits       string `json:"commits"`
	HeadSHA       string `json:"head_sha"`
	UpstreamSHA   string `json:"upstream_sha,omitempty"`
	BaseSHA       string `json:"base_sha,omitempty"`
	Patch         string `json:"patch"`
	LineCount     int    `json:"line_count"`
	Truncated     bool   `json:"truncated"`
	Dirty         bool   `json:"dirty"`
	DirtyStatus   string `json:"dirty_status"`
	LocalSnapshot bool   `json:"local_snapshot,omitempty"`
	SourcePath    string `json:"source_path,omitempty"`
}

// Manager handles per-thread workspaces, git worktrees, setup hooks, diff collection, and channel memory.
type Manager struct {
	root             string
	repoLocks        sync.Map // repoKey -> *sync.Mutex
	pathLocks        sync.Map // wsPath -> *sync.Mutex: serializes check-then-create per target dir across repos
	memMu            sync.Mutex
	worktreeMu       sync.Mutex
	inflight         atomic.Int64 // mutating workspace ops in flight (update idle probe)
	beforeApplyWrite func(relPath string) error
}

func NewManager(root string) *Manager {
	return &Manager{root: root}
}

// track marks a mutating workspace operation as in-flight business work
// for the update idle probe: it bumps the counter and the activity clock
// on entry and again on exit, so even ops that finish between probe
// samples reset the continuous idle window.
func (m *Manager) track() func() {
	m.inflight.Add(1)
	activity.Touch()
	return func() {
		m.inflight.Add(-1)
		activity.Touch()
	}
}

// InFlight reports mutating workspace operations currently running.
// Read-only queries (inspect, diff, memory read) are deliberately not
// counted — they must never block an update.
func (m *Manager) InFlight() int {
	return int(m.inflight.Load())
}

func (m *Manager) lockRepo(key string) func() {
	v, _ := m.repoLocks.LoadOrStore(key, &sync.Mutex{})
	mu := v.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// lockPath serializes Prepare's check-then-create critical section per
// target workspace path. repoLocks only cover same-repo callers; two
// different repos preparing the same thread path would otherwise race
// reuse-check → worktree-add → failure-cleanup into deleting each
// other's worktree.
func (m *Manager) lockPath(key string) func() {
	v, _ := m.pathLocks.LoadOrStore(key, &sync.Mutex{})
	mu := v.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// Prepare creates the workspace directory (empty or git worktree), syncs copy_files, and runs setup_cmd.
func (m *Manager) Prepare(ctx context.Context, threadID string, ch store.Channel) (PrepareResult, error) {
	defer m.track()()
	if err := os.MkdirAll(m.root, 0o755); err != nil {
		return PrepareResult{}, fmt.Errorf("create workspace root: %w", err)
	}
	wsPath := filepath.Join(m.root, threadID)
	// The whole prepare — reuse check, worktree add, setup, rollback —
	// is serialized per target path so a concurrent caller can never
	// observe a half-created or foreign directory as "reusable".
	unlockPath := m.lockPath(wsPath)
	defer unlockPath()

	if strings.TrimSpace(ch.RepoPath) == "" && strings.TrimSpace(ch.RepoURL) == "" {
		// Only a directory created by THIS call may be rolled back — a
		// pre-existing workspace (possibly dirty or foreign) is never
		// deleted on setup failure.
		_, statErr := os.Stat(wsPath)
		fresh := os.IsNotExist(statErr)
		if err := os.MkdirAll(wsPath, 0o755); err != nil {
			return PrepareResult{}, fmt.Errorf("create empty workspace: %w", err)
		}
		if err := runSetupCmd(ctx, wsPath, ch.SetupCmd); err != nil {
			if fresh {
				_ = os.RemoveAll(wsPath)
			}
			return PrepareResult{}, err
		}
		return PrepareResult{
			WorkspacePath: wsPath,
			WorkspaceType: "empty",
		}, nil
	}

	branchName := threadBranchName(threadID)
	var baseRef string
	worktreeAdded := false
	worktreeRepoDir := ""
	localSnapshot := false
	sourcePath := ""
	pinnedBaseCreated := false
	// reuseExistingWorktree makes Prepare idempotent: a second call for
	// the same thread (e.g. several DAG tasks scheduled to one node)
	// returns the already-prepared worktree instead of failing on
	// `worktree add -b`. It only ever reuses a worktree whose
	// checked-out branch is exactly this thread's branch AND whose
	// repository is the one being prepared from (repoGitDir) — a
	// same-named branch on a different repo is foreign. Any other
	// occupant of wsPath — valid, dirty, or of unknown origin — is an
	// error, never deleted. An empty leftover directory is the only
	// thing removed. Callers hold lockPath(wsPath), so the check and
	// the subsequent add/cleanup cannot interleave with another
	// prepare of the same target.
	reuseExistingWorktree := func(repoGitDir string) (PrepareResult, bool, error) {
		info, err := os.Stat(wsPath)
		if err != nil {
			if os.IsNotExist(err) {
				return PrepareResult{}, false, nil
			}
			return PrepareResult{}, false, err
		}
		if !info.IsDir() {
			return PrepareResult{}, false, fmt.Errorf("workspace path %s exists and is not a directory", wsPath)
		}
		inside, _ := runGit(ctx, wsPath, "rev-parse", "--is-inside-work-tree")
		if strings.TrimSpace(inside) == "true" {
			head, _ := runGit(ctx, wsPath, "symbolic-ref", "--short", "HEAD")
			if strings.TrimSpace(head) != branchName {
				return PrepareResult{}, false, fmt.Errorf("workspace path %s is checked out on branch %q, expected %q; refusing to overwrite", wsPath, strings.TrimSpace(head), branchName)
			}
			commonDir, err := repoCommonDir(ctx, wsPath)
			if err != nil {
				return PrepareResult{}, false, fmt.Errorf("resolve workspace git dir: %w", err)
			}
			wantCommon, err := repoCommonDir(ctx, repoGitDir)
			if err != nil {
				return PrepareResult{}, false, fmt.Errorf("resolve source repo git dir: %w", err)
			}
			if !sameGitDir(commonDir, wantCommon) {
				return PrepareResult{}, false, fmt.Errorf("workspace path %s belongs to a different repository (%s != %s); refusing to reuse", wsPath, commonDir, wantCommon)
			}
			ref, err := resolveLocalBaseRef(ctx, commonDir)
			if err != nil {
				return PrepareResult{}, false, err
			}
			return PrepareResult{
				WorkspacePath: wsPath,
				WorkspaceType: "worktree",
				BranchName:    branchName,
				BaseRef:       normalizeBaseRef(ctx, commonDir, ref),
			}, true, nil
		}
		entries, err := os.ReadDir(wsPath)
		if err != nil {
			return PrepareResult{}, false, err
		}
		if len(entries) == 0 {
			// Only an empty leftover directory may be removed — it cannot
			// hold user or agent data.
			_ = os.RemoveAll(wsPath)
			return PrepareResult{}, false, nil
		}
		return PrepareResult{}, false, fmt.Errorf("workspace path %s exists and is not a managed git worktree; refusing to delete", wsPath)
	}
	rollbackWorktree := func() {
		if !worktreeAdded {
			return
		}
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		m.worktreeMu.Lock()
		unlinkSharedDeps(wsPath)
		_, _ = runGit(cleanupCtx, worktreeRepoDir, "worktree", "remove", "--force", wsPath)
		_ = os.RemoveAll(wsPath)
		_, _ = runGit(cleanupCtx, worktreeRepoDir, "worktree", "prune")
		m.worktreeMu.Unlock()
		_, _ = runGit(cleanupCtx, worktreeRepoDir, "branch", "-D", branchName)
		if pinnedBaseCreated {
			_, _ = runGit(cleanupCtx, worktreeRepoDir, "update-ref", "-d", threadBaseRefName(threadID))
			pinnedBaseCreated = false
		}
		worktreeAdded = false
	}

	if strings.TrimSpace(ch.RepoPath) != "" {
		repoPath := filepath.Clean(strings.TrimSpace(ch.RepoPath))
		info, err := os.Stat(repoPath)
		if err != nil {
			return PrepareResult{}, fmt.Errorf("repo_path %s: %w", repoPath, err)
		}
		if !info.IsDir() {
			return PrepareResult{}, fmt.Errorf("repo_path %s is not a directory", repoPath)
		}

		ref, err := resolveLocalBaseRef(ctx, repoPath)
		if err != nil {
			if !ch.LocalWorktreeEnabled {
				unlock := m.lockRepo("path:" + repoPath)
				defer unlock()
				// Fallback to direct local directory mode when repo_path is not a Git repository
				// or is an initialized repository without any commits yet.
				if err := runSetupCmd(ctx, repoPath, ch.SetupCmd); err != nil {
					return PrepareResult{}, err
				}
				return PrepareResult{
					WorkspacePath: repoPath,
					WorkspaceType: "dir",
				}, nil
			}

			// Managed local snapshot mode for plain directories and unborn git repositories.
			sourceReal, serr := canonicalLocalSourcePath(repoPath, m.root)
			if serr != nil {
				return PrepareResult{}, fmt.Errorf("local worktree source path %s: %w", repoPath, serr)
			}
			unlock := m.lockRepo("localrepo:" + sourceReal)
			defer unlock()

			bareDir := m.localRepoBareDir(sourceReal)
			if wsInfo, statErr := os.Stat(wsPath); statErr == nil {
				if !wsInfo.IsDir() {
					return PrepareResult{}, fmt.Errorf("workspace path %s exists and is not a directory", wsPath)
				}
				inside, _ := runGit(ctx, wsPath, "rev-parse", "--is-inside-work-tree")
				if strings.TrimSpace(inside) == "true" {
					head, _ := runGit(ctx, wsPath, "symbolic-ref", "--short", "HEAD")
					if strings.TrimSpace(head) != branchName {
						return PrepareResult{}, fmt.Errorf("workspace path %s is checked out on branch %q, expected %q; refusing to overwrite", wsPath, strings.TrimSpace(head), branchName)
					}
					commonDir, cerr := repoCommonDir(ctx, wsPath)
					if cerr != nil {
						return PrepareResult{}, fmt.Errorf("resolve workspace git dir: %w", cerr)
					}
					if !sameGitDir(commonDir, bareDir) {
						return PrepareResult{}, fmt.Errorf("workspace path %s belongs to a different repository (%s != %s); refusing to reuse", wsPath, commonDir, bareDir)
					}
					meta, ok := readLocalRepoMeta(commonDir)
					if !ok || filepath.Clean(meta.SourcePath) != filepath.Clean(sourceReal) {
						return PrepareResult{}, fmt.Errorf("workspace path %s managed snapshot metadata mismatch; refusing to reuse", wsPath)
					}
					pinnedBase, berr := resolvePinnedBaseRefForWorktree(ctx, commonDir, wsPath)
					if berr != nil {
						return PrepareResult{}, berr
					}
					if _, serr := sanitizeLocalSnapshotDepLinks(ctx, wsPath, sourceReal); serr != nil {
						return PrepareResult{}, fmt.Errorf("sanitize managed snapshot dependency links: %w", serr)
					}
					return PrepareResult{
						WorkspacePath: wsPath,
						WorkspaceType: "worktree",
						BranchName:    branchName,
						BaseRef:       pinnedBase,
						LocalSnapshot: true,
						SourcePath:    sourceReal,
					}, nil
				}
				entries, rerr := os.ReadDir(wsPath)
				if rerr != nil {
					return PrepareResult{}, rerr
				}
				if len(entries) == 0 {
					_ = os.RemoveAll(wsPath)
				} else {
					return PrepareResult{}, fmt.Errorf("workspace path %s exists and is not a managed git worktree; refusing to delete", wsPath)
				}
			} else if !os.IsNotExist(statErr) {
				return PrepareResult{}, statErr
			}

			bareDir, err = m.ensureLocalSnapshotRepo(ctx, sourceReal)
			if err != nil {
				return PrepareResult{}, err
			}
			snapshotSHA, err := m.snapshotLocalSource(ctx, bareDir, sourceReal)
			if err != nil {
				return PrepareResult{}, err
			}
			if err := pinThreadBaseRef(ctx, bareDir, threadID, snapshotSHA); err != nil {
				return PrepareResult{}, fmt.Errorf("pin thread base ref: %w", err)
			}
			pinnedBaseCreated = true

			m.worktreeMu.Lock()
			_, addErr := runGit(ctx, bareDir, "worktree", "add", wsPath, "-b", branchName, snapshotSHA)
			if addErr != nil {
				_ = os.RemoveAll(wsPath)
				_, _ = runGit(ctx, bareDir, "worktree", "prune")
			}
			m.worktreeMu.Unlock()
			if addErr != nil {
				_, _ = runGit(ctx, bareDir, "update-ref", "-d", threadBaseRefName(threadID))
				pinnedBaseCreated = false
				return PrepareResult{}, fmt.Errorf("git worktree add from local snapshot: %w", addErr)
			}
			worktreeAdded = true
			worktreeRepoDir = bareDir
			baseRef = snapshotSHA
			localSnapshot = true
			sourcePath = sourceReal
		} else {
			unlock := m.lockRepo("path:" + repoPath)
			defer unlock()
			if res, ok, err := reuseExistingWorktree(repoPath); err != nil {
				return PrepareResult{}, err
			} else if ok {
				return res, nil
			}
			m.worktreeMu.Lock()
			_, addErr := runGit(ctx, repoPath, "worktree", "add", wsPath, "-b", branchName, ref)
			if addErr != nil {
				// wsPath was absent or an empty dir removed above, and
				// lockPath(wsPath) excludes every other Prepare of this
				// target — anything here is a partial creation of THIS call.
				_ = os.RemoveAll(wsPath)
				_, _ = runGit(ctx, repoPath, "worktree", "prune")
			}
			m.worktreeMu.Unlock()
			if addErr != nil {
				return PrepareResult{}, fmt.Errorf("git worktree add from repo_path: %w", addErr)
			}
			worktreeAdded = true
			worktreeRepoDir = repoPath
			baseRef = normalizeBaseRef(ctx, repoPath, ref)
		}
	} else {
		unlock := m.lockRepo("url:" + ch.RepoURL)
		defer unlock()

		sum := sha256.Sum256([]byte(ch.RepoURL))
		bareDir := filepath.Join(m.root, "_repos", hex.EncodeToString(sum[:8])+".git")
		if _, err := os.Stat(bareDir); os.IsNotExist(err) {
			if err := os.MkdirAll(filepath.Dir(bareDir), 0o755); err != nil {
				return PrepareResult{}, err
			}
			if _, err := runGit(ctx, "", "clone", "--bare", ch.RepoURL, bareDir); err != nil {
				return PrepareResult{}, fmt.Errorf("git clone --bare: %w", err)
			}
		}
		if _, err := runGit(ctx, bareDir, "fetch", "--prune", "origin", "+refs/heads/*:refs/remotes/origin/*"); err != nil {
			if _, err2 := runGit(ctx, bareDir, "fetch", "--prune"); err2 != nil {
				return PrepareResult{}, fmt.Errorf("git fetch: %w", err)
			}
		}
		ref, err := resolveBareBaseRef(ctx, bareDir)
		if err != nil {
			return PrepareResult{}, err
		}
		if res, ok, err := reuseExistingWorktree(bareDir); err != nil {
			return PrepareResult{}, err
		} else if ok {
			return res, nil
		}
		m.worktreeMu.Lock()
		_, addErr := runGit(ctx, bareDir, "worktree", "add", wsPath, "-b", branchName, ref)
		if addErr != nil {
			// Same lockPath guarantee as the repo_path branch: only this
			// call could have created wsPath.
			_ = os.RemoveAll(wsPath)
			_, _ = runGit(ctx, bareDir, "worktree", "prune")
		}
		m.worktreeMu.Unlock()
		if addErr != nil {
			return PrepareResult{}, fmt.Errorf("git worktree add from repo_url: %w", addErr)
		}
		worktreeAdded = true
		worktreeRepoDir = bareDir
		baseRef = normalizeBaseRef(ctx, bareDir, ref)
	}

	if err := EnsureInboxExcluded(ctx, wsPath); err != nil {
		rollbackWorktree()
		return PrepareResult{}, fmt.Errorf("exclude inbox in git: %w", err)
	}
	if strings.TrimSpace(ch.RepoPath) != "" {
		copySrc := ch.RepoPath
		if localSnapshot && sourcePath != "" {
			copySrc = sourcePath
		}
		if strings.TrimSpace(ch.CopyFiles) != "" {
			if err := syncCopyFiles(copySrc, wsPath, ch.CopyFiles); err != nil {
				rollbackWorktree()
				return PrepareResult{}, fmt.Errorf("sync copy_files: %w", err)
			}
		}
		if !localSnapshot && !m.isLocalSnapshotRepoDir(worktreeRepoDir) {
			linkSharedDeps(ctx, copySrc, wsPath)
		}
	}
	if err := runSetupCmd(ctx, wsPath, ch.SetupCmd); err != nil {
		rollbackWorktree()
		return PrepareResult{}, err
	}

	return PrepareResult{
		WorkspacePath: wsPath,
		WorkspaceType: "worktree",
		BranchName:    branchName,
		BaseRef:       baseRef,
		LocalSnapshot: localSnapshot,
		SourcePath:    sourcePath,
	}, nil
}

func syncCopyFiles(srcRoot, dstRoot, copyFiles string) error {
	parts := strings.FieldsFunc(copyFiles, func(r rune) bool {
		return r == ',' || r == '\n' || r == '\r' || r == ';'
	})
	for _, raw := range parts {
		rel := strings.TrimSpace(raw)
		if rel == "" {
			continue
		}
		srcAbs, err := ValidatePathInWorkspace(srcRoot, rel)
		if err != nil {
			return fmt.Errorf("invalid copy_files entry %q: %w", rel, err)
		}
		info, err := os.Stat(srcAbs)
		if err != nil {
			if os.IsNotExist(err) {
				continue // optional file not present in repo_path
			}
			return err
		}
		if info.IsDir() {
			continue
		}
		dstAbs, err := ValidatePathInWorkspace(dstRoot, rel)
		if err != nil {
			return fmt.Errorf("invalid dst copy_files entry %q: %w", rel, err)
		}
		if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
			return err
		}
		if err := copyFileContents(srcAbs, dstAbs, info.Mode().Perm()); err != nil {
			return err
		}
	}
	return nil
}

func copyFileContents(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	defer out.Close()
	_, err = io.Copy(out, in)
	return err
}

func runSetupCmd(ctx context.Context, wsPath, setupCmd string) error {
	cmdStr := strings.TrimSpace(setupCmd)
	if cmdStr == "" {
		return nil
	}
	runCtx, cancel := context.WithTimeout(ctx, setupTimeout)
	defer cancel()

	cmd := exec.Command("sh", "-c", cmdStr)
	cmd.Dir = wsPath
	setProcGroup(cmd)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	cmd.Stdout = &stderr

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start setup_cmd: %w", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()

	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("setup_cmd failed: %w (%s)", err, strings.TrimSpace(stderr.String()))
		}
		return nil
	case <-runCtx.Done():
		killProcGroup(cmd.Process.Pid)
		<-done
		return fmt.Errorf("setup_cmd timeout: %w", runCtx.Err())
	}
}

// CollectDiff inspects commits and a unified diff relative to baseRef. The patch is
// the net diff from the merge base to the current working tree, so committed,
// staged, and unstaged tracked changes are all included. Untracked files are
// appended as synthetic new-file diffs because plain git diff does not cover them.
func CollectDiff(ctx context.Context, wsPath, baseRef string, maxPatchBytes int) (DiffSummary, error) {
	return collectDiff(ctx, wsPath, baseRef, maxPatchBytes, true)
}

// CollectDiffSummary returns the same status/commit/stat fields as CollectDiff
// but never generates patch content: it skips the tracked-file git diff and
// the per-file patch half of untracked-file inspection. Use it for consumers
// (handoff notes) that only need the summary fields.
func CollectDiffSummary(ctx context.Context, wsPath, baseRef string) (DiffSummary, error) {
	return collectDiff(ctx, wsPath, baseRef, 0, false)
}

func collectDiff(ctx context.Context, wsPath, baseRef string, maxPatchBytes int, includePatch bool) (DiffSummary, error) {
	if maxPatchBytes <= 0 {
		maxPatchBytes = 256 * 1024
	}
	var out DiffSummary
	if meta, _, ok := detectLocalSnapshotRepo(ctx, wsPath); ok {
		out.LocalSnapshot = true
		out.SourcePath = meta.SourcePath
	}
	dirty, porcelain, err := CheckDirty(ctx, wsPath)
	if err != nil {
		return out, err
	}
	out.Dirty = dirty
	out.DirtyStatus = porcelain
	if head, err := runGit(ctx, wsPath, "rev-parse", "HEAD"); err == nil {
		out.HeadSHA = strings.TrimSpace(head)
	}
	if upstream, err := runGit(ctx, wsPath, "rev-parse", "--verify", "@{u}"); err == nil {
		out.UpstreamSHA = strings.TrimSpace(upstream)
	} else if branch, err := runGit(ctx, wsPath, "symbolic-ref", "--quiet", "--short", "HEAD"); err == nil {
		// No upstream configured (e.g. tracking was never set): fall back to
		// the remote-tracking ref so already-pushed commits stay excluded.
		// symbolic-ref fails on detached HEAD, which is skipped here.
		if branch = strings.TrimSpace(branch); branch != "" {
			if upstream, err := runGit(ctx, wsPath, "rev-parse", "--verify", "refs/remotes/origin/"+branch); err == nil {
				out.UpstreamSHA = strings.TrimSpace(upstream)
			}
		}
	}

	ref := strings.TrimSpace(baseRef)
	if ref == "" {
		ref = "HEAD~1"
		if _, err := runGit(ctx, wsPath, "rev-parse", "--verify", ref); err != nil {
			ref = "HEAD"
		}
	}
	resolvedRef, refErr := runGit(ctx, wsPath, "rev-parse", "--verify", ref)
	if refErr == nil {
		out.BaseSHA = strings.TrimSpace(resolvedRef)
	}

	if commits, err := runGit(ctx, wsPath, "log", "--oneline", ref+"..HEAD"); err == nil {
		out.Commits = strings.TrimSpace(commits)
	}

	diffBase := ref
	if mergeBase, err := runGit(ctx, wsPath, "merge-base", ref, "HEAD"); err == nil && strings.TrimSpace(mergeBase) != "" {
		diffBase = strings.TrimSpace(mergeBase)
	} else if refErr != nil {
		diffBase = "HEAD"
	}
	if stat, err := runGit(ctx, wsPath, "diff", "--stat", diffBase, "--"); err == nil {
		out.Stat = strings.TrimSpace(stat)
	}
	if includePatch {
		if patch, err := runGit(ctx, wsPath, "diff", diffBase, "--"); err == nil {
			out.Patch = patch
		}
	}

	untrackedStat, untrackedPatch := collectUntrackedDiffs(ctx, wsPath, includePatch)
	if untrackedStat != "" {
		if out.Stat != "" {
			out.Stat += "\n"
		}
		out.Stat += untrackedStat
	}
	if untrackedPatch != "" {
		if out.Patch != "" && !strings.HasSuffix(out.Patch, "\n") {
			out.Patch += "\n"
		}
		out.Patch += untrackedPatch
	}

	if out.Patch != "" {
		out.LineCount = strings.Count(out.Patch, "\n")
		if !strings.HasSuffix(out.Patch, "\n") {
			out.LineCount++
		}
		if len(out.Patch) > maxPatchBytes {
			cut := out.Patch[:maxPatchBytes]
			if idx := strings.LastIndex(cut, "\n"); idx > 0 {
				cut = cut[:idx+1]
			}
			out.Patch = cut
			out.Truncated = true
		}
	}
	return out, nil
}

func collectUntrackedDiffs(ctx context.Context, wsPath string, includePatch bool) (statOut, patchOut string) {
	raw, err := runGit(ctx, wsPath, "ls-files", "--others", "--exclude-standard", "-z")
	if err != nil || raw == "" {
		return "", ""
	}
	var paths []string
	for _, item := range strings.Split(raw, "\x00") {
		if item != "" {
			paths = append(paths, item)
		}
	}
	sort.Strings(paths)
	var stats, patches []string
	for _, rel := range paths {
		stat, patch, err := diffUntrackedFile(ctx, wsPath, rel, includePatch)
		if err != nil {
			continue
		}
		if strings.TrimSpace(stat) != "" {
			stats = append(stats, strings.TrimSpace(stat))
		}
		if patch != "" {
			patches = append(patches, patch)
		}
	}
	return strings.Join(stats, "\n"), strings.Join(patches, "")
}

func diffUntrackedFile(ctx context.Context, wsPath, rel string, includePatch bool) (string, string, error) {
	cmd := exec.CommandContext(ctx, "git", "diff", "--no-index", "--stat", "--", "/dev/null", rel)
	cmd.Dir = wsPath
	var statOut bytes.Buffer
	cmd.Stdout = &statOut
	statErr := cmd.Run()

	var patchOut bytes.Buffer
	var patchErr error
	if includePatch {
		cmd = exec.CommandContext(ctx, "git", "diff", "--no-index", "--", "/dev/null", rel)
		cmd.Dir = wsPath
		cmd.Stdout = &patchOut
		patchErr = cmd.Run()
		// git diff --no-index exits 1 when differences exist, which is the expected case here.
		if patchErr != nil {
			if exitErr, ok := patchErr.(*exec.ExitError); !ok || exitErr.ExitCode() != 1 {
				return "", "", patchErr
			}
		}
	}
	if statErr != nil {
		if exitErr, ok := statErr.(*exec.ExitError); !ok || exitErr.ExitCode() != 1 {
			return "", "", statErr
		}
	}
	return statOut.String(), patchOut.String(), nil
}

// GitHubCompareURL derives a GitHub compare URL from repoURL, baseRef, and branchName.
func GitHubCompareURL(repoURL, baseRef, branchName string) string {
	u := strings.TrimSpace(repoURL)
	base := strings.TrimSpace(baseRef)
	branch := strings.TrimSpace(branchName)
	if u == "" || base == "" || branch == "" {
		return ""
	}
	var ownerRepo string
	switch {
	case strings.HasPrefix(u, "https://github.com/"):
		ownerRepo = strings.TrimPrefix(u, "https://github.com/")
	case strings.HasPrefix(u, "http://github.com/"):
		ownerRepo = strings.TrimPrefix(u, "http://github.com/")
	case strings.HasPrefix(u, "git@github.com:"):
		ownerRepo = strings.TrimPrefix(u, "git@github.com:")
	case strings.HasPrefix(u, "ssh://git@github.com/"):
		ownerRepo = strings.TrimPrefix(u, "ssh://git@github.com/")
	default:
		return ""
	}
	ownerRepo = strings.TrimSuffix(strings.Trim(ownerRepo, "/"), ".git")
	if strings.Count(ownerRepo, "/") != 1 {
		return ""
	}
	return fmt.Sprintf("https://github.com/%s/compare/%s...%s", ownerRepo, url.PathEscape(base), url.PathEscape(branch))
}

// --- Project Memory (MEMORY.md) ---

func (m *Manager) MemoryPath(channelID string) string {
	cleaned := unsafeFilenameRe.ReplaceAllString(strings.TrimSpace(channelID), "_")
	if cleaned == "" {
		cleaned = "default"
	}
	return filepath.Join(m.root, "_memory", cleaned+".md")
}

func (m *Manager) ReadChannelMemory(channelID string, maxBytes int) (string, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMemoryMax
	}
	m.memMu.Lock()
	defer m.memMu.Unlock()
	b, err := os.ReadFile(m.MemoryPath(channelID))
	if err != nil {
		if os.IsNotExist(err) {
			return "", nil
		}
		return "", err
	}
	if len(b) > maxBytes {
		b = b[len(b)-maxBytes:]
		// The tail cut may land in the middle of a multi-byte rune; drop
		// the partial leading sequence so the result stays valid UTF-8.
		for len(b) > 0 && !utf8.RuneStart(b[0]) {
			b = b[1:]
		}
	}
	return strings.TrimSpace(string(b)), nil
}

func (m *Manager) WriteChannelMemory(channelID, content string) error {
	defer m.track()()
	m.memMu.Lock()
	defer m.memMu.Unlock()
	p := m.MemoryPath(channelID)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	trimmed := strings.TrimSpace(content)
	if trimmed != "" {
		trimmed += "\n"
	}
	return os.WriteFile(p, []byte(trimmed), 0o644)
}

func (m *Manager) AppendChannelMemory(channelID, note string, maxBytes int) error {
	defer m.track()()
	if maxBytes <= 0 {
		maxBytes = DefaultMemoryMax
	}
	note = strings.TrimSpace(note)
	if note == "" {
		return fmt.Errorf("empty memory note")
	}
	m.memMu.Lock()
	defer m.memMu.Unlock()
	p := m.MemoryPath(channelID)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		return err
	}
	existing, err := os.ReadFile(p)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	line := fmt.Sprintf("- [%s] %s", time.Now().Format("2006-01-02"), note)
	var lines []string
	for _, l := range strings.Split(strings.TrimSpace(string(existing)), "\n") {
		if strings.TrimSpace(l) != "" {
			lines = append(lines, l)
		}
	}
	lines = append(lines, line)
	joined := strings.Join(lines, "\n") + "\n"
	for len(joined) > maxBytes && len(lines) > 1 {
		lines = lines[1:]
		joined = strings.Join(lines, "\n") + "\n"
	}
	return os.WriteFile(p, []byte(joined), 0o644)
}

// EnsureInboxExcluded writes .agent-channel-inbox/ into the repository's info/exclude file.
func EnsureInboxExcluded(ctx context.Context, wsPath string) error {
	return ensureGitExcludeEntry(ctx, wsPath, InboxDirName+"/")
}

// InboxPath prepares a sanitized attachment path inside .agent-channel-inbox/ with message ID prefix.
func InboxPath(wsPath, discordMsgID, origName string) (absPath, relPath string, err error) {
	base := filepath.Base(strings.TrimSpace(origName))
	if base == "" || base == "." || base == ".." {
		base = "attachment"
	}
	sanitized := unsafeFilenameRe.ReplaceAllString(base, "_")
	sanitized = strings.TrimLeft(sanitized, ".")
	if sanitized == "" {
		sanitized = "attachment"
	}
	if len(sanitized) > 120 {
		ext := filepath.Ext(sanitized)
		if len(ext) > 20 {
			ext = ""
		}
		sanitized = sanitized[:120-len(ext)] + ext
	}
	prefix := unsafeFilenameRe.ReplaceAllString(discordMsgID, "")
	if prefix == "" {
		prefix = "msg"
	}
	fileName := prefix + "_" + sanitized
	inboxDir := filepath.Join(wsPath, InboxDirName)
	if err := os.MkdirAll(inboxDir, 0o755); err != nil {
		return "", "", err
	}
	absPath = filepath.Join(inboxDir, fileName)
	relPath = filepath.ToSlash(filepath.Join(InboxDirName, fileName))
	return absPath, relPath, nil
}

// ValidatePathInWorkspace resolves symlinks up to the nearest existing ancestor directory
// so creating new files or nested subdirectories works while symlink escapes are blocked.
func ValidatePathInWorkspace(wsPath, targetPath string) (string, error) {
	wsReal, err := filepath.EvalSymlinks(wsPath)
	if err != nil {
		return "", fmt.Errorf("eval workspace path: %w", err)
	}
	wsReal = filepath.Clean(wsReal)

	candidate := targetPath
	if !filepath.IsAbs(candidate) {
		candidate = filepath.Join(wsReal, candidate)
	}
	candidate = filepath.Clean(candidate)

	cur := candidate
	var tail []string
	for {
		_, statErr := os.Lstat(cur)
		if statErr == nil {
			break
		}
		if !os.IsNotExist(statErr) {
			return "", fmt.Errorf("stat ancestor %s: %w", cur, statErr)
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", fmt.Errorf("no existing ancestor for %s", candidate)
		}
		tail = append([]string{filepath.Base(cur)}, tail...)
		cur = parent
	}

	evalAncestor, err := filepath.EvalSymlinks(cur)
	if err != nil {
		return "", fmt.Errorf("eval ancestor %s: %w", cur, err)
	}
	parts := append([]string{evalAncestor}, tail...)
	resolved := filepath.Clean(filepath.Join(parts...))

	rel, err := filepath.Rel(wsReal, resolved)
	if err != nil {
		return "", fmt.Errorf("rel path: %w", err)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("path %q escapes workspace %q", targetPath, wsReal)
	}
	return resolved, nil
}

// CheckDirty returns true and porcelain output if a git workspace has uncommitted changes.
func CheckDirty(ctx context.Context, wsPath string) (bool, string, error) {
	out, err := runGit(ctx, wsPath, "status", "--porcelain")
	if err != nil {
		return false, "", err
	}
	trimmed := strings.TrimSpace(out)
	return trimmed != "", trimmed, nil
}

// CheckTrackedDirty returns true and porcelain output if a git workspace has
// uncommitted changes to tracked files, ignoring untracked files.
func CheckTrackedDirty(ctx context.Context, wsPath string) (bool, string, error) {
	out, err := runGit(ctx, wsPath, "status", "--porcelain", "--untracked-files=no")
	if err != nil {
		return false, "", err
	}
	trimmed := strings.TrimSpace(out)
	return trimmed != "", trimmed, nil
}

// PushBranch pushes an agent-thread-* branch to origin. Refuses non-thread branches
// and managed local snapshot workspaces.
func PushBranch(ctx context.Context, wsPath, branchName string) error {
	return pushBranchBounded(ctx, wsPath, branchName)
}

// Cleanup removes a workspace cleanly using git worktree remove + prune when applicable.
// Direct local directory workspaces ("dir") and any path outside m.root are never removed.
func (m *Manager) Cleanup(ctx context.Context, wsPath, wsType string) error {
	defer m.track()()
	if wsType == "dir" || strings.TrimSpace(wsPath) == "" {
		return nil
	}
	if !m.isManagedPath(wsPath) {
		return nil
	}
	// Serialize removal against Prepare's check-then-create on the same
	// target path — a cleanup must never delete a worktree a concurrent
	// Prepare just created or is reusing.
	unlockPath := m.lockPath(wsPath)
	defer unlockPath()
	if wsType == "worktree" {
		m.worktreeMu.Lock()
		unlinkSharedDeps(wsPath)
		if commonDir, err := runGit(ctx, wsPath, "rev-parse", "--git-common-dir"); err == nil {
			commonDir = strings.TrimSpace(commonDir)
			if !filepath.IsAbs(commonDir) {
				commonDir = filepath.Join(wsPath, commonDir)
			}
			_, _ = runGit(ctx, commonDir, "worktree", "remove", "--force", wsPath)
			_ = os.RemoveAll(wsPath)
			_, _ = runGit(ctx, commonDir, "worktree", "prune")
		}
		m.worktreeMu.Unlock()
	}
	return os.RemoveAll(wsPath)
}

func (m *Manager) isManagedPath(wsPath string) bool {
	if strings.TrimSpace(m.root) == "" || strings.TrimSpace(wsPath) == "" {
		return false
	}
	rootAbs, err := filepath.Abs(m.root)
	if err != nil {
		return false
	}
	targetAbs, err := filepath.Abs(wsPath)
	if err != nil {
		return false
	}
	rel, err := filepath.Rel(rootAbs, targetAbs)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	// If both root and target exist on disk, also verify after resolving symlinks.
	if rootReal, err1 := filepath.EvalSymlinks(rootAbs); err1 == nil {
		if targetReal, err2 := filepath.EvalSymlinks(targetAbs); err2 == nil {
			relReal, err3 := filepath.Rel(rootReal, targetReal)
			if err3 != nil || relReal == "." || relReal == ".." || strings.HasPrefix(relReal, ".."+string(filepath.Separator)) {
				return false
			}
		}
	}
	return true
}

func resolveLocalBaseRef(ctx context.Context, repoPath string) (string, error) {
	// Require HEAD to resolve to a real commit first; an unborn branch in a freshly `git init`
	// repo succeeds on `symbolic-ref --short HEAD` but cannot be used for `git worktree add`.
	if _, err := runGit(ctx, repoPath, "rev-parse", "--verify", "HEAD"); err != nil {
		return "", fmt.Errorf("cannot resolve base ref in %s", repoPath)
	}
	if out, err := runGit(ctx, repoPath, "symbolic-ref", "--short", "HEAD"); err == nil {
		if ref := strings.TrimSpace(out); ref != "" {
			return ref, nil
		}
	}
	return "HEAD", nil
}

func resolveBareBaseRef(ctx context.Context, bareDir string) (string, error) {
	if out, err := runGit(ctx, bareDir, "symbolic-ref", "refs/remotes/origin/HEAD"); err == nil {
		if ref := strings.TrimSpace(out); ref != "" {
			return ref, nil
		}
	}
	for _, candidate := range []string{"refs/remotes/origin/main", "refs/remotes/origin/master", "refs/heads/main", "refs/heads/master", "HEAD"} {
		if _, err := runGit(ctx, bareDir, "rev-parse", "--verify", candidate); err == nil {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("cannot resolve base ref in bare repo %s", bareDir)
}

func normalizeBaseRef(ctx context.Context, repoDir, ref string) string {
	cleaned := strings.TrimSpace(ref)
	cleaned = strings.TrimPrefix(cleaned, "refs/remotes/origin/")
	cleaned = strings.TrimPrefix(cleaned, "refs/heads/")
	if cleaned == "" || cleaned == "HEAD" {
		if sha, err := runGit(ctx, repoDir, "rev-parse", "--short", "HEAD"); err == nil {
			return strings.TrimSpace(sha)
		}
	}
	return cleaned
}

// sameGitDir compares two git common-dir paths, tolerating symlinked
// prefixes (e.g. /tmp -> /private/tmp) that git and the OS may report
// differently.
func sameGitDir(a, b string) bool {
	if a == b {
		return true
	}
	ra, errA := filepath.EvalSymlinks(a)
	rb, errB := filepath.EvalSymlinks(b)
	return errA == nil && errB == nil && ra == rb
}

func runGit(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	if dir != "" {
		cmd.Dir = dir
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return stdout.String(), nil
}

func threadBranchName(id string) string {
	trimmed := strings.TrimSpace(id)
	cleaned := unsafeFilenameRe.ReplaceAllString(trimmed, "")
	sum := sha256.Sum256([]byte(trimmed))
	digest := hex.EncodeToString(sum[:4])
	if cleaned == "" {
		return "agent-thread-" + digest
	}
	runes := []rune(cleaned)
	if len(runes) > 40 {
		cleaned = string(runes[:40])
	}
	return "agent-thread-" + cleaned + "-" + digest
}
