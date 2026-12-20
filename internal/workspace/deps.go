package workspace

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

var gitExcludeMu sync.Mutex

const maxSharedDepDepth = 2

var sharedDepDirNames = map[string]bool{
	"node_modules": true,
	".venv":        true,
	"venv":         true,
}

var skipWalkDirNames = map[string]bool{
	".git":                 true,
	"node_modules":         true,
	".venv":                true,
	"venv":                 true,
	"vendor":               true,
	"dist":                 true,
	"build":                true,
	".next":                true,
	"target":               true,
	".agent-channel-inbox": true,
}

func (m *Manager) isLocalSnapshotRepoDir(commonDir string) bool {
	if _, ok := readLocalRepoMeta(commonDir); ok {
		return true
	}
	return m != nil && m.isManagedLocalSnapshotCommonDir(commonDir)
}

func isLocalSnapshotWorkspace(ctx context.Context, wsPath string) bool {
	_, _, ok := detectLocalSnapshotRepo(ctx, wsPath)
	return ok
}

// linkSharedDeps best-effort symlinks gitignored dependency directories
// (node_modules, .venv, venv) from srcRoot into dstRoot up to depth 2 so
// newly created worktrees can run tests/builds immediately without reinstalling
// heavy dependencies. Never modifies tracked paths or fails worktree setup.
// Managed local snapshot worktrees are excluded so writable dependency symlinks
// never expose the source directory; they use independent dependencies instead.
func linkSharedDeps(ctx context.Context, srcRoot, dstRoot string) int {
	srcClean := filepath.Clean(strings.TrimSpace(srcRoot))
	dstClean := filepath.Clean(strings.TrimSpace(dstRoot))
	if srcClean == "" || dstClean == "" || srcClean == "." || dstClean == "." || srcClean == dstClean {
		return 0
	}
	if isLocalSnapshotWorkspace(ctx, dstClean) || isLocalSnapshotWorkspace(ctx, srcClean) {
		return 0
	}
	srcInfo, err := os.Stat(srcClean)
	if err != nil || !srcInfo.IsDir() {
		return 0
	}
	dstInfo, err := os.Stat(dstClean)
	if err != nil || !dstInfo.IsDir() {
		return 0
	}

	var candidates []string
	var walk func(dir, rel string, depth int)
	walk = func(dir, rel string, depth int) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return
		}
		for _, entry := range entries {
			name := entry.Name()
			entryRel := name
			if rel != "" {
				entryRel = filepath.Join(rel, name)
			}
			if sharedDepDirNames[name] {
				candidates = append(candidates, entryRel)
				continue
			}
			if depth >= maxSharedDepDepth || skipWalkDirNames[name] {
				continue
			}
			// Do not follow arbitrary subdirectories that are symlinks.
			if entry.Type()&os.ModeSymlink != 0 || !entry.IsDir() {
				continue
			}
			walk(filepath.Join(dir, name), entryRel, depth+1)
		}
	}
	walk(srcClean, "", 0)

	linked := 0
	for _, relPath := range candidates {
		srcPath := filepath.Join(srcClean, relPath)
		realSrc, err := filepath.EvalSymlinks(srcPath)
		if err != nil {
			continue
		}
		if info, err := os.Stat(realSrc); err != nil || !info.IsDir() {
			continue
		}
		dstPath := filepath.Join(dstClean, relPath)
		parentInfo, err := os.Stat(filepath.Dir(dstPath))
		if err != nil || !parentInfo.IsDir() {
			continue
		}
		if _, err := os.Lstat(dstPath); !os.IsNotExist(err) {
			continue
		}
		relSlash := filepath.ToSlash(relPath)
		dirIgnored := false
		if _, err := runGit(ctx, dstClean, "check-ignore", "-q", "--", relSlash); err != nil {
			if _, dirErr := runGit(ctx, dstClean, "check-ignore", "-q", "--", relSlash+"/"); dirErr != nil {
				continue
			}
			dirIgnored = true
		}
		if tracked, err := runGit(ctx, dstClean, "ls-files", "--", relSlash); err != nil || strings.TrimSpace(tracked) != "" {
			continue
		}
		if err := os.Symlink(realSrc, dstPath); err != nil {
			continue
		}
		if dirIgnored {
			// Trailing-slash .gitignore rules (e.g. "web/node_modules/") match
			// directories but not symlinks in `git status`; add "/<relSlash>"
			// to the repository's info/exclude so CheckDirty stays clean.
			if _, err := runGit(ctx, dstClean, "check-ignore", "-q", "--", relSlash); err != nil {
				_ = ensureGitExcludeEntry(ctx, dstClean, "/"+relSlash)
			}
		}
		linked++
	}
	return linked
}

func ensureGitExcludeEntry(ctx context.Context, wsPath, entry string) error {
	gitExcludeMu.Lock()
	defer gitExcludeMu.Unlock()

	commonDir, err := repoCommonDir(ctx, wsPath)
	if err != nil {
		return err
	}
	excludePath := filepath.Join(commonDir, "info", "exclude")
	if err := os.MkdirAll(filepath.Dir(excludePath), 0o755); err != nil {
		return err
	}
	existing, _ := os.ReadFile(excludePath)
	for _, line := range strings.Split(string(existing), "\n") {
		if strings.TrimSpace(line) == entry {
			return nil
		}
	}
	f, err := os.OpenFile(excludePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	if len(existing) > 0 && existing[len(existing)-1] != '\n' {
		_, _ = f.WriteString("\n")
	}
	_, err = f.WriteString(entry + "\n")
	return err
}

// sanitizeLocalSnapshotDepLinks inspects an existing managed local snapshot
// worktree for historical dependency symlinks (node_modules, .venv, venv)
// that point to the source directory or anywhere outside the worktree.
// Only untracked symlink entries themselves are unlinked; link targets and
// independent real directories are never deleted or modified. A tracked unsafe
// symlink causes an error instead of being deleted.
func sanitizeLocalSnapshotDepLinks(ctx context.Context, wsPath, sourcePath string) (int, error) {
	wsReal, err := filepath.EvalSymlinks(filepath.Clean(strings.TrimSpace(wsPath)))
	if err != nil {
		return 0, fmt.Errorf("eval worktree path %s: %w", wsPath, err)
	}
	wsReal = filepath.Clean(wsReal)

	var srcReal string
	if trimmed := strings.TrimSpace(sourcePath); trimmed != "" {
		resolved, serr := evalDeepestPath(trimmed)
		if serr != nil {
			return 0, fmt.Errorf("eval source path %s: %w", sourcePath, serr)
		}
		srcReal = resolved
	}

	type unsafeLink struct {
		full     string
		relSlash string
		target   string
	}
	var toUnlink []unsafeLink
	var walkErr error
	var walk func(dir, rel string)
	walk = func(dir, rel string) {
		if walkErr != nil {
			return
		}
		entries, rerr := os.ReadDir(dir)
		if rerr != nil {
			walkErr = fmt.Errorf("read dir %s: %w", dir, rerr)
			return
		}
		for _, entry := range entries {
			name := entry.Name()
			if name == ".git" || name == InboxDirName {
				continue
			}
			full := filepath.Join(dir, name)
			entryRel := name
			if rel != "" {
				entryRel = rel + "/" + name
			}
			linfo, lerr := os.Lstat(full)
			if lerr != nil {
				if os.IsNotExist(lerr) {
					continue
				}
				walkErr = fmt.Errorf("lstat %s: %w", full, lerr)
				return
			}
			if sharedDepDirNames[name] {
				if linfo.Mode()&os.ModeSymlink == 0 {
					continue
				}
				target, rlinkErr := os.Readlink(full)
				if rlinkErr != nil {
					walkErr = fmt.Errorf("readlink %s: %w", full, rlinkErr)
					return
				}
				targetAbs := target
				if !filepath.IsAbs(targetAbs) {
					targetAbs = filepath.Join(filepath.Dir(full), targetAbs)
				}
				targetAbs = filepath.Clean(targetAbs)

				unsafe := false
				resolvedTarget, evalErr := evalDeepestPath(targetAbs)
				if evalErr != nil {
					unsafe = true
				} else if !isSameOrUnder(resolvedTarget, wsReal) || (srcReal != "" && isSameOrUnder(resolvedTarget, srcReal)) {
					unsafe = true
				}
				if unsafe {
					toUnlink = append(toUnlink, unsafeLink{
						full:     full,
						relSlash: filepath.ToSlash(entryRel),
						target:   target,
					})
				}
				continue
			}
			if linfo.Mode()&os.ModeSymlink != 0 || !linfo.IsDir() {
				continue
			}
			walk(full, entryRel)
		}
	}
	walk(wsReal, "")
	if walkErr != nil {
		return 0, walkErr
	}

	removed := 0
	for _, item := range toUnlink {
		tracked, gerr := runGit(ctx, wsReal, "ls-files", "--", item.relSlash)
		if gerr != nil {
			return removed, fmt.Errorf("check tracked status for %s: %w", item.relSlash, gerr)
		}
		if strings.TrimSpace(tracked) != "" {
			return removed, fmt.Errorf("refusing to reuse managed local snapshot worktree %s: tracked dependency symlink %s -> %s", wsReal, item.relSlash, item.target)
		}
		linfo, lerr := os.Lstat(item.full)
		if lerr != nil {
			if os.IsNotExist(lerr) {
				continue
			}
			return removed, fmt.Errorf("lstat %s: %w", item.full, lerr)
		}
		if linfo.Mode()&os.ModeSymlink == 0 {
			continue
		}
		if rerr := os.Remove(item.full); rerr != nil && !os.IsNotExist(rerr) {
			return removed, fmt.Errorf("remove unsafe dependency symlink %s: %w", item.relSlash, rerr)
		}
		removed++
	}
	return removed, nil
}

// unlinkSharedDeps removes symlinks created for shared dependency directories
// before git worktree removal. Real directories are never touched.
func unlinkSharedDeps(root string) {
	cleanRoot := filepath.Clean(strings.TrimSpace(root))
	if cleanRoot == "" || cleanRoot == "." {
		return
	}
	var walk func(dir string, depth int)
	walk = func(dir string, depth int) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return
		}
		for _, entry := range entries {
			name := entry.Name()
			full := filepath.Join(dir, name)
			if sharedDepDirNames[name] {
				if info, lerr := os.Lstat(full); lerr == nil && info.Mode()&os.ModeSymlink != 0 {
					_ = os.Remove(full)
				}
				continue
			}
			if depth >= maxSharedDepDepth || skipWalkDirNames[name] {
				continue
			}
			if entry.Type()&os.ModeSymlink != 0 || !entry.IsDir() {
				continue
			}
			walk(full, depth+1)
		}
	}
	walk(cleanRoot, 0)
}
