package workspace

import (
	"context"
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

// linkSharedDeps best-effort symlinks gitignored dependency directories
// (node_modules, .venv, venv) from srcRoot into dstRoot up to depth 2 so
// newly created worktrees can run tests/builds immediately without reinstalling
// heavy dependencies. Never modifies tracked paths or fails worktree setup.
func linkSharedDeps(ctx context.Context, srcRoot, dstRoot string) int {
	srcClean := filepath.Clean(strings.TrimSpace(srcRoot))
	dstClean := filepath.Clean(strings.TrimSpace(dstRoot))
	if srcClean == "" || dstClean == "" || srcClean == "." || dstClean == "." || srcClean == dstClean {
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
