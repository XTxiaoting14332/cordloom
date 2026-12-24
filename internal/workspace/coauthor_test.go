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

func runGitWithEnv(t *testing.T, dir string, env []string, args ...string) (string, error) {
	t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	if env != nil {
		cmd.Env = env
	}
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func mustGitWithEnv(t *testing.T, dir string, env []string, args ...string) string {
	t.Helper()
	out, err := runGitWithEnv(t, dir, env, args...)
	if err != nil {
		t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return out
}

func writeExecutable(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func commitMessage(t *testing.T, dir, rev string) string {
	t.Helper()
	return mustGitWithEnv(t, dir, nil, "log", "-1", "--format=%B", rev)
}

func commitAuthor(t *testing.T, dir, rev string) string {
	t.Helper()
	return mustGitWithEnv(t, dir, nil, "log", "-1", "--format=%an <%ae>", rev)
}

func countCoAuthorOccurrences(msg string) int {
	lowerEmail := strings.ToLower("<" + GitCoAuthorEmail + ">")
	count := 0
	for _, line := range strings.Split(msg, "\n") {
		trim := strings.TrimSpace(line)
		if strings.HasPrefix(strings.ToLower(trim), "co-authored-by:") && strings.Contains(strings.ToLower(trim), lowerEmail) {
			count++
		}
	}
	return count
}

func TestIsGitCoAuthorEnabledSetting(t *testing.T) {
	cases := []struct {
		name string
		val  string
		ok   bool
		want bool
	}{
		{"missing", "", false, false},
		{"zero", "0", true, false},
		{"padded zero", " 0 ", true, false},
		{"one", "1", true, true},
		{"padded one", " 1\n", true, true},
		{"other", "true", true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsGitCoAuthorEnabledSetting(tc.val, tc.ok); got != tc.want {
				t.Fatalf("IsGitCoAuthorEnabledSetting(%q, %v) = %v, want %v", tc.val, tc.ok, got, tc.want)
			}
		})
	}
}

func TestEnsureCoAuthorTrailer(t *testing.T) {
	cases := []struct {
		name string
		in   string
		want string
	}{
		{
			name: "empty unchanged",
			in:   "",
			want: "",
		},
		{
			name: "whitespace unchanged",
			in:   "  \n\t ",
			want: "  \n\t ",
		},
		{
			name: "simple subject",
			in:   "dag task t1 (executor)",
			want: "dag task t1 (executor)\n\n" + GitCoAuthorTrailer,
		},
		{
			name: "preserves trailing newline",
			in:   "feat: add thing\n",
			want: "feat: add thing\n\n" + GitCoAuthorTrailer + "\n",
		},
		{
			name: "body paragraph gets blank line",
			in:   "feat: add thing\n\nDetailed explanation.",
			want: "feat: add thing\n\nDetailed explanation.\n\n" + GitCoAuthorTrailer,
		},
		{
			name: "appends to signed-off-by trailer block",
			in:   "feat: add thing\n\nSigned-off-by: Alice <alice@example.com>",
			want: "feat: add thing\n\nSigned-off-by: Alice <alice@example.com>\n" + GitCoAuthorTrailer,
		},
		{
			name: "keeps other co-author",
			in:   "feat: add thing\n\nCo-Authored-By: Bob <bob@example.com>\n",
			want: "feat: add thing\n\nCo-Authored-By: Bob <bob@example.com>\n" + GitCoAuthorTrailer + "\n",
		},
		{
			name: "exact duplicate untouched",
			in:   "feat: add thing\n\n" + GitCoAuthorTrailer + "\n",
			want: "feat: add thing\n\n" + GitCoAuthorTrailer + "\n",
		},
		{
			name: "case-insensitive email dedup with different name",
			in:   "feat: add thing\n\nCo-Authored-By: Another Bot <371207117+cordloom-bot@USERS.NOREPLY.GITHUB.COM>\n",
			want: "feat: add thing\n\nCo-Authored-By: Another Bot <371207117+cordloom-bot@USERS.NOREPLY.GITHUB.COM>\n",
		},
		{
			name: "same email under different trailer key still adds co-author",
			in:   "feat: add thing\n\nSigned-off-by: Cordloom <" + GitCoAuthorEmail + ">\n",
			want: "feat: add thing\n\nSigned-off-by: Cordloom <" + GitCoAuthorEmail + ">\n" + GitCoAuthorTrailer + "\n",
		},
		{
			name: "preserves CRLF",
			in:   "feat: crlf\r\n\r\nSigned-off-by: Alice <alice@example.com>\r\n",
			want: "feat: crlf\r\n\r\nSigned-off-by: Alice <alice@example.com>\r\n" + GitCoAuthorTrailer + "\r\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := EnsureCoAuthorTrailer(tc.in); got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestGitCoAuthorHooksRealRepoAndBareRemote(t *testing.T) {
	tmp := t.TempDir()
	bare := filepath.Join(tmp, "origin.git")
	repo := filepath.Join(tmp, "repo")
	otherWT := filepath.Join(tmp, "other-wt")

	mustGitWithEnv(t, tmp, nil, "init", "--bare", bare)
	mustGitWithEnv(t, tmp, nil, "clone", bare, repo)
	mustGitWithEnv(t, repo, nil, "checkout", "-b", "main")
	mustGitWithEnv(t, repo, nil, "config", "user.name", "Alice")
	mustGitWithEnv(t, repo, nil, "config", "user.email", "alice@example.com")
	if err := os.WriteFile(filepath.Join(repo, "README.md"), []byte("init\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustGitWithEnv(t, repo, nil, "add", "README.md")
	mustGitWithEnv(t, repo, nil, "commit", "-m", "chore: init")
	mustGitWithEnv(t, repo, nil, "push", "-u", "origin", "main")

	hooks, err := NewGitCoAuthorHooks(false)
	if err != nil {
		t.Fatalf("NewGitCoAuthorHooks: %v", err)
	}
	defer func() {
		if err := hooks.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if _, err := os.Stat(hooks.Dir()); !os.IsNotExist(err) {
			t.Fatalf("managed hooks dir not removed: %v", err)
		}
	}()

	env := hooks.Env(os.Environ())

	// 1. Disabled: no trailer, author preserved.
	if err := os.WriteFile(filepath.Join(repo, "a.txt"), []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustGitWithEnv(t, repo, env, "add", "a.txt")
	mustGitWithEnv(t, repo, env, "commit", "-m", "feat: off")
	if msg := commitMessage(t, repo, "HEAD"); strings.Contains(msg, GitCoAuthorEmail) {
		t.Fatalf("disabled commit unexpectedly had trailer: %q", msg)
	}
	if author := commitAuthor(t, repo, "HEAD"); author != "Alice <alice@example.com>" {
		t.Fatalf("author = %q", author)
	}

	// 2. Enable dynamically via state file: same env immediately adds trailer!
	if err := hooks.SetEnabled(true); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "b.txt"), []byte("2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustGitWithEnv(t, repo, env, "add", "b.txt")
	mustGitWithEnv(t, repo, env, "commit", "-m", "feat: on")
	msgOn := commitMessage(t, repo, "HEAD")
	if !strings.Contains(msgOn, GitCoAuthorTrailer) || countCoAuthorOccurrences(msgOn) != 1 {
		t.Fatalf("enabled commit missing exact trailer: %q", msgOn)
	}
	if author := commitAuthor(t, repo, "HEAD"); author != "Alice <alice@example.com>" {
		t.Fatalf("author changed: %q", author)
	}

	// 3. Preserves other trailers and explicit --author.
	if err := os.WriteFile(filepath.Join(repo, "c.txt"), []byte("3\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustGitWithEnv(t, repo, env, "add", "c.txt")
	mustGitWithEnv(t, repo, env, "commit",
		"--author=Charlie <charlie@example.com>",
		"-m", "feat: trailers\n\nSigned-off-by: Alice <alice@example.com>\nCo-Authored-By: Bob <bob@example.com>")
	msgTrailers := commitMessage(t, repo, "HEAD")
	for _, want := range []string{
		"Signed-off-by: Alice <alice@example.com>",
		"Co-Authored-By: Bob <bob@example.com>",
		GitCoAuthorTrailer,
	} {
		if !strings.Contains(msgTrailers, want) {
			t.Fatalf("missing %q in %q", want, msgTrailers)
		}
	}
	if author := commitAuthor(t, repo, "HEAD"); author != "Charlie <charlie@example.com>" {
		t.Fatalf("explicit author lost: %q", author)
	}

	// 4. Case-insensitive email dedup with different display name.
	if err := os.WriteFile(filepath.Join(repo, "d.txt"), []byte("4\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustGitWithEnv(t, repo, env, "add", "d.txt")
	mustGitWithEnv(t, repo, env, "commit", "-m", "feat: dedup\n\nCo-Authored-By: Custom <371207117+cordloom-bot@USERS.NOREPLY.GITHUB.COM>")
	msgDedup := commitMessage(t, repo, "HEAD")
	if countCoAuthorOccurrences(msgDedup) != 1 {
		t.Fatalf("expected dedup to keep exactly 1 co-author email line, got: %q", msgDedup)
	}

	// 5. --no-verify still gets trailer (prepare-commit-msg is not skipped).
	if err := os.WriteFile(filepath.Join(repo, "e.txt"), []byte("5\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustGitWithEnv(t, repo, env, "add", "e.txt")
	mustGitWithEnv(t, repo, env, "commit", "--no-verify", "-m", "feat: no-verify")
	msgNoVerify := commitMessage(t, repo, "HEAD")
	if countCoAuthorOccurrences(msgNoVerify) != 1 || !strings.Contains(msgNoVerify, GitCoAuthorTrailer) {
		t.Fatalf("--no-verify commit missing trailer: %q", msgNoVerify)
	}

	// 6. --amend --no-edit does not duplicate existing trailer.
	mustGitWithEnv(t, repo, env, "commit", "--amend", "--no-edit")
	msgAmend := commitMessage(t, repo, "HEAD")
	if countCoAuthorOccurrences(msgAmend) != 1 {
		t.Fatalf("amend duplicated trailer: %q", msgAmend)
	}

	// 7. Merge commits are left untouched.
	mustGitWithEnv(t, repo, nil, "checkout", "-b", "side", "HEAD~1")
	if err := os.WriteFile(filepath.Join(repo, "side.txt"), []byte("s\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustGitWithEnv(t, repo, nil, "add", "side.txt")
	mustGitWithEnv(t, repo, nil, "commit", "-m", "feat: side")
	mustGitWithEnv(t, repo, nil, "checkout", "main")
	mustGitWithEnv(t, repo, env, "merge", "--no-ff", "-m", "merge side", "side")
	if msgMerge := commitMessage(t, repo, "HEAD"); strings.Contains(msgMerge, GitCoAuthorEmail) {
		t.Fatalf("merge commit should not get auto trailer: %q", msgMerge)
	}

	// 8. Push to bare remote transfers exact trailer (and deduped commit preserved).
	mustGitWithEnv(t, repo, env, "push", "origin", "main")
	bareAll := mustGitWithEnv(t, bare, nil, "log", "--format=%s%n%b---", "main")
	if !strings.Contains(bareAll, "feat: on\n"+GitCoAuthorTrailer) {
		t.Fatalf("bare remote missing attributed feat: on commit:\n%s", bareAll)
	}
	if !strings.Contains(bareAll, "feat: no-verify\n"+GitCoAuthorTrailer) {
		t.Fatalf("bare remote missing attributed feat: no-verify commit:\n%s", bareAll)
	}
	if !strings.Contains(bareAll, "Co-Authored-By: Custom <371207117+cordloom-bot@USERS.NOREPLY.GITHUB.COM>") {
		t.Fatalf("bare remote missing deduped custom co-author commit:\n%s", bareAll)
	}

	// 9. Repo config is untouched and manual commits in same repo / other worktree have no trailer.
	if out, err := runGitWithEnv(t, repo, nil, "config", "--local", "--get", "core.hooksPath"); err == nil && out != "" {
		t.Fatalf("repo local core.hooksPath mutated to %q", out)
	}
	mustGitWithEnv(t, repo, nil, "worktree", "add", otherWT, "-b", "manual")
	if err := os.WriteFile(filepath.Join(otherWT, "m.txt"), []byte("m\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustGitWithEnv(t, otherWT, nil, "add", "m.txt")
	mustGitWithEnv(t, otherWT, nil, "commit", "-m", "feat: manual other wt")
	if msg := commitMessage(t, otherWT, "HEAD"); strings.Contains(msg, GitCoAuthorEmail) {
		t.Fatalf("other worktree manual commit polluted: %q", msg)
	}

	// 10. Toggle back off with same env: no trailer added.
	if err := hooks.SetEnabled(false); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "f.txt"), []byte("6\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustGitWithEnv(t, repo, env, "add", "f.txt")
	mustGitWithEnv(t, repo, env, "commit", "-m", "feat: off again")
	if msg := commitMessage(t, repo, "HEAD"); strings.Contains(msg, GitCoAuthorEmail) {
		t.Fatalf("re-disabled commit unexpectedly had trailer: %q", msg)
	}
}

func TestGitCoAuthorHooksPreservesUserHooksAndExistingGitConfigEnv(t *testing.T) {
	tmp := t.TempDir()
	bare := filepath.Join(tmp, "origin.git")
	repo := filepath.Join(tmp, "repo")
	hookLog := filepath.Join(tmp, "hooks.log")

	mustGitWithEnv(t, tmp, nil, "init", "--bare", bare)
	mustGitWithEnv(t, tmp, nil, "clone", bare, repo)
	mustGitWithEnv(t, repo, nil, "checkout", "-b", "main")
	mustGitWithEnv(t, repo, nil, "config", "user.name", "Alice")
	mustGitWithEnv(t, repo, nil, "config", "user.email", "alice@example.com")

	// Use relative custom core.hooksPath (like .husky / .githooks).
	hooksDir := filepath.Join(repo, ".githooks")
	writeExecutable(t, filepath.Join(hooksDir, "pre-commit"), "#!/bin/sh\necho pre-commit >> '"+hookLog+"'\nif [ -f block-pre ]; then exit 1; fi\n")
	writeExecutable(t, filepath.Join(hooksDir, "prepare-commit-msg"), "#!/bin/sh\necho prepare-commit-msg >> '"+hookLog+"'\nprintf '\\nFrom-User-Prepare: yes\\n' >> \"$1\"\nif [ -f block-prepare ]; then exit 1; fi\n")
	writeExecutable(t, filepath.Join(hooksDir, "commit-msg"), "#!/bin/sh\necho commit-msg >> '"+hookLog+"'\ngrep -q 'Co-Authored-By: Cordloom <"+GitCoAuthorEmail+">' \"$1\" || { echo missing-trailer >> '"+hookLog+"'; exit 1; }\n")
	writeExecutable(t, filepath.Join(hooksDir, "post-commit"), "#!/bin/sh\necho post-commit >> '"+hookLog+"'\n")
	writeExecutable(t, filepath.Join(hooksDir, "pre-push"), "#!/bin/sh\ncat | sed 's/^/pre-push:/' >> '"+hookLog+"'\n")
	mustGitWithEnv(t, repo, nil, "config", "core.hooksPath", ".githooks")

	hooks, err := NewGitCoAuthorHooks(true)
	if err != nil {
		t.Fatal(err)
	}
	defer hooks.Close()

	// Pre-existing GIT_CONFIG_COUNT entry must be preserved.
	baseEnv := append(os.Environ(),
		"GIT_CONFIG_COUNT=1",
		"GIT_CONFIG_KEY_0=user.name",
		"GIT_CONFIG_VALUE_0=EnvAuthor",
	)
	env := hooks.Env(baseEnv)

	subDir := filepath.Join(repo, "sub")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(subDir, "x.txt"), []byte("x\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustGitWithEnv(t, subDir, env, "add", "x.txt")
	mustGitWithEnv(t, subDir, env, "commit", "-m", "feat: from subdir")

	msg := commitMessage(t, repo, "HEAD")
	if !strings.Contains(msg, "From-User-Prepare: yes") {
		t.Fatalf("user prepare-commit-msg modification lost: %q", msg)
	}
	if !strings.Contains(msg, GitCoAuthorTrailer) || countCoAuthorOccurrences(msg) != 1 {
		t.Fatalf("missing Cordloom trailer: %q", msg)
	}
	if author := commitAuthor(t, repo, "HEAD"); author != "EnvAuthor <alice@example.com>" {
		t.Fatalf("pre-existing GIT_CONFIG_* not preserved; author = %q", author)
	}

	// pre-push hook receives ref stdin line.
	mustGitWithEnv(t, repo, env, "push", "-u", "origin", "main")
	logged, err := os.ReadFile(hookLog)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"pre-commit", "prepare-commit-msg", "commit-msg", "post-commit", "pre-push:refs/heads/main"} {
		if !strings.Contains(string(logged), want) {
			t.Fatalf("hook log missing %q:\n%s", want, logged)
		}
	}

	// Failing user pre-commit hook still aborts commit.
	if err := os.WriteFile(filepath.Join(repo, "block-pre"), []byte("1"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "y.txt"), []byte("y\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	mustGitWithEnv(t, repo, env, "add", "y.txt")
	if _, err := runGitWithEnv(t, repo, env, "commit", "-m", "should fail"); err == nil {
		t.Fatal("expected commit to fail when user pre-commit exits non-zero")
	}
}

func TestGitCoAuthorDispatchDoesNotChainManagedHooksDir(t *testing.T) {
	outer, err := NewGitCoAuthorHooks(false)
	if err != nil {
		t.Fatal(err)
	}
	defer outer.Close()
	inner, err := NewGitCoAuthorHooks(false)
	if err != nil {
		t.Fatal(err)
	}
	defer inner.Close()

	marker := filepath.Join(t.TempDir(), "outer-ran")
	writeExecutable(t, filepath.Join(outer.Dir(), "post-index-change"), "#!/bin/sh\ntouch '"+marker+"'\n")

	env := make([]string, 0, len(os.Environ())+3)
	for _, entry := range os.Environ() {
		k, _, _ := strings.Cut(entry, "=")
		if k == "GIT_CONFIG_COUNT" || strings.HasPrefix(k, "GIT_CONFIG_KEY_") || strings.HasPrefix(k, "GIT_CONFIG_VALUE_") || strings.HasPrefix(k, "CORDLOOM_GIT_COAUTHOR_") {
			continue
		}
		env = append(env, entry)
	}
	env = append(env,
		"GIT_CONFIG_COUNT=1",
		"GIT_CONFIG_KEY_0=core.hooksPath",
		"GIT_CONFIG_VALUE_0="+outer.Dir(),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "sh", filepath.Join(inner.Dir(), "_dispatch.sh"), "post-index-change", "0", "0")
	cmd.Dir = t.TempDir()
	cmd.Env = env
	if err := cmd.Run(); err != nil {
		t.Fatalf("dispatch did not exit cleanly: %v", err)
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("dispatch chained into another Cordloom managed hooks dir")
	}
}

func TestCommitTaskWorktreeCoAuthorPreservesAuthor(t *testing.T) {
	ctx := context.Background()
	repo := initGitRepo(t)
	mgr := NewManager(t.TempDir())

	tw, err := mgr.PrepareTaskWorktree(ctx, TaskWorktreeRequest{
		ParentWS: repo, GraphID: "g-co", TaskID: "t-co",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(tw.Path, "out.txt"), []byte("ok\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sha, err := mgr.CommitTaskWorktree(ctx, *tw, EnsureCoAuthorTrailer("dag task t-co (executor)"))
	if err != nil {
		t.Fatal(err)
	}
	msg := commitMessage(t, repo, sha)
	if !strings.Contains(msg, GitCoAuthorTrailer) || countCoAuthorOccurrences(msg) != 1 {
		t.Fatalf("task commit missing trailer: %q", msg)
	}
	if author := commitAuthor(t, repo, sha); author != "cordloom-dag <dag@cordloom.local>" {
		t.Fatalf("task commit author = %q", author)
	}
}
