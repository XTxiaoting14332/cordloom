package workspace

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

const (
	// GitCoAuthorSettingKey is the global store settings key toggling Cordloom
	// Co-Authored-By attribution for managed commits ("1" enables; missing/"0" disables).
	GitCoAuthorSettingKey = "git_co_author_enabled"
	// GitCoAuthorName is the display name used in the attribution trailer.
	GitCoAuthorName = "Cordloom"
	// GitCoAuthorEmail is the canonical email used for attribution and case-insensitive dedup.
	GitCoAuthorEmail = "371207117+Cordloom-Bot@users.noreply.github.com"
	// GitCoAuthorTrailer is the exact trailer line appended to managed commits when enabled.
	GitCoAuthorTrailer = "Co-Authored-By: Cordloom <371207117+Cordloom-Bot@users.noreply.github.com>"
)

var (
	trailerLineRe   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9-]*:\s`)
	coAuthorEmailRe = regexp.MustCompile(`(?i)^co-authored-by:.*<` + regexp.QuoteMeta(GitCoAuthorEmail) + `>(?:\s|$)`)
	managedGitHooks = []string{
		"applypatch-msg",
		"pre-applypatch",
		"post-applypatch",
		"pre-commit",
		"pre-merge-commit",
		"prepare-commit-msg",
		"commit-msg",
		"post-commit",
		"pre-rebase",
		"post-checkout",
		"post-merge",
		"pre-push",
		"pre-receive",
		"update",
		"proc-receive",
		"post-receive",
		"post-update",
		"reference-transaction",
		"push-to-checkout",
		"pre-auto-gc",
		"post-rewrite",
		"sendemail-validate",
		"fsmonitor-watchman",
		"p4-changelist",
		"p4-prepare-changelist",
		"p4-post-changelist",
		"p4-pre-submit",
		"post-index-change",
	}
)

// IsGitCoAuthorEnabledSetting interprets the raw settings table value for
// git_co_author_enabled: only "1" enables attribution; missing or "0" disables it.
func IsGitCoAuthorEnabledSetting(val string, ok bool) bool {
	return ok && strings.TrimSpace(val) == "1"
}

// HasCoAuthorTrailer reports whether message already contains a Co-Authored-By
// trailer line referencing GitCoAuthorEmail (case-insensitive).
func HasCoAuthorTrailer(message string) bool {
	for _, rawLine := range strings.Split(message, "\n") {
		line := strings.TrimSuffix(rawLine, "\r")
		if coAuthorEmailRe.MatchString(strings.TrimLeft(line, " \t")) {
			return true
		}
	}
	return false
}

// EnsureCoAuthorTrailer appends GitCoAuthorTrailer to message unless a
// Co-Authored-By trailer with GitCoAuthorEmail is already present
// (case-insensitive dedup). Existing authors, other trailers, and trailing
// newline conventions are preserved. Empty/whitespace-only messages are
// returned unchanged.
func EnsureCoAuthorTrailer(message string) string {
	if strings.TrimSpace(message) == "" {
		return message
	}
	if HasCoAuthorTrailer(message) {
		return message
	}

	lineEnding := "\n"
	if strings.Contains(message, "\r\n") {
		lineEnding = "\r\n"
	}
	hasTrailingNL := strings.HasSuffix(message, "\n")

	body := strings.TrimRight(message, "\r\n")
	if isLastParagraphTrailers(body) {
		body += lineEnding + GitCoAuthorTrailer
	} else {
		body += lineEnding + lineEnding + GitCoAuthorTrailer
	}
	if hasTrailingNL {
		body += lineEnding
	}
	return body
}

// isLastParagraphTrailers reports whether body ends with a git trailer block
// preceded by at least one blank line.
func isLastParagraphTrailers(body string) bool {
	normalized := strings.ReplaceAll(body, "\r\n", "\n")
	lines := strings.Split(normalized, "\n")
	// Walk backwards to find the last paragraph boundary.
	end := len(lines)
	for end > 0 && strings.TrimSpace(lines[end-1]) == "" {
		end--
	}
	if end == 0 {
		return false
	}
	start := end
	for start > 0 && strings.TrimSpace(lines[start-1]) != "" {
		start--
	}
	// A trailer block must follow a blank line (at least two paragraphs).
	if start == 0 {
		return false
	}
	for _, ln := range lines[start:end] {
		if !trailerLineRe.MatchString(ln) {
			return false
		}
	}
	return true
}

const (
	envCoAuthorHooksDir = "CORDLOOM_GIT_COAUTHOR_HOOKS_DIR"
	envCoAuthorState    = "CORDLOOM_GIT_COAUTHOR_STATE"
	envCoAuthorCfgIdx   = "CORDLOOM_GIT_COAUTHOR_CFG_IDX"
)

const gitHookDispatchScript = `#!/bin/sh
hook_name="$1"
shift

hooks_dir="${CORDLOOM_GIT_COAUTHOR_HOOKS_DIR:-}"
state_file="${CORDLOOM_GIT_COAUTHOR_STATE:-}"
cfg_idx="${CORDLOOM_GIT_COAUTHOR_CFG_IDX:-}"

# Restore the pre-Cordloom GIT_CONFIG_* entries so config lookups and chained
# user hooks observe the exact original Git environment.
restore_orig_git_env() {
	if [ -n "$cfg_idx" ]; then
		cur_count="${GIT_CONFIG_COUNT:-0}"
		case "$cur_count" in
			''|*[!0-9]*) return 0 ;;
		esac
		if [ "$cur_count" -eq "$((cfg_idx + 1))" ] 2>/dev/null; then
			unset "GIT_CONFIG_KEY_${cfg_idx}" "GIT_CONFIG_VALUE_${cfg_idx}" 2>/dev/null || true
			if [ "$cfg_idx" -eq 0 ]; then
				unset GIT_CONFIG_COUNT 2>/dev/null || true
			else
				GIT_CONFIG_COUNT="$cfg_idx"
				export GIT_CONFIG_COUNT
			fi
		elif [ "$cur_count" -gt "$((cfg_idx + 1))" ] 2>/dev/null; then
			i="$cfg_idx"
			while [ "$i" -lt "$((cur_count - 1))" ]; do
				next="$((i + 1))"
				eval "nk=\"\${GIT_CONFIG_KEY_${next}:-}\""
				eval "nv=\"\${GIT_CONFIG_VALUE_${next}:-}\""
				eval "GIT_CONFIG_KEY_${i}=\"\$nk\""
				eval "GIT_CONFIG_VALUE_${i}=\"\$nv\""
				export "GIT_CONFIG_KEY_${i}" "GIT_CONFIG_VALUE_${i}"
				i="$next"
			done
			last="$((cur_count - 1))"
			unset "GIT_CONFIG_KEY_${last}" "GIT_CONFIG_VALUE_${last}" 2>/dev/null || true
			GIT_CONFIG_COUNT="$last"
			export GIT_CONFIG_COUNT
		fi
	fi
}

is_cordloom_hooks_dir() {
	[ -f "$1/_dispatch.sh" ] && [ -f "$1/state" ]
}

find_orig_hook() {
	(
		restore_orig_git_env
		hp="$(git config --get --path core.hooksPath 2>/dev/null || true)"
		if [ -n "$hp" ]; then
			case "$hp" in
				/*) dir="$hp" ;;
				*)
					top="$(git rev-parse --show-toplevel 2>/dev/null || true)"
					if [ -n "$top" ]; then
						dir="$top/$hp"
					else
						dir="$hp"
					fi
					;;
			esac
		else
			dir="$(git rev-parse --git-path hooks 2>/dev/null || true)"
		fi
		[ -n "$dir" ] || exit 1
		real_dir="$(cd "$dir" 2>/dev/null && pwd -P || true)"
		if [ -n "$real_dir" ] && is_cordloom_hooks_dir "$real_dir"; then
			exit 1
		fi
		if [ -n "$hooks_dir" ]; then
			real_managed="$(cd "$hooks_dir" 2>/dev/null && pwd -P || true)"
			if [ -n "$real_dir" ] && [ -n "$real_managed" ] && [ "$real_dir" = "$real_managed" ]; then
				exit 1
			fi
		fi
		cand="$dir/$hook_name"
		if [ -f "$cand" ] && [ -x "$cand" ]; then
			printf '%s\n' "$cand"
			exit 0
		fi
		exit 1
	)
}

orig_hook="$(find_orig_hook || true)"

if [ "$hook_name" != "prepare-commit-msg" ]; then
	if [ -n "$orig_hook" ]; then
		restore_orig_git_env
		unset CORDLOOM_GIT_COAUTHOR_HOOKS_DIR CORDLOOM_GIT_COAUTHOR_STATE CORDLOOM_GIT_COAUTHOR_CFG_IDX
		exec "$orig_hook" "$@"
	fi
	exit 0
fi

# Always chain the user's original prepare-commit-msg hook first and preserve its exit code.
if [ -n "$orig_hook" ]; then
	(
		restore_orig_git_env
		unset CORDLOOM_GIT_COAUTHOR_HOOKS_DIR CORDLOOM_GIT_COAUTHOR_STATE CORDLOOM_GIT_COAUTHOR_CFG_IDX
		exec "$orig_hook" "$@"
	) || exit $?
fi

# Dynamic toggle: missing, unreadable, or anything other than "1" disables attribution.
enabled="0"
if [ -n "$state_file" ] && [ -r "$state_file" ]; then
	read -r raw_state < "$state_file" || true
	case "$raw_state" in
		1|1[[:space:]]*) enabled="1" ;;
		*) enabled="0" ;;
	esac
fi
[ "$enabled" = "1" ] || exit 0

msg_file="${1:-}"
source="${2:-}"

[ -n "$msg_file" ] && [ -f "$msg_file" ] || exit 0

# Leave merge commits untouched.
if [ "$source" = "merge" ]; then
	exit 0
fi

# Skip empty / comment-only messages so aborted commits stay empty.
comment_char="$(git config --get core.commentChar 2>/dev/null || true)"
case "$comment_char" in
	""|"auto") comment_char="#" ;;
esac
if ! awk -v cc="$comment_char" '
	{
		line = $0
		sub(/\r$/, "", line)
		if (line ~ /^[ \t]*$/) next
		if (substr(line, 1, length(cc)) == cc) next
		found = 1
		exit 0
	}
	END { exit (found ? 0 : 1) }
' "$msg_file"; then
	exit 0
fi

# Deduplicate by email (case-insensitive) among Co-Authored-By trailers.
if git interpret-trailers --parse "$msg_file" 2>/dev/null | \
	grep -Eiq '^co-authored-by:.*<371207117\+cordloom-bot@users\.noreply\.github\.com>([[:space:]]|$)'; then
	exit 0
fi

git interpret-trailers --in-place --if-exists add \
	--trailer "Co-Authored-By: Cordloom <371207117+Cordloom-Bot@users.noreply.github.com>" \
	"$msg_file"
`

// GitCoAuthorHooks manages a temporary directory of Git hook shims and a
// live-updatable state file so Cordloom-managed agent subprocesses (including
// long-lived resident/warm processes) dynamically add or omit the Cordloom
// Co-Authored-By trailer on `git commit` without modifying repo config or
// breaking user hooks.
type GitCoAuthorHooks struct {
	dir       string
	stateFile string

	mu      sync.Mutex
	enabled bool
	closed  bool
}

// NewGitCoAuthorHooks creates an isolated temporary hooks directory populated
// with forwarding stubs for standard Git hooks and a state file initialized to
// enabled. Call Close to remove the temporary directory when the runtime stops.
func NewGitCoAuthorHooks(enabled bool) (*GitCoAuthorHooks, error) {
	dir, err := os.MkdirTemp("", "cordloom-git-hooks-*")
	if err != nil {
		return nil, fmt.Errorf("create managed git hooks dir: %w", err)
	}
	dispatchPath := filepath.Join(dir, "_dispatch.sh")
	if err := os.WriteFile(dispatchPath, []byte(gitHookDispatchScript), 0o700); err != nil {
		_ = os.RemoveAll(dir)
		return nil, fmt.Errorf("write git hook dispatcher: %w", err)
	}
	for _, name := range managedGitHooks {
		wrapper := fmt.Sprintf("#!/bin/sh\nexec %s %s \"$@\"\n", shellSingleQuote(dispatchPath), shellSingleQuote(name))
		if err := os.WriteFile(filepath.Join(dir, name), []byte(wrapper), 0o700); err != nil {
			_ = os.RemoveAll(dir)
			return nil, fmt.Errorf("write git hook stub %s: %w", name, err)
		}
	}

	h := &GitCoAuthorHooks{
		dir:       dir,
		stateFile: filepath.Join(dir, "state"),
		enabled:   !enabled, // force initial write
	}
	if err := h.SetEnabled(enabled); err != nil {
		_ = os.RemoveAll(dir)
		return nil, err
	}
	return h, nil
}

// Dir returns the managed hooks directory path.
func (h *GitCoAuthorHooks) Dir() string {
	if h == nil {
		return ""
	}
	return h.dir
}

// Enabled reports the last toggle state written to the state file.
func (h *GitCoAuthorHooks) Enabled() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.enabled
}

// SetEnabled atomically updates the state file read by prepare-commit-msg so
// already-running resident/warm processes observe toggle changes immediately.
func (h *GitCoAuthorHooks) SetEnabled(enabled bool) error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	val := "0\n"
	if enabled {
		val = "1\n"
	}
	if h.enabled == enabled {
		if _, err := os.Stat(h.stateFile); err == nil {
			return nil
		}
	}
	tmp, err := os.CreateTemp(h.dir, "state-*")
	if err != nil {
		return fmt.Errorf("create co-author state temp file: %w", err)
	}
	tmpPath := tmp.Name()
	if _, err := tmp.WriteString(val); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("write co-author state temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close co-author state temp file: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("chmod co-author state temp file: %w", err)
	}
	if err := os.Rename(tmpPath, h.stateFile); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename co-author state file: %w", err)
	}
	h.enabled = enabled
	return nil
}

// Env returns a copy of baseEnv with GIT_CONFIG_* entries directing Git to this
// managed hooks directory while preserving any pre-existing GIT_CONFIG_COUNT
// entries in baseEnv.
func (h *GitCoAuthorHooks) Env(baseEnv []string) []string {
	if h == nil {
		return append([]string(nil), baseEnv...)
	}
	h.mu.Lock()
	closed := h.closed
	dir := h.dir
	stateFile := h.stateFile
	h.mu.Unlock()
	if closed || dir == "" {
		return append([]string(nil), baseEnv...)
	}

	out := make([]string, 0, len(baseEnv)+6)
	existingCount := 0
	for _, entry := range baseEnv {
		k, v, ok := strings.Cut(entry, "=")
		if !ok {
			out = append(out, entry)
			continue
		}
		switch k {
		case "GIT_CONFIG_COUNT":
			if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n >= 0 {
				existingCount = n
			}
			continue
		case envCoAuthorHooksDir, envCoAuthorState, envCoAuthorCfgIdx:
			continue
		}
		out = append(out, entry)
	}
	idx := existingCount
	idxStr := strconv.Itoa(idx)
	out = append(out,
		"GIT_CONFIG_COUNT="+strconv.Itoa(idx+1),
		"GIT_CONFIG_KEY_"+idxStr+"=core.hooksPath",
		"GIT_CONFIG_VALUE_"+idxStr+"="+dir,
		envCoAuthorHooksDir+"="+dir,
		envCoAuthorState+"="+stateFile,
		envCoAuthorCfgIdx+"="+idxStr,
	)
	return out
}

// Close removes the managed temporary hooks directory.
func (h *GitCoAuthorHooks) Close() error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	dir := h.dir
	h.mu.Unlock()
	return os.RemoveAll(dir)
}

func shellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
