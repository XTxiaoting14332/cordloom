package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// piSummaryRequiredFlags are the `pi --help` capabilities the summarization
// path relies on. Verified against pi 0.74.2 (@earendil-works/pi-coding-agent):
//
//   - `-p`/`--print` + `--mode json`: one-shot non-interactive run that reads
//     piped stdin into the initial prompt, emits session events as JSONL on
//     stdout, and exits — no RPC session, no warm pool, no resident process.
//   - `--no-tools`: disables every tool (built-in AND extension/custom),
//     which is strictly stronger than the plan mode's read-only allowlist —
//     plan still permits read/grep/find/ls and is not reusable here.
//   - `--no-extensions`: suppresses extension discovery including
//     settings.json `packages`/`extensions` entries (verified in
//     dist/core/resource-loader.js), so no extension can register tools,
//     commands, or MCP bridges.
//   - `--no-skills`, `--no-prompt-templates`: keep skill/prompt-template
//     resources out of the system prompt.
//   - `--no-context-files`: skips AGENTS.md/CLAUDE.md project context.
//   - `--no-session`: in-memory session only; nothing is persisted.
//   - `--system-prompt`/`--model`: persona replacement and model selection.
//
// Pi has no built-in MCP support (docs/usage.md: MCP is extension-provided
// only), so --no-extensions closes that surface as well. A version missing
// any required flag must report SummaryAvailable() == false.
var piSummaryRequiredFlags = []string{
	"--print",
	"--mode",
	"--no-tools",
	"--no-extensions",
	"--no-skills",
	"--no-prompt-templates",
	"--no-context-files",
	"--no-session",
	"--system-prompt",
	"--model",
}

// piSummaryArgs builds the fully isolated one-shot `pi` invocation used for
// stateless summarization. It deliberately does NOT reuse opts.Args (those
// carry `--mode rpc` for agent sessions) and never touches agent sessions,
// the workspace, or the warm pool: the caller supplies a fresh temp dir as
// cwd, the history payload travels on stdin (merged into pi's initial
// prompt by print mode), and every extension/context/session surface is
// disabled. The node's own login state (~/.pi/agent/auth.json via
// PI_CODING_AGENT_DIR and provider env vars) is reused through the
// inherited environment.
func (r *PiRuntime) piSummaryArgs(model string) []string {
	args := []string{
		"-p",
		"--mode", "json",
		"--no-tools",
		"--no-extensions",
		"--no-skills",
		"--no-prompt-templates",
		"--no-context-files",
		"--no-session",
		"--system-prompt", summarizeSystemPrompt,
	}
	if model != "" {
		args = append(args, "--model", model)
	}
	return args
}

// SummaryAvailable reports whether the installed pi CLI supports every
// isolation flag piSummaryArgs needs. The probe is a single cached
// `pi --help` invocation — no model call, no side effects.
func (r *PiRuntime) SummaryAvailable() bool {
	return r.summaryProbe.check(r.opts.Command, []string{"--help"}, piSummaryRequiredFlags)
}

// SummarizeInputBudget reports the rune budget for one Summarize input.
func (r *PiRuntime) SummarizeInputBudget() int {
	return SummarizeMaxInputRunes
}

// Summarize performs one stateless summarization through a short-lived
// `pi -p --mode json` process in a throwaway temp directory, reusing only
// the node's CLI login state. It is only reachable when SummaryAvailable
// confirms the CLI can disable tools, extensions, skills, context files,
// and session persistence; otherwise it fails fast rather than silently
// degrading to the read-only plan toolset.
func (r *PiRuntime) Summarize(ctx context.Context, model, input string, maxRunes int) (string, error) {
	if maxRunes <= 0 {
		maxRunes = summarizeDefaultMaxRunes
	}
	input, err := checkCLISummaryInput(input)
	if err != nil {
		return "", err
	}
	if !r.SummaryAvailable() {
		return "", fmt.Errorf("pi CLI %s cannot guarantee tool-free summarization", r.opts.Command)
	}

	ctx, cancel := context.WithTimeout(ctx, summarizeTimeout)
	defer cancel()

	dir, err := os.MkdirTemp("", "pi-summary-*")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir)

	cmd := exec.Command(r.opts.Command, r.piSummaryArgs(model)...)
	cmd.Dir = dir
	cmd.Env = os.Environ()

	stdout, stderr, err := runCLISummaryCmd(ctx, cmd, input, summarizeCLIMaxStdout)
	if err != nil {
		// Non-zero exit: when stderr is empty, recover the failure from the
		// captured stdout JSONL (authErr/modelErr) or the non-JSON stdout
		// tail so the real error is not lost behind "exited: exit status N".
		_, modelErr, authErr := parsePiSummaryJSONL(stdout)
		detail := joinErrorDetails(stderr, modelErr, authErr)
		if modelErr == "" && authErr == "" {
			detail = joinErrorDetails(detail, nonJSONLinesTail(stdout))
		}
		if authErr != "" || piAuthErrorText(detail) {
			return "", procExitAuthError(detail, authErr)
		}
		return "", fmt.Errorf("summarize: %w%s", err, detailSuffix(detail))
	}

	summary, modelErr, authErr := parsePiSummaryJSONL(stdout)
	if authErr != "" {
		return "", fmt.Errorf("%w: %s", ErrAuthRequired, authErr)
	}
	if modelErr != "" {
		if piAuthErrorText(modelErr) {
			return "", fmt.Errorf("%w: %s", ErrAuthRequired, modelErr)
		}
		return "", fmt.Errorf("pi turn failed: %s", modelErr)
	}
	if piAuthErrorText(stderr) {
		return "", fmt.Errorf("%w: %s", ErrAuthRequired, stderr)
	}
	summary = strings.TrimSpace(summary)
	if summary == "" {
		return "", fmt.Errorf("summarize: empty model response (%s)", strings.TrimSpace(stderr))
	}
	return boundSummaryRunes(summary, maxRunes), nil
}

// piAuthErrorText extends isAuthErrorText with pi's credential failure
// wording ("No API key found for <provider>."), which the shared matcher
// does not cover.
func piAuthErrorText(s string) bool {
	if isAuthErrorText(s) {
		return true
	}
	lower := strings.ToLower(s)
	return strings.Contains(lower, "no api key") ||
		strings.Contains(lower, "api key not found") ||
		strings.Contains(lower, "no credentials")
}

// parsePiSummaryJSONL extracts the assistant text from a `pi --mode json`
// print run. It returns the accumulated text, the first terminal model
// error, and the first auth-classified error. Text is collected only from
// assistant message_end events whose stopReason is not error/aborted, so a
// failed auto-retry attempt cannot leak partial output into the summary.
func parsePiSummaryJSONL(stdout []byte) (text, modelErr, authErr string) {
	var b strings.Builder
	sc := bufio.NewScanner(bytes.NewReader(stdout))
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var ev struct {
			Type    string `json:"type"`
			Message struct {
				Role         string           `json:"role"`
				Content      []piContentBlock `json:"content"`
				StopReason   string           `json:"stopReason"`
				ErrorMessage json.RawMessage  `json:"errorMessage"`
			} `json:"message"`
		}
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			continue
		}
		// Continuation events supersede a previous attempt's terminal
		// error, mirroring piTurn handling in pi.go: auto-retry and
		// compaction may follow an errored assistant message.
		switch ev.Type {
		case "agent_start", "turn_start", "auto_retry_start", "compaction_start":
			modelErr = ""
			authErr = ""
			continue
		case "message_end":
		default:
			continue
		}
		if ev.Message.Role != "assistant" {
			continue
		}
		if ev.Message.StopReason == "error" || ev.Message.StopReason == "aborted" {
			msg := extractPiErrorMessage(ev.Message.ErrorMessage)
			if msg == "" {
				msg = "stopReason " + ev.Message.StopReason
			}
			if modelErr == "" {
				modelErr = msg
			}
			if piAuthErrorText(msg) && authErr == "" {
				authErr = msg
			}
			continue
		}
		// A successful assistant message supersedes any earlier failed
		// attempt within the same run.
		modelErr = ""
		authErr = ""
		for _, c := range ev.Message.Content {
			if c.Type == "text" && c.Text != "" {
				if b.Len() > 0 {
					b.WriteString("\n\n")
				}
				b.WriteString(c.Text)
			}
		}
	}
	return b.String(), modelErr, authErr
}

type piContentBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}
