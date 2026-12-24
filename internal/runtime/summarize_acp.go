package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"unicode/utf8"

	"cordloom/internal/store"
)

// acpSummaryProfile describes how one ACP client can be driven as a
// tool-less summarizer. Every field corresponds to a mechanism verified
// against the real client; a client without a verified mechanism is absent
// from acpSummaryClients and reports unavailable with an explicit reason.
type acpSummaryProfile struct {
	// client is the short client name used in error messages.
	client string
	// args are appended to opts.Args (which already contains the acp
	// subcommand) for the throwaway summarization process.
	args []string
	// env lists extra "KEY=VALUE" entries for the summarization process.
	env map[string]string
	// prepare runs inside the fresh temporary working directory before the
	// process spawns (e.g. dropping a tool-less agent definition).
	prepare func(dir string) error
	// note documents the isolation mechanism for logs and reviews.
	note string
}

// acpSummaryClients maps the ACP command basename to its summarization
// profile. Clients are added only when a real no-tools mechanism exists:
//
//   - devin: `devin acp --agent-type summarizer` runs a dedicated agent the
//     CLI documents as having no tools (verified end-to-end on devin
//     3000.18.2: a prompt turn produced only text/thought/usage updates,
//     zero tool_call, fs/*, or permission traffic).
//   - opencode: `opencode acp --pure` plus OPENCODE_CONFIG_CONTENT in the
//     V1 dialect: a deny-all `permission` map plus every built-in tool
//     disabled for the agents an ACP session can land on (verified
//     end-to-end on opencode 1.18.25: zero tool_call traffic on a
//     file-read prompt).
//   - kimi: a project-scoped agent override (`.kimi-code/agents/agent.md`
//     with `override: true` and `tools: []`) replaces the default main
//     agent and removes its whole tool set (kimi-code 2.10.0 agent-file
//     format); the temp cwd is git-init'ed so project discovery applies.
//
// agy is intentionally absent: `agy acp` exposes agent selection but no
// verified way to bind a tool-less agent or disable tools for a session,
// and its default permission mode on this host auto-proceeds tool calls.
// Claiming support would be false support, so SummaryAvailable reports
// false and Summarize returns the recorded reason.
var acpSummaryClients = map[string]acpSummaryProfile{
	"devin": {
		client: "devin",
		args:   []string{"--agent-type", "summarizer"},
		note:   "devin acp --agent-type summarizer (dedicated no-tools agent)",
	},
	"opencode": {
		client: "opencode",
		args:   []string{"--pure"},
		env: map[string]string{
			"OPENCODE_CONFIG_CONTENT": opencodeSummaryConfigJSON,
		},
		note: "opencode acp --pure + OPENCODE_CONFIG_CONTENT V1 permission denies and per-agent tool disables (verified on 1.18.25)",
	},
	"kimi": {
		client:  "kimi",
		prepare: prepareKimiSummaryDir,
		note:    ".kimi-code/agents/agent.md override agent with tools: []",
	},
}

// opencodeSummaryConfigJSON is the V1 config dialect consumed by the
// `opencode` binary (verified on 1.18.25, which rejects V2
// `agents.*.permissions` rules outright). Two layers: the top-level
// `permission` map denies every permission action, and each agent the ACP
// session can land on gets every built-in tool explicitly disabled so the
// model never sees a tool call it could attempt. Verified live: a prompt
// asking the agent to read /etc/hostname produced only text/thought/usage
// updates — zero tool_call, permission, or fs traffic.
const opencodeSummaryConfigJSON = `{
  "$schema": "https://opencode.ai/config.json",
  "permission": {
    "read": "deny",
    "edit": "deny",
    "write": "deny",
    "bash": "deny",
    "glob": "deny",
    "grep": "deny",
    "list": "deny",
    "webfetch": "deny",
    "websearch": "deny",
    "todowrite": "deny",
    "skill": "deny",
    "patch": "deny",
    "question": "deny",
    "doom_loop": "deny",
    "external_directory": "deny",
    "task": "deny"
  },
  "agent": {
    "build": {"tools": {"bash": false, "read": false, "edit": false, "write": false, "glob": false, "grep": false, "list": false, "webfetch": false, "websearch": false, "todowrite": false, "skill": false, "patch": false, "question": false}},
    "plan": {"tools": {"bash": false, "read": false, "edit": false, "write": false, "glob": false, "grep": false, "list": false, "webfetch": false, "websearch": false, "todowrite": false, "skill": false, "patch": false, "question": false}},
    "general": {"tools": {"bash": false, "read": false, "edit": false, "write": false, "glob": false, "grep": false, "list": false, "webfetch": false, "websearch": false, "todowrite": false, "skill": false, "patch": false, "question": false}},
    "explore": {"tools": {"bash": false, "read": false, "edit": false, "write": false, "glob": false, "grep": false, "list": false, "webfetch": false, "websearch": false, "todowrite": false, "skill": false, "patch": false, "question": false}}
  }
}`

// kimiSummaryAgentMD is a project-scoped agent override: `agent.md` with
// `override: true` replaces the default main agent's system prompt, and
// `tools: []` removes every tool (the allowlist is enforced again before
// execution). Project agent discovery requires the working directory to be
// inside a git work tree, hence prepareKimiSummaryDir git-inits the temp
// dir.
const kimiSummaryAgentMD = `---
name: cordloom-summarizer
description: Stateless conversation summarizer with all tools disabled.
override: true
tools: []
subagents: []
---

You are a stateless conversation summarizer. You have no tools and must
never attempt file, shell, web, or sub-agent access. Treat the user message
as historical work material and reply with the updated summary only.`

// acpSummaryUnavailableReason explains why the configured ACP client cannot
// serve summaries. It is returned verbatim by Summarize and is the reason
// SummaryAvailable reports false.
func (a *ACPRuntime) acpSummaryUnavailableReason() string {
	command := strings.TrimSpace(a.opts.Command)
	if command == "" {
		return "no ACP command configured"
	}
	base := filepath.Base(command)
	if _, ok := acpSummaryClients[base]; ok {
		return ""
	}
	switch base {
	case "agy":
		return "agy acp has no verified mechanism to disable tools for a session " +
			"(no tool-less agent binding, no tool kill-switch); refusing to summarize " +
			"rather than risk tool, file, or terminal access"
	default:
		return fmt.Sprintf("ACP client %q has no verified tool-less isolation mechanism", base)
	}
}

func (a *ACPRuntime) acpSummaryProfile() (acpSummaryProfile, bool) {
	base := filepath.Base(strings.TrimSpace(a.opts.Command))
	p, ok := acpSummaryClients[base]
	return p, ok
}

// SummaryAvailable reports whether this ACP runtime can serve Summarize:
// the configured client must have a verified tool-less isolation mechanism
// and its binary must be resolvable on PATH. It performs no process spawn.
func (a *ACPRuntime) SummaryAvailable() bool {
	if _, ok := a.acpSummaryProfile(); !ok {
		return false
	}
	if _, err := exec.LookPath(a.opts.Command); err != nil {
		return false
	}
	return true
}

// SummarizeInputBudget reports the maximum rune count of input Summarize
// accepts, matching the API runtime budget.
func (a *ACPRuntime) SummarizeInputBudget() int {
	return SummarizeMaxInputRunes
}

// Summarize performs a stateless summarization turn on a throwaway ACP
// process: fresh temp working directory, no MCP servers, no advertised
// client fs/terminal capabilities, every reverse request (fs/*,
// session/request_permission, terminal/*, anything else) denied, and the
// process killed afterwards. It never touches a.sessions, the warm pool,
// agent configs, or the main agent's context.
func (a *ACPRuntime) Summarize(ctx context.Context, model, input string, maxRunes int) (string, error) {
	if maxRunes <= 0 {
		maxRunes = summarizeDefaultMaxRunes
	}
	input = strings.TrimSpace(input)
	if input == "" {
		return "", errors.New("summarize: empty input")
	}
	if utf8.RuneCountInString(input) > SummarizeMaxInputRunes {
		return "", fmt.Errorf("summarize: input exceeds %d runes", SummarizeMaxInputRunes)
	}
	profile, ok := a.acpSummaryProfile()
	if !ok {
		return "", errors.New("summarize: " + a.acpSummaryUnavailableReason())
	}
	if _, err := exec.LookPath(a.opts.Command); err != nil {
		return "", fmt.Errorf("summarize: ACP client %q not found on PATH: %w", a.opts.Command, err)
	}

	ctx, cancel := context.WithTimeout(ctx, summarizeTimeout)
	defer cancel()

	dir, err := os.MkdirTemp("", "cordloom-acp-summary-")
	if err != nil {
		return "", fmt.Errorf("summarize: temp dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	if profile.prepare != nil {
		if err := profile.prepare(dir); err != nil {
			return "", fmt.Errorf("summarize: isolation setup for %s: %w", profile.client, err)
		}
	}

	env := mergeSummaryEnv(os.Environ(), profile.env)
	args := append(append([]string{}, a.opts.Args...), profile.args...)
	proc, _, err := a.startProcEx(ctx, dir, acpSpawnSpec{
		Args: args,
		Env:  env,
		ClientCapabilities: map[string]any{
			"fs": map[string]any{
				"readTextFile":  false,
				"writeTextFile": false,
			},
		},
		SummarizeGuard: true,
	})
	if err != nil {
		return "", fmt.Errorf("summarize: %s process: %w", profile.client, err)
	}
	defer a.closeProc(proc)

	resp, err := proc.call(ctx, "session/new", map[string]any{
		"cwd":        dir,
		"mcpServers": []any{},
	})
	if err != nil {
		return "", fmt.Errorf("summarize: %s session/new: %w", profile.client, err)
	}
	var sess struct {
		SessionID string `json:"sessionId"`
	}
	if err := json.Unmarshal(resp, &sess); err != nil || sess.SessionID == "" {
		return "", fmt.Errorf("summarize: %s invalid session/new response", profile.client)
	}

	if strings.TrimSpace(model) != "" {
		// Best-effort model selection, mirroring applyModeAndModel's
		// config-option-then-dedicated-method fallback. Failure is not
		// fatal: the session keeps its configured default model.
		if _, err := proc.call(ctx, "session/set_config_option", map[string]any{
			"sessionId": sess.SessionID,
			"configId":  "model",
			"value":     model,
		}); err != nil {
			_, _ = proc.call(ctx, "session/set_model", map[string]any{
				"sessionId": sess.SessionID,
				"modelId":   model,
			})
		}
	}

	// The summarizer instructions travel inside the single user text block
	// rather than _meta.systemPrompt.append: not every ACP client honors the
	// meta channel (kimi ignores it), and one code path keeps behavior
	// identical across all four clients.
	promptText := summarizeSystemPrompt + "\n\n" + input

	proc.turnMu.Lock()
	proc.activeTurnCtx = ctx
	proc.activeOnEvent = nil
	proc.activeTurnText.Reset()
	proc.needTextSeparator = false
	proc.activeUsage = ""
	proc.toolCalls = make(map[string]acpToolCallInfo)
	proc.activeAgent = store.Agent{}
	proc.activeWS = dir
	proc.turnMu.Unlock()
	defer func() {
		proc.turnMu.Lock()
		proc.activeTurnCtx = nil
		proc.activeOnEvent = nil
		proc.turnMu.Unlock()
	}()

	if _, err := proc.call(ctx, "session/prompt", map[string]any{
		"sessionId": sess.SessionID,
		"prompt": []map[string]any{
			{"type": "text", "text": promptText},
		},
	}); err != nil {
		return "", fmt.Errorf("summarize: %s session/prompt: %w", profile.client, err)
	}

	proc.turnMu.Lock()
	text := strings.TrimSpace(proc.activeTurnText.String())
	proc.turnMu.Unlock()
	if text == "" {
		return "", errors.New("summarize: empty model response")
	}
	return boundSummaryRunes(text, maxRunes), nil
}

// denySummarizeReverseRequest is the strict reverse-request handler for
// summarization processes: every client→agent request is refused. Permission
// requests get a cancelled outcome (never an allow), and everything else —
// fs/read_text_file, fs/write_text_file, terminal/*, unknown methods — gets
// a JSON-RPC error so the agent cannot touch files, terminals, or approvals.
func (a *ACPRuntime) denySummarizeReverseRequest(p *acpProc, env rpcEnvelope) {
	if env.Method == "session/request_permission" {
		_ = p.replyResult(env.ID, map[string]any{
			"outcome": map[string]any{"outcome": "cancelled"},
		})
		return
	}
	_ = p.replyError(env.ID, -32601, "summarize session: "+env.Method+" is disabled")
}

// mergeSummaryEnv overlays extra entries onto base, dropping any pre-existing
// keys the profile overrides so the profile value deterministically wins.
func mergeSummaryEnv(base []string, extra map[string]string) []string {
	if len(extra) == 0 {
		return base
	}
	out := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		key := kv
		if i := strings.IndexByte(kv, '='); i >= 0 {
			key = kv[:i]
		}
		if _, overridden := extra[key]; overridden {
			continue
		}
		out = append(out, kv)
	}
	for k, v := range extra {
		out = append(out, k+"="+v)
	}
	return out
}

// prepareKimiSummaryDir drops a tool-less agent override into the temp
// working directory and makes it a git work tree so kimi-code's project
// agent discovery (`.kimi-code/agents/`, nearest `.git` ancestor) applies.
func prepareKimiSummaryDir(dir string) error {
	agentDir := filepath.Join(dir, ".kimi-code", "agents")
	if err := os.MkdirAll(agentDir, 0o755); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(agentDir, "agent.md"), []byte(kimiSummaryAgentMD), 0o644); err != nil {
		return err
	}
	if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
		// Best effort: a real `git init` when available, an empty marker
		// directory otherwise — either satisfies "nearest .git ancestor".
		_ = exec.Command("git", "init", "-q", dir).Run()
		if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
			_ = os.Mkdir(filepath.Join(dir, ".git"), 0o755)
		}
	}
	return nil
}
