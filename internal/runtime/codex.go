package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"cordloom/internal/store"
)

// CodexRuntime drives `codex exec --json -` and `codex exec resume --json <id> -`.
// Note: codex exec is non-interactive and relies on `--sandbox` isolation during runs;
// high-risk post-turn actions such as `git push` are handled by the daemon at report time.
//
// Resident-protocol evaluation (codex CLI, verified via `codex --help` on the
// installed binary): the only resident transports are `codex app-server` and
// `codex exec-server`, both explicitly marked [experimental]. app-server is a
// JSON-RPC daemon (TypeScript/JSON-schema bindings are generated from it,
// i.e. the protocol is still churning) that manages threads/turns for the
// Codex IDE/app integrations, and exec-server exposes exec over WebSocket for
// remote environments. Neither offers a stable, documented contract for
// third-party orchestration, and routing turns through them would change
// session/approval/streaming semantics in ways the current exec JSONL path
// does not have equivalents for (per-action approvals, sandbox flags,
// turn-level JSON events). The per-turn `codex exec` CLI path is therefore
// retained deliberately — no pseudo process pool.
type CodexRuntime struct {
	command string
	seq     atomic.Int64

	mu       sync.Mutex
	sessions map[string]*codexSess

	summaryProbe cliCapabilityProbe

	coAuthor coAuthorHookManager
}

type codexSess struct {
	localID      string
	codexID      string
	agent        store.Agent
	thread       store.Thread
	initPrompt   string
	needsInitMsg bool

	pgid int
	done chan struct{}
}

func NewCodexRuntime(command string) *CodexRuntime {
	if command == "" {
		command = "codex"
	}
	return &CodexRuntime{
		command:  command,
		sessions: make(map[string]*codexSess),
	}
}

func (c *CodexRuntime) EnsureSession(_ context.Context, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	id := fmt.Sprintf("codex-pending-%d", c.seq.Add(1))
	c.mu.Lock()
	c.sessions[id] = &codexSess{
		localID:      id,
		agent:        agent,
		thread:       thread,
		initPrompt:   initPrompt,
		needsInitMsg: true,
	}
	c.mu.Unlock()
	return id, nil
}

func (c *CodexRuntime) ResumeSession(_ context.Context, sessionID string, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	c.mu.Lock()
	c.sessions[sessionID] = &codexSess{
		localID:      sessionID,
		codexID:      sessionID,
		agent:        agent,
		thread:       thread,
		initPrompt:   initPrompt,
		needsInitMsg: false,
	}
	c.mu.Unlock()
	return sessionID, nil
}

func (c *CodexRuntime) BuildArgs(agent store.Agent, thread store.Thread, resumeID string) []string {
	sandbox := "workspace-write"
	switch agent.Mode {
	case "plan":
		sandbox = "read-only"
	case "accept-edits":
		sandbox = "workspace-write"
	case "auto":
		sandbox = "danger-full-access"
	}

	isGit := false
	if _, err := os.Stat(filepath.Join(thread.WorkspacePath, ".git")); err == nil {
		isGit = true
	}

	args := []string{"exec", "-c", `approval_policy="never"`, "-s", sandbox}
	if agent.Effort != "" {
		args = append(args, "-c", fmt.Sprintf("model_reasoning_effort=%q", agent.Effort))
	}
	if resumeID != "" {
		args = append(args, "resume")
	}
	args = append(args, "--json")
	if !isGit {
		args = append(args, "--skip-git-repo-check")
	}
	if agent.Model != "" {
		args = append(args, "-m", agent.Model)
	}
	if resumeID != "" {
		args = append(args, resumeID)
	}
	args = append(args, "-")
	return args
}

// Shutdown cleans up any managed git co-author hooks directory owned by this runtime.
func (c *CodexRuntime) Shutdown() {
	c.coAuthor.close()
}

func (c *CodexRuntime) RunTurn(ctx context.Context, sessionID, prompt string, onEvent func(Event)) (string, error) {
	c.mu.Lock()
	sess, ok := c.sessions[sessionID]
	c.mu.Unlock()
	if !ok {
		return "", fmt.Errorf("codex session %s not found", sessionID)
	}

	fullPrompt := prompt
	if sess.needsInitMsg && strings.TrimSpace(sess.initPrompt) != "" {
		fullPrompt = sess.initPrompt + "\n\n---\n\n" + prompt
	}

	agent := sess.agent
	if agent.Mode != "plan" {
		if meta := TurnMetaFromContext(ctx); meta.IsBypass != nil && meta.IsBypass() {
			agent.Mode = "auto"
		}
	}
	args := c.BuildArgs(agent, sess.thread, sess.codexID)
	cmd := exec.Command(c.command, args...)
	cmd.Dir = sess.thread.WorkspacePath
	cmd.Stdin = strings.NewReader(fullPrompt)
	setProcGroup(cmd)
	baseEnv := os.Environ()
	if sess.agent.Mode == "plan" {
		baseEnv = append(baseEnv,
			"GOCACHE=/tmp/agent-channel-gocache",
			"TMPDIR=/tmp",
		)
	}
	cmd.Env = c.coAuthor.envForEphemeral(ctx, baseEnv)

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("start codex: %w", err)
	}
	pgid := cmd.Process.Pid
	tuneChildOOMScore(cmd.Process.Pid, 500)
	doneCh := make(chan struct{})

	c.mu.Lock()
	sess.pgid = pgid
	sess.done = doneCh
	c.mu.Unlock()

	cancelWatcher := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			killProcessGroup(pgid, doneCh)
		case <-cancelWatcher:
		}
	}()

	var finalText string
	var resolvedCodexID string
	var usageJSON string
	var authErrMsg string

	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		sid, kind, txt, usage, authErr := ParseCodexJSONLLine(line)
		if sid != "" && resolvedCodexID == "" {
			resolvedCodexID = sid
			c.mu.Lock()
			sess.codexID = sid
			sess.needsInitMsg = false
			c.sessions[sid] = sess
			c.mu.Unlock()
			if onEvent != nil {
				onEvent(Event{Kind: "session_id", Text: sid})
			}
		}
		if authErr != "" {
			authErrMsg = authErr
		}
		if kind == "text" && txt != "" {
			finalText = txt
			if onEvent != nil {
				onEvent(Event{Kind: "text", Text: txt})
			}
		} else if kind == "tool" && txt != "" && onEvent != nil {
			onEvent(Event{Kind: "tool", Text: txt})
		}
		if usage != "" {
			usageJSON = usage
		}
	}

	waitErr := cmd.Wait()
	close(doneCh)
	close(cancelWatcher)

	if authErrMsg != "" || isAuthErrorText(stderrBuf.String()) {
		msg := authErrMsg
		if msg == "" {
			msg = strings.TrimSpace(stderrBuf.String())
		}
		return "", fmt.Errorf("%w: %s", ErrAuthRequired, msg)
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if waitErr != nil {
		return "", fmt.Errorf("codex exec failed: %w (%s)", waitErr, strings.TrimSpace(stderrBuf.String()))
	}
	if usageJSON != "" && onEvent != nil {
		onEvent(Event{Kind: "usage", Text: usageJSON})
	}
	return strings.TrimSpace(finalText), nil
}

// codexSummaryRequiredFlags are the `codex exec --help` capabilities the
// summarization path relies on. `--tools` is the tool-disable flag: codex
// has no documented equivalent of claude's `--tools ""`, so a version
// without it cannot prove the model has no shell/MCP/app tools and must
// report SummaryAvailable() == false. Verified against codex-cli 0.177.4:
// `tools.disable_defaults` is rejected as an unknown config field and no
// feature flag removes the exec tool (see openai/codex#58662), so current
// releases correctly probe as unavailable — the read-only sandbox alone
// does not satisfy the no-tools requirement.
var codexSummaryRequiredFlags = []string{
	"--json",
	"--ignore-user-config",
	"--ephemeral",
	"--skip-git-repo-check",
	"--sandbox",
	"--tools",
}

// codexSummaryArgs builds the fully isolated `codex exec` invocation used
// for stateless summarization. It never reuses agent sessions or the
// workspace: a fresh temp dir is the cwd, user config (MCP servers, hooks,
// model providers) is not loaded while CODEX_HOME auth still applies,
// nothing is persisted to disk, approvals are off, the sandbox is
// read-only, and --tools "" removes the entire tool surface. The history
// payload itself travels on stdin via the trailing `-` prompt argument.
func (c *CodexRuntime) codexSummaryArgs(model string) []string {
	args := []string{
		"exec",
		"--json",
		"--tools", "",
		"--ignore-user-config",
		"--ephemeral",
		"--skip-git-repo-check",
		"-c", `approval_policy="never"`,
		"-s", "read-only",
	}
	if model != "" {
		args = append(args, "-m", model)
	}
	args = append(args, "-")
	return args
}

// SummaryAvailable reports whether the installed codex CLI supports every
// isolation flag codexSummaryArgs needs. The probe is a single cached
// `codex exec --help` invocation — no model call, no side effects.
func (c *CodexRuntime) SummaryAvailable() bool {
	return c.summaryProbe.check(c.command, []string{"exec", "--help"}, codexSummaryRequiredFlags)
}

// SummarizeInputBudget reports the rune budget for one Summarize input.
func (c *CodexRuntime) SummarizeInputBudget() int {
	return SummarizeMaxInputRunes
}

// Summarize performs one stateless summarization through `codex exec` in
// a throwaway temp directory. It is only reachable when SummaryAvailable
// confirms the CLI can disable its tool surface; otherwise it fails fast
// rather than silently degrading to a sandboxed-but-tooled agent.
func (c *CodexRuntime) Summarize(ctx context.Context, model, input string, maxRunes int) (string, error) {
	if maxRunes <= 0 {
		maxRunes = summarizeDefaultMaxRunes
	}
	input, err := checkCLISummaryInput(input)
	if err != nil {
		return "", err
	}
	if !c.SummaryAvailable() {
		return "", fmt.Errorf("codex CLI %s cannot guarantee tool-free summarization", c.command)
	}

	ctx, cancel := context.WithTimeout(ctx, summarizeTimeout)
	defer cancel()

	dir, err := os.MkdirTemp("", "codex-summary-*")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(dir)

	cmd := exec.Command(c.command, c.codexSummaryArgs(model)...)
	cmd.Dir = dir
	cmd.Env = os.Environ()

	prompt := summarizeSystemPrompt + "\n\n" + input
	stdout, stderr, err := runCLISummaryCmd(ctx, cmd, prompt, summarizeCLIMaxStdout)
	if err != nil {
		if isAuthErrorText(stderr) {
			return "", fmt.Errorf("%w: %s", ErrAuthRequired, stderr)
		}
		return "", fmt.Errorf("summarize: %w (%s)", err, stderr)
	}

	var finalText, authErrMsg string
	sc := bufio.NewScanner(bytes.NewReader(stdout))
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		_, kind, txt, _, authErr := ParseCodexJSONLLine(line)
		if authErr != "" {
			authErrMsg = authErr
		}
		if kind == "text" && txt != "" {
			finalText = txt
		}
	}
	if authErrMsg != "" || isAuthErrorText(stderr) {
		msg := authErrMsg
		if msg == "" {
			msg = stderr
		}
		return "", fmt.Errorf("%w: %s", ErrAuthRequired, msg)
	}
	summary := strings.TrimSpace(finalText)
	if summary == "" {
		return "", errors.New("summarize: empty model response")
	}
	return boundSummaryRunes(summary, maxRunes), nil
}

func (c *CodexRuntime) Cancel(sessionID string) error {
	c.mu.Lock()
	sess := c.sessions[sessionID]
	c.mu.Unlock()
	if sess != nil && sess.pgid > 0 {
		killProcessGroup(sess.pgid, sess.done)
	}
	return nil
}

// ParseCodexJSONLLine parses one codex exec --json line into session_id, event kind/text, usage JSON, or auth error.
func ParseCodexJSONLLine(line string) (sessionID, kind, text, usageJSON, authErr string) {
	var raw map[string]any
	if err := json.Unmarshal([]byte(line), &raw); err != nil {
		return "", "", "", "", ""
	}
	typ, _ := raw["type"].(string)

	switch typ {
	case "thread.started":
		if tid, ok := raw["thread_id"].(string); ok {
			sessionID = tid
		}
	case "session.started", "session_configured":
		if sid, ok := raw["session_id"].(string); ok {
			sessionID = sid
		}
	case "turn.completed":
		if u, ok := raw["usage"]; ok && u != nil {
			if b, err := json.Marshal(u); err == nil {
				usageJSON = string(b)
			}
		}
	case "error":
		if msg, ok := raw["message"].(string); ok && isAuthErrorText(msg) {
			authErr = msg
		}
	case "item.completed", "item.started":
		item, _ := raw["item"].(map[string]any)
		if item == nil {
			break
		}
		itemType, _ := item["type"].(string)
		switch itemType {
		case "agent_message", "assistant_message", "message":
			if txt, ok := item["text"].(string); ok && txt != "" {
				return sessionID, "text", txt, usageJSON, authErr
			}
		case "command_execution", "mcp_tool_call", "file_change":
			cmd, _ := item["command"].(string)
			if cmd == "" {
				cmd = itemType
			}
			return sessionID, "tool", cmd, usageJSON, authErr
		}
	}

	if msg, ok := raw["agent_message"].(string); ok && msg != "" {
		kind = "text"
		text = msg
	}
	return sessionID, kind, text, usageJSON, authErr
}
