package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

const maxAPIToolRounds = 25

// maxAPIHistoryMsgs bounds the resumed session history. Resumed API sessions
// accumulate turns (unlike the old rebuild-every-turn path), so the tail is
// trimmed to keep prompt size predictable; the current turn's messages always
// sit at the end and are preserved.
const maxAPIHistoryMsgs = 60

// maxAPIHistoryChars bounds the combined character volume of history message
// text, tool-call arguments and tool results sent to the model on each call.
// The message-count cap alone cannot stop a handful of huge tool results from
// overflowing the provider context window, so history is additionally trimmed
// to this budget before every model call and before it is persisted.
const maxAPIHistoryChars = 100_000

// maxAPIToolResultChars caps a single tool result before it enters the
// session history, so one oversized output cannot consume the whole budget.
const maxAPIToolResultChars = 32_000

// TrimsMessageHistory reports that this runtime bounds its own message
// history, so the scheduler must re-inject versioned dynamic context every
// turn rather than relying on once-per-version delivery.
func (r *APIRuntime) TrimsMessageHistory() bool { return true }

// ProviderConfig holds credentials and endpoint override for a direct LLM API provider.
type ProviderConfig struct {
	APIKey  string
	BaseURL string
}

// ProviderConfigFunc dynamically resolves credentials/endpoints for "openai"|"anthropic"|"gemini".
type ProviderConfigFunc func(ctx context.Context, provider string) ProviderConfig

// DefaultProviderBaseURL returns the canonical API base URL for supported providers.
func DefaultProviderBaseURL(provider string) string {
	switch provider {
	case "openai":
		return "https://api.openai.com/v1"
	case "anthropic":
		return "https://api.anthropic.com"
	case "gemini":
		return "https://generativelanguage.googleapis.com"
	default:
		return ""
	}
}

func defaultProviderModel(provider string) string {
	switch provider {
	case "openai":
		return "gpt-4o"
	case "anthropic":
		return "claude-sonnet-4-20250514"
	case "gemini":
		return "gemini-2.5-pro"
	default:
		return ""
	}
}

// MaskSecret obscures API keys for WebUI display without revealing raw secrets.
func MaskSecret(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if len(s) > 8 {
		return s[:3] + "***" + s[len(s)-4:]
	}
	return "***"
}

// ResolveProviderConfig merges DB settings > file config > environment variables > default base URL.
func ResolveProviderConfig(provider string, settings map[string]string, fileCfg ProviderConfig) ProviderConfig {
	var envKeys []string
	var envBase string
	switch provider {
	case "openai":
		envKeys = []string{"OPENAI_API_KEY"}
		envBase = "OPENAI_BASE_URL"
	case "anthropic":
		envKeys = []string{"ANTHROPIC_API_KEY"}
		envBase = "ANTHROPIC_BASE_URL"
	case "gemini":
		envKeys = []string{"GEMINI_API_KEY", "GOOGLE_API_KEY"}
		envBase = "GEMINI_BASE_URL"
	}

	key := strings.TrimSpace(settings["provider_"+provider+"_api_key"])
	if key == "" {
		key = strings.TrimSpace(fileCfg.APIKey)
	}
	if key == "" {
		for _, ek := range envKeys {
			if v := strings.TrimSpace(os.Getenv(ek)); v != "" {
				key = v
				break
			}
		}
	}

	base := strings.TrimRight(strings.TrimSpace(settings["provider_"+provider+"_base_url"]), "/")
	if base == "" {
		base = strings.TrimRight(strings.TrimSpace(fileCfg.BaseURL), "/")
	}
	if base == "" && envBase != "" {
		base = strings.TrimRight(strings.TrimSpace(os.Getenv(envBase)), "/")
	}
	if base == "" {
		base = DefaultProviderBaseURL(provider)
	}
	return ProviderConfig{APIKey: key, BaseURL: base}
}

type APIRuntimeOptions struct {
	Provider        string // "openai" | "anthropic" | "gemini"
	ConfigFn        ProviderConfigFunc
	Coordinator     *approval.Coordinator
	ApprovalTimeout func() time.Duration
	HTTPClient      *http.Client
	// MCPServers are connected per turn; MCPConnectTimeout/MCPCallTimeout bound
	// discovery and individual tools/call requests (defaults 30s / 2m).
	MCPServers        []config.MCPServer
	MCPConnectTimeout time.Duration
	MCPCallTimeout    time.Duration
	// MCPConnectParallelism bounds concurrent server connects during tool
	// preparation (<=0 → default 4).
	MCPConnectParallelism int
	// MCPIdleTimeout is the pooled-connection idle TTL: 0 → default 5m;
	// negative disables connection reuse entirely (legacy per-turn
	// connect/close). Ignored when MCPPool is set.
	MCPIdleTimeout time.Duration
	// MCPMaxConnections caps pooled connections (<=0 → default 32).
	// Ignored when MCPPool is set.
	MCPMaxConnections int
	// MCPPool optionally shares one connection pool across runtimes (e.g. the
	// openai/anthropic/gemini API runtimes). When nil and pooling is enabled, a
	// private pool is created. The pool owner is responsible for Close.
	MCPPool *MCPPool
}

type apiToolCall struct {
	ID         string
	Name       string
	ArgsJSON   string
	ThoughtSig string
}

type apiToolResult struct {
	CallID  string
	Name    string
	Content string
	IsError bool
}

type apiMsg struct {
	Role        string // "user" | "assistant" | "tool"
	Text        string
	ToolCalls   []apiToolCall
	ToolResults []apiToolResult
}

type apiSession struct {
	id           string
	agent        store.Agent
	thread       store.Thread
	systemPrompt string
	history      []apiMsg
	cancel       context.CancelFunc
}

type apiToolDef struct {
	Name        string
	Description string
	Parameters  map[string]any
}

// APIRuntime executes agent turns directly against OpenAI / Anthropic / Gemini HTTP APIs
// with built-in workspace-scoped file & command tools and approval guardrails.
type APIRuntime struct {
	opts APIRuntimeOptions
	seq  atomic.Int64
	// bootID makes session IDs unique across daemon restarts: persisted
	// RuntimeSessionIDs from a previous process can never collide with newly
	// minted ones, so ResumeSession can't resurrect a stale logical session.
	bootID string

	mu       sync.Mutex
	sessions map[string]*apiSession

	mcpPool     *MCPPool
	ownsMCPPool bool

	coAuthor coAuthorHookManager
}

func NewAPIRuntime(opts APIRuntimeOptions) *APIRuntime {
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{Timeout: 3 * time.Minute}
	}
	r := &APIRuntime{
		opts:     opts,
		sessions: make(map[string]*apiSession),
		bootID:   fmt.Sprintf("%x", time.Now().UnixNano()),
	}
	if opts.MCPPool != nil {
		r.mcpPool = opts.MCPPool
	} else if opts.MCPIdleTimeout >= 0 {
		r.mcpPool = NewMCPPool(MCPPoolOptions{
			ConnectTimeout: r.mcpConnectTimeout(),
			IdleTimeout:    opts.MCPIdleTimeout,
			MaxConnections: opts.MCPMaxConnections,
		})
		r.ownsMCPPool = true
	}
	return r
}

// Shutdown drains MCP connections owned by this runtime. Shared pools passed
// via APIRuntimeOptions.MCPPool are closed by their owner instead.
func (r *APIRuntime) Shutdown() {
	if r.ownsMCPPool && r.mcpPool != nil {
		r.mcpPool.Close()
	}
	r.coAuthor.close()
}

// MCPStats returns pool counters (cold connects, reuse hits, init latency)
// for observability; zero-valued when pooling is disabled.
func (r *APIRuntime) MCPStats() MCPPoolStats {
	if r.mcpPool == nil {
		return MCPPoolStats{}
	}
	return r.mcpPool.Stats()
}

func (r *APIRuntime) approvalTimeout() time.Duration {
	if r.opts.ApprovalTimeout != nil {
		if d := r.opts.ApprovalTimeout(); d > 0 {
			return d
		}
	}
	return 5 * time.Minute
}

func (r *APIRuntime) resolveConfigForAgent(ctx context.Context, agent store.Agent) ProviderConfig {
	key := strings.TrimSpace(agent.APIKey)
	base := strings.TrimRight(strings.TrimSpace(agent.APIBaseURL), "/")
	if (key == "" || base == "") && r.opts.ConfigFn != nil {
		fallback := r.opts.ConfigFn(ctx, r.opts.Provider)
		if key == "" {
			key = strings.TrimSpace(fallback.APIKey)
		}
		if base == "" {
			base = strings.TrimRight(strings.TrimSpace(fallback.BaseURL), "/")
		}
	}
	if base == "" {
		base = DefaultProviderBaseURL(r.opts.Provider)
	}
	return ProviderConfig{APIKey: key, BaseURL: base}
}

func (r *APIRuntime) EnsureSession(_ context.Context, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	id := fmt.Sprintf("%s-%s-%d", r.opts.Provider, r.bootID, r.seq.Add(1))
	r.mu.Lock()
	r.sessions[id] = &apiSession{
		id:           id,
		agent:        agent,
		thread:       thread,
		systemPrompt: initPrompt,
	}
	r.mu.Unlock()
	return id, nil
}

// ResumeSession reattaches an existing in-memory API session. Unlike CLI
// runtimes there is no subprocess to resurrect: the session is the message
// history itself, so resuming preserves the full context and lets the
// scheduler use incremental prompts instead of rebuilding from scratch.
// Ownership is verified: a session id presented with a different agent,
// permission mode, thread, or workspace is rejected so stale history can
// never leak across logical sessions — the scheduler falls back to rebuild.
func (r *APIRuntime) ResumeSession(_ context.Context, sessionID string, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	sess, ok := r.sessions[sessionID]
	if !ok {
		return "", fmt.Errorf("%s session %s not found", r.opts.Provider, sessionID)
	}
	if sess.agent.ID != agent.ID || sess.agent.Mode != agent.Mode ||
		sess.thread.ID != thread.ID || sess.thread.WorkspacePath != thread.WorkspacePath {
		return "", fmt.Errorf("%s session %s does not belong to agent %s/thread %s", r.opts.Provider, sessionID, agent.ID, thread.ID)
	}
	// Refresh mutable fields: credentials, model, effort, and the assembled
	// system prompt may have changed since the session was created.
	sess.agent = agent
	sess.thread = thread
	sess.systemPrompt = initPrompt
	return sessionID, nil
}

func (r *APIRuntime) Cancel(sessionID string) error {
	r.mu.Lock()
	sess := r.sessions[sessionID]
	var cancel context.CancelFunc
	if sess != nil {
		cancel = sess.cancel
	}
	r.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	return nil
}

func (r *APIRuntime) resolveModel(configured string) string {
	m := strings.TrimSpace(configured)
	if m == "" || strings.EqualFold(m, "default") {
		return defaultProviderModel(r.opts.Provider)
	}
	return m
}

// ConfirmedModel returns the model this API session resolves to on each
// call: the configured agent model or the provider default.
func (r *APIRuntime) ConfirmedModel(sessionID string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	sess, ok := r.sessions[sessionID]
	if !ok {
		return ""
	}
	return r.resolveModel(sess.agent.Model)
}

func (r *APIRuntime) RunTurn(ctx context.Context, sessionID, prompt string, onEvent func(Event)) (string, error) {
	r.mu.Lock()
	sess, ok := r.sessions[sessionID]
	if !ok {
		r.mu.Unlock()
		return "", fmt.Errorf("%s session %s not found", r.opts.Provider, sessionID)
	}
	turnCtx, cancel := context.WithCancel(ctx)
	sess.cancel = cancel
	agent := sess.agent
	thread := sess.thread
	sysPrompt := sess.systemPrompt
	working := append([]apiMsg(nil), sess.history...)
	r.mu.Unlock()

	defer func() {
		cancel()
		r.mu.Lock()
		if cur, exists := r.sessions[sessionID]; exists {
			cur.cancel = nil
		}
		r.mu.Unlock()
	}()

	if turnCtx.Err() != nil {
		// Cancelled before any model call: the prompt provably never
		// reached the agent, so the turn deterministically never
		// started and may carry the explicit stop proof.
		return "", turnCancelProofErr(turnCtx)
	}

	cfg := r.resolveConfigForAgent(turnCtx, agent)
	if cfg.APIKey == "" {
		return "", fmt.Errorf("%w: %s API Key 未配置，请在对应 Agent 配置中填写 API Key", ErrAuthRequired, r.opts.Provider)
	}

	model := r.resolveModel(agent.Model)

	// Connect MCP servers for this turn. Connections live only for the turn
	// and are always closed on return, so turn cancel and daemon shutdown
	// reap stdio subprocesses through ClientSession.Close.
	mcpState := r.prepareMCPTools(turnCtx, sessionID, agent, thread, agent.Mode, onEvent)
	defer mcpState.close()

	tools := apiToolsForMode(agent.Mode)
	if mcpState != nil {
		tools = append(tools, mcpState.defs...)
	}

	working = append(working, apiMsg{Role: "user", Text: prompt})

	var lastUsage string
	for round := 0; round < maxAPIToolRounds; round++ {
		if turnCtx.Err() != nil {
			if round == 0 {
				// The context died during setup, before the first
				// model call: nothing reached the agent, so the
				// turn provably never started.
				return "", turnCancelProofErr(turnCtx)
			}
			// Later rounds may already have run tools with real side
			// effects — the outcome is ambiguous, keep the plain
			// context error.
			return "", turnCtx.Err()
		}

		bounded, berr := boundAPIHistory(working)
		if berr != nil {
			return "", berr
		}
		working = bounded

		replyText, calls, usage, err := r.callModel(turnCtx, cfg, model, strings.TrimSpace(agent.Effort), sysPrompt, working, tools)
		if err != nil {
			return "", err
		}
		if usage != "" {
			lastUsage = usage
		}

		if len(calls) == 0 {
			working = append(working, apiMsg{Role: "assistant", Text: replyText})
			persisted, perr := boundAPIHistory(working)
			if perr != nil {
				return "", perr
			}
			r.mu.Lock()
			sess.history = persisted
			r.mu.Unlock()

			if replyText != "" && onEvent != nil {
				onEvent(Event{Kind: "text", Text: replyText})
			}
			if lastUsage != "" && onEvent != nil {
				onEvent(Event{Kind: "usage", Text: lastUsage})
			}
			return strings.TrimSpace(replyText), nil
		}

		working = append(working, apiMsg{
			Role:      "assistant",
			Text:      replyText,
			ToolCalls: calls,
		})

		results := make([]apiToolResult, 0, len(calls))
		for _, tc := range calls {
			if onEvent != nil {
				eventText := formatToolEvent(tc.Name, tc.ArgsJSON)
				if mcpState.binding(tc.Name) != nil {
					eventText = formatMCPToolEvent(tc.Name, tc.ArgsJSON)
				} else if reason := mcpState.hiddenReason(tc.Name); reason != "" {
					eventText = tc.Name
				}
				onEvent(Event{Kind: "tool", Text: eventText})
			}
			out, isErr := r.execTool(turnCtx, agent, thread, tc, mcpState)
			out = capAPIResultChars(out)
			results = append(results, apiToolResult{
				CallID:  tc.ID,
				Name:    tc.Name,
				Content: out,
				IsError: isErr,
			})
		}
		working = append(working, apiMsg{
			Role:        "tool",
			ToolResults: results,
		})
	}

	return "", fmt.Errorf("%s reached max tool rounds (%d)", r.opts.Provider, maxAPIToolRounds)
}

func trimAPIHistory(msgs []apiMsg) []apiMsg {
	if len(msgs) <= maxAPIHistoryMsgs {
		return msgs
	}
	start := len(msgs) - maxAPIHistoryMsgs
	// Never begin mid tool-call round: a leading "tool" result message would
	// be orphaned from its assistant tool_calls and rejected by providers.
	for start < len(msgs) && msgs[start].Role == "tool" {
		start++
	}
	return append([]apiMsg(nil), msgs[start:]...)
}

// boundAPIHistory applies both history bounds: the message-count trim and
// the character budget. It runs before every model call and again before the
// history is persisted, so a resumed session can never grow without limit.
func boundAPIHistory(msgs []apiMsg) ([]apiMsg, error) {
	return windowAPIHistory(trimAPIHistory(msgs))
}

// apiMsgChars measures the character volume one history message contributes
// to a provider request: text, tool-call names/arguments and tool results.
func apiMsgChars(m apiMsg) int {
	n := utf8.RuneCountInString(m.Text)
	for _, tc := range m.ToolCalls {
		n += utf8.RuneCountInString(tc.Name) + utf8.RuneCountInString(tc.ArgsJSON)
	}
	for _, tr := range m.ToolResults {
		n += utf8.RuneCountInString(tr.Name) + utf8.RuneCountInString(tr.CallID) + utf8.RuneCountInString(tr.Content)
	}
	return n
}

// apiTurnBlocks groups history into conversation turns: each block starts at
// a user message and runs until the next user message. A block is the coarse
// eviction unit — dropping one removes a complete exchange while preserving
// the user/assistant alternation every provider expects.
func apiTurnBlocks(msgs []apiMsg) [][2]int {
	var blocks [][2]int
	start := -1
	for i, m := range msgs {
		if m.Role != "user" {
			continue
		}
		if start >= 0 {
			blocks = append(blocks, [2]int{start, i})
		} else if i > 0 {
			// Leading non-user messages (should not happen) form their own
			// block so they stay visible to the eviction logic.
			blocks = append(blocks, [2]int{0, i})
		}
		start = i
	}
	if start >= 0 {
		blocks = append(blocks, [2]int{start, len(msgs)})
	} else if len(msgs) > 0 {
		blocks = append(blocks, [2]int{0, len(msgs)})
	}
	return blocks
}

// apiRoundUnit is a tool-call group: an assistant message carrying tool calls
// plus the tool-result messages answering them. Evicting a unit atomically
// keeps calls and results strictly paired for all providers.
type apiRoundUnit struct{ start, end int }

func apiRoundUnits(msgs []apiMsg) []apiRoundUnit {
	var units []apiRoundUnit
	for i := 0; i < len(msgs); {
		if msgs[i].Role == "assistant" && len(msgs[i].ToolCalls) > 0 {
			j := i + 1
			for j < len(msgs) && msgs[j].Role == "tool" {
				j++
			}
			units = append(units, apiRoundUnit{i, j})
			i = j
			continue
		}
		i++
	}
	return units
}

// windowAPIHistory trims history to maxAPIHistoryChars. It evicts oldest
// complete conversation turns first, then oldest tool-call groups, always
// keeping the current user request intact and tool calls paired with their
// results. When the protected tail alone exceeds the budget it returns an
// explicit error instead of emitting an oversized or invalid prompt.
func windowAPIHistory(msgs []apiMsg) ([]apiMsg, error) {
	total := 0
	for _, m := range msgs {
		total += apiMsgChars(m)
	}

	evicted := make([]bool, len(msgs))
	if total > maxAPIHistoryChars {
		blocks := apiTurnBlocks(msgs)
		// The last block holds the most recent user request and the in-flight
		// turn; everything before it is an old complete conversation.
		for bi := 0; bi+1 < len(blocks) && total > maxAPIHistoryChars; bi++ {
			for k := blocks[bi][0]; k < blocks[bi][1]; k++ {
				if !evicted[k] {
					evicted[k] = true
					total -= apiMsgChars(msgs[k])
				}
			}
		}
		// Still over budget: evict whole tool-call groups oldest-first. A
		// group ending at the slice tail is the freshest tool output and is
		// kept so the in-flight turn never loses its latest results.
		if total > maxAPIHistoryChars {
			for _, u := range apiRoundUnits(msgs) {
				if total <= maxAPIHistoryChars {
					break
				}
				if u.end == len(msgs) || evicted[u.start] {
					continue
				}
				// Never sever a group that ends exactly at its turn boundary:
				// the next turn's user message would become adjacent to the
				// previous user-role content and break alternation.
				if msgs[u.end].Role == "user" {
					continue
				}
				for k := u.start; k < u.end; k++ {
					if !evicted[k] {
						evicted[k] = true
						total -= apiMsgChars(msgs[k])
					}
				}
			}
		}
		if total > maxAPIHistoryChars {
			return nil, fmt.Errorf("api history exceeds %d char budget (%d chars) and cannot be trimmed safely", maxAPIHistoryChars, total)
		}
	}

	out := make([]apiMsg, 0, len(msgs))
	for i, m := range msgs {
		if !evicted[i] {
			out = append(out, m)
		}
	}

	// Providers expect history to open with a user message. Drop any leading
	// non-user residue — an assistant tool-call group is removed together
	// with its tool results so calls stay paired.
	for len(out) > 0 && out[0].Role != "user" {
		k := 1
		if out[0].Role == "assistant" && len(out[0].ToolCalls) > 0 {
			for k < len(out) && out[k].Role == "tool" {
				k++
			}
		}
		out = out[k:]
	}
	if len(out) == 0 && len(msgs) > 0 {
		return nil, fmt.Errorf("api history contains no user message within the %d char budget", maxAPIHistoryChars)
	}
	return out, nil
}

// capAPIResultChars bounds a single tool result before it enters history.
// Oversized content is cut on a rune boundary — never mid UTF-8 sequence —
// and marked explicitly so the model knows the output was elided.
func capAPIResultChars(s string) string {
	if utf8.RuneCountInString(s) <= maxAPIToolResultChars {
		return s
	}
	return truncateAPIChars(s, maxAPIToolResultChars) +
		fmt.Sprintf("\n... [tool result truncated at %d chars]", maxAPIToolResultChars)
}

func truncateAPIChars(s string, maxChars int) string {
	if maxChars <= 0 {
		return ""
	}
	n := 0
	for i := range s {
		if n == maxChars {
			return s[:i]
		}
		n++
	}
	return s
}

func (r *APIRuntime) callModel(ctx context.Context, cfg ProviderConfig, model, effort, systemPrompt string, msgs []apiMsg, tools []apiToolDef) (string, []apiToolCall, string, error) {
	switch r.opts.Provider {
	case "openai":
		return r.callOpenAI(ctx, cfg, model, effort, systemPrompt, msgs, tools)
	case "anthropic":
		return r.callAnthropic(ctx, cfg, model, effort, systemPrompt, msgs, tools)
	case "gemini":
		return r.callGemini(ctx, cfg, model, effort, systemPrompt, msgs, tools)
	default:
		return "", nil, "", fmt.Errorf("unsupported api provider: %s", r.opts.Provider)
	}
}

func (r *APIRuntime) callOpenAI(ctx context.Context, cfg ProviderConfig, model, effort, systemPrompt string, msgs []apiMsg, tools []apiToolDef) (string, []apiToolCall, string, error) {
	var oaiMsgs []map[string]any
	if strings.TrimSpace(systemPrompt) != "" {
		oaiMsgs = append(oaiMsgs, map[string]any{"role": "system", "content": systemPrompt})
	}
	for _, m := range msgs {
		switch m.Role {
		case "user":
			oaiMsgs = append(oaiMsgs, map[string]any{"role": "user", "content": m.Text})
		case "assistant":
			entry := map[string]any{"role": "assistant"}
			if m.Text != "" {
				entry["content"] = m.Text
			} else if len(m.ToolCalls) > 0 {
				entry["content"] = nil
			}
			if len(m.ToolCalls) > 0 {
				tcs := make([]map[string]any, 0, len(m.ToolCalls))
				for _, tc := range m.ToolCalls {
					tcs = append(tcs, map[string]any{
						"id":   tc.ID,
						"type": "function",
						"function": map[string]any{
							"name":      tc.Name,
							"arguments": tc.ArgsJSON,
						},
					})
				}
				entry["tool_calls"] = tcs
			}
			oaiMsgs = append(oaiMsgs, entry)
		case "tool":
			for _, tr := range m.ToolResults {
				oaiMsgs = append(oaiMsgs, map[string]any{
					"role":         "tool",
					"tool_call_id": tr.CallID,
					"content":      tr.Content,
				})
			}
		}
	}

	oaiTools := make([]map[string]any, 0, len(tools))
	for _, td := range tools {
		oaiTools = append(oaiTools, map[string]any{
			"type": "function",
			"function": map[string]any{
				"name":        td.Name,
				"description": td.Description,
				"parameters":  td.Parameters,
			},
		})
	}

	body := map[string]any{
		"model":    model,
		"messages": oaiMsgs,
	}
	if effort != "" {
		body["reasoning_effort"] = effort
	}
	if len(oaiTools) > 0 {
		body["tools"] = oaiTools
	}

	endpoint := cfg.BaseURL + "/chat/completions"
	rawResp, err := r.doJSON(ctx, http.MethodPost, endpoint, map[string]string{
		"Authorization": "Bearer " + cfg.APIKey,
	}, body)
	if err != nil {
		return "", nil, "", err
	}

	var parsed struct {
		Choices []struct {
			Message struct {
				Content   string `json:"content"`
				ToolCalls []struct {
					ID       string `json:"id"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"message"`
		} `json:"choices"`
		Usage json.RawMessage `json:"usage"`
	}
	if err := json.Unmarshal(rawResp, &parsed); err != nil {
		return "", nil, "", fmt.Errorf("parse openai response: %w", err)
	}
	if len(parsed.Choices) == 0 {
		return "", nil, "", errors.New("openai returned empty choices")
	}

	msg := parsed.Choices[0].Message
	calls := make([]apiToolCall, 0, len(msg.ToolCalls))
	for i, tc := range msg.ToolCalls {
		cid := tc.ID
		if cid == "" {
			cid = fmt.Sprintf("call_%d", i+1)
		}
		calls = append(calls, apiToolCall{
			ID:       cid,
			Name:     tc.Function.Name,
			ArgsJSON: tc.Function.Arguments,
		})
	}
	usage := ""
	if len(parsed.Usage) > 0 && string(parsed.Usage) != "null" {
		usage = string(parsed.Usage)
	}
	return msg.Content, calls, usage, nil
}

func (r *APIRuntime) callAnthropic(ctx context.Context, cfg ProviderConfig, model, effort, systemPrompt string, msgs []apiMsg, tools []apiToolDef) (string, []apiToolCall, string, error) {
	var antMsgs []map[string]any
	for _, m := range msgs {
		switch m.Role {
		case "user":
			antMsgs = append(antMsgs, map[string]any{
				"role":    "user",
				"content": m.Text,
			})
		case "assistant":
			blocks := make([]map[string]any, 0, 1+len(m.ToolCalls))
			if m.Text != "" {
				blocks = append(blocks, map[string]any{"type": "text", "text": m.Text})
			}
			for _, tc := range m.ToolCalls {
				var inp any = map[string]any{}
				if strings.TrimSpace(tc.ArgsJSON) != "" {
					_ = json.Unmarshal([]byte(tc.ArgsJSON), &inp)
				}
				blocks = append(blocks, map[string]any{
					"type":  "tool_use",
					"id":    tc.ID,
					"name":  tc.Name,
					"input": inp,
				})
			}
			antMsgs = append(antMsgs, map[string]any{"role": "assistant", "content": blocks})
		case "tool":
			blocks := make([]map[string]any, 0, len(m.ToolResults))
			for _, tr := range m.ToolResults {
				blocks = append(blocks, map[string]any{
					"type":        "tool_result",
					"tool_use_id": tr.CallID,
					"content":     tr.Content,
					"is_error":    tr.IsError,
				})
			}
			antMsgs = append(antMsgs, map[string]any{"role": "user", "content": blocks})
		}
	}

	antTools := make([]map[string]any, 0, len(tools))
	for _, td := range tools {
		antTools = append(antTools, map[string]any{
			"name":         td.Name,
			"description":  td.Description,
			"input_schema": td.Parameters,
		})
	}

	maxTokens := 8192
	body := map[string]any{
		"model":    model,
		"messages": antMsgs,
	}
	if effort != "" {
		budget := 8192
		switch strings.ToLower(effort) {
		case "low":
			budget = 2048
		case "medium":
			budget = 8192
		case "high":
			budget = 16384
		case "max", "xhigh":
			budget = 32768
		}
		maxTokens = budget + 8192
		body["thinking"] = map[string]any{
			"type":          "enabled",
			"budget_tokens": budget,
		}
	}
	body["max_tokens"] = maxTokens
	if strings.TrimSpace(systemPrompt) != "" {
		body["system"] = systemPrompt
	}
	if len(antTools) > 0 {
		body["tools"] = antTools
	}

	base := strings.TrimSuffix(cfg.BaseURL, "/v1")
	endpoint := base + "/v1/messages"
	rawResp, err := r.doJSON(ctx, http.MethodPost, endpoint, map[string]string{
		"x-api-key":         cfg.APIKey,
		"anthropic-version": "2023-06-01",
	}, body)
	if err != nil {
		return "", nil, "", err
	}

	var parsed struct {
		Content []struct {
			Type  string          `json:"type"`
			Text  string          `json:"text"`
			ID    string          `json:"id"`
			Name  string          `json:"name"`
			Input json.RawMessage `json:"input"`
		} `json:"content"`
		Usage json.RawMessage `json:"usage"`
	}
	if err := json.Unmarshal(rawResp, &parsed); err != nil {
		return "", nil, "", fmt.Errorf("parse anthropic response: %w", err)
	}

	var textBuf strings.Builder
	var calls []apiToolCall
	for _, blk := range parsed.Content {
		switch blk.Type {
		case "text":
			textBuf.WriteString(blk.Text)
		case "tool_use":
			args := "{}"
			if len(blk.Input) > 0 && string(blk.Input) != "null" {
				args = string(blk.Input)
			}
			calls = append(calls, apiToolCall{
				ID:       blk.ID,
				Name:     blk.Name,
				ArgsJSON: args,
			})
		}
	}
	usage := ""
	if len(parsed.Usage) > 0 && string(parsed.Usage) != "null" {
		usage = string(parsed.Usage)
	}
	return textBuf.String(), calls, usage, nil
}

func (r *APIRuntime) callGemini(ctx context.Context, cfg ProviderConfig, model, effort, systemPrompt string, msgs []apiMsg, tools []apiToolDef) (string, []apiToolCall, string, error) {
	var contents []map[string]any
	for _, m := range msgs {
		switch m.Role {
		case "user":
			contents = append(contents, map[string]any{
				"role":  "user",
				"parts": []map[string]any{{"text": m.Text}},
			})
		case "assistant":
			parts := make([]map[string]any, 0, 1+len(m.ToolCalls))
			if m.Text != "" {
				parts = append(parts, map[string]any{"text": m.Text})
			}
			for _, tc := range m.ToolCalls {
				var args any = map[string]any{}
				if strings.TrimSpace(tc.ArgsJSON) != "" {
					_ = json.Unmarshal([]byte(tc.ArgsJSON), &args)
				}
				part := map[string]any{
					"functionCall": map[string]any{
						"name": tc.Name,
						"args": args,
					},
				}
				if tc.ThoughtSig != "" {
					part["thoughtSignature"] = tc.ThoughtSig
				}
				parts = append(parts, part)
			}
			contents = append(contents, map[string]any{"role": "model", "parts": parts})
		case "tool":
			parts := make([]map[string]any, 0, len(m.ToolResults))
			for _, tr := range m.ToolResults {
				parts = append(parts, map[string]any{
					"functionResponse": map[string]any{
						"name": tr.Name,
						"response": map[string]any{
							"result":   tr.Content,
							"is_error": tr.IsError,
						},
					},
				})
			}
			contents = append(contents, map[string]any{"role": "user", "parts": parts})
		}
	}

	decls := make([]map[string]any, 0, len(tools))
	for _, td := range tools {
		decls = append(decls, map[string]any{
			"name":        td.Name,
			"description": td.Description,
			"parameters":  td.Parameters,
		})
	}

	body := map[string]any{
		"contents": contents,
	}
	if effort != "" {
		body["generationConfig"] = map[string]any{
			"thinkingConfig": map[string]any{
				"thinkingLevel": strings.ToUpper(effort),
			},
		}
	}
	if strings.TrimSpace(systemPrompt) != "" {
		body["systemInstruction"] = map[string]any{
			"parts": []map[string]any{{"text": systemPrompt}},
		}
	}
	if len(decls) > 0 {
		body["tools"] = []map[string]any{{"functionDeclarations": decls}}
	}

	modelName := strings.TrimPrefix(model, "models/")
	base := strings.TrimSuffix(cfg.BaseURL, "/v1beta")
	endpoint := fmt.Sprintf("%s/v1beta/models/%s:generateContent", base, modelName)
	rawResp, err := r.doJSON(ctx, http.MethodPost, endpoint, map[string]string{
		"x-goog-api-key": cfg.APIKey,
	}, body)
	if err != nil {
		return "", nil, "", err
	}

	var parsed struct {
		Candidates []struct {
			Content struct {
				Parts []struct {
					Text         string `json:"text"`
					ThoughtSig   string `json:"thoughtSignature"`
					FunctionCall *struct {
						Name string          `json:"name"`
						Args json.RawMessage `json:"args"`
					} `json:"functionCall"`
				} `json:"parts"`
			} `json:"content"`
		} `json:"candidates"`
		UsageMetadata json.RawMessage `json:"usageMetadata"`
	}
	if err := json.Unmarshal(rawResp, &parsed); err != nil {
		return "", nil, "", fmt.Errorf("parse gemini response: %w", err)
	}
	if len(parsed.Candidates) == 0 {
		return "", nil, "", errors.New("gemini returned empty candidates")
	}

	var textBuf strings.Builder
	var calls []apiToolCall
	for i, part := range parsed.Candidates[0].Content.Parts {
		if part.Text != "" {
			textBuf.WriteString(part.Text)
		}
		if part.FunctionCall != nil {
			args := "{}"
			if len(part.FunctionCall.Args) > 0 && string(part.FunctionCall.Args) != "null" {
				args = string(part.FunctionCall.Args)
			}
			calls = append(calls, apiToolCall{
				ID:         fmt.Sprintf("gem_%d", i+1),
				Name:       part.FunctionCall.Name,
				ArgsJSON:   args,
				ThoughtSig: part.ThoughtSig,
			})
		}
	}
	usage := ""
	if len(parsed.UsageMetadata) > 0 && string(parsed.UsageMetadata) != "null" {
		usage = string(parsed.UsageMetadata)
	}
	return textBuf.String(), calls, usage, nil
}

func (r *APIRuntime) doJSON(ctx context.Context, method, url string, headers map[string]string, payload any) ([]byte, error) {
	var bodyReader io.Reader
	if payload != nil {
		b, err := json.Marshal(payload)
		if err != nil {
			return nil, err
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, bodyReader)
	if err != nil {
		return nil, err
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := r.opts.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	respBytes, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		errMsg := extractAPIErrorMessage(respBytes)
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden || isAuthErrorText(errMsg) {
			return nil, fmt.Errorf("%w: HTTP %d: %s", ErrAuthRequired, resp.StatusCode, errMsg)
		}
		return nil, fmt.Errorf("%s HTTP %d: %s", r.opts.Provider, resp.StatusCode, errMsg)
	}
	return respBytes, nil
}

func extractAPIErrorMessage(body []byte) string {
	var obj struct {
		Error *struct {
			Message string `json:"message"`
			Status  string `json:"status"`
		} `json:"error"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &obj); err == nil {
		if obj.Error != nil && obj.Error.Message != "" {
			return obj.Error.Message
		}
		if obj.Message != "" {
			return obj.Message
		}
	}
	txt := strings.TrimSpace(string(body))
	if len(txt) > 300 {
		txt = txt[:300] + "..."
	}
	return txt
}

// --- Built-in workspace tools ---

func apiToolsForMode(mode string) []apiToolDef {
	tools := []apiToolDef{
		{
			Name:        "read_file",
			Description: "Read UTF-8 file contents inside the workspace, optionally sliced by 1-based line numbers.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"path":       map[string]any{"type": "string", "description": "Path relative to workspace root"},
					"start_line": map[string]any{"type": "integer", "description": "Optional 1-based start line"},
					"end_line":   map[string]any{"type": "integer", "description": "Optional 1-based inclusive end line"},
				},
				"required": []string{"path"},
			},
		},
		{
			Name:        "list_dir",
			Description: "List files and directories inside the workspace.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"path": map[string]any{"type": "string", "description": "Relative directory path (defaults to '.')"},
				},
			},
		},
		{
			Name:        "search_text",
			Description: "Search literal text across workspace files.",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"query": map[string]any{"type": "string", "description": "Text to find"},
					"path":  map[string]any{"type": "string", "description": "Optional subdirectory or file"},
				},
				"required": []string{"query"},
			},
		},
		{
			Name:        "run_command",
			Description: "Execute a shell command in the workspace root (subject to permission checks).",
			Parameters: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"command": map[string]any{"type": "string", "description": "Shell command to run via sh -c"},
				},
				"required": []string{"command"},
			},
		},
	}

	if mode != "plan" {
		tools = append(tools,
			apiToolDef{
				Name:        "write_file",
				Description: "Create or overwrite a file inside the workspace.",
				Parameters: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"path":    map[string]any{"type": "string", "description": "Path relative to workspace root"},
						"content": map[string]any{"type": "string", "description": "Full file content"},
					},
					"required": []string{"path", "content"},
				},
			},
			apiToolDef{
				Name:        "edit_file",
				Description: "Replace an exact unique text block in an existing workspace file.",
				Parameters: map[string]any{
					"type": "object",
					"properties": map[string]any{
						"path":     map[string]any{"type": "string", "description": "Path relative to workspace root"},
						"old_text": map[string]any{"type": "string", "description": "Exact existing text to match once"},
						"new_text": map[string]any{"type": "string", "description": "Replacement text"},
					},
					"required": []string{"path", "old_text", "new_text"},
				},
			},
		)
	}
	return tools
}

func (r *APIRuntime) execTool(ctx context.Context, agent store.Agent, thread store.Thread, tc apiToolCall, mcpState *mcpTurnState) (string, bool) {
	var args map[string]any
	if strings.TrimSpace(tc.ArgsJSON) != "" {
		if err := json.Unmarshal([]byte(tc.ArgsJSON), &args); err != nil {
			return fmt.Sprintf("invalid JSON arguments: %v", err), true
		}
	}
	if args == nil {
		args = map[string]any{}
	}

	if b := mcpState.binding(tc.Name); b != nil {
		return r.execMCPTool(ctx, agent, thread, b, args)
	}
	if reason := mcpState.hiddenReason(tc.Name); reason != "" {
		return reason, true
	}

	strArg := func(k string) string {
		v, _ := args[k].(string)
		return v
	}
	intArg := func(k string) int {
		switch v := args[k].(type) {
		case float64:
			return int(v)
		case int:
			return v
		default:
			return 0
		}
	}

	wsPath := thread.WorkspacePath
	switch tc.Name {
	case "read_file":
		resolved, err := workspace.ValidatePathInWorkspace(wsPath, strArg("path"))
		if err != nil {
			return err.Error(), true
		}
		out, err := readFileSlice(resolved, intArg("start_line"), intArg("end_line"))
		if err != nil {
			return err.Error(), true
		}
		return out, false

	case "list_dir":
		rel := strings.TrimSpace(strArg("path"))
		if rel == "" {
			rel = "."
		}
		resolved, err := workspace.ValidatePathInWorkspace(wsPath, rel)
		if err != nil {
			return err.Error(), true
		}
		entries, err := os.ReadDir(resolved)
		if err != nil {
			return err.Error(), true
		}
		var b strings.Builder
		limit := len(entries)
		if limit > 200 {
			limit = 200
		}
		for _, ent := range entries[:limit] {
			name := ent.Name()
			if ent.IsDir() {
				name += "/"
			}
			b.WriteString(name + "\n")
		}
		if len(entries) > 200 {
			b.WriteString(fmt.Sprintf("... (%d more entries)\n", len(entries)-200))
		}
		return b.String(), false

	case "search_text":
		query := strArg("query")
		if query == "" {
			return "query is required", true
		}
		rel := strings.TrimSpace(strArg("path"))
		if rel == "" {
			rel = "."
		}
		resolved, err := workspace.ValidatePathInWorkspace(wsPath, rel)
		if err != nil {
			return err.Error(), true
		}
		return searchTextInDir(wsPath, resolved, query), false

	case "write_file":
		if agent.Mode == "plan" {
			return "只读角色禁止修改文件", true
		}
		resolved, err := workspace.ValidatePathInWorkspace(wsPath, strArg("path"))
		if err != nil {
			return err.Error(), true
		}
		if err := os.MkdirAll(filepath.Dir(resolved), 0o755); err != nil {
			return err.Error(), true
		}
		if err := os.WriteFile(resolved, []byte(strArg("content")), 0o644); err != nil {
			return err.Error(), true
		}
		return "ok", false

	case "edit_file":
		if agent.Mode == "plan" {
			return "只读角色禁止修改文件", true
		}
		resolved, err := workspace.ValidatePathInWorkspace(wsPath, strArg("path"))
		if err != nil {
			return err.Error(), true
		}
		raw, err := os.ReadFile(resolved)
		if err != nil {
			return err.Error(), true
		}
		oldTxt := strArg("old_text")
		newTxt := strArg("new_text")
		if oldTxt == "" {
			return "old_text cannot be empty", true
		}
		cnt := strings.Count(string(raw), oldTxt)
		if cnt == 0 {
			return "old_text not found in file", true
		}
		if cnt > 1 {
			return fmt.Sprintf("old_text matched %d times; provide more context", cnt), true
		}
		updated := strings.Replace(string(raw), oldTxt, newTxt, 1)
		if err := os.WriteFile(resolved, []byte(updated), 0o644); err != nil {
			return err.Error(), true
		}
		return "ok", false

	case "run_command":
		command := strings.TrimSpace(strArg("command"))
		if command == "" {
			return "command is required", true
		}
		dec, desc := approval.Classify(agent.Mode, "shell", command, true)
		switch dec {
		case approval.Deny:
			return desc, true
		case approval.High:
			meta := TurnMetaFromContext(ctx)
			// Thread bypass approves High-risk commands for writable
			// roles only — plan mode never reaches High for shell commands,
			// but keep the guard explicit like the ACP permission path.
			bypassed := agent.Mode != "plan" && meta.IsBypass != nil && meta.IsBypass()
			if !bypassed {
				if r.opts.Coordinator == nil || meta.RunID == "" {
					return fmt.Sprintf("高风险命令需要审批 (%s)，当前无法发起审批", desc), true
				}
				if meta.OnApprovalWait != nil {
					meta.OnApprovalWait(true)
				}
				approvalThreadID := thread.ID
				if meta.ThreadID != "" {
					approvalThreadID = meta.ThreadID
				}
				ok, _, err := r.opts.Coordinator.Request(ctx, meta.RunID, approvalThreadID, fmt.Sprintf("%s: `%s`", desc, command), r.approvalTimeout())
				if meta.OnApprovalWait != nil {
					meta.OnApprovalWait(false)
				}
				if err != nil || !ok {
					return "高风险命令未获批准或已超时", true
				}
			}
		}
		return runWorkspaceShellWithEnv(ctx, wsPath, command, r.coAuthor.envForEphemeral(ctx, os.Environ()))

	default:
		return fmt.Sprintf("unknown tool: %s", tc.Name), true
	}
}

func readFileSlice(path string, startLine, endLine int) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	if startLine <= 0 && endLine <= 0 {
		b, err := io.ReadAll(io.LimitReader(f, 32*1024+1))
		if err != nil {
			return "", err
		}
		if len(b) > 32*1024 {
			return string(b[:32*1024]) + "\n... [truncated at 32KB]", nil
		}
		return string(b), nil
	}

	if startLine <= 0 {
		startLine = 1
	}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var b strings.Builder
	ln := 0
	for sc.Scan() {
		ln++
		if ln < startLine {
			continue
		}
		if endLine > 0 && ln > endLine {
			break
		}
		fmt.Fprintf(&b, "%d: %s\n", ln, sc.Text())
		if b.Len() > 32*1024 {
			b.WriteString("... [truncated at 32KB]\n")
			break
		}
	}
	if err := sc.Err(); err != nil {
		return "", err
	}
	return b.String(), nil
}

func searchTextInDir(wsRoot, searchRoot, query string) string {
	var b strings.Builder
	matches := 0
	_ = filepath.WalkDir(searchRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			name := d.Name()
			if name == ".git" || name == "node_modules" || name == ".agent-channel-inbox" {
				return filepath.SkipDir
			}
			return nil
		}
		info, err := d.Info()
		if err != nil || info.Size() > 1024*1024 {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil || bytes.IndexByte(data, 0) >= 0 {
			return nil
		}
		rel, _ := filepath.Rel(wsRoot, path)
		lines := strings.Split(string(data), "\n")
		for i, ln := range lines {
			if strings.Contains(ln, query) {
				fmt.Fprintf(&b, "%s:%d: %s\n", rel, i+1, strings.TrimSpace(ln))
				matches++
				if matches >= 80 {
					b.WriteString("... [truncated at 80 matches]\n")
					return fs.SkipAll
				}
			}
		}
		return nil
	})
	if matches == 0 {
		return "(no matches)"
	}
	return b.String()
}

func runWorkspaceShell(ctx context.Context, wsPath, command string) (string, bool) {
	return runWorkspaceShellWithEnv(ctx, wsPath, command, nil)
}

func runWorkspaceShellWithEnv(ctx context.Context, wsPath, command string, env []string) (string, bool) {
	cmdCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()

	cmd := exec.Command("sh", "-c", command)
	if wsPath != "" {
		cmd.Dir = wsPath
	}
	if len(env) > 0 {
		cmd.Env = env
	}
	setProcGroup(cmd)

	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf

	if err := cmd.Start(); err != nil {
		return fmt.Sprintf("start failed: %v", err), true
	}
	pgid := cmd.Process.Pid
	tuneChildOOMScore(pgid, 500)
	doneCh := make(chan struct{})

	cancelWatcher := make(chan struct{})
	go func() {
		select {
		case <-cmdCtx.Done():
			killProcessGroup(pgid, doneCh)
		case <-cancelWatcher:
		}
	}()

	waitErr := cmd.Wait()
	close(doneCh)
	close(cancelWatcher)

	out := buf.String()
	if len(out) > 16*1024 {
		out = out[:16*1024] + "\n... [output truncated at 16KB]"
	}
	if cmdCtx.Err() != nil {
		return fmt.Sprintf("command timed out or cancelled: %v\n%s", cmdCtx.Err(), out), true
	}
	if waitErr != nil {
		return fmt.Sprintf("exit error: %v\n%s", waitErr, out), true
	}
	if out == "" {
		return "(ok, empty output)", false
	}
	return out, false
}

func formatToolEvent(name, argsJSON string) string {
	var m map[string]any
	if err := json.Unmarshal([]byte(argsJSON), &m); err == nil {
		for _, k := range []string{"command", "path", "query"} {
			if s, ok := m[k].(string); ok && s != "" {
				s = strings.TrimSpace(s)
				if len(s) > 60 {
					s = s[:60] + "..."
				}
				return fmt.Sprintf("%s(%s)", name, s)
			}
		}
	}
	return name
}
