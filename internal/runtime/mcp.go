package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"cordloom/internal/config"
	"cordloom/internal/store"
)

const (
	// maxExposedToolName matches the strictest provider limit (OpenAI/Anthropic: 64).
	maxExposedToolName      = 64
	maxMCPToolsPerServer    = 200
	maxMCPListPages         = 50
	maxMCPResultBytes       = 32 * 1024
	defaultMCPConnectTimout = 30 * time.Second
	defaultMCPCallTimeout   = 2 * time.Minute
)

// mcpServerSession is one live MCP client session. For pooled connections it
// carries the discovered tool list and a lease release callback; for per-turn
// (no_reuse / pooling disabled) connections release is nil and the caller
// owns the session for the turn's lifetime.
type mcpServerSession struct {
	cfg     config.MCPServer
	session *mcp.ClientSession
	stderr  *lockedBuffer
	tools   []*mcp.Tool
	release func()
	pool    *MCPPool
	entry   *mcpPoolEntry
}

// mcpToolBinding maps an exposed provider-facing tool name back to the
// originating MCP server and original tool name.
type mcpToolBinding struct {
	server   string
	tool     string
	readonly bool
	def      apiToolDef
	sess     *mcpServerSession
}

// mcpTurnState holds per-turn MCP connections, advertised tool defs, and the
// exposed-name -> binding map. It is created in RunTurn and closed on return.
type mcpTurnState struct {
	defs   []apiToolDef
	tools  map[string]*mcpToolBinding
	hidden map[string]string // exposed name -> reason it was not advertised
	conns  []*mcpServerSession
}

func (s *mcpTurnState) close() {
	if s == nil {
		return
	}
	for _, c := range s.conns {
		if c.release != nil {
			c.release()
		} else {
			_ = c.session.Close()
		}
	}
}

func (s *mcpTurnState) binding(name string) *mcpToolBinding {
	if s == nil {
		return nil
	}
	return s.tools[name]
}

func (s *mcpTurnState) hiddenReason(name string) string {
	if s == nil {
		return ""
	}
	return s.hidden[name]
}

// mcpCandidate is a discovered tool before name assignment and provider filtering.
type mcpCandidate struct {
	server      string
	tool        string
	readonly    bool
	description string
	schema      map[string]any
	sess        *mcpServerSession
}

func (r *APIRuntime) mcpConnectTimeout() time.Duration {
	if r.opts.MCPConnectTimeout > 0 {
		return r.opts.MCPConnectTimeout
	}
	return defaultMCPConnectTimout
}

func (r *APIRuntime) mcpCallTimeout() time.Duration {
	if r.opts.MCPCallTimeout > 0 {
		return r.opts.MCPCallTimeout
	}
	return defaultMCPCallTimeout
}

func (r *APIRuntime) mcpConnectParallelism() int {
	if r.opts.MCPConnectParallelism > 0 {
		return r.opts.MCPConnectParallelism
	}
	return defaultMCPConnectParallelism
}

// mcpAgentScope is the default pool isolation identity: agent + permission
// mode + workspace + thread + logical session. Server-side session state can
// never leak across agents, workspaces, permission contexts, threads, or
// logical sessions — a session rebuild (!reset, prompt-hash change, restart)
// mints a new runtime session id and therefore a fresh isolation boundary.
// Only cfg.Scope == "global" opts into sharing, and only for servers declared
// stateless.
func mcpAgentScope(sessionID string, agent store.Agent, thread store.Thread) string {
	return agent.ID + "\x00" + agent.Mode + "\x00" + thread.WorkspacePath + "\x00" + thread.ID + "\x00" + sessionID
}

// acquireMCPServer returns a session plus the discovered tool list for one
// configured server. Pooled servers share a cached connection and tool
// discovery across turns within their isolation scope; no_reuse servers (or
// runtimes with pooling disabled) keep the legacy per-turn connect/close
// lifecycle.
func (r *APIRuntime) acquireMCPServer(ctx context.Context, sessionID string, agent store.Agent, thread store.Thread, cfg config.MCPServer) mcpAcquireResult {
	if r.mcpPool != nil && !cfg.NoReuse {
		scope := ""
		if cfg.Scope != "global" {
			scope = mcpAgentScope(sessionID, agent, thread)
		}
		sess, reused, err := r.mcpPool.acquire(ctx, cfg, scope)
		if err != nil {
			return mcpAcquireResult{err: err}
		}
		return mcpAcquireResult{sess: sess, tools: sess.tools, reused: reused}
	}
	sess, tools, err := r.connectMCPServer(ctx, cfg)
	if err != nil {
		return mcpAcquireResult{err: err}
	}
	sess.tools = tools
	return mcpAcquireResult{sess: sess, tools: tools}
}

// mcpAcquireResult is the per-server outcome of the parallel acquire phase.
type mcpAcquireResult struct {
	sess   *mcpServerSession
	tools  []*mcp.Tool
	err    error
	reused bool // served by an existing pooled connection
}

// prepareMCPTools acquires every configured server — in parallel, bounded by
// MCPConnectParallelism — then discovers/caches tools and builds the
// provider-facing tool defs for the given mode. Per-server failures are
// reported as notice events and never abort the turn: healthy servers and the
// built-in tools remain usable. Candidate filtering, name assignment, and
// notice ordering follow config order regardless of connect completion order.
func (r *APIRuntime) prepareMCPTools(ctx context.Context, sessionID string, agent store.Agent, thread store.Thread, mode string, onEvent func(Event)) *mcpTurnState {
	if len(r.opts.MCPServers) == 0 {
		return nil
	}
	st := &mcpTurnState{
		tools:  make(map[string]*mcpToolBinding),
		hidden: make(map[string]string),
	}

	// Phase 1: connect/acquire in parallel. The semaphore bounds in-flight
	// connects; results are collected per index so phase 2 stays deterministic.
	acquireStart := time.Now()
	results := make([]mcpAcquireResult, len(r.opts.MCPServers))
	sem := make(chan struct{}, r.mcpConnectParallelism())
	var wg sync.WaitGroup
	for i := range r.opts.MCPServers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				results[i].err = ctx.Err()
				return
			}
			results[i] = r.acquireMCPServer(ctx, sessionID, agent, thread, r.opts.MCPServers[i])
		}(i)
	}
	wg.Wait()

	var candidates []mcpCandidate
	stats := MCPPrepareStats{
		Servers:      len(r.opts.MCPServers),
		InitDuration: time.Since(acquireStart),
	}
	for i := range r.opts.MCPServers {
		cfg := r.opts.MCPServers[i]
		res := results[i]
		if res.err != nil {
			stats.Failures++
			if onEvent != nil {
				onEvent(Event{Kind: "notice", Text: fmt.Sprintf("MCP server %q unavailable: %v", cfg.Name, res.err)})
			}
			continue
		}
		if res.reused {
			stats.ReuseHits++
		} else {
			stats.ColdConnects++
		}
		sess := res.sess
		st.conns = append(st.conns, sess)
		tools := res.tools

		whitelist := make(map[string]bool, len(cfg.Tools))
		for _, t := range cfg.Tools {
			whitelist[t] = true
		}
		readonly := make(map[string]bool, len(cfg.ReadonlyTools))
		for _, t := range cfg.ReadonlyTools {
			readonly[t] = true
		}

		seen := make(map[string]bool, len(tools))
		truncated := false
		for _, tool := range tools {
			if len(seen) >= maxMCPToolsPerServer {
				truncated = true
				break
			}
			name := tool.Name
			if name == "" || seen[name] {
				continue
			}
			seen[name] = true
			if len(whitelist) > 0 && !whitelist[name] {
				continue
			}
			schema := normalizeToolSchema(tool.InputSchema)
			desc := tool.Description
			if desc == "" {
				desc = tool.Title
			}
			candidates = append(candidates, mcpCandidate{
				server:      cfg.Name,
				tool:        name,
				readonly:    readonly[name],
				description: desc,
				schema:      schema,
				sess:        sess,
			})
		}
		if truncated && onEvent != nil {
			onEvent(Event{Kind: "notice", Text: fmt.Sprintf("MCP server %q exposes more than %d tools; extras ignored", cfg.Name, maxMCPToolsPerServer)})
		}
		// Whitelisted names the server did not provide are a config smell worth surfacing.
		if len(whitelist) > 0 && onEvent != nil {
			var missing []string
			for w := range whitelist {
				if !seen[w] {
					missing = append(missing, w)
				}
			}
			if len(missing) > 0 {
				sort.Strings(missing)
				onEvent(Event{Kind: "notice", Text: fmt.Sprintf("MCP server %q does not provide whitelisted tool(s): %s", cfg.Name, strings.Join(missing, ", "))})
			}
		}
	}

	// Deterministic order: config server order is preserved per server; tools
	// were appended in server list order. Sort candidates by (server, tool) for
	// stable name assignment across turns.
	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].server != candidates[j].server {
			return candidates[i].server < candidates[j].server
		}
		return candidates[i].tool < candidates[j].tool
	})

	used := make(map[string]bool)
	for _, b := range builtinToolNames() {
		used[b] = true
	}
	for _, c := range candidates {
		exposed := assignExposedName(c.server, c.tool, used)
		if mode == "plan" && !c.readonly {
			st.hidden[exposed] = fmt.Sprintf("MCP 工具 %s/%s 未标记为只读，plan 模式不可用", c.server, c.tool)
			continue
		}
		def := apiToolDef{
			Name:        exposed,
			Description: c.description,
			Parameters:  c.schema,
		}
		if r.opts.Provider == "gemini" {
			clean, bad := sanitizeGeminiSchema(c.schema)
			if bad != "" {
				reason := fmt.Sprintf("MCP 工具 %s/%s 的 schema 含 Gemini 不支持的字段 %q，已跳过", c.server, c.tool, bad)
				if onEvent != nil {
					onEvent(Event{Kind: "notice", Text: reason})
				}
				st.hidden[exposed] = reason
				continue
			}
			def.Parameters = clean
		}
		st.tools[exposed] = &mcpToolBinding{
			server:   c.server,
			tool:     c.tool,
			readonly: c.readonly,
			def:      def,
			sess:     c.sess,
		}
		st.defs = append(st.defs, def)
	}
	if meta := TurnMetaFromContext(ctx); meta.OnMCPPrepare != nil {
		meta.OnMCPPrepare(stats)
	}
	return st
}

func builtinToolNames() []string {
	return []string{"read_file", "list_dir", "search_text", "run_command", "write_file", "edit_file"}
}

// sanitizeToolNamePart maps arbitrary tool/server names onto [A-Za-z0-9_-].
func sanitizeToolNamePart(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	return b.String()
}

// assignExposedName produces a stable, provider-compatible, collision-free
// exposed name and records it in used.
func assignExposedName(server, tool string, used map[string]bool) string {
	sServer := sanitizeToolNamePart(server)
	sTool := sanitizeToolNamePart(tool)
	prefix := "mcp_" + sServer + "_"
	if len(prefix) >= maxExposedToolName-8 {
		// keep enough room for a collision suffix
		prefix = prefix[:maxExposedToolName-8]
	}
	base := prefix + sTool
	if len(base) > maxExposedToolName {
		base = base[:maxExposedToolName]
	}
	name := base
	for i := 2; used[name]; i++ {
		suffix := fmt.Sprintf("_%d", i)
		name = base
		if len(name)+len(suffix) > maxExposedToolName {
			name = name[:maxExposedToolName-len(suffix)]
		}
		name += suffix
	}
	used[name] = true
	return name
}

// normalizeToolSchema converts an MCP inputSchema (any JSON value) into a
// JSON-Schema object map suitable for provider tool declarations.
func normalizeToolSchema(raw any) map[string]any {
	var m map[string]any
	switch v := raw.(type) {
	case nil:
		m = map[string]any{}
	case map[string]any:
		// Copy the top level: pooled sessions share the discovered schema
		// across concurrent turns, and the defaults written below must not
		// race on the cached map.
		m = make(map[string]any, len(v)+2)
		for k, val := range v {
			m[k] = val
		}
	case json.RawMessage:
		_ = json.Unmarshal(v, &m)
	case string:
		_ = json.Unmarshal([]byte(v), &m)
	default:
		if b, err := json.Marshal(v); err == nil {
			_ = json.Unmarshal(b, &m)
		}
	}
	if m == nil {
		m = map[string]any{}
	}
	if t, ok := m["type"].(string); !ok || t == "" {
		m["type"] = "object"
	}
	if _, ok := m["properties"]; !ok {
		m["properties"] = map[string]any{}
	}
	return m
}

// geminiSchemaDrop lists JSON-Schema keywords that are pure validation hints
// or meta fields Gemini silently ignores; safe to strip.
var geminiSchemaDrop = map[string]bool{
	"$schema": true, "$id": true, "$comment": true, "definitions": true, "$defs": true,
	"additionalProperties": true, "default": true, "examples": true, "deprecated": true,
	"readOnly": true, "writeOnly": true, "const": true, "uniqueItems": true,
	"multipleOf": true, "exclusiveMinimum": true, "exclusiveMaximum": true,
	"dependentRequired": true, "dependentSchemas": true, "if": true, "then": true,
	"else": true, "propertyNames": true, "patternProperties": true,
	"unevaluatedProperties": true, "unevaluatedItems": true, "contains": true,
	"contentEncoding": true, "contentMediaType": true,
}

// geminiSchemaAllowed lists keywords Gemini function declarations accept.
// Anything not in either set makes the tool incompatible and it is skipped.
var geminiSchemaAllowed = map[string]bool{
	"type": true, "format": true, "description": true, "title": true,
	"nullable": true, "enum": true, "example": true,
	"items": true, "properties": true, "required": true, "propertyOrdering": true,
	"minItems": true, "maxItems": true, "minLength": true, "maxLength": true,
	"minimum": true, "maximum": true, "pattern": true, "anyOf": true,
}

// sanitizeGeminiSchema returns a copy of schema containing only Gemini-
// compatible keywords. It returns the offending field path when a keyword
// cannot be represented at all.
func sanitizeGeminiSchema(schema map[string]any) (map[string]any, string) {
	var walk func(v any, path string) (any, string)
	walk = func(v any, path string) (any, string) {
		switch t := v.(type) {
		case map[string]any:
			out := make(map[string]any, len(t))
			for k, val := range t {
				keyPath := k
				if path != "" {
					keyPath = path + "." + k
				}
				if geminiSchemaDrop[k] {
					continue
				}
				if !geminiSchemaAllowed[k] {
					return nil, keyPath
				}
				// required/propertyOrdering are string arrays; leave scalars alone.
				switch k {
				case "properties":
					if pm, ok := val.(map[string]any); ok {
						props := make(map[string]any, len(pm))
						for pn, pv := range pm {
							wv, bad := walk(pv, keyPath+"."+pn)
							if bad != "" {
								return nil, bad
							}
							props[pn] = wv
						}
						out[k] = props
						continue
					}
				case "items":
					// Tuple-form items (array) is not supported by Gemini.
					if _, isArr := val.([]any); isArr {
						return nil, keyPath
					}
					wv, bad := walk(val, keyPath)
					if bad != "" {
						return nil, bad
					}
					out[k] = wv
					continue
				case "anyOf":
					if arr, ok := val.([]any); ok {
						var cleaned []any
						for i, el := range arr {
							wv, bad := walk(el, fmt.Sprintf("%s[%d]", keyPath, i))
							if bad != "" {
								return nil, bad
							}
							cleaned = append(cleaned, wv)
						}
						out[k] = cleaned
						continue
					}
					return nil, keyPath
				}
				out[k] = val
			}
			return out, ""
		case []any:
			out := make([]any, len(t))
			for i, el := range t {
				wv, bad := walk(el, fmt.Sprintf("%s[%d]", path, i))
				if bad != "" {
					return nil, bad
				}
				out[i] = wv
			}
			return out, ""
		default:
			return v, ""
		}
	}
	res, bad := walk(schema, "")
	if bad != "" {
		return nil, bad
	}
	if m, ok := res.(map[string]any); ok {
		return m, ""
	}
	return schema, ""
}

// --- connections ---

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
	max int
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.buf.Len() >= b.max {
		return len(p), nil
	}
	remain := b.max - b.buf.Len()
	if len(p) > remain {
		_, _ = b.buf.Write(p[:remain])
		return len(p), nil
	}
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// mcpHeaderTransport injects configured headers (resolved from env vars) into
// requests, but only while the request stays on the configured origin. On any
// other origin the header names are explicitly removed so a copied
// Authorization/custom credential can never leak cross-origin.
type mcpHeaderTransport struct {
	base    http.RoundTripper
	headers map[string]string
	origin  string // "scheme://host" of the configured endpoint
}

func (t *mcpHeaderTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	if len(t.headers) == 0 {
		return base.RoundTrip(req)
	}
	r2 := req.Clone(req.Context())
	if t.origin != "" && mcpSameOrigin(r2.URL, t.origin) {
		for k, v := range t.headers {
			r2.Header.Set(k, v)
		}
	} else {
		for k := range t.headers {
			r2.Header.Del(k)
		}
	}
	return base.RoundTrip(r2)
}

// mcpBaseEnvKeys is the explicit allowlist of daemon environment variables
// propagated to stdio MCP subprocesses. Everything else — including daemon
// credentials such as provider API keys — is withheld unless the server
// config declares it via env.
var mcpBaseEnvKeys = []string{
	"PATH", "HOME", "USER", "LOGNAME", "SHELL",
	"LANG", "LC_ALL", "LC_CTYPE", "LC_MESSAGES",
	"TMPDIR", "TEMP", "TMP",
	"XDG_RUNTIME_DIR", "XDG_CONFIG_HOME", "XDG_CACHE_HOME",
	"SSL_CERT_FILE", "SSL_CERT_DIR", "NODE_EXTRA_CA_CERTS",
	"HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY",
	"http_proxy", "https_proxy", "no_proxy",
}

// mcpChildEnv builds the subprocess environment: base allowlist + explicit
// per-server entries (explicit entries win on key collision).
func mcpChildEnv(extra map[string]string) []string {
	env := make([]string, 0, len(mcpBaseEnvKeys)+len(extra))
	for _, k := range mcpBaseEnvKeys {
		if v, ok := os.LookupEnv(k); ok {
			env = append(env, k+"="+v)
		}
	}
	for k, v := range extra {
		env = append(env, k+"="+v)
	}
	return env
}

func mcpTransportFor(cfg config.MCPServer) (mcp.Transport, *lockedBuffer, error) {
	switch cfg.Transport {
	case "stdio":
		cmd := exec.Command(cfg.Command, cfg.Args...)
		// Never inherit the full daemon environment: MCP servers only get the
		// base allowlist plus variables explicitly declared in config.
		cmd.Env = mcpChildEnv(cfg.Env)
		stderr := &lockedBuffer{max: 8 * 1024}
		cmd.Stderr = stderr
		return &mcp.CommandTransport{Command: cmd, TerminateDuration: 2 * time.Second}, stderr, nil
	case "http":
		u, err := url.Parse(cfg.URL)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid url: %w", err)
		}
		origin := strings.ToLower(u.Scheme + "://" + u.Host)
		headers := make(map[string]string, len(cfg.HeadersEnv))
		for h, envName := range cfg.HeadersEnv {
			v := os.Getenv(envName)
			if strings.TrimSpace(v) == "" {
				return nil, nil, fmt.Errorf("headers_env[%s] references unset environment variable %s", h, envName)
			}
			headers[h] = v
		}
		client := &http.Client{
			Transport: &mcpHeaderTransport{headers: headers, origin: origin},
			// Auth headers are bound to the configured origin; a cross-origin
			// redirect must not carry them (or any MCP traffic) elsewhere.
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				if !mcpSameOrigin(req.URL, origin) {
					return fmt.Errorf("mcp: cross-origin redirect to %s rejected", req.URL.Host)
				}
				return nil
			},
		}
		return &mcp.StreamableClientTransport{
			Endpoint:   cfg.URL,
			HTTPClient: client,
			MaxRetries: -1, // no automatic reconnect: a dropped server must surface as a tool error, not hang
		}, nil, nil
	default:
		return nil, nil, fmt.Errorf("unknown transport %q", cfg.Transport)
	}
}

// mcpSameOrigin reports whether rawURL stays on the configured origin
// (scheme + host).
func mcpSameOrigin(rawURL *url.URL, origin string) bool {
	return strings.ToLower(rawURL.Scheme+"://"+rawURL.Host) == origin
}

// connectMCPServer performs the MCP initialize handshake and lists all tools
// (following pagination) under a bounded timeout.
func (r *APIRuntime) connectMCPServer(ctx context.Context, cfg config.MCPServer) (*mcpServerSession, []*mcp.Tool, error) {
	tr, stderr, err := mcpTransportFor(cfg)
	if err != nil {
		return nil, nil, err
	}
	cctx, cancel := context.WithTimeout(ctx, r.mcpConnectTimeout())
	defer cancel()

	client := mcp.NewClient(&mcp.Implementation{
		Name:    "agent-channel",
		Version: "1.0.0",
	}, nil)
	cs, err := client.Connect(cctx, tr, nil)
	if err != nil {
		if stderr != nil && strings.TrimSpace(stderr.String()) != "" {
			return nil, nil, fmt.Errorf("%w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
		}
		return nil, nil, err
	}

	tools, err := listAllTools(cctx, cs)
	if err != nil {
		_ = cs.Close()
		return nil, nil, err
	}
	return &mcpServerSession{cfg: cfg, session: cs, stderr: stderr, tools: tools}, tools, nil
}

// listAllTools pages through tools/list until the cursor is exhausted or the
// page bound is hit.
func listAllTools(ctx context.Context, cs *mcp.ClientSession) ([]*mcp.Tool, error) {
	var tools []*mcp.Tool
	cursor := ""
	for page := 0; page < maxMCPListPages; page++ {
		res, err := cs.ListTools(ctx, &mcp.ListToolsParams{Cursor: cursor})
		if err != nil {
			return nil, fmt.Errorf("tools/list: %w", err)
		}
		tools = append(tools, res.Tools...)
		if res.NextCursor == "" || len(res.Tools) == 0 {
			break
		}
		cursor = res.NextCursor
	}
	return tools, nil
}

// --- tool execution ---

// execMCPTool runs an advertised MCP tool call. Approval semantics:
//   - plan mode only ever advertises admin-marked read-only tools; a forged
//     call to anything else is rejected before tools/call is sent.
//   - read-only tools never require approval.
//   - every other tool requires approval.Coordinator approval in ALL modes
//     (plan/accept-edits/auto alike); reject, timeout, turn cancel, or a
//     missing approval channel returns a tool error without sending tools/call.
func (r *APIRuntime) execMCPTool(ctx context.Context, agent store.Agent, thread store.Thread, b *mcpToolBinding, args map[string]any) (string, bool) {
	if agent.Mode == "plan" && !b.readonly {
		return fmt.Sprintf("plan 模式仅允许只读 MCP 工具，%s/%s 未标记为只读", b.server, b.tool), true
	}
	if !b.readonly {
		meta := TurnMetaFromContext(ctx)
		if r.opts.Coordinator == nil || meta.RunID == "" {
			return fmt.Sprintf("MCP 工具 %s/%s 需要审批，当前无法发起审批", b.server, b.tool), true
		}
		actionDesc := fmt.Sprintf("MCP %s/%s %s", b.server, b.tool, summarizeMCPArgs(args))
		if meta.OnApprovalWait != nil {
			meta.OnApprovalWait(true)
		}
		approvalThreadID := thread.ID
		if meta.ThreadID != "" {
			approvalThreadID = meta.ThreadID
		}
		ok, _, err := r.opts.Coordinator.Request(ctx, meta.RunID, approvalThreadID, actionDesc, r.approvalTimeout())
		if meta.OnApprovalWait != nil {
			meta.OnApprovalWait(false)
		}
		if err != nil || !ok {
			return fmt.Sprintf("MCP 工具 %s/%s 未获批准或已超时", b.server, b.tool), true
		}
	}

	callCtx, cancel := context.WithTimeout(ctx, r.mcpCallTimeout())
	defer cancel()
	res, err := b.sess.session.CallTool(callCtx, &mcp.CallToolParams{
		Name:      b.tool,
		Arguments: args,
	})
	if err != nil {
		// A transport-level failure poisons the pooled connection: evict it so
		// the next turn reconnects instead of reusing a dead session. Local
		// turn cancellation does not indicate a dead server and must not evict
		// shared state. The failed call is never retried — it may have produced
		// side effects before the connection dropped.
		if ctx.Err() == nil && b.sess.entry != nil && b.sess.pool != nil {
			b.sess.pool.evictEntry(b.sess.entry)
		}
		return fmt.Sprintf("MCP %s/%s 调用失败: %v", b.server, b.tool, err), true
	}
	out := renderMCPToolResult(res)
	if res.IsError {
		return out, true
	}
	return out, false
}

// mcpSecretKeyRe matches argument keys whose values must be redacted from
// approval prompts and tool events, at any nesting depth.
var mcpSecretKeyRe = regexp.MustCompile(`(?i)(token|secret|password|passwd|api[_-]?key|apikey|authorization|credential|private[_-]?key|access[_-]?key)`)

// redactMCPValue recursively sanitizes an argument value: secret-looking keys
// become "***", long strings are truncated, maps/slices are walked.
func redactMCPValue(v any) any {
	switch t := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(t))
		for k, val := range t {
			if mcpSecretKeyRe.MatchString(k) {
				out[k] = "***"
			} else {
				out[k] = redactMCPValue(val)
			}
		}
		return out
	case []any:
		out := make([]any, len(t))
		for i, val := range t {
			out[i] = redactMCPValue(val)
		}
		return out
	case string:
		if len(t) > 60 {
			return t[:57] + "..."
		}
		return t
	default:
		return v
	}
}

// summarizeMCPArgs renders a compact, recursively secret-redacted argument
// summary for approval prompts and tool events.
func summarizeMCPArgs(args map[string]any) string {
	if len(args) == 0 {
		return ""
	}
	redacted := redactMCPValue(args)
	b, err := json.Marshal(redacted)
	if err != nil {
		return "(unprintable args)"
	}
	out := string(b)
	if len(out) > 400 {
		out = out[:400] + "..."
	}
	return out
}

// formatMCPToolEvent renders a tool event line for an MCP call using only the
// redacted argument summary — raw args may contain secrets.
func formatMCPToolEvent(name, argsJSON string) string {
	var args map[string]any
	if strings.TrimSpace(argsJSON) != "" {
		if err := json.Unmarshal([]byte(argsJSON), &args); err != nil {
			return name
		}
	}
	if len(args) == 0 {
		return name
	}
	summary := summarizeMCPArgs(args)
	if summary == "" {
		return name
	}
	out := name + "(" + summary + ")"
	if len(out) > 200 {
		out = out[:197] + "...)"
	}
	return out
}

// renderMCPToolResult converts a CallToolResult into bounded text for the model.
func renderMCPToolResult(res *mcp.CallToolResult) string {
	var b strings.Builder
	for _, c := range res.Content {
		switch v := c.(type) {
		case *mcp.TextContent:
			b.WriteString(v.Text)
		case *mcp.EmbeddedResource:
			if v.Resource != nil {
				if v.Resource.Text != "" {
					fmt.Fprintf(&b, "[%s]\n%s\n", v.Resource.URI, v.Resource.Text)
				} else if len(v.Resource.Blob) > 0 {
					fmt.Fprintf(&b, "[%s] binary resource (%s, %d bytes)\n", v.Resource.URI, v.Resource.MIMEType, len(v.Resource.Blob))
				}
			}
		case *mcp.ResourceLink:
			fmt.Fprintf(&b, "[resource: %s %s]\n", v.Name, v.URI)
		case *mcp.ImageContent:
			fmt.Fprintf(&b, "[image content omitted, %s, %d bytes]\n", v.MIMEType, len(v.Data))
		case *mcp.AudioContent:
			fmt.Fprintf(&b, "[audio content omitted, %s, %d bytes]\n", v.MIMEType, len(v.Data))
		default:
			if raw, err := json.Marshal(v); err == nil {
				fmt.Fprintf(&b, "%s\n", raw)
			}
		}
	}
	if b.Len() == 0 && res.StructuredContent != nil {
		if raw, err := json.Marshal(res.StructuredContent); err == nil {
			b.Write(raw)
		}
	}
	out := b.String()
	if out == "" {
		out = "(empty result)"
	}
	if len(out) > maxMCPResultBytes {
		out = out[:maxMCPResultBytes] + "\n... [truncated]"
	}
	return out
}

// --- connection pool ---

const (
	defaultMCPPoolIdleTimeout    = 5 * time.Minute
	defaultMCPPoolMaxConns       = 32
	defaultMCPConnectParallelism = 4
)

var errMCPPoolClosed = errors.New("mcp pool closed")

// MCPPoolOptions configures a shared MCP connection pool. ConnectTimeout
// bounds each connect+discovery attempt; IdleTimeout is the idle TTL before a
// pooled connection is closed (<=0 selects the default); MaxConnections caps
// pooled entries (<=0 selects the default).
type MCPPoolOptions struct {
	ConnectTimeout time.Duration
	IdleTimeout    time.Duration
	MaxConnections int
}

// MCPPoolStats is a point-in-time snapshot of pool counters for observability:
// cold connects vs reuse hits, average init latency, singleflight joins, and
// eviction causes.
type MCPPoolStats struct {
	Connects      int64
	ConnectErrors int64
	ReuseHits     int64
	WaitJoins     int64
	InitCount     int64
	InitNanos     int64
	ListRefreshes int64
	IdleEvictions int64
	CapEvictions  int64
	Entries       int
}

// mcpPoolEntry is one pooled connection plus its cached tool discovery.
// users counts active turn leases; the entry is only idle-reaped at users==0.
type mcpPoolEntry struct {
	key        string
	cfg        config.MCPServer
	session    *mcp.ClientSession
	stderr     *lockedBuffer
	tools      []*mcp.Tool
	toolsStale bool
	users      int
	lastUsed   time.Time
	idleStop   *time.Timer
	closed     bool
	staleMu    sync.Mutex
}

// mcpInflight singleflights concurrent connects for the same key: waiters
// share the connector's result instead of spawning duplicate sessions.
type mcpInflight struct {
	done  chan struct{}
	entry *mcpPoolEntry
	err   error
}

// MCPPool owns reusable MCP client sessions keyed by effective server config.
// Connections are shared across turns, agents, and API-provider runtimes that
// use the same pool; per-turn tool filtering (whitelist/readonly/mode) still
// applies, so no agent- or session-specific state leaks through the pool.
// Concurrent tools/call requests are multiplexed by the SDK session.
type MCPPool struct {
	opts MCPPoolOptions

	mu       sync.Mutex
	entries  map[string]*mcpPoolEntry
	inflight map[string]*mcpInflight
	closed   bool

	connects      atomic.Int64
	connectErrs   atomic.Int64
	reuseHits     atomic.Int64
	waitJoins     atomic.Int64
	initCount     atomic.Int64
	initNanos     atomic.Int64
	listRefreshes atomic.Int64
	idleEvictions atomic.Int64
	capEvictions  atomic.Int64
}

func NewMCPPool(opts MCPPoolOptions) *MCPPool {
	if opts.ConnectTimeout <= 0 {
		opts.ConnectTimeout = defaultMCPConnectTimout
	}
	if opts.IdleTimeout <= 0 {
		opts.IdleTimeout = defaultMCPPoolIdleTimeout
	}
	if opts.MaxConnections <= 0 {
		opts.MaxConnections = defaultMCPPoolMaxConns
	}
	return &MCPPool{
		opts:     opts,
		entries:  make(map[string]*mcpPoolEntry),
		inflight: make(map[string]*mcpInflight),
	}
}

// mcpPoolKey fingerprints the connection-relevant config plus the isolation
// scope: transport, endpoint, launch arguments, resolved credentials, and the
// caller-supplied scope ("" for stateless/global sharing, or an agent/
// workspace/permission identity for isolated sharing). Whitelist/readonly
// settings are deliberately excluded — they filter discovered tools per turn,
// they do not change the connection. Resolved header/env values are hashed so
// credential rotation produces a new key and invalidates the stale connection.
func mcpPoolKey(cfg config.MCPServer, scope string) string {
	h := sha256.New()
	part := func(s string) {
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	part("mcp-pool-v1")
	part(scope)
	part(cfg.Name)
	part(cfg.Transport)
	switch cfg.Transport {
	case "stdio":
		part(cfg.Command)
		for _, a := range cfg.Args {
			part(a)
		}
		for _, k := range sortedStringKeys(cfg.Env) {
			part(k + "=" + cfg.Env[k])
		}
	case "http":
		part(cfg.URL)
		for _, hn := range sortedStringKeys(cfg.HeadersEnv) {
			part(hn + "=" + os.Getenv(cfg.HeadersEnv[hn]))
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func sortedStringKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// acquire returns a session leased on the pooled connection for cfg+scope,
// creating and singleflight-connecting it on a miss. scope isolates server-
// side session state ("" shares globally; otherwise an agent/workspace/
// permission identity). reused reports whether an existing pooled connection
// served the call (false for fresh connects and singleflight joins, which
// share a just-established cold connection). The caller releases the lease
// via the returned session's release callback when its turn ends.
func (p *MCPPool) acquire(ctx context.Context, cfg config.MCPServer, scope string) (*mcpServerSession, bool, error) {
	key := mcpPoolKey(cfg, scope)
	joined := false
	for {
		p.mu.Lock()
		if p.closed {
			p.mu.Unlock()
			return nil, false, errMCPPoolClosed
		}
		if e := p.entries[key]; e != nil && !e.closed {
			wasIdle := e.users == 0
			e.users++
			e.lastUsed = time.Now()
			if wasIdle && e.idleStop != nil {
				e.idleStop.Stop()
				e.idleStop = nil
			}
			p.reuseHits.Add(1)
			p.mu.Unlock()
			if err := p.refreshToolsIfStale(ctx, e); err != nil {
				return nil, false, err
			}
			return p.leaseSession(e), !joined, nil
		}
		if inf := p.inflight[key]; inf != nil {
			p.waitJoins.Add(1)
			p.mu.Unlock()
			select {
			case <-inf.done:
			case <-ctx.Done():
				return nil, false, ctx.Err()
			}
			if inf.err != nil {
				return nil, false, inf.err
			}
			joined = true
			continue
		}
		inf := &mcpInflight{done: make(chan struct{})}
		p.inflight[key] = inf
		p.mu.Unlock()

		entry, err := p.connect(ctx, cfg, key)

		var toClose []*mcpPoolEntry
		p.mu.Lock()
		if err == nil {
			if p.closed {
				err = errMCPPoolClosed
			} else {
				toClose = p.installLocked(entry)
			}
		}
		// Always retire the inflight record: its result is delivered through
		// inf.done, and a stale record would trap later acquires in a wait
		// loop once the pooled entry is evicted.
		delete(p.inflight, key)
		inf.err = err
		close(inf.done)
		p.mu.Unlock()

		for _, e := range toClose {
			_ = e.session.Close()
		}
		if err != nil {
			if entry != nil {
				_ = entry.session.Close()
			}
			return nil, false, err
		}
		// The connector owns the first lease (users=1 from installLocked).
		return p.leaseSession(entry), false, nil
	}
}

// connect performs the MCP handshake and tool discovery for a fresh session.
func (p *MCPPool) connect(ctx context.Context, cfg config.MCPServer, key string) (*mcpPoolEntry, error) {
	tr, stderr, err := mcpTransportFor(cfg)
	if err != nil {
		return nil, err
	}
	cctx, cancel := context.WithTimeout(ctx, p.opts.ConnectTimeout)
	defer cancel()

	client := mcp.NewClient(&mcp.Implementation{
		Name:    "agent-channel",
		Version: "1.0.0",
	}, &mcp.ClientOptions{
		// Servers that advertise tools.listChanged invalidate the cached
		// discovery; the next acquire re-lists on the same connection.
		ToolListChangedHandler: func(context.Context, *mcp.ToolListChangedRequest) {
			p.mu.Lock()
			if e := p.entries[key]; e != nil {
				e.toolsStale = true
			}
			p.mu.Unlock()
		},
	})
	start := time.Now()
	cs, err := client.Connect(cctx, tr, nil)
	if err != nil {
		p.connectErrs.Add(1)
		if stderr != nil && strings.TrimSpace(stderr.String()) != "" {
			return nil, fmt.Errorf("%w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
		}
		return nil, err
	}
	tools, err := listAllTools(cctx, cs)
	if err != nil {
		_ = cs.Close()
		p.connectErrs.Add(1)
		return nil, err
	}
	p.connects.Add(1)
	p.initCount.Add(1)
	p.initNanos.Add(time.Since(start).Nanoseconds())
	return &mcpPoolEntry{
		key:      key,
		cfg:      cfg,
		session:  cs,
		stderr:   stderr,
		tools:    tools,
		lastUsed: time.Now(),
	}, nil
}

// installLocked registers a fresh entry, evicting the oldest idle entries
// until the pool is under its connection cap. The cap is soft: when every
// entry has an active lease the new entry is still installed rather than
// blocking the turn (blocking could deadlock a turn that needs more servers
// than the cap). Over-cap entries are reclaimed promptly on release — see
// releaseEntry — so steady-state occupancy stays within MaxConnections.
func (p *MCPPool) installLocked(e *mcpPoolEntry) []*mcpPoolEntry {
	var toClose []*mcpPoolEntry
	for len(p.entries) >= p.opts.MaxConnections {
		victim := p.oldestIdleLocked()
		if victim == nil {
			break
		}
		p.removeEntryLocked(victim)
		toClose = append(toClose, victim)
		p.capEvictions.Add(1)
	}
	e.users = 1
	e.lastUsed = time.Now()
	p.entries[e.key] = e
	return toClose
}

func (p *MCPPool) oldestIdleLocked() *mcpPoolEntry {
	var victim *mcpPoolEntry
	for _, e := range p.entries {
		if e.closed || e.users > 0 {
			continue
		}
		if victim == nil || e.lastUsed.Before(victim.lastUsed) {
			victim = e
		}
	}
	return victim
}

// removeEntryLocked detaches e from the pool; the caller closes the session
// outside the lock.
func (p *MCPPool) removeEntryLocked(e *mcpPoolEntry) {
	if e.closed {
		return
	}
	e.closed = true
	if e.idleStop != nil {
		e.idleStop.Stop()
		e.idleStop = nil
	}
	if p.entries[e.key] == e {
		delete(p.entries, e.key)
	}
}

// releaseEntry returns a turn lease. When the last lease drops the entry is
// reclaimed immediately if the pool is over its connection cap (overflow
// entries installed while everything was busy), otherwise the idle reaper is
// armed; a new acquire before it fires cancels the reaping.
func (p *MCPPool) releaseEntry(e *mcpPoolEntry) {
	p.mu.Lock()
	if e.closed {
		p.mu.Unlock()
		return
	}
	e.users--
	if e.users < 0 {
		e.users = 0
	}
	e.lastUsed = time.Now()
	if e.users == 0 {
		if len(p.entries) > p.opts.MaxConnections {
			p.removeEntryLocked(e)
			p.capEvictions.Add(1)
			p.mu.Unlock()
			_ = e.session.Close()
			return
		}
		if e.idleStop != nil {
			e.idleStop.Stop()
		}
		e.idleStop = time.AfterFunc(p.opts.IdleTimeout, func() {
			p.evictIdle(e)
		})
	}
	p.mu.Unlock()
}

func (p *MCPPool) evictIdle(e *mcpPoolEntry) {
	p.mu.Lock()
	if e.closed || e.users > 0 {
		p.mu.Unlock()
		return
	}
	p.removeEntryLocked(e)
	p.idleEvictions.Add(1)
	p.mu.Unlock()
	_ = e.session.Close()
}

// evictEntry drops a pooled connection after a transport-level failure so the
// next acquire reconnects. In-flight leases on the entry observe the closed
// session and surface tool errors; their release becomes a no-op.
func (p *MCPPool) evictEntry(e *mcpPoolEntry) {
	p.mu.Lock()
	if e.closed {
		p.mu.Unlock()
		return
	}
	p.removeEntryLocked(e)
	p.mu.Unlock()
	_ = e.session.Close()
}

// refreshToolsIfStale re-runs tool discovery on a live pooled session after
// the server signalled tools/list_changed. A failed refresh evicts the entry:
// the connection is presumed unhealthy and the next turn reconnects.
func (p *MCPPool) refreshToolsIfStale(ctx context.Context, e *mcpPoolEntry) error {
	p.mu.Lock()
	stale := e.toolsStale
	p.mu.Unlock()
	if !stale {
		return nil
	}

	e.staleMu.Lock()
	defer e.staleMu.Unlock()
	p.mu.Lock()
	stale = e.toolsStale
	p.mu.Unlock()
	if !stale {
		return nil
	}

	cctx, cancel := context.WithTimeout(ctx, p.opts.ConnectTimeout)
	defer cancel()
	tools, err := listAllTools(cctx, e.session)
	if err != nil {
		p.evictEntry(e)
		return err
	}
	p.mu.Lock()
	e.tools = tools
	e.toolsStale = false
	p.mu.Unlock()
	p.listRefreshes.Add(1)
	return nil
}

func (p *MCPPool) leaseSession(e *mcpPoolEntry) *mcpServerSession {
	p.mu.Lock()
	tools := e.tools
	p.mu.Unlock()
	return &mcpServerSession{
		cfg:     e.cfg,
		session: e.session,
		stderr:  e.stderr,
		tools:   tools,
		release: func() { p.releaseEntry(e) },
		pool:    p,
		entry:   e,
	}
}

// Close drains the pool: in-flight connects abort on their caller context,
// pooled sessions are closed (reaping stdio children), and later acquires
// fail. Safe to call multiple times.
func (p *MCPPool) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	entries := make([]*mcpPoolEntry, 0, len(p.entries))
	for _, e := range p.entries {
		p.removeEntryLocked(e)
		entries = append(entries, e)
	}
	p.mu.Unlock()
	for _, e := range entries {
		_ = e.session.Close()
	}
}

// Stats returns a snapshot of pool counters for observability and tests.
func (p *MCPPool) Stats() MCPPoolStats {
	p.mu.Lock()
	n := len(p.entries)
	p.mu.Unlock()
	return MCPPoolStats{
		Connects:      p.connects.Load(),
		ConnectErrors: p.connectErrs.Load(),
		ReuseHits:     p.reuseHits.Load(),
		WaitJoins:     p.waitJoins.Load(),
		InitCount:     p.initCount.Load(),
		InitNanos:     p.initNanos.Load(),
		ListRefreshes: p.listRefreshes.Load(),
		IdleEvictions: p.idleEvictions.Load(),
		CapEvictions:  p.capEvictions.Load(),
		Entries:       n,
	}
}
