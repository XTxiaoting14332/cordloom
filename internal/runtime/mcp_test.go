package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/store"
)

// fakeMCPStdioScript is a minimal newline-delimited JSON-RPC MCP server used
// to exercise the stdio transport end to end.
const fakeMCPStdioScript = `#!/usr/bin/env python3
import sys, os, json, time

dump = os.environ.get("FAKE_MCP_DUMP", "")
mode = os.environ.get("FAKE_MCP_MODE", "normal")
pidfile = os.environ.get("FAKE_MCP_PIDFILE", "")
envdump = os.environ.get("FAKE_MCP_ENV_DUMP", "")
if pidfile:
    try:
        open(pidfile, "w").write(str(os.getpid()))
    except Exception:
        pass
if envdump:
    try:
        with open(envdump, "w") as f:
            f.write("\n".join(sorted(os.environ.keys())))
    except Exception:
        pass

try:
    tools_spec = json.loads(os.environ.get("FAKE_MCP_TOOLS", "[]"))
except Exception:
    tools_spec = []

def log(obj):
    if dump:
        try:
            with open(dump, "a") as f:
                f.write(json.dumps(obj) + "\n")
        except Exception:
            pass

def respond(mid, result=None, error=None):
    msg = {"jsonrpc": "2.0", "id": mid}
    if error is not None:
        msg["error"] = error
    else:
        msg["result"] = result
    sys.stdout.write(json.dumps(msg) + "\n")
    sys.stdout.flush()

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    try:
        req = json.loads(line)
    except Exception:
        continue
    mid = req.get("id")
    method = req.get("method")
    if method is None or mid is None:
        continue
    if method == "initialize":
        respond(mid, {"protocolVersion": "2025-06-18",
                      "capabilities": {"tools": {}},
                      "serverInfo": {"name": "fake-mcp", "version": "0.0.1"}})
    elif method == "ping":
        respond(mid, {})
    elif method == "tools/list":
        params = req.get("params") or {}
        cursor = params.get("cursor", "") or ""
        page_size = int(os.environ.get("FAKE_MCP_PAGE_SIZE", "0") or 0)
        if page_size > 0:
            start = int(cursor) if cursor.isdigit() else 0
            chunk = tools_spec[start:start + page_size]
            nxt = start + page_size
            res = {"tools": chunk}
            if nxt < len(tools_spec):
                res["nextCursor"] = str(nxt)
            respond(mid, res)
        else:
            respond(mid, {"tools": tools_spec})
    elif method == "tools/call":
        log({"method": "tools/call", "params": req.get("params")})
        if mode == "hang":
            time.sleep(3600)
        if mode == "crash":
            os._exit(1)
        name = (req.get("params") or {}).get("name", "")
        if mode == "iserror" or name == "fail_tool":
            respond(mid, {"content": [{"type": "text", "text": "tool failed badly"}], "isError": True})
        else:
            text = os.environ.get("FAKE_MCP_RESULT", "ok")
            respond(mid, {"content": [{"type": "text", "text": text}], "isError": False})
    else:
        respond(mid, {}, {"code": -32601, "message": "method not found"})
`

func writeFakeMCPStdio(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fake_mcp.py")
	if err := os.WriteFile(path, []byte(fakeMCPStdioScript), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

func mcpToolJSON(name, desc string, schema map[string]any) string {
	b, _ := json.Marshal(map[string]any{
		"name":        name,
		"description": desc,
		"inputSchema": schema,
	})
	return string(b)
}

func readMCPDump(t *testing.T, path string) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatal(err)
	}
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("bad dump line %q: %v", line, err)
		}
		out = append(out, m)
	}
	return out
}

func countToolCalls(dump []map[string]any) int {
	n := 0
	for _, rec := range dump {
		if rec["method"] == "tools/call" {
			n++
		}
	}
	return n
}

// openAIMock builds an httptest server that replays scripted OpenAI responses.
// onRequest, when non-nil, is invoked with the decoded request body each call.
type scriptedResponse struct {
	toolName string
	toolArgs string
	content  string
}

func openAIMock(t *testing.T, script []scriptedResponse, seenTools *[][]string) *httptest.Server {
	t.Helper()
	var idx atomic.Int32
	var mu sync.Mutex
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			http.NotFound(w, r)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		if toolsRaw, ok := req["tools"].([]any); ok && seenTools != nil {
			var names []string
			for _, tl := range toolsRaw {
				if fn, ok := tl.(map[string]any)["function"].(map[string]any); ok {
					if n, ok := fn["name"].(string); ok {
						names = append(names, n)
					}
				}
			}
			mu.Lock()
			*seenTools = append(*seenTools, names)
			mu.Unlock()
		}
		n := int(idx.Add(1)) - 1
		w.Header().Set("Content-Type", "application/json")
		if n < len(script) {
			s := script[n]
			msg := map[string]any{"role": "assistant"}
			if s.toolName != "" {
				msg["tool_calls"] = []map[string]any{{
					"id":   fmt.Sprintf("tc_%d", n+1),
					"type": "function",
					"function": map[string]any{
						"name":      s.toolName,
						"arguments": s.toolArgs,
					},
				}}
			} else {
				msg["content"] = s.content
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": msg}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": "done"}}},
		})
	}))
}

func stdioMCPServer(t *testing.T, name string, env map[string]string) config.MCPServer {
	t.Helper()
	script := writeFakeMCPStdio(t)
	return config.MCPServer{
		Name:      name,
		Transport: "stdio",
		Command:   "python3",
		Args:      []string{script},
		Env:       env,
	}
}

func TestAPIRuntimeMCPStdioOpenAIToolLoop(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	dump := filepath.Join(t.TempDir(), "calls.jsonl")
	pidfile := filepath.Join(t.TempDir(), "pid")

	toolsEnv := mcpToolJSON("ping", "Ping the fake server", map[string]any{
		"type":       "object",
		"properties": map[string]any{"msg": map[string]any{"type": "string"}},
	})
	server := stdioMCPServer(t, "fake", map[string]string{
		"FAKE_MCP_TOOLS":     "[" + toolsEnv + "]",
		"FAKE_MCP_DUMP":      dump,
		"FAKE_MCP_PIDFILE":   pidfile,
		"FAKE_MCP_RESULT":    "pong-from-mcp",
		"FAKE_MCP_PAGE_SIZE": "0",
	})
	server.ReadonlyTools = []string{"ping"}

	var seenTools [][]string
	model := openAIMock(t, []scriptedResponse{
		{toolName: "mcp_fake_ping", toolArgs: `{"msg":"hi"}`},
		{content: "final answer"},
	}, &seenTools)
	defer model.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "sk", BaseURL: model.URL}
		},
		MCPServers: []config.MCPServer{server},
	})

	th := store.Thread{ID: "th-mcp", WorkspacePath: ws}
	ag := store.Agent{ID: "a", Mode: "auto", Model: "gpt-4o"}
	sid, err := rt.EnsureSession(ctx, ag, th, "")
	if err != nil {
		t.Fatal(err)
	}
	out, err := rt.RunTurn(ctx, sid, "ping the mcp server", nil)
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if out != "final answer" {
		t.Fatalf("unexpected output %q", out)
	}

	// The exposed tool name must have been advertised to the model.
	found := false
	for _, names := range seenTools {
		for _, n := range names {
			if n == "mcp_fake_ping" {
				found = true
			}
		}
	}
	if !found {
		t.Fatalf("mcp_fake_ping not advertised; saw %v", seenTools)
	}

	// tools/call must have reached the server with original name+args.
	calls := readMCPDump(t, dump)
	if countToolCalls(calls) != 1 {
		t.Fatalf("expected 1 tools/call, got %v", calls)
	}
	params, _ := calls[0]["params"].(map[string]any)
	if params["name"] != "ping" {
		t.Fatalf("expected original tool name ping, got %v", params["name"])
	}

	// The pooled subprocess stays alive for reuse after the turn; Shutdown
	// drains the pool and reaps it.
	rt.Shutdown()
	if data, err := os.ReadFile(pidfile); err == nil {
		var pid int
		if _, err := fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &pid); err == nil && pid > 0 {
			if err := syscall.Kill(pid, 0); err == nil {
				t.Fatalf("mcp subprocess pid %d still alive after turn", pid)
			}
		}
	}
}

// fakeMCPHTTPServer implements a sessionless Streamable-HTTP-ish JSON-RPC
// endpoint: each POST carries one JSON-RPC message and gets a JSON response.
func fakeMCPHTTPServer(t *testing.T, tools []map[string]any, dumpPath string, pageSize int) *httptest.Server {
	t.Helper()
	var callCount atomic.Int32
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		if r.Method == "DELETE" {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var req map[string]any
		if err := json.Unmarshal(body, &req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mid, hasID := req["id"]
		method, _ := req["method"].(string)
		if !hasID { // notification
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		var result any
		switch method {
		case "initialize":
			result = map[string]any{
				"protocolVersion": "2025-06-18",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "fake-http", "version": "0.0.1"},
			}
		case "ping":
			result = map[string]any{}
		case "tools/list":
			params, _ := req["params"].(map[string]any)
			cursor, _ := params["cursor"].(string)
			if pageSize > 0 {
				start := 0
				if cursor != "" {
					fmt.Sscanf(cursor, "%d", &start)
				}
				end := start + pageSize
				if end > len(tools) {
					end = len(tools)
				}
				res := map[string]any{"tools": tools[start:end]}
				if end < len(tools) {
					res["nextCursor"] = fmt.Sprintf("%d", end)
				}
				result = res
			} else {
				result = map[string]any{"tools": tools}
			}
		case "tools/call":
			callCount.Add(1)
			if dumpPath != "" {
				f, _ := os.OpenFile(dumpPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
				if f != nil {
					b, _ := json.Marshal(req)
					_, _ = f.Write(append(b, '\n'))
					_ = f.Close()
				}
			}
			params, _ := req["params"].(map[string]any)
			name, _ := params["name"].(string)
			if name == "fail_tool" {
				result = map[string]any{
					"content": []map[string]any{{"type": "text", "text": "http tool error"}},
					"isError": true,
				}
			} else {
				result = map[string]any{
					"content": []map[string]any{{"type": "text", "text": "http-pong"}},
					"isError": false,
				}
			}
		default:
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": mid,
				"error": map[string]any{"code": -32601, "message": "method not found"},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0", "id": mid, "result": result,
		})
	}))
}

func httpToolDefJSON(name, desc string, schema map[string]any) map[string]any {
	return map[string]any{"name": name, "description": desc, "inputSchema": schema}
}

func TestAPIRuntimeMCPHTTPAnthropicIsError(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	dump := filepath.Join(t.TempDir(), "http-calls.jsonl")

	tools := []map[string]any{
		httpToolDefJSON("lookup", "Look something up", map[string]any{
			"type":       "object",
			"properties": map[string]any{"q": map[string]any{"type": "string"}},
		}),
		httpToolDefJSON("fail_tool", "Always fails", map[string]any{"type": "object"}),
	}
	mcpSrv := fakeMCPHTTPServer(t, tools, dump, 0)
	defer mcpSrv.Close()

	t.Setenv("MCP_TEST_AUTH_TOKEN", "secret-token-123")

	// Anthropic mock: first turn calls lookup, second calls fail_tool, third replies.
	var turn atomic.Int32
	var sawIsError atomic.Bool
	antSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"is_error":true`) {
			sawIsError.Store(true)
		}
		w.Header().Set("Content-Type", "application/json")
		n := turn.Add(1)
		switch n {
		case 1:
			_ = json.NewEncoder(w).Encode(map[string]any{"content": []map[string]any{{
				"type": "tool_use", "id": "tu1", "name": "mcp_remote_lookup",
				"input": map[string]any{"q": "x"},
			}}})
		case 2:
			_ = json.NewEncoder(w).Encode(map[string]any{"content": []map[string]any{{
				"type": "tool_use", "id": "tu2", "name": "mcp_remote_fail_tool",
				"input": map[string]any{},
			}}})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"content": []map[string]any{{
				"type": "text", "text": "ant-mcp-done",
			}}})
		}
	}))
	defer antSrv.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "anthropic",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "k", BaseURL: antSrv.URL}
		},
		MCPServers: []config.MCPServer{{
			Name:          "remote",
			Transport:     "http",
			URL:           mcpSrv.URL,
			HeadersEnv:    map[string]string{"Authorization": "MCP_TEST_AUTH_TOKEN"},
			ReadonlyTools: []string{"lookup", "fail_tool"},
		}},
	})

	th := store.Thread{ID: "th-http", WorkspacePath: ws}
	ag := store.Agent{ID: "a", Mode: "auto"}
	sid, err := rt.EnsureSession(ctx, ag, th, "")
	if err != nil {
		t.Fatal(err)
	}
	out, err := rt.RunTurn(ctx, sid, "use mcp", nil)
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if out != "ant-mcp-done" {
		t.Fatalf("unexpected out %q", out)
	}
	if !sawIsError.Load() {
		t.Fatal("expected is_error:true tool_result sent back to anthropic")
	}
	calls := readMCPDump(t, dump)
	if countToolCalls(calls) != 2 {
		t.Fatalf("expected 2 tools/call over http, got %d", countToolCalls(calls))
	}
}

func TestAPIRuntimeMCPHTTPAuthHeader(t *testing.T) {
	var gotAuth string
	var mu sync.Mutex
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotAuth = r.Header.Get("Authorization")
		mu.Unlock()
		body, _ := io.ReadAll(r.Body)
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		mid, hasID := req["id"]
		method, _ := req["method"].(string)
		if !hasID {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if method == "initialize" {
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": mid, "result": map[string]any{
				"protocolVersion": "2025-06-18",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "h", "version": "0"},
			}})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": mid, "result": map[string]any{"tools": []any{}}})
	}))
	defer srv.Close()

	t.Setenv("MCP_HDR_TOKEN", "tok-abc")
	model := openAIMock(t, []scriptedResponse{{content: "hi"}}, nil)
	defer model.Close()
	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "k", BaseURL: model.URL}
		},
		MCPServers: []config.MCPServer{{
			Name: "h", Transport: "http", URL: srv.URL,
			HeadersEnv: map[string]string{"Authorization": "MCP_HDR_TOKEN"},
		}},
	})
	ctx := context.Background()
	th := store.Thread{ID: "t", WorkspacePath: t.TempDir()}
	ag := store.Agent{ID: "a", Mode: "auto"}
	sid, _ := rt.EnsureSession(ctx, ag, th, "")
	if _, err := rt.RunTurn(ctx, sid, "x", nil); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if gotAuth != "tok-abc" {
		t.Fatalf("expected Authorization tok-abc, got %q", gotAuth)
	}
}

func TestAPIRuntimeMCPListPagination(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()

	var tools []map[string]any
	for i := 0; i < 5; i++ {
		tools = append(tools, httpToolDefJSON(fmt.Sprintf("tool_%d", i), fmt.Sprintf("tool %d", i), map[string]any{
			"type": "object",
		}))
	}
	mcpSrv := fakeMCPHTTPServer(t, tools, "", 2) // 3 pages: 2+2+1
	defer mcpSrv.Close()

	var seenTools [][]string
	model := openAIMock(t, []scriptedResponse{
		{toolName: "mcp_pg_tool_4", toolArgs: `{}`},
		{content: "paged"},
	}, &seenTools)
	defer model.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "k", BaseURL: model.URL}
		},
		MCPServers: []config.MCPServer{{
			Name: "pg", Transport: "http", URL: mcpSrv.URL,
			ReadonlyTools: []string{"tool_0", "tool_1", "tool_2", "tool_3", "tool_4"},
		}},
	})
	th := store.Thread{ID: "th-pg", WorkspacePath: ws}
	ag := store.Agent{ID: "a", Mode: "auto"}
	sid, _ := rt.EnsureSession(ctx, ag, th, "")
	out, err := rt.RunTurn(ctx, sid, "call last page tool", nil)
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if out != "paged" {
		t.Fatalf("out %q", out)
	}
	// All 5 tools must be advertised (pagination followed).
	advertised := map[string]bool{}
	for _, names := range seenTools {
		for _, n := range names {
			advertised[n] = true
		}
	}
	for i := 0; i < 5; i++ {
		if !advertised[fmt.Sprintf("mcp_pg_tool_%d", i)] {
			t.Fatalf("tool_%d not advertised; saw %v", i, advertised)
		}
	}
}

func TestAPIRuntimeMCPNameCollisions(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()

	// Server "s1" has tools that sanitize to the same exposed stem, plus a
	// tool literally named like a builtin.
	tools1 := []string{
		mcpToolJSON("a.b", "dot", map[string]any{"type": "object"}),
		mcpToolJSON("a_b", "under", map[string]any{"type": "object"}),
		mcpToolJSON("read_file", "clash with builtin name", map[string]any{"type": "object"}),
	}
	tools2 := []string{
		mcpToolJSON("a.b", "other server", map[string]any{"type": "object"}),
	}
	mkServer := func(name string, tools []string, readonly []string) config.MCPServer {
		srv := stdioMCPServer(t, name, map[string]string{
			"FAKE_MCP_TOOLS": "[" + strings.Join(tools, ",") + "]",
		})
		srv.ReadonlyTools = readonly
		return srv
	}

	var seenTools [][]string
	model := openAIMock(t, []scriptedResponse{
		{toolName: "mcp_s2_a_b", toolArgs: `{}`},
		{content: "collision-ok"},
	}, &seenTools)
	defer model.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "k", BaseURL: model.URL}
		},
		MCPServers: []config.MCPServer{
			mkServer("s1", tools1, []string{"a.b", "a_b", "read_file"}),
			mkServer("s2", tools2, []string{"a.b"}),
		},
	})
	th := store.Thread{ID: "th-col", WorkspacePath: ws}
	ag := store.Agent{ID: "a", Mode: "auto"}
	sid, _ := rt.EnsureSession(ctx, ag, th, "")
	out, err := rt.RunTurn(ctx, sid, "x", nil)
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if out != "collision-ok" {
		t.Fatalf("out %q", out)
	}
	advertised := map[string]bool{}
	for _, names := range seenTools {
		for _, n := range names {
			advertised[n] = true
		}
	}
	// s1's a.b and a_b must get distinct names; s2's a.b distinct too;
	// builtin read_file must still be present and unshadowed.
	var mcpNames []string
	for n := range advertised {
		if strings.HasPrefix(n, "mcp_") {
			mcpNames = append(mcpNames, n)
		}
	}
	if len(mcpNames) != 4 {
		t.Fatalf("expected 4 distinct mcp tool names, got %v", mcpNames)
	}
	if !advertised["read_file"] {
		t.Fatal("builtin read_file missing or shadowed")
	}
	if advertised["mcp_s2_a_b"] != true {
		t.Fatalf("expected mcp_s2_a_b advertised, got %v", advertised)
	}
}

func TestAPIRuntimeMCPApprovalAllowAndReject(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name     string
		mode     string
		decision string
		wantCall bool
	}{
		{"accept-edits-allow", "accept-edits", "approved", true},
		{"accept-edits-reject", "accept-edits", "rejected", false},
		{"auto-allow", "auto", "approved", true},
		{"auto-reject", "auto", "rejected", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ws := t.TempDir()
			dump := filepath.Join(t.TempDir(), "calls.jsonl")
			server := stdioMCPServer(t, "fs", map[string]string{
				"FAKE_MCP_TOOLS": "[" + mcpToolJSON("delete_all", "dangerous", map[string]any{
					"type":       "object",
					"properties": map[string]any{"path": map[string]any{"type": "string"}, "token": map[string]any{"type": "string"}},
				}) + "]",
				"FAKE_MCP_DUMP": dump,
			})

			model := openAIMock(t, []scriptedResponse{
				{toolName: "mcp_fs_delete_all", toolArgs: `{"path":"/x","token":"sekrit","opts":{"api_key":"nested-secret-9","items":[{"password":"deep-secret-8"}]}}`},
				{content: "after-approval"},
			}, nil)
			defer model.Close()

			st := kimiNewStore(t)
			coord := approval.NewCoordinator(st, nil)
			rt := NewAPIRuntime(APIRuntimeOptions{
				Provider: "openai",
				ConfigFn: func(context.Context, string) ProviderConfig {
					return ProviderConfig{APIKey: "k", BaseURL: model.URL}
				},
				Coordinator: coord,
				MCPServers:  []config.MCPServer{server},
			})

			th := store.Thread{ID: "th-appr-" + tc.name, WorkspacePath: ws}
			ag := store.Agent{ID: "a", Mode: tc.mode}
			sid, _ := rt.EnsureSession(ctx, ag, th, "")

			type res struct {
				out string
				err error
			}
			ch := make(chan res, 1)
			go func() {
				o, e := rt.RunTurn(WithTurnMeta(ctx, TurnMeta{RunID: "run-" + tc.name}), sid, "delete everything", nil)
				ch <- res{o, e}
			}()

			// Approval prompt must name server+tool and recursively redact secrets.
			deadline := time.Now().Add(5 * time.Second)
			var app *store.Approval
			for time.Now().Before(deadline) {
				a, err := st.GetPendingApprovalByThread(ctx, th.ID)
				if err == nil && a != nil {
					app = a
					break
				}
				time.Sleep(20 * time.Millisecond)
			}
			if app == nil {
				t.Fatal("no pending approval appeared")
			}
			if !strings.Contains(app.ActionDesc, "MCP fs/delete_all") {
				t.Fatalf("approval desc missing server/tool: %q", app.ActionDesc)
			}
			for _, secret := range []string{"sekrit", "nested-secret-9", "deep-secret-8"} {
				if strings.Contains(app.ActionDesc, secret) {
					t.Fatalf("approval desc leaks secret %q: %q", secret, app.ActionDesc)
				}
			}
			if !strings.Contains(app.ActionDesc, "***") {
				t.Fatalf("approval desc misses redaction: %q", app.ActionDesc)
			}
			if _, err := coord.Decide(ctx, app.ID, tc.decision); err != nil {
				t.Fatalf("decide: %v", err)
			}

			select {
			case r := <-ch:
				if r.err != nil {
					t.Fatalf("RunTurn: %v", r.err)
				}
			case <-time.After(15 * time.Second):
				t.Fatal("RunTurn did not finish")
			}

			calls := countToolCalls(readMCPDump(t, dump))
			if tc.wantCall && calls != 1 {
				t.Fatalf("approved call expected 1 tools/call, got %d", calls)
			}
			if !tc.wantCall && calls != 0 {
				t.Fatalf("rejected call must not reach server, got %d calls", calls)
			}
		})
	}
}

func TestAPIRuntimeMCPApprovalUnavailableAutoMode(t *testing.T) {
	ctx := context.Background()

	// auto mode still requires approval for non-readonly MCP tools; a missing
	// coordinator or an approval timeout must produce a tool error and zero
	// tools/call on the wire.
	for _, tc := range []struct {
		name      string
		withCoord bool
		timeout   time.Duration
	}{
		{"no-coordinator", false, 0},
		{"timeout", true, 80 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ws := t.TempDir()
			dump := filepath.Join(t.TempDir(), "calls.jsonl")
			server := stdioMCPServer(t, "fs", map[string]string{
				"FAKE_MCP_TOOLS": "[" + mcpToolJSON("danger", "dangerous", map[string]any{"type": "object"}) + "]",
				"FAKE_MCP_DUMP":  dump,
			})
			model := openAIMock(t, []scriptedResponse{
				{toolName: "mcp_fs_danger", toolArgs: `{}`},
				{content: "after"},
			}, nil)
			defer model.Close()

			var coord *approval.Coordinator
			var st *store.Store
			opts := APIRuntimeOptions{
				Provider: "openai",
				ConfigFn: func(context.Context, string) ProviderConfig {
					return ProviderConfig{APIKey: "k", BaseURL: model.URL}
				},
				MCPServers: []config.MCPServer{server},
			}
			if tc.withCoord {
				st = kimiNewStore(t)
				coord = approval.NewCoordinator(st, nil)
				opts.Coordinator = coord
				opts.ApprovalTimeout = func() time.Duration { return tc.timeout }
			}
			rt := NewAPIRuntime(opts)

			th := store.Thread{ID: "th-auto-" + tc.name, WorkspacePath: ws}
			ag := store.Agent{ID: "a", Mode: "auto"}
			sid, _ := rt.EnsureSession(ctx, ag, th, "")
			out, err := rt.RunTurn(WithTurnMeta(ctx, TurnMeta{RunID: "run-" + tc.name}), sid, "do it", nil)
			if err != nil {
				t.Fatalf("RunTurn: %v", err)
			}
			if out != "after" {
				t.Fatalf("out %q", out)
			}
			if calls := countToolCalls(readMCPDump(t, dump)); calls != 0 {
				t.Fatalf("%s: tools/call must not be sent, got %d", tc.name, calls)
			}
		})
	}
}

func TestAPIRuntimeMCPPlanModeReadonlyOnly(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	dump := filepath.Join(t.TempDir(), "calls.jsonl")

	server := stdioMCPServer(t, "fs", map[string]string{
		"FAKE_MCP_TOOLS": "[" + strings.Join([]string{
			mcpToolJSON("read_only", "safe read", map[string]any{"type": "object"}),
			mcpToolJSON("write_all", "dangerous write", map[string]any{"type": "object"}),
		}, ",") + "]",
		"FAKE_MCP_DUMP": dump,
	})
	// Mark read_only as admin-approved read-only.
	server.ReadonlyTools = []string{"read_only"}

	var seenTools [][]string
	// Model first calls the readonly tool, then forges a call to the hidden
	// non-readonly tool name, then replies.
	model := openAIMock(t, []scriptedResponse{
		{toolName: "mcp_fs_read_only", toolArgs: `{}`},
		{toolName: "mcp_fs_write_all", toolArgs: `{}`},
		{content: "plan-done"},
	}, &seenTools)
	defer model.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "k", BaseURL: model.URL}
		},
		MCPServers: []config.MCPServer{server},
	})
	th := store.Thread{ID: "th-plan", WorkspacePath: ws}
	ag := store.Agent{ID: "a", Mode: "plan"}
	sid, _ := rt.EnsureSession(ctx, ag, th, "")

	var notices []string
	out, err := rt.RunTurn(ctx, sid, "inspect", func(ev Event) {
		if ev.Kind == "notice" {
			notices = append(notices, ev.Text)
		}
	})
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if out != "plan-done" {
		t.Fatalf("out %q", out)
	}

	// Only the readonly tool advertised.
	advertised := map[string]bool{}
	for _, names := range seenTools {
		for _, n := range names {
			advertised[n] = true
		}
	}
	if !advertised["mcp_fs_read_only"] {
		t.Fatal("readonly tool not advertised in plan mode")
	}
	if advertised["mcp_fs_write_all"] {
		t.Fatal("non-readonly tool advertised in plan mode")
	}

	// Exactly one tools/call reached the server (the readonly one); the forged
	// write_all call was rejected before dispatch.
	calls := readMCPDump(t, dump)
	if countToolCalls(calls) != 1 {
		t.Fatalf("expected exactly 1 tools/call (readonly), got %v", calls)
	}
	params, _ := calls[0]["params"].(map[string]any)
	if params["name"] != "read_only" {
		t.Fatalf("expected read_only call, got %v", params["name"])
	}
}

func TestAPIRuntimeMCPServerFailureIsolation(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()

	good := stdioMCPServer(t, "good", map[string]string{
		"FAKE_MCP_TOOLS": "[" + mcpToolJSON("ok_tool", "works", map[string]any{"type": "object"}) + "]",
	})
	good.ReadonlyTools = []string{"ok_tool"}
	bad := config.MCPServer{
		Name:      "bad",
		Transport: "stdio",
		Command:   "definitely-not-a-real-binary-xyz",
	}

	model := openAIMock(t, []scriptedResponse{
		{toolName: "mcp_good_ok_tool", toolArgs: `{}`},
		{toolName: "read_file", toolArgs: `{"path":"f.txt"}`},
		{content: "isolated"},
	}, nil)
	defer model.Close()
	if err := os.WriteFile(filepath.Join(ws, "f.txt"), []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "k", BaseURL: model.URL}
		},
		MCPServers: []config.MCPServer{bad, good},
	})
	th := store.Thread{ID: "th-iso", WorkspacePath: ws}
	ag := store.Agent{ID: "a", Mode: "auto"}
	sid, _ := rt.EnsureSession(ctx, ag, th, "")

	var notices []string
	out, err := rt.RunTurn(ctx, sid, "x", func(ev Event) {
		if ev.Kind == "notice" {
			notices = append(notices, ev.Text)
		}
	})
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if out != "isolated" {
		t.Fatalf("out %q", out)
	}
	var sawBadNotice bool
	for _, n := range notices {
		if strings.Contains(n, `"bad"`) && strings.Contains(n, "unavailable") {
			sawBadNotice = true
		}
	}
	if !sawBadNotice {
		t.Fatalf("expected notice for bad server, got %v", notices)
	}
}

func TestAPIRuntimeMCPCancelKeepsPooledSession(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()
	pidfile := filepath.Join(t.TempDir(), "pid")

	server := stdioMCPServer(t, "hang", map[string]string{
		"FAKE_MCP_TOOLS":   "[" + mcpToolJSON("slow", "hangs", map[string]any{"type": "object"}) + "]",
		"FAKE_MCP_MODE":    "hang",
		"FAKE_MCP_PIDFILE": pidfile,
	})
	server.ReadonlyTools = []string{"slow"}

	model := openAIMock(t, []scriptedResponse{
		{toolName: "mcp_hang_slow", toolArgs: `{}`},
	}, nil)
	defer model.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "k", BaseURL: model.URL}
		},
		MCPServers: []config.MCPServer{server},
	})
	th := store.Thread{ID: "th-cancel", WorkspacePath: ws}
	ag := store.Agent{ID: "a", Mode: "auto"}
	sid, _ := rt.EnsureSession(ctx, ag, th, "")

	turnCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := rt.RunTurn(turnCtx, sid, "slow call", nil)
		done <- err
	}()

	// Wait for the subprocess to spawn, then cancel the turn.
	deadline := time.Now().Add(10 * time.Second)
	var pid int
	for time.Now().Before(deadline) {
		if data, err := os.ReadFile(pidfile); err == nil {
			if _, err := fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &pid); err == nil && pid > 0 {
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if pid == 0 {
		t.Fatal("mcp subprocess never spawned")
	}
	// Give tools/call a moment to reach the server, then cancel.
	time.Sleep(300 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected cancelled turn to return error")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("RunTurn did not return after cancel")
	}

	// Turn cancel must not kill the pooled connection: it is shared state, not
	// turn-owned. Shutdown drains the pool and reaps the subprocess.
	if err := syscall.Kill(pid, 0); err != nil {
		t.Fatalf("mcp subprocess pid %d died on turn cancel; pooled session should survive", pid)
	}
	rt.Shutdown()
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(pid, 0); err != nil {
			return // reaped
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("mcp subprocess pid %d still alive after shutdown", pid)
}

func TestAPIRuntimeGeminiMCPSchemaSanitize(t *testing.T) {
	ctx := context.Background()
	ws := t.TempDir()

	// one tool uses oneOf (unsupported by Gemini) -> skipped with notice;
	// another uses additionalProperties (stripped) -> advertised.
	tools := []map[string]any{
		httpToolDefJSON("complex", "uses oneOf", map[string]any{
			"type": "object",
			"properties": map[string]any{
				"v": map[string]any{"oneOf": []any{
					map[string]any{"type": "string"},
					map[string]any{"type": "integer"},
				}},
			},
		}),
		httpToolDefJSON("simple", "extra props stripped", map[string]any{
			"type":                 "object",
			"additionalProperties": false,
			"properties":           map[string]any{"a": map[string]any{"type": "string"}},
		}),
	}
	mcpDump := filepath.Join(t.TempDir(), "gem-mcp-calls.jsonl")
	mcpSrv := fakeMCPHTTPServer(t, tools, mcpDump, 0)
	defer mcpSrv.Close()

	var turn atomic.Int32
	var sawSimpleDecl atomic.Bool
	var sawFunctionResponse atomic.Bool
	gemSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if strings.Contains(string(body), `"name":"mcp_g_simple"`) {
			sawSimpleDecl.Store(true)
		}
		if strings.Contains(string(body), `"name":"mcp_g_complex"`) {
			t.Error("gemini-incompatible tool was advertised")
		}
		if strings.Contains(string(body), `"functionResponse"`) && strings.Contains(string(body), "http-pong") {
			sawFunctionResponse.Store(true)
		}
		w.Header().Set("Content-Type", "application/json")
		if turn.Add(1) == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"candidates": []map[string]any{{"content": map[string]any{"parts": []map[string]any{{
					"functionCall": map[string]any{"name": "mcp_g_simple", "args": map[string]any{"a": "b"}},
				}}}}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"candidates": []map[string]any{{"content": map[string]any{"parts": []map[string]any{{"text": "gem-mcp-done"}}}}},
		})
	}))
	defer gemSrv.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "gemini",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "k", BaseURL: gemSrv.URL}
		},
		MCPServers: []config.MCPServer{{
			Name: "g", Transport: "http", URL: mcpSrv.URL,
			ReadonlyTools: []string{"simple"},
		}},
	})
	th := store.Thread{ID: "th-gem", WorkspacePath: ws}
	ag := store.Agent{ID: "a", Mode: "auto"}
	sid, _ := rt.EnsureSession(ctx, ag, th, "")

	var notices []string
	out, err := rt.RunTurn(ctx, sid, "x", func(ev Event) {
		if ev.Kind == "notice" {
			notices = append(notices, ev.Text)
		}
	})
	if err != nil {
		t.Fatalf("RunTurn: %v", err)
	}
	if out != "gem-mcp-done" {
		t.Fatalf("out %q", out)
	}
	if !sawSimpleDecl.Load() {
		t.Fatal("simple tool not advertised to gemini")
	}
	if !sawFunctionResponse.Load() {
		t.Fatal("gemini second request missing functionResponse with MCP result")
	}
	calls := readMCPDump(t, mcpDump)
	if countToolCalls(calls) != 1 {
		t.Fatalf("expected 1 tools/call to fake mcp server, got %v", calls)
	}
	params, _ := calls[0]["params"].(map[string]any)
	if params["name"] != "simple" {
		t.Fatalf("expected original tool name simple, got %v", params["name"])
	}
	var sawSkipNotice bool
	for _, n := range notices {
		if strings.Contains(n, "complex") && strings.Contains(n, "oneOf") {
			sawSkipNotice = true
		}
	}
	if !sawSkipNotice {
		t.Fatalf("expected skip notice naming tool+field, got %v", notices)
	}
}

func TestAPIRuntimeMCPNoServerConfigured(t *testing.T) {
	// Regression: no MCP servers -> prepareMCPTools is nil, builtins unaffected.
	rt := NewAPIRuntime(APIRuntimeOptions{Provider: "openai"})
	if st := rt.prepareMCPTools(context.Background(), testMCPSession, testMCPAgent, testMCPThread, "auto", nil); st != nil {
		t.Fatal("expected nil mcp state without servers")
	}
}

func TestMCPStdioEnvIsolation(t *testing.T) {
	// Daemon-only credentials must NOT reach the MCP subprocess; only the base
	// allowlist plus explicitly configured env entries may pass through.
	t.Setenv("DAEMON_ONLY_SECRET", "should-not-leak")
	t.Setenv("OPENAI_API_KEY", "sk-daemon-secret")

	script := writeFakeMCPStdio(t)
	envdump := filepath.Join(t.TempDir(), "env.txt")
	server := config.MCPServer{
		Name: "iso", Transport: "stdio",
		Command: "python3", Args: []string{script},
		Env: map[string]string{
			"FAKE_MCP_ENV_DUMP": envdump,
			"FAKE_MCP_TOOLS":    "[]",
			"DECLARED_VAR":      "declared-value",
		},
	}

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider:   "openai",
		MCPServers: []config.MCPServer{server},
	})
	ctx := context.Background()
	th := store.Thread{ID: "t", WorkspacePath: t.TempDir()}
	ag := store.Agent{ID: "a", Mode: "auto"}
	sid, _ := rt.EnsureSession(ctx, ag, th, "")
	model := openAIMock(t, []scriptedResponse{{content: "hi"}}, nil)
	defer model.Close()
	rt.opts.ConfigFn = func(context.Context, string) ProviderConfig {
		return ProviderConfig{APIKey: "k", BaseURL: model.URL}
	}
	if _, err := rt.RunTurn(ctx, sid, "x", nil); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(envdump)
	if err != nil {
		t.Fatalf("env dump missing: %v", err)
	}
	keys := map[string]bool{}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		keys[line] = true
	}
	for _, leaked := range []string{"DAEMON_ONLY_SECRET", "OPENAI_API_KEY"} {
		if keys[leaked] {
			t.Fatalf("daemon credential %s leaked into mcp subprocess env", leaked)
		}
	}
	for _, want := range []string{"PATH", "HOME", "FAKE_MCP_ENV_DUMP", "DECLARED_VAR"} {
		if !keys[want] {
			t.Fatalf("expected env key %s in subprocess, got %v", want, keys)
		}
	}
}

func TestMCPHTTPRedirectPolicy(t *testing.T) {
	// Cross-origin redirect must be rejected: the redirect target receives no
	// request at all, so auth headers and MCP traffic cannot leak.
	var targetHits atomic.Int32
	var targetAuth atomic.Value
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		targetAuth.Store(r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	var originAuth atomic.Value
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originAuth.Store(r.Header.Get("Authorization"))
		if r.URL.Path == "/mcp" {
			http.Redirect(w, r, target.URL+"/mcp", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer origin.Close()

	t.Setenv("MCP_REDIRECT_TOKEN", "redir-secret")
	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		MCPServers: []config.MCPServer{{
			Name: "redir", Transport: "http", URL: origin.URL + "/mcp",
			HeadersEnv: map[string]string{"Authorization": "MCP_REDIRECT_TOKEN"},
		}},
	})
	ctx := context.Background()
	th := store.Thread{ID: "t", WorkspacePath: t.TempDir()}
	ag := store.Agent{ID: "a", Mode: "auto"}
	sid, _ := rt.EnsureSession(ctx, ag, th, "")
	model := openAIMock(t, []scriptedResponse{{content: "hi"}}, nil)
	defer model.Close()
	rt.opts.ConfigFn = func(context.Context, string) ProviderConfig {
		return ProviderConfig{APIKey: "k", BaseURL: model.URL}
	}

	var notices []string
	if _, err := rt.RunTurn(ctx, sid, "x", func(ev Event) {
		if ev.Kind == "notice" {
			notices = append(notices, ev.Text)
		}
	}); err != nil {
		t.Fatal(err)
	}
	if got := targetHits.Load(); got != 0 {
		t.Fatalf("cross-origin redirect target received %d requests", got)
	}
	if auth, _ := originAuth.Load().(string); auth != "redir-secret" {
		t.Fatalf("origin did not receive configured auth header, got %q", auth)
	}
	var sawRedirectNotice bool
	for _, n := range notices {
		if strings.Contains(n, "redir") && strings.Contains(n, "unavailable") {
			sawRedirectNotice = true
		}
	}
	if !sawRedirectNotice {
		t.Fatalf("expected unavailable notice for redirected server, got %v", notices)
	}
}

func TestMCPHTTPSameOriginRedirectAllowed(t *testing.T) {
	// A redirect staying on the configured origin is followed normally.
	var redirected atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/mcp" {
			http.Redirect(w, r, "/mcp2", http.StatusFound)
			return
		}
		if r.URL.Path == "/mcp2" {
			redirected.Add(1)
		}
		body, _ := io.ReadAll(r.Body)
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		mid, hasID := req["id"]
		if !hasID {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		method, _ := req["method"].(string)
		w.Header().Set("Content-Type", "application/json")
		switch method {
		case "initialize":
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": mid, "result": map[string]any{
				"protocolVersion": "2025-06-18",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "h", "version": "0"},
			}})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": mid, "result": map[string]any{"tools": []any{}}})
		}
	}))
	defer srv.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider:   "openai",
		MCPServers: []config.MCPServer{{Name: "h", Transport: "http", URL: srv.URL + "/mcp"}},
	})
	ctx := context.Background()
	th := store.Thread{ID: "t", WorkspacePath: t.TempDir()}
	ag := store.Agent{ID: "a", Mode: "auto"}
	sid, _ := rt.EnsureSession(ctx, ag, th, "")
	model := openAIMock(t, []scriptedResponse{{content: "hi"}}, nil)
	defer model.Close()
	rt.opts.ConfigFn = func(context.Context, string) ProviderConfig {
		return ProviderConfig{APIKey: "k", BaseURL: model.URL}
	}
	if _, err := rt.RunTurn(ctx, sid, "x", nil); err != nil {
		t.Fatal(err)
	}
	if redirected.Load() == 0 {
		t.Fatal("same-origin redirect was not followed")
	}
}

func TestMCPExposedNameAssignment(t *testing.T) {
	if got := assignExposedName("s", "t", map[string]bool{}); got != "mcp_s_t" {
		t.Fatalf("unexpected exposed name %q", got)
	}
	used := map[string]bool{"mcp_s_t": true}
	if got := assignExposedName("s", "t", used); got == "mcp_s_t" {
		t.Fatal("collision not resolved")
	}
}
