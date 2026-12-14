package scheduler

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// schedFakeMCPStdio is a minimal MCP stdio server for scheduler-level tests.
const schedFakeMCPStdio = `#!/usr/bin/env python3
import sys, os, json

dump = os.environ.get("FAKE_MCP_DUMP", "")
tools_spec = json.loads(os.environ.get("FAKE_MCP_TOOLS", "[]"))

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
                      "serverInfo": {"name": "fake", "version": "0"}})
    elif method == "tools/list":
        respond(mid, {"tools": tools_spec})
    elif method == "tools/call":
        if dump:
            with open(dump, "a") as f:
                f.write(json.dumps(req.get("params")) + "\n")
        respond(mid, {"content": [{"type": "text", "text": "mcp-result-ok"}], "isError": False})
    elif method == "ping":
        respond(mid, {})
    else:
        respond(mid, {}, {"code": -32601, "message": "nf"})
`

func writeSchedFakeMCP(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "fake_mcp.py")
	if err := os.WriteFile(path, []byte(schedFakeMCPStdio), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestAPIMCPSchedulerFullTurn drives a human message through the scheduler to
// an API-direct runtime whose model calls an MCP tool mid-turn.
func TestAPIMCPSchedulerFullTurn(t *testing.T) {
	ctx := context.Background()

	dump := filepath.Join(t.TempDir(), "mcp-calls.jsonl")
	script := writeSchedFakeMCP(t)
	// stdio 子进程不再继承 daemon 环境：fake server 所需变量必须在 env 表显式声明。
	mcpEnv := map[string]string{
		"FAKE_MCP_DUMP":  dump,
		"FAKE_MCP_TOOLS": `[{"name":"ping","description":"ping","inputSchema":{"type":"object"}}]`,
	}

	var turn atomic.Int32
	model := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		if turn.Add(1) == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{
					"role": "assistant",
					"tool_calls": []map[string]any{{
						"id": "tc1", "type": "function",
						"function": map[string]any{"name": "mcp_fake_ping", "arguments": `{"x":1}`},
					}},
				}}},
			})
			return
		}
		// Second model call must contain the MCP tool result.
		if !strings.Contains(string(body), "mcp-result-ok") {
			t.Errorf("second model request missing MCP tool result")
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{
				"role":    "assistant",
				"content": "MCP 回合完成\n```action\n{\"action\":\"report\",\"summary\":\"ok\"}\n```",
			}}},
		})
	}))
	defer model.Close()

	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults: config.Defaults{
			MaxConcurrentRuns: 1, TurnBudget: 12, TurnTimeoutMin: 15,
			ApprovalTimeoutMin: 5, ACPIdleTimeoutMin: 10,
		},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1",
		Title: "mcp task", WorkspacePath: t.TempDir(), WorkspaceType: "empty",
		Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}

	coord := approval.NewCoordinator(st, nil)
	apiRT := runtime.NewAPIRuntime(runtime.APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) runtime.ProviderConfig {
			return runtime.ProviderConfig{APIKey: "k", BaseURL: model.URL}
		},
		Coordinator: coord,
		MCPServers: []config.MCPServer{{
			Name: "fake", Transport: "stdio",
			Command: "python3", Args: []string{script},
			Env: mcpEnv,
		}},
	})
	mockRT := runtime.NewMockRuntime(reportHandler)
	fm := &fakeMessenger{}
	sched := New(st, map[string]runtime.Runtime{"mock": mockRT, "openai": apiRT}, coord, fm, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})

	exec, err := st.GetAgent(ctx, "executor")
	if err != nil {
		t.Fatal(err)
	}
	exec.Runtime = "openai"
	exec.Mode = "auto" // auto mode: MCP calls classify as allow, no approval wait
	if err := st.UpdateAgent(ctx, exec); err != nil {
		t.Fatal(err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-1", "@"+exec.Name+" 跑一下", "m-1"); err != nil {
		t.Fatal(err)
	}
	// auto 模式下非只读 MCP 工具仍需审批：轮询并批准 pending 审批。
	go func() {
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			app, err := st.GetPendingApprovalByThread(ctx, "th-1")
			if err == nil && app != nil {
				_, _ = coord.Decide(ctx, app.ID, "approved")
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	waitIdle(t, sched, "th-1")

	th, err := st.GetThread(ctx, "th-1")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "done" {
		t.Fatalf("expected thread done, got %s", th.Status)
	}

	data, err := os.ReadFile(dump)
	if err != nil {
		t.Fatalf("mcp server recorded no calls: %v", err)
	}
	if !strings.Contains(string(data), `"name": "ping"`) {
		t.Fatalf("expected tools/call for ping, got %s", string(data))
	}
}
