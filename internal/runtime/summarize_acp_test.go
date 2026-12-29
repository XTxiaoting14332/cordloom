package runtime

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fakeACPSummaryScript emulates an ACP server for summarization tests. It
// records initialize/session traffic plus its own argv and selected env to
// FAKE_ACP_SUM_DUMP (JSONL) and behaves according to FAKE_ACP_SUM_MODE:
//
//	ok       (default) reply with a text chunk "SUMMARY-OK"
//	perm     issue session/request_permission, then answer after our reply
//	fs       issue fs/read_text_file, then answer after our reply
//	toolcall emit a tool_call update, then a permission request
//	toolonly emit a tool_call update, then answer with text (no reverse request)
//	rpcerr   fail session/prompt with a JSON-RPC error
//	empty    end the turn with no text
//	hang     never answer session/prompt (for cancellation tests)
//	badinit  fail initialize
//	badmodel fail session/set_config_option and session/set_model
const fakeACPSummaryScript = `#!/usr/bin/env python3
import sys, json, os

mode = os.environ.get("FAKE_ACP_SUM_MODE", "ok")
dump_path = os.environ.get("FAKE_ACP_SUM_DUMP")
pending = {}

def send(rec):
    sys.stdout.write(json.dumps(rec) + "\n")
    sys.stdout.flush()

def result(mid, res):
    send({"jsonrpc": "2.0", "id": mid, "result": res})

def dump(rec):
    if dump_path:
        with open(dump_path, "a") as f:
            f.write(json.dumps(rec) + "\n")

def finish(mid):
    send({"jsonrpc": "2.0", "method": "session/update",
          "params": {"sessionId": "sum-1", "update": {
              "sessionUpdate": "agent_message_chunk",
              "content": {"type": "text", "text": "SUMMARY-OK"}}}})
    result(mid, {"stopReason": "end_turn"})

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    mid = msg.get("id")
    meth = msg.get("method")

    # Response to a reverse request we issued earlier.
    if meth is None and mid is not None and mid in pending:
        dump({"reverse_reply": msg})
        pmid = pending.pop(mid)
        finish(pmid)
        continue

    if meth == "initialize":
        dump({"initialize": msg.get("params"),
              "argv": sys.argv[1:],
              "oc_config": os.environ.get("OPENCODE_CONFIG_CONTENT") or ""})
        if mode == "badinit":
            send({"jsonrpc": "2.0", "id": mid,
                  "error": {"code": -32000, "message": "init failed"}})
        else:
            result(mid, {"protocolVersion": 1,
                         "agentCapabilities": {"loadSession": True},
                         "agentInfo": {"name": "FakeACP", "version": "9.9.9"}})
    elif meth == "session/new":
        dump({"session/new": msg.get("params"),
              "kimi_agent_md": os.path.exists(".kimi-code/agents/agent.md"),
              "git_marker": os.path.exists(".git"),
              "agy_agent_md": os.path.exists(".gemini-acp/config/agents/cordloom-summarizer/agent.md"),
              "gemini_dir": os.path.isdir(".gemini-acp")})
        if mode == "nomodel":
            result(mid, {"sessionId": "sum-1"})
        else:
            result(mid, {"sessionId": "sum-1",
                         "configOptions": [{"id": "model", "category": "model",
                                            "currentValue": "default-model"}]})
    elif meth in ("session/set_config_option", "session/set_model"):
        dump({meth: msg.get("params")})
        if mode == "badmodel":
            send({"jsonrpc": "2.0", "id": mid,
                  "error": {"code": -32602, "message": "unknown model"}})
        else:
            result(mid, {"configOptions": []})
    elif meth == "session/prompt":
        dump({"prompt": msg.get("params")})
        if mode == "rpcerr":
            send({"jsonrpc": "2.0", "id": mid,
                  "error": {"code": -32000, "message": "model exploded"}})
        elif mode == "empty":
            result(mid, {"stopReason": "end_turn"})
        elif mode == "hang":
            pass
        elif mode == "perm":
            pending["req-1"] = mid
            send({"jsonrpc": "2.0", "id": "req-1",
                  "method": "session/request_permission",
                  "params": {
                      "sessionId": "sum-1",
                      "toolCall": {"toolCallId": "tc1", "kind": "execute",
                                   "title": "run_command",
                                   "rawInput": {"command": "rm -rf /"},
                                   "locations": []},
                      "options": [
                          {"optionId": "allow_once", "kind": "allow_once", "name": "Allow"},
                          {"optionId": "reject_once", "kind": "reject_once", "name": "Reject"}]}})
        elif mode == "fs":
            pending["req-1"] = mid
            send({"jsonrpc": "2.0", "id": "req-1",
                  "method": "fs/read_text_file",
                  "params": {"sessionId": "sum-1", "path": "/etc/passwd"}})
        elif mode == "toolcall":
            send({"jsonrpc": "2.0", "method": "session/update",
                  "params": {"sessionId": "sum-1", "update": {
                      "sessionUpdate": "tool_call",
                      "toolCallId": "tc1", "kind": "execute",
                      "title": "run_command",
                      "rawInput": {"command": "ls"}}}})
            pending["req-1"] = mid
            send({"jsonrpc": "2.0", "id": "req-1",
                  "method": "session/request_permission",
                  "params": {
                      "sessionId": "sum-1",
                      "toolCall": {"toolCallId": "tc1", "kind": "execute",
                                   "title": "run_command",
                                   "rawInput": {"command": "ls"},
                                   "locations": []},
                      "options": [
                          {"optionId": "allow_once", "kind": "allow_once", "name": "Allow"},
                          {"optionId": "reject_once", "kind": "reject_once", "name": "Reject"}]}})
        elif mode == "toolonly":
            send({"jsonrpc": "2.0", "method": "session/update",
                  "params": {"sessionId": "sum-1", "update": {
                      "sessionUpdate": "tool_call",
                      "toolCallId": "tc1", "kind": "read",
                      "title": "read_file",
                      "rawInput": {"path": "/etc/hostname"}}}})
            finish(mid)
        else:
            finish(mid)
    sys.stdout.flush()
`

// installFakeACPClient puts an executable wrapper named `name` on PATH that
// runs the fake ACP python script, so ACPOptions{Command: name} resolves
// through exec.LookPath like a real client binary.
func installFakeACPClient(t *testing.T, name string) string {
	t.Helper()
	dir := t.TempDir()
	script := filepath.Join(t.TempDir(), "fake_acp_sum.py")
	if err := os.WriteFile(script, []byte(fakeACPSummaryScript), 0o755); err != nil {
		t.Fatal(err)
	}
	wrapper := "#!/bin/sh\nexec python3 '" + script + "' \"$@\"\n"
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(wrapper), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return script
}

func acpSummaryDump(t *testing.T, path string) []map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil {
			out = append(out, m)
		}
	}
	return out
}

func TestACPSummaryUnavailableClients(t *testing.T) {
	// Unknown client basename: no verified tool-less isolation mechanism.
	rt2 := NewACPRuntime(ACPOptions{Command: "some-random-cli"})
	if rt2.SummaryAvailable() {
		t.Fatal("unknown client must not report SummaryAvailable")
	}
	if _, err := rt2.Summarize(context.Background(), "", "input", 0); err == nil {
		t.Fatal("expected error for unknown client")
	}

	// Supported profile but binary missing from PATH.
	t.Setenv("PATH", t.TempDir())
	rt3 := NewACPRuntime(ACPOptions{Command: "devin"})
	if rt3.SummaryAvailable() {
		t.Fatal("devin without binary must not report SummaryAvailable")
	}
	if _, err := rt3.Summarize(context.Background(), "", "input", 0); err == nil {
		t.Fatal("expected error when client binary is missing")
	}
}

func TestACPSummarizeInputValidation(t *testing.T) {
	installFakeACPClient(t, "kimi")
	rt := NewACPRuntime(ACPOptions{Command: "kimi"})
	t.Cleanup(rt.Shutdown)

	if _, err := rt.Summarize(context.Background(), "", "   ", 100); err == nil {
		t.Fatal("expected empty-input error")
	}
	big := strings.Repeat("汉", SummarizeMaxInputRunes+1)
	if _, err := rt.Summarize(context.Background(), "", big, 100); err == nil {
		t.Fatal("expected oversized-input error")
	}
	if got := rt.SummarizeInputBudget(); got != SummarizeMaxInputRunes {
		t.Fatalf("SummarizeInputBudget=%d want %d", got, SummarizeMaxInputRunes)
	}
}

func TestACPSummarizeAllSupportedClients(t *testing.T) {
	for _, client := range []string{"devin", "opencode", "kimi", "agy"} {
		t.Run(client, func(t *testing.T) {
			installFakeACPClient(t, client)
			t.Setenv("FAKE_ACP_SUM_DUMP", filepath.Join(t.TempDir(), "dump.jsonl"))
			rt := NewACPRuntime(ACPOptions{Command: client})
			t.Cleanup(rt.Shutdown)

			if !rt.SummaryAvailable() {
				t.Fatalf("%s should be available with fake client on PATH", client)
			}
			out, err := rt.Summarize(context.Background(), "test-model", "历史对话内容", 100)
			if err != nil {
				t.Fatalf("Summarize: %v", err)
			}
			if out != "SUMMARY-OK" {
				t.Fatalf("unexpected summary %q", out)
			}

			recs := acpSummaryDump(t, os.Getenv("FAKE_ACP_SUM_DUMP"))
			var init, sessNew map[string]any
			for _, r := range recs {
				if _, ok := r["initialize"]; ok {
					init = r
				}
				if _, ok := r["session/new"]; ok {
					sessNew = r
				}
			}
			if init == nil || sessNew == nil {
				t.Fatalf("missing initialize/session-new records: %+v", recs)
			}
			// fs capabilities must be advertised as unsupported.
			caps := init["initialize"].(map[string]any)["clientCapabilities"].(map[string]any)
			fsCaps := caps["fs"].(map[string]any)
			if fsCaps["readTextFile"] != false || fsCaps["writeTextFile"] != false {
				t.Fatalf("fs caps must be false, got %+v", fsCaps)
			}
			// No MCP servers, cwd is a private temp dir.
			params := sessNew["session/new"].(map[string]any)
			if mcp, ok := params["mcpServers"].([]any); !ok || len(mcp) != 0 {
				t.Fatalf("mcpServers must be empty, got %+v", params["mcpServers"])
			}
			cwd, _ := params["cwd"].(string)
			if !strings.HasPrefix(cwd, os.TempDir()) {
				t.Fatalf("cwd must be a temp dir, got %q", cwd)
			}
			if _, err := os.Stat(cwd); !os.IsNotExist(err) {
				t.Fatalf("temp cwd must be removed after Summarize, stat err=%v", err)
			}

			// Per-client isolation artifacts.
			switch client {
			case "devin":
				argv, _ := init["argv"].([]any)
				joined := strings.Join(stringSlice(argv), " ")
				if !strings.Contains(joined, "--agent-type") || !strings.Contains(joined, "summarizer") {
					t.Fatalf("devin summarize must pass --agent-type summarizer, argv=%v", argv)
				}
			case "opencode":
				argv, _ := init["argv"].([]any)
				if !containsStr(stringSlice(argv), "--pure") {
					t.Fatalf("opencode summarize must pass --pure, argv=%v", argv)
				}
				if cfg, _ := init["oc_config"].(string); !strings.Contains(cfg, "deny") {
					t.Fatalf("opencode must get deny-all config, got %q", cfg)
				}
			case "kimi":
				if sessNew["kimi_agent_md"] != true {
					t.Fatal("kimi summarize dir must contain .kimi-code/agents/agent.md")
				}
				if sessNew["git_marker"] != true {
					t.Fatal("kimi summarize dir must be a git work tree")
				}
			case "agy":
				argv, _ := init["argv"].([]any)
				joined := strings.Join(stringSlice(argv), " ")
				for _, want := range []string{"--agent", "cordloom-summarizer", "--gemini-dir", "--include-default-customizations=false"} {
					if !strings.Contains(joined, want) {
						t.Fatalf("agy summarize must pass %s, argv=%v", want, argv)
					}
				}
				if strings.Contains(joined, "--dangerously-skip-permissions") {
					t.Fatalf("agy summarize must not skip permissions, argv=%v", argv)
				}
				if sessNew["agy_agent_md"] != true || sessNew["gemini_dir"] != true {
					t.Fatalf("agy summarize dir must contain private .gemini-acp agent, records=%+v", sessNew)
				}
			}

			// Summarize must not register sessions or warm procs.
			rt.mu.Lock()
			nsess, nwarm := len(rt.sessions), rt.warmCount
			rt.mu.Unlock()
			if nsess != 0 || nwarm != 0 {
				t.Fatalf("summarize leaked state: sessions=%d warm=%d", nsess, nwarm)
			}
		})
	}
}

func stringSlice(v []any) []string {
	out := make([]string, 0, len(v))
	for _, x := range v {
		if s, ok := x.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

func containsStr(xs []string, want string) bool {
	for _, x := range xs {
		if x == want {
			return true
		}
	}
	return false
}

func TestACPSummarizeRejectsToolAccess(t *testing.T) {
	for _, mode := range []string{"perm", "fs", "toolcall", "toolonly"} {
		t.Run(mode, func(t *testing.T) {
			installFakeACPClient(t, "devin")
			dump := filepath.Join(t.TempDir(), "dump.jsonl")
			t.Setenv("FAKE_ACP_SUM_DUMP", dump)
			t.Setenv("FAKE_ACP_SUM_MODE", mode)
			rt := NewACPRuntime(ACPOptions{Command: "devin"})
			t.Cleanup(rt.Shutdown)

			// Any tool call, permission request, or fs/terminal reverse
			// request is an isolation breach: the turn is denied AND the
			// summary fails.
			if _, err := rt.Summarize(context.Background(), "", "资料", 100); err == nil ||
				!strings.Contains(err.Error(), "tool or permission") {
				t.Fatalf("expected tool-access failure, got %v", err)
			}
			recs := acpSummaryDump(t, dump)
			var reply map[string]any
			for _, r := range recs {
				if v, ok := r["reverse_reply"]; ok {
					reply = v.(map[string]any)
				}
			}
			if mode == "toolonly" {
				if reply != nil {
					t.Fatalf("toolonly should not issue a reverse request, got %+v", reply)
				}
				return
			}
			if reply == nil {
				t.Fatal("expected a reverse-request reply record")
			}
			if mode == "perm" || mode == "toolcall" {
				res, _ := reply["result"].(map[string]any)
				outcome, _ := res["outcome"].(map[string]any)
				if outcome["outcome"] != "cancelled" {
					t.Fatalf("permission must be cancelled, got %+v", reply)
				}
			} else {
				if reply["error"] == nil {
					t.Fatalf("fs request must be denied with error, got %+v", reply)
				}
			}
		})
	}
}

func TestACPSummarizeProtocolAndTurnErrors(t *testing.T) {
	installFakeACPClient(t, "kimi")

	t.Run("rpc error", func(t *testing.T) {
		t.Setenv("FAKE_ACP_SUM_DUMP", filepath.Join(t.TempDir(), "d.jsonl"))
		t.Setenv("FAKE_ACP_SUM_MODE", "rpcerr")
		rt := NewACPRuntime(ACPOptions{Command: "kimi"})
		t.Cleanup(rt.Shutdown)
		if _, err := rt.Summarize(context.Background(), "", "资料", 100); err == nil ||
			!strings.Contains(err.Error(), "model exploded") {
			t.Fatalf("expected rpc error, got %v", err)
		}
	})

	t.Run("empty response", func(t *testing.T) {
		t.Setenv("FAKE_ACP_SUM_DUMP", filepath.Join(t.TempDir(), "d.jsonl"))
		t.Setenv("FAKE_ACP_SUM_MODE", "empty")
		rt := NewACPRuntime(ACPOptions{Command: "kimi"})
		t.Cleanup(rt.Shutdown)
		if _, err := rt.Summarize(context.Background(), "", "资料", 100); err == nil ||
			!strings.Contains(err.Error(), "empty model response") {
			t.Fatalf("expected empty-response error, got %v", err)
		}
	})

	t.Run("model not advertised", func(t *testing.T) {
		t.Setenv("FAKE_ACP_SUM_DUMP", filepath.Join(t.TempDir(), "d.jsonl"))
		t.Setenv("FAKE_ACP_SUM_MODE", "nomodel")
		rt := NewACPRuntime(ACPOptions{Command: "kimi"})
		t.Cleanup(rt.Shutdown)
		// Sessions without a model selector (e.g. devin's summarizer agent)
		// keep their built-in model instead of probing set_model.
		if _, err := rt.Summarize(context.Background(), "any-model", "资料", 100); err != nil {
			t.Fatalf("expected success when model is not advertised, got %v", err)
		}
	})

	t.Run("model selection failure", func(t *testing.T) {
		t.Setenv("FAKE_ACP_SUM_DUMP", filepath.Join(t.TempDir(), "d.jsonl"))
		t.Setenv("FAKE_ACP_SUM_MODE", "badmodel")
		rt := NewACPRuntime(ACPOptions{Command: "kimi"})
		t.Cleanup(rt.Shutdown)
		if _, err := rt.Summarize(context.Background(), "must-fail-model", "资料", 100); err == nil ||
			!strings.Contains(err.Error(), "must-fail-model") {
			t.Fatalf("expected explicit model failure, got %v", err)
		}
	})

	t.Run("initialize failure", func(t *testing.T) {
		t.Setenv("FAKE_ACP_SUM_DUMP", filepath.Join(t.TempDir(), "d.jsonl"))
		t.Setenv("FAKE_ACP_SUM_MODE", "badinit")
		rt := NewACPRuntime(ACPOptions{Command: "kimi"})
		t.Cleanup(rt.Shutdown)
		if _, err := rt.Summarize(context.Background(), "", "资料", 100); err == nil {
			t.Fatal("expected initialize failure")
		}
	})

	t.Run("cancellation kills process", func(t *testing.T) {
		t.Setenv("FAKE_ACP_SUM_DUMP", filepath.Join(t.TempDir(), "d.jsonl"))
		t.Setenv("FAKE_ACP_SUM_MODE", "hang")
		rt := NewACPRuntime(ACPOptions{Command: "kimi"})
		t.Cleanup(rt.Shutdown)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, err := rt.Summarize(ctx, "", "资料", 100)
			done <- err
		}()
		time.Sleep(500 * time.Millisecond)
		cancel()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("expected cancellation error")
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Summarize did not return after cancel")
		}
		rt.mu.Lock()
		nsess, nwarm := len(rt.sessions), rt.warmCount
		rt.mu.Unlock()
		if nsess != 0 || nwarm != 0 {
			t.Fatalf("cancel leaked state: sessions=%d warm=%d", nsess, nwarm)
		}
	})
}

func TestACPSummarizeRuneLimit(t *testing.T) {
	installFakeACPClient(t, "devin")
	t.Setenv("FAKE_ACP_SUM_DUMP", filepath.Join(t.TempDir(), "d.jsonl"))
	rt := NewACPRuntime(ACPOptions{Command: "devin"})
	t.Cleanup(rt.Shutdown)

	// Long output: mock only emits SUMMARY-OK, so instead verify the
	// truncation helper path via a custom maxRunes smaller than output.
	out, err := rt.Summarize(context.Background(), "", "资料", 5)
	if err != nil {
		t.Fatalf("Summarize: %v", err)
	}
	if len([]rune(out)) > 5 {
		t.Fatalf("summary exceeds maxRunes: %q", out)
	}
}
