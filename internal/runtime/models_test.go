package runtime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestModelDiscovererACPAndCache(t *testing.T) {
	dir := t.TempDir()
	counterFile := filepath.Join(dir, "count.txt")
	script := filepath.Join(dir, "fake-acp.py")
	py := `#!/usr/bin/env python3
import json, os, sys

counter_path = os.environ["PROBE_COUNTER"]
with open(counter_path, "a") as f:
    f.write("1\n")

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    rid = req.get("id")
    method = req.get("method")
    if method == "initialize":
        sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1}}) + "\n")
    elif method == "session/new":
        sys.stdout.write(json.dumps({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "sessionId": "sid-1",
                "models": {
                    "currentModelId": "gemini-4-neon-high",
                    "availableModels": [
                        {"modelId": "gemini-4-neon-low", "name": "Gemini 4 Neon (Low)"},
                        {"modelId": "gemini-4-neon-high", "name": "Gemini 4 Neon (High)"},
                        {"modelId": "claude-opus-5-5-high", "name": "Claude Opus 5.5 (High)"},
                        {"modelId": "gemini-pro-orchestrator-neon", "name": "Orchestrator (Neon)"}
                    ]
                },
                "configOptions": [
                    {
                        "id": "model",
                        "category": "model",
                        "currentValue": "gemini-4-neon",
                        "options": [
                            {"value": "gemini-4-neon", "name": "Gemini 4 Neon"},
                            {"value": "claude-opus-5-5", "name": "Claude Opus 5.5"},
                            {"value": "gemini-pro-orchestrator-neon", "name": "Orchestrator (Neon)"},
                            {"value": "gemini-4-neon", "name": "Duplicate Should Skip"}
                        ]
                    },
                    {
                        "id": "thought_level",
                        "category": "thought_level",
                        "currentValue": "high",
                        "options": [
                            {"value": "low", "name": "Low"},
                            {"value": "high", "name": "High"}
                        ]
                    }
                ]
            }
        }) + "\n")
    sys.stdout.flush()
`
	if err := os.WriteFile(script, []byte(py), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PROBE_COUNTER", counterFile)

	d := NewModelDiscoverer(ModelDiscovererOptions{
		ACPCommand:   script,
		TTL:          time.Minute,
		ProbeTimeout: 5 * time.Second,
	})

	ctx := context.Background()
	res1, err := d.Discover(ctx, "acp", false)
	if err != nil {
		t.Fatalf("discover acp failed: %v", err)
	}
	if res1.Cached {
		t.Fatalf("expected uncached on first call")
	}
	if res1.DefaultModel != "gemini-4-neon" || len(res1.Models) != 3 {
		t.Fatalf("unexpected acp models: %+v", res1)
	}
	if !res1.Models[0].IsDefault || len(res1.Models[0].Efforts) != 2 || res1.Models[0].DefaultEffort != "high" {
		t.Fatalf("unexpected efforts on gemini-4-neon: %+v", res1.Models[0])
	}
	if len(res1.Models[1].Efforts) != 1 || res1.Models[1].Efforts[0] != "high" {
		t.Fatalf("unexpected efforts on claude-opus-5-5: %+v", res1.Models[1])
	}
	if len(res1.Models[2].Efforts) != 0 {
		t.Fatalf("expected no efforts for orchestrator, got %+v", res1.Models[2])
	}

	// Second call hits cache
	res2, err := d.Discover(ctx, "acp", false)
	if err != nil {
		t.Fatalf("second discover failed: %v", err)
	}
	if !res2.Cached || len(res2.Models) != 3 {
		t.Fatalf("expected cached result, got %+v", res2)
	}

	// Force refresh re-runs probe
	res3, err := d.Discover(ctx, "acp", true)
	if err != nil {
		t.Fatalf("force refresh failed: %v", err)
	}
	if res3.Cached {
		t.Fatalf("expected uncached on force refresh")
	}

	b, err := os.ReadFile(counterFile)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != "1\n1\n" {
		t.Fatalf("expected exactly 2 probe invocations, got %q", string(b))
	}
}

func TestModelDiscovererCodexPaginationAndSingleFlight(t *testing.T) {
	dir := t.TempDir()
	counterFile := filepath.Join(dir, "codex-count.txt")
	script := filepath.Join(dir, "fake-codex.py")
	py := `#!/usr/bin/env python3
import json, os, sys, time

if len(sys.argv) < 2 or sys.argv[1] != "app-server":
    sys.exit(2)

with open(os.environ["CODEX_COUNTER"], "a") as f:
    f.write("1\n")

for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    req = json.loads(line)
    method = req.get("method")
    rid = req.get("id")
    if method == "initialize":
        sys.stdout.write(json.dumps({"id": rid, "result": {"userAgent": "fake"}}) + "\n")
    elif method == "initialized":
        continue
    elif method == "model/list":
        time.sleep(0.05)
        cursor = (req.get("params") or {}).get("cursor")
        if not cursor:
            sys.stdout.write(json.dumps({
                "id": rid,
                "result": {
                    "data": [
                        {"id": "gpt-6.3-astra", "displayName": "GPT-6.3-Astra", "hidden": False, "isDefault": True, "defaultReasoningEffort": "low", "supportedReasoningEfforts": [{"reasoningEffort": "low"}, {"reasoningEffort": "high"}]},
                        {"id": "hidden-model", "displayName": "Hidden", "hidden": True, "isDefault": False}
                    ],
                    "nextCursor": "page2"
                }
            }) + "\n")
        else:
            sys.stdout.write(json.dumps({
                "id": rid,
                "result": {
                    "data": [
                        {"id": "gpt-6.2-sol", "displayName": "GPT-6.2-Sol", "hidden": False, "isDefault": False}
                    ],
                    "nextCursor": None
                }
            }) + "\n")
    sys.stdout.flush()
`
	if err := os.WriteFile(script, []byte(py), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CODEX_COUNTER", counterFile)

	d := NewModelDiscoverer(ModelDiscovererOptions{
		CodexCommand: script,
		TTL:          time.Minute,
		ProbeTimeout: 5 * time.Second,
	})

	var wg sync.WaitGroup
	var errCount atomic.Int32
	results := make([]ModelListResult, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			res, err := d.Discover(context.Background(), "codex", false)
			if err != nil {
				errCount.Add(1)
				return
			}
			results[idx] = res
		}(i)
	}
	wg.Wait()

	if errCount.Load() != 0 {
		t.Fatalf("unexpected errors during single-flight discover: %d", errCount.Load())
	}
	for i, res := range results {
		if len(res.Models) != 2 || res.DefaultModel != "gpt-6.3-astra" || len(res.Models[0].Efforts) != 2 || res.DefaultEffort != "low" {
			t.Fatalf("result %d mismatch: %+v", i, res)
		}
		if res.Models[0].ID != "gpt-6.3-astra" || res.Models[1].ID != "gpt-6.2-sol" {
			t.Fatalf("result %d models order/content mismatch: %+v", i, res.Models)
		}
	}

	b, err := os.ReadFile(counterFile)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != "1\n" {
		t.Fatalf("expected single-flight to invoke codex once, got %q", string(b))
	}
}

func TestModelDiscovererMockAndUnknown(t *testing.T) {
	d := NewModelDiscoverer(ModelDiscovererOptions{})
	res, err := d.Discover(context.Background(), "mock", false)
	if err != nil {
		t.Fatalf("mock discover failed: %v", err)
	}
	if res.DefaultModel != "mock-default" || len(res.Models) != 1 || res.Models[0].ID != "mock-default" {
		t.Fatalf("unexpected mock models: %+v", res)
	}

	if _, err := d.Discover(context.Background(), "unknown", false); err == nil {
		t.Fatalf("expected error for unknown runtime")
	}
}

func TestModelDiscovererDevinOpenCodeClaudeAndAPIs(t *testing.T) {
	dir := t.TempDir()

	// 1a. Fake Devin ACP returning configOptions model + thought_level
	fakeDevinACP := filepath.Join(dir, "fake-devin-acp.py")
	pyDevin := `#!/usr/bin/env python3
import json, sys
for line in sys.stdin:
    req = json.loads(line.strip())
    m = req.get("method")
    if m == "initialize":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":req["id"],"result":{"protocolVersion":1}}) + "\n")
    elif m == "session/new":
        sys.stdout.write(json.dumps({
            "jsonrpc":"2.0","id":req["id"],
            "result":{
                "sessionId":"s1",
                "models": None,
                "configOptions":[
                    {"id":"model","category":"model","currentValue":"swe-2-high","options":[
                        {"value":"swe-2-high","name":"SWE-2 High"}
                    ]},
                    {"id":"thought_level","category":"thought_level","currentValue":"high","options":[
                        {"value":"low","name":"Low"},
                        {"value":"high","name":"High"}
                    ]}
                ]
            }
        }) + "\n")
    sys.stdout.flush()
`
	if err := os.WriteFile(fakeDevinACP, []byte(pyDevin), 0o755); err != nil {
		t.Fatal(err)
	}

	// 1b. Fake OpenCode ACP returning configOptions without thought_level
	fakeConfigACP := filepath.Join(dir, "fake-cfg-acp.py")
	pyACP := `#!/usr/bin/env python3
import json, sys
for line in sys.stdin:
    req = json.loads(line.strip())
    m = req.get("method")
    if m == "initialize":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":req["id"],"result":{"protocolVersion":1}}) + "\n")
    elif m == "session/new":
        sys.stdout.write(json.dumps({
            "jsonrpc":"2.0","id":req["id"],
            "result":{
                "sessionId":"s1",
                "models": None,
                "configOptions":[
                    {"id":"mode","category":"mode","currentValue":"build","options":[{"value":"build","name":"build"}]},
                    {"id":"model","category":"model","currentValue":"opencode/big-pickle","options":[
                        {"value":"opencode/big-pickle","name":"Big Pickle"},
                        {"value":"deepseek/deepseek-v4-pro","name":"DeepSeek V4 Pro"}
                    ]}
                ]
            }
        }) + "\n")
    sys.stdout.flush()
`
	if err := os.WriteFile(fakeConfigACP, []byte(pyACP), 0o755); err != nil {
		t.Fatal(err)
	}

	// 2. Fake Claude returning control_response models (with & without supportsEffort)
	fakeClaude := filepath.Join(dir, "fake-claude.py")
	pyClaude := `#!/usr/bin/env python3
import json, sys
for line in sys.stdin:
    req = json.loads(line.strip())
    if req.get("type") == "control_request":
        sys.stdout.write(json.dumps({
            "type":"control_response",
            "response":{
                "subtype":"success",
                "request_id":req["request_id"],
                "response":{
                    "models":[
                        {"value":"default","resolvedModel":"claude-opus-4-6[1m]","displayName":"Default","supportsEffort":True,"supportedEffortLevels":["low","high","max"]},
                        {"value":"opus","resolvedModel":"claude-opus-4-6","displayName":"claude-opus-4-6","supportsEffort":True,"supportedEffortLevels":["low","high","max"]},
                        {"value":"haiku","resolvedModel":"claude-haiku-4-5","displayName":"claude-haiku-4-5"}
                    ]
                }
            }
        }) + "\n")
        sys.stdout.flush()
`
	if err := os.WriteFile(fakeClaude, []byte(pyClaude), 0o755); err != nil {
		t.Fatal(err)
	}

	// 3. Fake HTTP API server for OpenAI, Anthropic, Gemini /models
	apiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/models":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{"id": "gpt-4o"}, {"id": "o3-mini"}}})
		case "/v1/models":
			_ = json.NewEncoder(w).Encode(map[string]any{"data": []map[string]any{{"id": "claude-sonnet-4-20250514", "display_name": "Claude Sonnet 4"}}})
		case "/v1beta/models":
			_ = json.NewEncoder(w).Encode(map[string]any{"models": []map[string]any{
				{"name": "models/gemini-2.5-pro", "displayName": "Gemini 2.5 Pro", "supportedGenerationMethods": []string{"generateContent"}},
				{"name": "models/embedding-001", "displayName": "Embedding", "supportedGenerationMethods": []string{"embedContent"}},
			}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer apiSrv.Close()

	d := NewModelDiscoverer(ModelDiscovererOptions{
		DevinCommand:    fakeDevinACP,
		OpenCodeCommand: fakeConfigACP,
		ClaudeCommand:   fakeClaude,
		ProviderConfigFn: func(_ context.Context, _ string) ProviderConfig {
			return ProviderConfig{APIKey: "test-key", BaseURL: apiSrv.URL}
		},
		TTL:          time.Minute,
		ProbeTimeout: 5 * time.Second,
	})

	ctx := context.Background()
	devRes, err := d.Discover(ctx, "devin", false)
	if err != nil || len(devRes.Models) != 1 || devRes.DefaultModel != "swe-2-high" || len(devRes.Models[0].Efforts) != 2 || devRes.DefaultEffort != "high" {
		t.Fatalf("devin discover mismatch: err=%v res=%+v", err, devRes)
	}

	ocRes, err := d.Discover(ctx, "opencode", false)
	if err != nil || len(ocRes.Models) != 2 || ocRes.DefaultModel != "opencode/big-pickle" || len(ocRes.Models[0].Efforts) != 0 {
		t.Fatalf("opencode discover mismatch: err=%v res=%+v", err, ocRes)
	}

	clRes, err := d.Discover(ctx, "claude", false)
	if err != nil || clRes.DefaultModel != "claude-opus-4-6[1m]" || len(clRes.Models) != 2 || len(clRes.Models[0].Efforts) != 3 || len(clRes.Models[1].Efforts) != 0 {
		t.Fatalf("claude discover mismatch: err=%v res=%+v", err, clRes)
	}

	oaiRes, err := d.Discover(ctx, "openai", false)
	if err != nil || len(oaiRes.Models) != 2 || oaiRes.Models[0].ID != "gpt-4o" {
		t.Fatalf("openai discover mismatch: err=%v res=%+v", err, oaiRes)
	}

	antRes, err := d.Discover(ctx, "anthropic", false)
	if err != nil || len(antRes.Models) != 1 || antRes.Models[0].Name != "Claude Sonnet 4" {
		t.Fatalf("anthropic discover mismatch: err=%v res=%+v", err, antRes)
	}

	gemRes, err := d.Discover(ctx, "gemini", false)
	if err != nil || len(gemRes.Models) != 1 || gemRes.Models[0].ID != "gemini-2.5-pro" {
		t.Fatalf("gemini discover mismatch: err=%v res=%+v", err, gemRes)
	}
}

func TestModelDiscovererKimiThinkingConfig(t *testing.T) {
	dir := t.TempDir()
	fakeKimi := filepath.Join(dir, "fake-kimi-acp.py")
	py := `#!/usr/bin/env python3
import json, sys
for line in sys.stdin:
    req = json.loads(line.strip())
    m = req.get("method")
    if m == "initialize":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":req["id"],"result":{"protocolVersion":1}}) + "\n")
    elif m == "session/new":
        sys.stdout.write(json.dumps({
            "jsonrpc":"2.0","id":req["id"],
            "result":{
                "sessionId":"k1",
                "configOptions":[
                    {"id":"model","category":"model","currentValue":"kimi-k2","options":[
                        {"value":"kimi-k2","name":"Kimi K2"},
                        {"value":"kimi-k2-thinking","name":"Kimi K2 Thinking"}
                    ]},
                    {"id":"thinking","category":"thinking","currentValue":"high","options":[
                        {"value":"low","name":"Low"},
                        {"value":"high","name":"High"}
                    ]},
                    {"id":"mode","category":"mode","currentValue":"default","options":[
                        {"value":"default","name":"Default"}
                    ]}
                ]
            }
        }) + "\n")
    sys.stdout.flush()
`
	if err := os.WriteFile(fakeKimi, []byte(py), 0o755); err != nil {
		t.Fatal(err)
	}

	d := NewModelDiscoverer(ModelDiscovererOptions{
		KimiCommand:  fakeKimi,
		TTL:          time.Minute,
		ProbeTimeout: 5 * time.Second,
	})
	res, err := d.Discover(context.Background(), "kimi", true)
	if err != nil {
		t.Fatalf("discover kimi: %v", err)
	}
	if res.DefaultModel != "kimi-k2" || len(res.Models) != 2 {
		t.Fatalf("unexpected kimi models: %+v", res)
	}
	if len(res.Models[0].Efforts) != 2 || res.Models[0].Efforts[0] != "low" || res.Models[0].DefaultEffort != "high" {
		t.Fatalf("expected thinking efforts on kimi-k2: %+v", res.Models[0])
	}
}
