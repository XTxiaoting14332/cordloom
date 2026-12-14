package webui

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// fakeKimiACPForModels is an executable ACP stub returning kimi-style
// configOptions (model + thinking + mode) for model discovery probes.
const fakeKimiACPForModels = `#!/usr/bin/env python3
import json, sys
for line in sys.stdin:
    req = json.loads(line.strip())
    m = req.get("method")
    if m == "initialize":
        sys.stdout.write(json.dumps({"jsonrpc":"2.0","id":req["id"],"result":{"protocolVersion":1}}) + "\n")
    elif m == "session/new":
        sys.stdout.write(json.dumps({
            "jsonrpc":"2.0","id":req["id"],
            "result":{"sessionId":"ks1","configOptions":[
                {"type":"select","id":"model","category":"model","currentValue":"kimi-code/kimi-for-coding","options":[
                    {"value":"kimi-code/kimi-for-coding","name":"Kimi For Coding"},
                    {"value":"opencode/big-pickle","name":"Big Pickle"}]},
                {"type":"select","id":"thinking","category":"thought_level","currentValue":"high","options":[
                    {"value":"low"},{"value":"high"},{"value":"max"}]},
                {"type":"select","id":"mode","category":"mode","currentValue":"default","options":[
                    {"value":"default"},{"value":"plan"},{"value":"auto"},{"value":"yolo"}]}
            ]}
        }) + "\n")
    sys.stdout.flush()
`

// fakePiForModels is an executable JSONL stub for `pi --mode rpc` probes.
const fakePiForModels = `#!/usr/bin/env python3
import json, sys, os
for line in sys.stdin:
    line = line.strip()
    if not line:
        continue
    msg = json.loads(line)
    rid = msg.get("id")
    t = msg.get("type")
    if t == "get_state":
        sys.stdout.write(json.dumps({"type":"response","id":rid,"command":t,"success":True,
            "data":{"sessionFile":os.path.join(os.getcwd(),"s.jsonl"),"sessionId":"psid",
                    "thinkingLevel":"high","isStreaming":False,
                    "model":{"id":"m1","provider":"prov","reasoning":True}}}) + "\n")
    elif t == "get_available_models":
        sys.stdout.write(json.dumps({"type":"response","id":rid,"command":t,"success":True,
            "data":{"models":[
                {"id":"m1","name":"Model One","provider":"prov","reasoning":True},
                {"id":"m2","name":"Model Two","provider":"prov2","reasoning":False},
                {"id":"img","name":"Img","provider":"prov","type":"image"}]}}) + "\n")
    sys.stdout.flush()
`

func writeExecStub(t *testing.T, dir, name, content string) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestWebUIKimiPiRuntimesAgentsAndModels(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	srv := NewServer("127.0.0.1:0", "", dir, st, nil, approval.NewCoordinator(st, nil), nil)
	h := srv.Handler()

	get := func(path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec
	}

	// 1. /api/runtimes exposes kimi & pi with mode_hint and availability flags.
	rtRec := get("/api/runtimes")
	if rtRec.Code != http.StatusOK {
		t.Fatalf("runtimes: %d %s", rtRec.Code, rtRec.Body.String())
	}
	var rtList []map[string]any
	if err := json.Unmarshal(rtRec.Body.Bytes(), &rtList); err != nil {
		t.Fatal(err)
	}
	byID := map[string]map[string]any{}
	for _, r := range rtList {
		if id, ok := r["id"].(string); ok {
			byID[id] = r
		}
	}
	for _, id := range []string{"kimi", "pi"} {
		r, ok := byID[id]
		if !ok {
			t.Fatalf("runtime %s missing in %s", id, rtRec.Body.String())
		}
		if mh, _ := r["mode_hint"].(string); strings.TrimSpace(mh) == "" {
			t.Fatalf("runtime %s missing mode_hint: %v", id, r)
		}
		if _, hasAvail := r["available"]; !hasAvail {
			t.Fatalf("runtime %s missing available flag: %v", id, r)
		}
	}

	// 2. Agent create + edit across kimi and pi runtimes.
	postAgent := func(body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/agents",
			bytes.NewBufferString(body)))
		return rec
	}
	putAgent := func(id, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/api/agents/"+id,
			bytes.NewBufferString(body)))
		return rec
	}

	c1 := postAgent(`{"id":"ag-kimi","name":"KimiBot","runtime":"kimi","mode":"plan","role_prompt":"r","enabled":true}`)
	if c1.Code != http.StatusCreated {
		t.Fatalf("create kimi agent: %d %s", c1.Code, c1.Body.String())
	}
	c2 := postAgent(`{"id":"ag-pi","name":"PiBot","runtime":"pi","mode":"accept-edits","role_prompt":"r","enabled":true}`)
	if c2.Code != http.StatusCreated {
		t.Fatalf("create pi agent: %d %s", c2.Code, c2.Body.String())
	}
	u1 := putAgent("ag-kimi", `{"name":"KimiBot","runtime":"kimi","mode":"auto","role_prompt":"r2","enabled":true}`)
	if u1.Code != http.StatusOK {
		t.Fatalf("update kimi agent: %d %s", u1.Code, u1.Body.String())
	}
	u2 := putAgent("ag-pi", `{"name":"PiBot","runtime":"pi","mode":"plan","role_prompt":"r2","enabled":true}`)
	if u2.Code != http.StatusOK {
		t.Fatalf("update pi agent: %d %s", u2.Code, u2.Body.String())
	}
	if ag, err := st.GetAgent(t.Context(), "ag-kimi"); err != nil || ag.Mode != "auto" || ag.Runtime != "kimi" {
		t.Fatalf("kimi agent not persisted: %+v err=%v", ag, err)
	}
	if ag, err := st.GetAgent(t.Context(), "ag-pi"); err != nil || ag.Mode != "plan" || ag.Runtime != "pi" {
		t.Fatalf("pi agent not persisted: %+v err=%v", ag, err)
	}

	// 3. Model probes report missing CLI errors for kimi/pi.
	srv.SetModelDiscoverer(runtime.NewModelDiscoverer(runtime.ModelDiscovererOptions{
		KimiCommand: "definitely-not-kimi-xyz",
		PiCommand:   "definitely-not-pi-xyz",
		TTL:         time.Minute,
	}))
	for _, id := range []string{"kimi", "pi"} {
		rec := get("/api/runtimes/" + id + "/models")
		if rec.Code != http.StatusOK {
			t.Fatalf("%s models: %d %s", id, rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "not found") {
			t.Fatalf("%s models should report missing CLI, got %s", id, rec.Body.String())
		}
	}

	// 4. With stub CLIs on PATH-equivalent paths, probes return models.
	kimiStub := writeExecStub(t, dir, "fake-kimi-acp", fakeKimiACPForModels)
	piStub := writeExecStub(t, dir, "fake-pi", fakePiForModels)
	srv.SetModelDiscoverer(runtime.NewModelDiscoverer(runtime.ModelDiscovererOptions{
		KimiCommand:  kimiStub,
		KimiArgs:     []string{"acp"},
		PiCommand:    piStub,
		PiArgs:       []string{"--mode", "rpc"},
		TTL:          time.Minute,
		ProbeTimeout: 10 * time.Second,
	}))

	kRec := get("/api/runtimes/kimi/models")
	if kRec.Code != http.StatusOK ||
		!strings.Contains(kRec.Body.String(), "kimi-code/kimi-for-coding") ||
		!strings.Contains(kRec.Body.String(), `"max"`) {
		t.Fatalf("kimi models probe: %d %s", kRec.Code, kRec.Body.String())
	}
	pRec := get("/api/runtimes/pi/models")
	if pRec.Code != http.StatusOK ||
		!strings.Contains(pRec.Body.String(), "prov/m1") ||
		strings.Contains(pRec.Body.String(), "prov/img") {
		t.Fatalf("pi models probe: %d %s", pRec.Code, pRec.Body.String())
	}
}
