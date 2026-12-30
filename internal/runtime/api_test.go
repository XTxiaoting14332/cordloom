package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"cordloom/internal/store"
)

func TestAPIRuntimeOpenAIToolLoopAndPlanReadOnly(t *testing.T) {
	ws := t.TempDir()
	var turnCount atomic.Int32

	var seenOpenAIEffort string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			http.NotFound(w, r)
			return
		}
		if r.Header.Get("Authorization") != "Bearer sk-test" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"message":"invalid_api_key"}}`))
			return
		}
		reqBytes, _ := io.ReadAll(r.Body)
		var reqObj map[string]any
		_ = json.Unmarshal(reqBytes, &reqObj)
		if eff, _ := reqObj["reasoning_effort"].(string); eff != "" {
			seenOpenAIEffort = eff
		}
		n := turnCount.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"message": map[string]any{
						"role": "assistant",
						"tool_calls": []map[string]any{{
							"id":   "tc_1",
							"type": "function",
							"function": map[string]any{
								"name":      "write_file",
								"arguments": `{"path":"hello.txt","content":"from-openai"}`,
							},
						}},
					},
				}},
			})
			return
		}
		if n == 2 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"message": map[string]any{
						"role": "assistant",
						"tool_calls": []map[string]any{{
							"id":   "tc_2",
							"type": "function",
							"function": map[string]any{
								"name":      "run_command",
								"arguments": `{"command":"cat hello.txt"}`,
							},
						}},
					},
				}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"message": map[string]any{
					"role":    "assistant",
					"content": "wrote hello.txt",
				},
			}},
			"usage": map[string]any{"total_tokens": 42},
		})
	}))
	defer srv.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "sk-test", BaseURL: srv.URL}
		},
	})
	th := store.Thread{ID: "th-oai", WorkspacePath: ws}
	ag := store.Agent{ID: "oai", Name: "OAI", Runtime: "openai", Mode: "accept-edits", Model: "gpt-4o", Effort: "high"}
	sid, err := rt.EnsureSession(context.Background(), ag, th, "system instructions")
	if err != nil {
		t.Fatal(err)
	}
	var toolCount int
	var usageSeen string
	out, err := rt.RunTurn(context.Background(), sid, "write hello.txt", func(ev Event) {
		if ev.Kind == "tool" {
			toolCount++
		} else if ev.Kind == "usage" {
			usageSeen = ev.Text
		}
	})
	if err != nil {
		t.Fatalf("openai RunTurn failed: %v", err)
	}
	if out != "wrote hello.txt" || toolCount != 2 || !strings.Contains(usageSeen, "42") || seenOpenAIEffort != "high" {
		t.Fatalf("unexpected openai result: out=%q tools=%d usage=%q effort=%q", out, toolCount, usageSeen, seenOpenAIEffort)
	}
	data, err := os.ReadFile(filepath.Join(ws, "hello.txt"))
	if err != nil || string(data) != "from-openai" {
		t.Fatalf("expected file written in workspace, got err=%v data=%q", err, string(data))
	}

	// Plan mode must reject write_file even if executed directly
	msg, isErr := rt.execTool(context.Background(), store.Agent{Mode: "plan"}, th, apiToolCall{
		Name:     "write_file",
		ArgsJSON: `{"path":"blocked.txt","content":"no"}`,
	}, nil)
	if !isErr || !strings.Contains(msg, "只读") {
		t.Fatalf("expected plan mode write rejection, got isErr=%v msg=%q", isErr, msg)
	}

	// 401 maps to ErrAuthRequired
	rtBad := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "bad", BaseURL: srv.URL}
		},
	})
	sidBad, _ := rtBad.EnsureSession(context.Background(), ag, th, "")
	if _, err := rtBad.RunTurn(context.Background(), sidBad, "hi", nil); !errors.Is(err, ErrAuthRequired) {
		t.Fatalf("expected ErrAuthRequired on 401, got %v", err)
	}
}

func TestAPIRuntimeAnthropicAndGemini(t *testing.T) {
	ws := t.TempDir()
	if err := os.WriteFile(filepath.Join(ws, "note.txt"), []byte("line1\nline2\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Anthropic mock
	var antTurn atomic.Int32
	var seenAntThinking string
	antSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" || r.Header.Get("x-api-key") != "ant-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		reqBytes, _ := io.ReadAll(r.Body)
		if strings.Contains(string(reqBytes), `"budget_tokens":16384`) {
			seenAntThinking = "16384"
		}
		w.Header().Set("Content-Type", "application/json")
		if antTurn.Add(1) == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"content": []map[string]any{{
					"type":  "tool_use",
					"id":    "tu_1",
					"name":  "read_file",
					"input": map[string]any{"path": "note.txt"},
				}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"content": []map[string]any{{"type": "text", "text": "ant done"}},
			"usage":   map[string]any{"input_tokens": 5, "output_tokens": 3},
		})
	}))
	defer antSrv.Close()

	antRT := NewAPIRuntime(APIRuntimeOptions{
		Provider: "anthropic",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "ant-key", BaseURL: antSrv.URL}
		},
	})
	sidA, _ := antRT.EnsureSession(context.Background(), store.Agent{Mode: "plan", Effort: "high"}, store.Thread{ID: "t1", WorkspacePath: ws}, "sys")
	outA, err := antRT.RunTurn(context.Background(), sidA, "read note", nil)
	if err != nil || outA != "ant done" || seenAntThinking != "16384" {
		t.Fatalf("anthropic RunTurn failed: out=%q thinking=%q err=%v", outA, seenAntThinking, err)
	}

	// Gemini mock
	var gemTurn atomic.Int32
	var seenGemLevel string
	gemSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/v1beta/models/") || r.Header.Get("x-goog-api-key") != "gem-key" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		reqBytes, _ := io.ReadAll(r.Body)
		if strings.Contains(string(reqBytes), `"thinkingLevel":"HIGH"`) {
			seenGemLevel = "HIGH"
		}
		w.Header().Set("Content-Type", "application/json")
		if gemTurn.Add(1) == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"candidates": []map[string]any{{
					"content": map[string]any{
						"parts": []map[string]any{{
							"functionCall": map[string]any{
								"name": "list_dir",
								"args": map[string]any{"path": "."},
							},
						}},
					},
				}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"candidates": []map[string]any{{
				"content": map[string]any{
					"parts": []map[string]any{{"text": "gem done"}},
				},
			}},
			"usageMetadata": map[string]any{"totalTokenCount": 9},
		})
	}))
	defer gemSrv.Close()

	gemRT := NewAPIRuntime(APIRuntimeOptions{
		Provider: "gemini",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "gem-key", BaseURL: gemSrv.URL}
		},
	})
	sidG, _ := gemRT.EnsureSession(context.Background(), store.Agent{Mode: "plan", Effort: "high"}, store.Thread{ID: "t2", WorkspacePath: ws}, "sys")
	outG, err := gemRT.RunTurn(context.Background(), sidG, "list dir", nil)
	if err != nil || outG != "gem done" || seenGemLevel != "HIGH" {
		t.Fatalf("gemini RunTurn failed: out=%q level=%q err=%v", outG, seenGemLevel, err)
	}
}

func TestAPIRuntimePerAgentCredentials(t *testing.T) {
	ws := t.TempDir()
	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer sk-agent-1" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": "from-endpoint-1"}}},
		})
	}))
	defer srv1.Close()

	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer sk-agent-2" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": "from-endpoint-2"}}},
		})
	}))
	defer srv2.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{Provider: "openai"})
	th := store.Thread{ID: "th-multi", WorkspacePath: ws}

	ag1 := store.Agent{ID: "oai-1", Name: "OAI1", Runtime: "openai", Mode: "plan", APIBaseURL: srv1.URL, APIKey: "sk-agent-1"}
	ag2 := store.Agent{ID: "oai-2", Name: "OAI2", Runtime: "openai", Mode: "plan", APIBaseURL: srv2.URL, APIKey: "sk-agent-2"}

	s1, _ := rt.EnsureSession(context.Background(), ag1, th, "")
	s2, _ := rt.EnsureSession(context.Background(), ag2, th, "")

	o1, err := rt.RunTurn(context.Background(), s1, "hi", nil)
	if err != nil || o1 != "from-endpoint-1" {
		t.Fatalf("agent 1 expected from-endpoint-1, got %q err=%v", o1, err)
	}
	o2, err := rt.RunTurn(context.Background(), s2, "hi", nil)
	if err != nil || o2 != "from-endpoint-2" {
		t.Fatalf("agent 2 expected from-endpoint-2, got %q err=%v", o2, err)
	}
}

// TestAPIRuntimeRunCommandBypass covers the API runtime's high-risk shell
// path: thread bypass must approve writable-role commands without reaching
// the approval coordinator, must not override plan-mode denies, and must
// keep prompting once bypass is switched back off mid-turn.
func TestAPIRuntimeRunCommandBypass(t *testing.T) {
	ws := t.TempDir()
	rt := NewAPIRuntime(APIRuntimeOptions{Provider: "openai"}) // no Coordinator: any approval attempt fails fast
	th := store.Thread{ID: "th-bp", WorkspacePath: ws}
	agent := store.Agent{ID: "a1", Mode: "accept-edits"}

	victim := filepath.Join(ws, "victim.txt")
	if err := os.WriteFile(victim, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	bypass := false
	ctx := WithTurnMeta(context.Background(), TurnMeta{
		RunID:    "run-bp",
		IsBypass: func() bool { return bypass },
		ThreadID: "th-bp",
	})
	runCmd := func() (string, bool) {
		return rt.execTool(ctx, agent, th, apiToolCall{
			Name:     "run_command",
			ArgsJSON: `{"command":"rm -f victim.txt"}`,
		}, nil)
	}

	// Bypass off + no approval channel → the High decision must still try
	// to reach a coordinator and fail closed.
	msg, isErr := runCmd()
	if !isErr || !strings.Contains(msg, "无法发起审批") {
		t.Fatalf("expected approval-required failure without bypass, got isErr=%v msg=%q", isErr, msg)
	}
	if _, err := os.Stat(victim); err != nil {
		t.Fatalf("command must not run without approval: %v", err)
	}

	// Bypass on mid-turn (live IsBypass) → executes without any coordinator.
	bypass = true
	msg, isErr = runCmd()
	if isErr {
		t.Fatalf("expected bypassed command to succeed, got %q", msg)
	}
	if _, err := os.Stat(victim); !os.IsNotExist(err) {
		t.Fatalf("expected victim.txt deleted under bypass, stat err=%v", err)
	}

	// Bypass off again → approval required once more (restored, not latched).
	bypass = false
	if err := os.WriteFile(victim, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	msg, isErr = runCmd()
	if !isErr || !strings.Contains(msg, "无法发起审批") {
		t.Fatalf("expected approval restored after bypass off, got isErr=%v msg=%q", isErr, msg)
	}

	// Plan mode is never bypassed: Classify denies the delete outright.
	bypass = true
	msg, isErr = rt.execTool(ctx, store.Agent{ID: "p1", Mode: "plan"}, th, apiToolCall{
		Name:     "run_command",
		ArgsJSON: `{"command":"rm -f victim.txt"}`,
	}, nil)
	if !isErr || !strings.Contains(msg, "只读") {
		t.Fatalf("expected plan-mode deny despite bypass, got isErr=%v msg=%q", isErr, msg)
	}
	if _, err := os.Stat(victim); err != nil {
		t.Fatalf("plan mode must not delete under bypass: %v", err)
	}
}

func TestAPIRuntimePreCancelReturnsStopProof(t *testing.T) {
	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "sk-test", BaseURL: "http://127.0.0.1:1"}
		},
	})
	th := store.Thread{ID: "th-pre", WorkspacePath: t.TempDir()}
	sid, err := rt.EnsureSession(context.Background(), store.Agent{ID: "a1"}, th, "")
	if err != nil {
		t.Fatal(err)
	}

	// A context already done before any model call means the prompt
	// provably never reached the agent — the never-started proof.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = rt.RunTurn(ctx, sid, "hi", nil)
	if !errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("expected never-started proof, got %v", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("proof must stay in the canceled class, got %v", err)
	}
	if errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("never-started turn must not be outcome_unknown: %v", err)
	}
}

func TestAPIRuntimeInFlightCancelIsNotProof(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer func() {
		close(release)
		srv.Close()
	}()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "sk-test", BaseURL: srv.URL}
		},
	})
	th := store.Thread{ID: "th-inflight", WorkspacePath: t.TempDir()}
	sid, err := rt.EnsureSession(context.Background(), store.Agent{ID: "a1"}, th, "")
	if err != nil {
		t.Fatal(err)
	}

	// The model request is genuinely in flight when the context dies:
	// the provider may have received the prompt, so the outcome is
	// ambiguous and the plain context error must NOT become proof.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := rt.RunTurn(ctx, sid, "hi", nil)
		done <- err
	}()
	<-entered
	cancel()
	err = <-done
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("in-flight cancel must not produce proof: %v", err)
	}
	if errors.Is(err, ErrOutcomeUnknown) {
		t.Fatalf("unexpected outcome_unknown: %v", err)
	}
}

func TestAPIRuntimeCancelAfterToolRoundIsNotProof(t *testing.T) {
	ws := t.TempDir()
	if err := os.WriteFile(filepath.Join(ws, "note.txt"), []byte("data"), 0o644); err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if calls.Add(1) == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{
					"message": map[string]any{
						"role": "assistant",
						"tool_calls": []map[string]any{{
							"id":   "tc_1",
							"type": "function",
							"function": map[string]any{
								"name":      "read_file",
								"arguments": `{"path":"note.txt"}`,
							},
						}},
					},
				}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"role": "assistant", "content": "done"}}},
		})
	}))
	defer srv.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "sk-test", BaseURL: srv.URL}
		},
	})
	th := store.Thread{ID: "th-round", WorkspacePath: ws}
	sid, err := rt.EnsureSession(context.Background(), store.Agent{ID: "a1", Mode: "plan"}, th, "")
	if err != nil {
		t.Fatal(err)
	}

	// Cancelling from the tool event lands the turn context dead before
	// the next model round — but tools already ran, so the outcome is
	// ambiguous and stays a plain context error.
	_, err = rt.RunTurn(context.Background(), sid, "read note", func(ev Event) {
		if ev.Kind == "tool" {
			_ = rt.Cancel(sid)
		}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if errors.Is(err, ErrTurnStoppedByCancel) {
		t.Fatalf("cancel after a tool round must not produce proof: %v", err)
	}
}

func TestAPIRuntimeConfirmedModel(t *testing.T) {
	rt := NewAPIRuntime(APIRuntimeOptions{Provider: "openai"})
	th := store.Thread{ID: "th-model", WorkspacePath: t.TempDir()}
	ctx := context.Background()

	sidConfigured, err := rt.EnsureSession(ctx, store.Agent{Model: "gpt-4o-mini"}, th, "")
	if err != nil {
		t.Fatal(err)
	}
	if got := rt.ConfirmedModel(sidConfigured); got != "gpt-4o-mini" {
		t.Fatalf("expected configured model, got %q", got)
	}

	sidDefault, err := rt.EnsureSession(ctx, store.Agent{}, th, "")
	if err != nil {
		t.Fatal(err)
	}
	if got := rt.ConfirmedModel(sidDefault); got != "gpt-4o" {
		t.Fatalf("expected provider default model, got %q", got)
	}

	sidPlaceholder, err := rt.EnsureSession(ctx, store.Agent{Model: "DEFAULT"}, th, "")
	if err != nil {
		t.Fatal(err)
	}
	if got := rt.ConfirmedModel(sidPlaceholder); got != "gpt-4o" {
		t.Fatalf("expected placeholder model to resolve to provider default, got %q", got)
	}

	if got := rt.ConfirmedModel("missing-session"); got != "" {
		t.Fatalf("expected empty for unknown session, got %q", got)
	}
}
