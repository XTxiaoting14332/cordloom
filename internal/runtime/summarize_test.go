package runtime

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestAPIRuntimeSummarizeOpenAI(t *testing.T) {
	var seenModel, seenAuth string
	var sawTools bool
	var sawSystem, sawInput bool
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chat/completions" {
			http.NotFound(w, r)
			return
		}
		seenAuth = r.Header.Get("Authorization")
		reqBytes, _ := io.ReadAll(r.Body)
		var reqObj map[string]any
		_ = json.Unmarshal(reqBytes, &reqObj)
		seenModel, _ = reqObj["model"].(string)
		if _, ok := reqObj["tools"]; ok {
			sawTools = true
		}
		msgs, _ := reqObj["messages"].([]any)
		for _, m := range msgs {
			mm, _ := m.(map[string]any)
			if mm["role"] == "system" {
				if c, _ := mm["content"].(string); strings.Contains(c, "摘要") {
					sawSystem = true
				}
			}
			if mm["role"] == "user" {
				if c, _ := mm["content"].(string); strings.Contains(c, "历史对话") {
					sawInput = true
				}
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{
				"message": map[string]any{"role": "assistant", "content": "  摘要：完成A，待办B  "},
			}},
		})
	}))
	defer srv.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "sk-sum", BaseURL: srv.URL}
		},
	})
	out, err := rt.Summarize(context.Background(), "gpt-4o-mini", "历史对话：用户要求实现X", 100)
	if err != nil {
		t.Fatalf("Summarize failed: %v", err)
	}
	if out != "摘要：完成A，待办B" {
		t.Fatalf("unexpected summary %q", out)
	}
	if seenModel != "gpt-4o-mini" || seenAuth != "Bearer sk-sum" {
		t.Fatalf("model=%q auth=%q", seenModel, seenAuth)
	}
	if sawTools || !sawSystem || !sawInput {
		t.Fatalf("tools=%v system=%v input=%v", sawTools, sawSystem, sawInput)
	}
}

func TestAPIRuntimeSummarizeAnthropic(t *testing.T) {
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/messages" || r.Header.Get("x-api-key") != "ant-key" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		reqBytes, _ := io.ReadAll(r.Body)
		var reqObj map[string]any
		_ = json.Unmarshal(reqBytes, &reqObj)
		if reqObj["model"] != "claude-haiku" {
			t.Errorf("unexpected model %v", reqObj["model"])
		}
		if _, ok := reqObj["tools"]; ok {
			t.Errorf("tools must not be sent")
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"content": []map[string]any{{"type": "text", "text": "ant 摘要"}},
		})
	}))
	defer srv.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "anthropic",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "ant-key", BaseURL: srv.URL}
		},
	})
	out, err := rt.Summarize(context.Background(), "claude-haiku", "历史资料", 0)
	if err != nil || out != "ant 摘要" {
		t.Fatalf("out=%q err=%v", out, err)
	}
}

func TestAPIRuntimeSummarizeGemini(t *testing.T) {
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/v1beta/models/gemini-2.5-flash:generateContent") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Header.Get("x-goog-api-key") != "gem-key" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"candidates": []map[string]any{{
				"content": map[string]any{"parts": []map[string]any{{"text": "gem 摘要"}}},
			}},
		})
	}))
	defer srv.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "gemini",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "gem-key", BaseURL: srv.URL}
		},
	})
	out, err := rt.Summarize(context.Background(), "gemini-2.5-flash", "历史资料", 100)
	if err != nil || out != "gem 摘要" {
		t.Fatalf("out=%q err=%v", out, err)
	}
}

func TestAPIRuntimeSummarizeDefaultModel(t *testing.T) {
	var gotModel string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqBytes, _ := io.ReadAll(r.Body)
		var reqObj map[string]any
		_ = json.Unmarshal(reqBytes, &reqObj)
		gotModel, _ = reqObj["model"].(string)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"content": "ok"}}},
		})
	}))
	defer srv.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "k", BaseURL: srv.URL}
		},
	})
	if _, err := rt.Summarize(context.Background(), "", "资料", 100); err != nil {
		t.Fatal(err)
	}
	if gotModel != defaultProviderModel("openai") {
		t.Fatalf("expected default model %q, got %q", defaultProviderModel("openai"), gotModel)
	}
}

func TestAPIRuntimeSummarizeRuneLimit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{
				"content": strings.Repeat("汉", 50) + strings.Repeat("a", 50),
			}}},
		})
	}))
	defer srv.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "k", BaseURL: srv.URL}
		},
	})
	out, err := rt.Summarize(context.Background(), "m", "资料", 20)
	if err != nil {
		t.Fatal(err)
	}
	if utf8.RuneCountInString(out) > 20 {
		t.Fatalf("summary exceeds rune limit: %d runes", utf8.RuneCountInString(out))
	}
	if !strings.HasSuffix(out, "…") {
		t.Fatalf("expected ellipsis marker, got %q", out)
	}
	// Verify no split UTF-8 sequences.
	if !utf8.ValidString(out) {
		t.Fatal("invalid utf8 in truncated summary")
	}
}

func TestAPIRuntimeSummarizeErrors(t *testing.T) {
	newRT := func(handler http.HandlerFunc) *APIRuntime {
		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)
		return NewAPIRuntime(APIRuntimeOptions{
			Provider: "openai",
			ConfigFn: func(context.Context, string) ProviderConfig {
				return ProviderConfig{APIKey: "k", BaseURL: srv.URL}
			},
		})
	}

	t.Run("empty input", func(t *testing.T) {
		rt := newRT(func(w http.ResponseWriter, r *http.Request) {
			t.Error("server must not be called")
		})
		if _, err := rt.Summarize(context.Background(), "m", "   ", 100); err == nil {
			t.Fatal("expected error for empty input")
		}
	})

	t.Run("no credentials", func(t *testing.T) {
		t.Setenv("OPENAI_API_KEY", "")
		t.Setenv("OPENAI_BASE_URL", "")
		rt := NewAPIRuntime(APIRuntimeOptions{Provider: "openai"})
		if _, err := rt.Summarize(context.Background(), "m", "资料", 100); err == nil {
			t.Fatal("expected error for missing credentials")
		}
	})

	t.Run("empty response", func(t *testing.T) {
		rt := newRT(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{"content": "   "}}},
			})
		})
		if _, err := rt.Summarize(context.Background(), "m", "资料", 100); err == nil {
			t.Fatal("expected error for empty response")
		}
	})

	t.Run("tool call rejected", func(t *testing.T) {
		rt := newRT(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{
					"tool_calls": []map[string]any{{
						"id": "c1", "type": "function",
						"function": map[string]any{"name": "run_command", "arguments": "{}"},
					}},
				}}},
			})
		})
		if _, err := rt.Summarize(context.Background(), "m", "资料", 100); err == nil {
			t.Fatal("expected error when model requests a tool")
		}
	})

	t.Run("http error", func(t *testing.T) {
		rt := newRT(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":{"message":"boom"}}`))
		})
		if _, err := rt.Summarize(context.Background(), "m", "资料", 100); err == nil {
			t.Fatal("expected error on HTTP 500")
		}
	})

	t.Run("canceled context", func(t *testing.T) {
		rt := newRT(func(w http.ResponseWriter, r *http.Request) {
			<-r.Context().Done()
		})
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := rt.Summarize(ctx, "m", "资料", 100); err == nil {
			t.Fatal("expected error on canceled context")
		}
	})
}

func TestAPIRuntimeSummarizeRejectsOversizedInput(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{"content": "ok"}}},
		})
	}))
	defer srv.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "k", BaseURL: srv.URL}
		},
	})
	oversize := strings.Repeat("汉", SummarizeMaxInputRunes+1)
	if _, err := rt.Summarize(context.Background(), "m", oversize, 100); err == nil {
		t.Fatal("expected error for oversized input instead of silent truncation")
	}
	if called {
		t.Fatal("provider must not be called with oversized input")
	}
	if got := rt.SummarizeInputBudget(); got != SummarizeMaxInputRunes {
		t.Fatalf("SummarizeInputBudget=%d want %d", got, SummarizeMaxInputRunes)
	}
}
