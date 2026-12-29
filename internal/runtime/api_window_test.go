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
	"sync/atomic"
	"testing"
	"unicode/utf8"

	"cordloom/internal/store"
)

func apiHistoryChars(msgs []apiMsg) int {
	total := 0
	for _, m := range msgs {
		total += apiMsgChars(m)
	}
	return total
}

// checkAPIHistoryInvariant verifies the properties every provider requires:
// history opens with a user message, no consecutive user prompts, every
// assistant tool call is answered by tool results carrying the same call IDs,
// and no tool result is orphaned from its assistant tool calls.
func checkAPIHistoryInvariant(t *testing.T, msgs []apiMsg) {
	t.Helper()
	if len(msgs) == 0 {
		return
	}
	if msgs[0].Role != "user" {
		t.Fatalf("history must start with a user message, got %q", msgs[0].Role)
	}
	for i, m := range msgs {
		if m.Role == "user" && i > 0 && msgs[i-1].Role == "user" {
			t.Fatalf("consecutive user messages at index %d break role alternation", i)
		}
		switch m.Role {
		case "assistant":
			if len(m.ToolCalls) == 0 {
				continue
			}
			got := map[string]bool{}
			j := i + 1
			for j < len(msgs) && msgs[j].Role == "tool" {
				for _, tr := range msgs[j].ToolResults {
					got[tr.CallID] = true
				}
				j++
			}
			for _, tc := range m.ToolCalls {
				if !got[tc.ID] {
					t.Fatalf("tool call %s at index %d has no matching tool result", tc.ID, i)
				}
			}
		case "tool":
			if i == 0 || msgs[i-1].Role != "assistant" {
				t.Fatalf("orphaned tool results at index %d", i)
			}
			have := map[string]bool{}
			for _, tc := range msgs[i-1].ToolCalls {
				have[tc.ID] = true
			}
			for _, tr := range m.ToolResults {
				if !have[tr.CallID] {
					t.Fatalf("tool result %s at index %d does not match preceding tool calls", tr.CallID, i)
				}
			}
		}
	}
}

func TestWindowAPIHistoryEvictsOldTurns(t *testing.T) {
	var msgs []apiMsg
	for i := 0; i < 8; i++ {
		msgs = append(msgs,
			apiMsg{Role: "user", Text: fmt.Sprintf("old question %d", i)},
			apiMsg{Role: "assistant", Text: strings.Repeat("x", 20000)},
		)
	}
	msgs = append(msgs,
		apiMsg{Role: "user", Text: "current request"},
		apiMsg{Role: "assistant", Text: "current answer"},
	)
	if apiHistoryChars(msgs) <= maxAPIHistoryChars {
		t.Fatal("fixture must exceed the history budget")
	}

	out, err := windowAPIHistory(msgs)
	if err != nil {
		t.Fatalf("windowAPIHistory failed: %v", err)
	}
	if got := apiHistoryChars(out); got > maxAPIHistoryChars {
		t.Fatalf("windowed history still over budget: %d > %d", got, maxAPIHistoryChars)
	}
	checkAPIHistoryInvariant(t, out)

	var sawCurrentUser, sawCurrentAnswer bool
	for _, m := range out {
		if m.Text == "current request" {
			sawCurrentUser = true
		}
		if m.Text == "current answer" {
			sawCurrentAnswer = true
		}
	}
	if !sawCurrentUser || !sawCurrentAnswer {
		t.Fatal("current user request or latest reply was evicted")
	}
	// Oldest turns go first: at least the first old exchange must be gone.
	if out[0].Text == "old question 0" {
		t.Fatal("oldest turn should have been evicted first")
	}
}

func TestWindowAPIHistoryEvictsToolGroupsWithinTurn(t *testing.T) {
	msgs := []apiMsg{{Role: "user", Text: "do work"}}
	for i := 0; i < 6; i++ {
		id := fmt.Sprintf("call_%d", i)
		msgs = append(msgs,
			apiMsg{Role: "assistant", ToolCalls: []apiToolCall{{
				ID: id, Name: "run_command", ArgsJSON: `{"command":"cat big.txt"}`,
			}}},
			apiMsg{Role: "tool", ToolResults: []apiToolResult{{
				CallID: id, Name: "run_command", Content: strings.Repeat("y", 30000),
			}}},
		)
	}
	msgs = append(msgs, apiMsg{Role: "assistant", Text: "final answer"})
	if apiHistoryChars(msgs) <= maxAPIHistoryChars {
		t.Fatal("fixture must exceed the history budget")
	}

	out, err := windowAPIHistory(msgs)
	if err != nil {
		t.Fatalf("windowAPIHistory failed: %v", err)
	}
	if got := apiHistoryChars(out); got > maxAPIHistoryChars {
		t.Fatalf("windowed history still over budget: %d > %d", got, maxAPIHistoryChars)
	}
	checkAPIHistoryInvariant(t, out)

	var sawFirst, sawLast bool
	for _, m := range out {
		for _, tr := range m.ToolResults {
			if tr.CallID == "call_0" {
				sawFirst = true
			}
			if tr.CallID == "call_5" {
				sawLast = true
			}
		}
	}
	if sawFirst {
		t.Fatal("oldest tool-call group should have been evicted first")
	}
	if !sawLast {
		t.Fatal("newest tool-call group must be preserved")
	}
	if out[len(out)-1].Text != "final answer" {
		t.Fatal("final assistant reply must be preserved")
	}
}

func TestWindowAPIHistoryKeepsFreshToolGroup(t *testing.T) {
	// Mid-turn shape: history ends inside a tool-call round.
	msgs := []apiMsg{{Role: "user", Text: "current"}}
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("c%d", i)
		msgs = append(msgs,
			apiMsg{Role: "assistant", ToolCalls: []apiToolCall{{ID: id, Name: "t", ArgsJSON: "{}"}}},
			apiMsg{Role: "tool", ToolResults: []apiToolResult{{CallID: id, Name: "t", Content: strings.Repeat("z", 30000)}}},
		)
	}
	if apiHistoryChars(msgs) <= maxAPIHistoryChars {
		t.Fatal("fixture must exceed the history budget")
	}

	out, err := windowAPIHistory(msgs)
	if err != nil {
		t.Fatalf("windowAPIHistory failed: %v", err)
	}
	checkAPIHistoryInvariant(t, out)
	// The freshest tool result (c4) must survive so the in-flight turn keeps
	// its latest output.
	last := out[len(out)-1]
	if last.Role != "tool" || len(last.ToolResults) != 1 || last.ToolResults[0].CallID != "c4" {
		t.Fatalf("freshest tool group was evicted: %+v", last)
	}
}

func TestWindowAPIHistoryOversizedUserRequest(t *testing.T) {
	msgs := []apiMsg{{Role: "user", Text: strings.Repeat("q", maxAPIHistoryChars+1000)}}
	if _, err := windowAPIHistory(msgs); err == nil || !strings.Contains(err.Error(), "budget") {
		t.Fatalf("expected explicit budget error, got %v", err)
	}
}

func TestWindowAPIHistoryNormalizesLeadingResidue(t *testing.T) {
	// Simulates a count-trim that landed mid exchange: leading assistant
	// tool-call group must be dropped with its results.
	msgs := []apiMsg{
		{Role: "assistant", ToolCalls: []apiToolCall{{ID: "x", Name: "t", ArgsJSON: "{}"}}},
		{Role: "tool", ToolResults: []apiToolResult{{CallID: "x", Name: "t", Content: "old"}}},
		{Role: "user", Text: "hi"},
		{Role: "assistant", Text: "hello"},
	}
	out, err := windowAPIHistory(msgs)
	if err != nil {
		t.Fatalf("windowAPIHistory failed: %v", err)
	}
	checkAPIHistoryInvariant(t, out)
	if len(out) != 2 || out[0].Text != "hi" {
		t.Fatalf("expected residue trimmed to user+assistant, got %+v", out)
	}
}

func TestCapAPIResultChars(t *testing.T) {
	short := "plain result"
	if got := capAPIResultChars(short); got != short {
		t.Fatalf("short result must pass through, got %q", got)
	}

	// Multi-byte runes must not be split: 3-byte chars beyond the cap.
	s := strings.Repeat("界", maxAPIToolResultChars+500)
	got := capAPIResultChars(s)
	if !utf8.ValidString(got) {
		t.Fatal("truncated result is not valid UTF-8")
	}
	if !strings.Contains(got, "[tool result truncated at") {
		t.Fatalf("missing truncation marker: %q", got[len(got)-80:])
	}
	prefix, _, _ := strings.Cut(got, "\n... [")
	if n := utf8.RuneCountInString(prefix); n != maxAPIToolResultChars {
		t.Fatalf("expected %d runes before marker, got %d", maxAPIToolResultChars, n)
	}
}

// openAIRequestChars estimates the character volume of the message array in
// an OpenAI chat/completions request body, mirroring apiMsgChars.
func openAIRequestChars(t *testing.T, body []byte) int {
	t.Helper()
	var req struct {
		Messages []struct {
			Role      string `json:"role"`
			Content   any    `json:"content"`
			ToolCalls []struct {
				Function struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				} `json:"function"`
			} `json:"tool_calls"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		t.Fatalf("parse request: %v", err)
	}
	total := 0
	for _, m := range req.Messages {
		if m.Role == "system" {
			continue
		}
		if s, ok := m.Content.(string); ok {
			total += utf8.RuneCountInString(s)
		}
		for _, tc := range m.ToolCalls {
			total += utf8.RuneCountInString(tc.Function.Name) + utf8.RuneCountInString(tc.Function.Arguments)
		}
	}
	return total
}

func TestAPIRuntimeWindowTrimsResumedHistory(t *testing.T) {
	ws := t.TempDir()
	var maxSeen atomic.Int64

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if n := int64(openAIRequestChars(t, body)); n > maxSeen.Load() {
			maxSeen.Store(n)
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{
				"role": "assistant", "content": "ok",
			}}},
		})
	}))
	defer srv.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "sk-test", BaseURL: srv.URL}
		},
	})
	ag := store.Agent{ID: "a1", Mode: "plan"}
	th := store.Thread{ID: "th-win", WorkspacePath: ws}
	sid, err := rt.EnsureSession(context.Background(), ag, th, "sys")
	if err != nil {
		t.Fatal(err)
	}

	// Inject an oversized resumed history directly.
	var hist []apiMsg
	for i := 0; i < 8; i++ {
		hist = append(hist,
			apiMsg{Role: "user", Text: fmt.Sprintf("old q %d", i)},
			apiMsg{Role: "assistant", Text: strings.Repeat("h", 20000)},
		)
	}
	rt.mu.Lock()
	rt.sessions[sid].history = hist
	rt.mu.Unlock()

	out, err := rt.RunTurn(context.Background(), sid, "current question", nil)
	if err != nil || out != "ok" {
		t.Fatalf("RunTurn failed: out=%q err=%v", out, err)
	}
	if got := maxSeen.Load(); got > maxAPIHistoryChars {
		t.Fatalf("model request exceeded budget: %d > %d", got, maxAPIHistoryChars)
	}

	rt.mu.Lock()
	saved := append([]apiMsg(nil), rt.sessions[sid].history...)
	rt.mu.Unlock()
	if got := apiHistoryChars(saved); got > maxAPIHistoryChars {
		t.Fatalf("persisted history over budget: %d > %d", got, maxAPIHistoryChars)
	}
	checkAPIHistoryInvariant(t, saved)
	if saved[len(saved)-2].Text != "current question" {
		t.Fatalf("current user request missing from persisted history: %+v", saved[len(saved)-2])
	}
}

func TestAPIRuntimeWindowMultiRoundToolOutput(t *testing.T) {
	ws := t.TempDir()
	big := strings.Repeat("b", 40*1024)
	if err := os.WriteFile(filepath.Join(ws, "big.txt"), []byte(big), 0o644); err != nil {
		t.Fatal(err)
	}

	var callCount atomic.Int32
	var maxSeen atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if n := int64(openAIRequestChars(t, body)); n > maxSeen.Load() {
			maxSeen.Store(n)
		}
		w.Header().Set("Content-Type", "application/json")
		n := callCount.Add(1)
		if n <= 8 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"choices": []map[string]any{{"message": map[string]any{
					"role": "assistant",
					"tool_calls": []map[string]any{{
						"id":   fmt.Sprintf("tc_%d", n),
						"type": "function",
						"function": map[string]any{
							"name":      "run_command",
							"arguments": `{"command":"cat big.txt"}`,
						},
					}},
				}}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"choices": []map[string]any{{"message": map[string]any{
				"role": "assistant", "content": "done",
			}}},
		})
	}))
	defer srv.Close()

	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider: "openai",
		ConfigFn: func(context.Context, string) ProviderConfig {
			return ProviderConfig{APIKey: "sk-test", BaseURL: srv.URL}
		},
	})
	sid, err := rt.EnsureSession(context.Background(),
		store.Agent{ID: "a2", Mode: "accept-edits"},
		store.Thread{ID: "th-multi", WorkspacePath: ws}, "sys")
	if err != nil {
		t.Fatal(err)
	}

	out, err := rt.RunTurn(context.Background(), sid, "read the big file repeatedly", nil)
	if err != nil || out != "done" {
		t.Fatalf("RunTurn failed: out=%q err=%v", out, err)
	}
	if got := maxSeen.Load(); got > maxAPIHistoryChars {
		t.Fatalf("model request exceeded budget mid-turn: %d > %d", got, maxAPIHistoryChars)
	}

	rt.mu.Lock()
	saved := append([]apiMsg(nil), rt.sessions[sid].history...)
	rt.mu.Unlock()
	if got := apiHistoryChars(saved); got > maxAPIHistoryChars {
		t.Fatalf("persisted history over budget: %d > %d", got, maxAPIHistoryChars)
	}
	checkAPIHistoryInvariant(t, saved)
}
