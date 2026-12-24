package webui

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"cordloom/internal/store"
)

func newContextSettingsTestServer(t *testing.T) (*Server, *store.Store, http.Handler) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	srv := NewServer("127.0.0.1:0", "", dir, st, nil, nil, nil)
	return srv, st, srv.Handler()
}

func getContextSettings(t *testing.T, h http.Handler) map[string]string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/settings", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/settings: %d %s", rec.Code, rec.Body.String())
	}
	var out map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode settings: %v", err)
	}
	return out
}

func putContextSettings(t *testing.T, h http.Handler, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPut, "/api/settings", bytes.NewBufferString(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestWebUIContextSettingsMissingKeysAndRoundTrip(t *testing.T) {
	_, st, h := newContextSettingsTestServer(t)
	ctx := context.Background()

	initial := getContextSettings(t, h)
	for _, key := range []string{
		"session_context_budget_chars",
		"session_rebuild_history_chars",
		"session_rebuild_history_msgs",
		"session_summary_enabled",
		"session_summary_trigger_chars",
		"session_summary_max_chars",
		"session_summary_provider",
		"session_summary_model",
	} {
		if got, ok := initial[key]; ok {
			t.Fatalf("fresh setting %s = %q, want absent so frontend can apply defaults", key, got)
		}
	}

	body := `{
		"session_context_budget_chars":"0",
		"session_rebuild_history_chars":"8001",
		"session_rebuild_history_msgs":"21",
		"session_summary_enabled":"true",
		"session_summary_trigger_chars":"4001",
		"session_summary_max_chars":"2001",
		"session_summary_provider":"anthropic",
		"session_summary_model":"  summary-model-v1  "
	}`
	rec := putContextSettings(t, h, body)
	if rec.Code != http.StatusOK {
		t.Fatalf("PUT context settings: %d %s", rec.Code, rec.Body.String())
	}
	var resp map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode PUT response: %v", err)
	}
	for key, want := range map[string]string{
		"session_context_budget_chars":  "0",
		"session_rebuild_history_chars": "8001",
		"session_rebuild_history_msgs":  "21",
		"session_summary_enabled":       "1",
		"session_summary_trigger_chars": "4001",
		"session_summary_max_chars":     "2001",
		"session_summary_provider":      "anthropic",
		"session_summary_model":         "summary-model-v1",
	} {
		if got := resp[key]; got != want {
			t.Fatalf("PUT response %s = %q, want %q", key, got, want)
		}
	}

	got := getContextSettings(t, h)
	for key, want := range map[string]string{
		"session_context_budget_chars":  "0",
		"session_rebuild_history_chars": "8001",
		"session_rebuild_history_msgs":  "21",
		"session_summary_enabled":       "1",
		"session_summary_trigger_chars": "4001",
		"session_summary_max_chars":     "2001",
		"session_summary_provider":      "anthropic",
		"session_summary_model":         "summary-model-v1",
	} {
		if got[key] != want {
			t.Fatalf("GET %s = %q, want %q", key, got[key], want)
		}
	}
	for key, want := range map[string]string{
		"session_context_budget_chars":  "0",
		"session_rebuild_history_chars": "8001",
		"session_rebuild_history_msgs":  "21",
		"session_summary_enabled":       "1",
		"session_summary_trigger_chars": "4001",
		"session_summary_max_chars":     "2001",
		"session_summary_provider":      "anthropic",
		"session_summary_model":         "summary-model-v1",
	} {
		if dbVal, ok := st.GetSetting(ctx, key); !ok || dbVal != want {
			t.Fatalf("store %s = %q (ok=%v), want %q", key, dbVal, ok, want)
		}
	}
}

func TestWebUIContextSettingsBoundaries(t *testing.T) {
	cases := []struct {
		key string
		min string
		max string
		bad []string
	}{
		{key: "session_context_budget_chars", min: "0", max: "10000000", bad: []string{"-1", "10000001", "abc", "1.5"}},
		{key: "session_rebuild_history_chars", min: "1", max: "1000000", bad: []string{"0", "1000001", "abc"}},
		{key: "session_rebuild_history_msgs", min: "1", max: "10000", bad: []string{"0", "10001", "abc"}},
		{key: "session_summary_trigger_chars", min: "1", max: "1000000", bad: []string{"0", "1000001", "abc"}},
		{key: "session_summary_max_chars", min: "1", max: "32000", bad: []string{"0", "32001", "abc"}},
	}
	for _, tc := range cases {
		t.Run(tc.key, func(t *testing.T) {
			_, _, h := newContextSettingsTestServer(t)
			for _, value := range []string{tc.min, tc.max} {
				rec := putContextSettings(t, h, `{"`+tc.key+`":"`+value+`"}`)
				if rec.Code != http.StatusOK {
					t.Fatalf("boundary %s=%s: %d %s", tc.key, value, rec.Code, rec.Body.String())
				}
			}
			for _, value := range tc.bad {
				rec := putContextSettings(t, h, `{"turn_budget":"77","`+tc.key+`":"`+value+`"}`)
				if rec.Code != http.StatusBadRequest {
					t.Fatalf("invalid %s=%s: expected 400, got %d %s", tc.key, value, rec.Code, rec.Body.String())
				}
				got := getContextSettings(t, h)
				if got["turn_budget"] != "" {
					t.Fatalf("invalid %s=%s wrote unrelated setting: %v", tc.key, value, got)
				}
			}
		})
	}
}

func TestWebUIContextSettingsInvalidStrings(t *testing.T) {
	longModel := strings.Repeat("界", 257)
	cases := []struct {
		name string
		pair string
	}{
		{name: "unknown context key", pair: `"session_rebuild_history_scan_msgs":"10"`},
		{name: "provider", pair: `"session_summary_provider":"azure"`},
		{name: "provider case and whitespace", pair: `"session_summary_provider":" OpenAI "`},
		{name: "model too long", pair: `"session_summary_model":"` + longModel + `"`},
		{name: "model control character", pair: `"session_summary_model":"bad\nmodel"`},
		{name: "enabled invalid", pair: `"session_summary_enabled":"2"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, st, h := newContextSettingsTestServer(t)
			rec := putContextSettings(t, h, `{"turn_budget":"55",`+tc.pair+`}`)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("expected 400, got %d %s", rec.Code, rec.Body.String())
			}
			if got, ok := st.GetSetting(context.Background(), "turn_budget"); ok {
				t.Fatalf("invalid batch wrote turn_budget=%q", got)
			}
		})
	}
}

func TestWebUIContextSettingsSummaryPartialUpdate(t *testing.T) {
	ctx := context.Background()
	_, st, h := newContextSettingsTestServer(t)

	// Enabling without an effective provider is rejected and writes nothing.
	rec := putContextSettings(t, h, `{"session_summary_enabled":"1","turn_budget":"44"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("enable without provider: expected 400, got %d %s", rec.Code, rec.Body.String())
	}
	if got, ok := st.GetSetting(ctx, "turn_budget"); ok {
		t.Fatalf("rejected enable batch wrote turn_budget=%q", got)
	}

	// A provider-only update is valid while summary is disabled.
	if rec := putContextSettings(t, h, `{"session_summary_provider":"openai"}`); rec.Code != http.StatusOK {
		t.Fatalf("set provider: %d %s", rec.Code, rec.Body.String())
	}
	// Enabling later combines with the stored provider.
	if rec := putContextSettings(t, h, `{"session_summary_enabled":"1"}`); rec.Code != http.StatusOK {
		t.Fatalf("enable with stored provider: %d %s", rec.Code, rec.Body.String())
	}
	// Clearing the provider while enabled is rejected.
	rec = putContextSettings(t, h, `{"session_summary_provider":""}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("clear provider while enabled: expected 400, got %d %s", rec.Code, rec.Body.String())
	}
	if got, ok := st.GetSetting(ctx, sessionSummaryProviderKey); !ok || got != "openai" {
		t.Fatalf("provider after rejected clear = %q (ok=%v), want openai", got, ok)
	}

	// Disabling and clearing the provider in one batch is valid.
	if rec := putContextSettings(t, h, `{"session_summary_enabled":"0","session_summary_provider":""}`); rec.Code != http.StatusOK {
		t.Fatalf("disable and clear provider: %d %s", rec.Code, rec.Body.String())
	}
	// Re-enabling now fails because no provider remains.
	rec = putContextSettings(t, h, `{"session_summary_enabled":"1"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("re-enable without provider: expected 400, got %d %s", rec.Code, rec.Body.String())
	}
}

func TestWebUIContextSettingsModelBoundary(t *testing.T) {
	_, _, h := newContextSettingsTestServer(t)
	model256 := strings.Repeat("m", 256)
	rec := putContextSettings(t, h, `{"session_summary_model":"`+model256+`"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("256-rune model: %d %s", rec.Code, rec.Body.String())
	}
	got := getContextSettings(t, h)
	if len([]rune(got["session_summary_model"])) != 256 {
		t.Fatalf("model length = %d runes, want 256", len([]rune(got["session_summary_model"])))
	}
}
