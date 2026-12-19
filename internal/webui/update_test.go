package webui

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"cordloom/internal/store"
	"cordloom/internal/update"
)

func TestWebUIUpdateEndpoints(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	srv := NewServer("127.0.0.1:0", "tok", dir, st, nil, nil, nil)
	h := srv.Handler()

	auth := func(req *http.Request) {
		req.Header.Set("Authorization", "Bearer tok")
	}

	// Without a manager the endpoints report 503.
	req := httptest.NewRequest(http.MethodGet, "/api/update", nil)
	auth(req)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("no manager: expected 503, got %d", rec.Code)
	}

	// Attach a manager backed by an unreachable release endpoint; status and
	// settings endpoints must work without touching the network.
	mgr, err := update.NewManager(update.Options{
		Store:              st,
		Dir:                filepath.Join(dir, "updates"),
		Client:             &update.ReleaseClient{BaseURL: "http://127.0.0.1:1", Repo: "o/r"},
		DefaultEnabled:     true,
		DefaultIntervalMin: 30,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv.SetUpdateManager(mgr)

	getStatus := func() map[string]any {
		req := httptest.NewRequest(http.MethodGet, "/api/update", nil)
		auth(req)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /api/update: %d %s", rec.Code, rec.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}

	st1 := getStatus()
	if st1["enabled"] != true || st1["interval_min"] != float64(30) {
		t.Fatalf("unexpected defaults: %v", st1)
	}
	if _, ok := st1["current_version"]; !ok {
		t.Fatal("status missing current_version")
	}

	// Settings round-trip: disable + custom interval take effect immediately.
	put := func(body string) int {
		req := httptest.NewRequest(http.MethodPut, "/api/settings", strings.NewReader(body))
		auth(req)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	if code := put(`{"update_enabled":"0","update_interval_min":"10"}`); code != http.StatusOK {
		t.Fatalf("PUT settings: %d", code)
	}
	st2 := getStatus()
	if st2["enabled"] != false || st2["interval_min"] != float64(10) {
		t.Fatalf("settings not applied: %v", st2)
	}

	// Out-of-range interval rejected.
	if code := put(`{"update_interval_min":"3"}`); code != http.StatusBadRequest {
		t.Fatalf("interval 3 should be 400, got %d", code)
	}
	if code := put(`{"update_interval_min":"2000"}`); code != http.StatusBadRequest {
		t.Fatalf("interval 2000 should be 400, got %d", code)
	}
	if code := put(`{"update_enabled":"bogus"}`); code != http.StatusBadRequest {
		t.Fatalf("non-bool update_enabled should be 400, got %d", code)
	}

	// Cancel endpoint is safe with nothing pending.
	req = httptest.NewRequest(http.MethodPost, "/api/update/cancel", nil)
	auth(req)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/update/cancel: %d", rec.Code)
	}

	// Check endpoint returns a status snapshot (async check hits dead URL and
	// records an error — that is fine, we only assert the API shape).
	req = httptest.NewRequest(http.MethodPost, "/api/update/check", nil)
	auth(req)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /api/update/check: %d %s", rec.Code, rec.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if _, ok := out["current_version"]; !ok {
		t.Fatal("check response missing current_version")
	}

	// Settings map exposes the update keys for the settings page.
	req = httptest.NewRequest(http.MethodGet, "/api/settings", nil)
	auth(req)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var settings map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &settings); err != nil {
		t.Fatal(err)
	}
	if settings["update_enabled"] != "0" || settings["update_interval_min"] != "10" {
		t.Fatalf("settings map missing update keys: %v", settings)
	}
}

func TestWebUIUpdateRollNodes(t *testing.T) {
	dir := t.TempDir()
	st, err := store.Open(filepath.Join(dir, "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	srv := NewServer("127.0.0.1:0", "tok", dir, st, nil, nil, nil)
	h := srv.Handler()

	post := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/update/roll-nodes", nil)
		req.Header.Set("Authorization", "Bearer tok")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	// No callback → 503.
	if rec := post(); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("no fn: expected 503, got %d %s", rec.Code, rec.Body.String())
	}

	// Started → 200 with started=true, targets=2.
	srv.SetNodeRollFunc(func() (int, bool, error) { return 2, true, nil })
	rec := post()
	if rec.Code != http.StatusOK {
		t.Fatalf("started: expected 200, got %d %s", rec.Code, rec.Body.String())
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["started"] != true || body["targets"] != float64(2) {
		t.Fatalf("unexpected started body: %v", body)
	}

	// No-op → 200 with started=false.
	srv.SetNodeRollFunc(func() (int, bool, error) { return 0, false, nil })
	rec = post()
	if rec.Code != http.StatusOK {
		t.Fatalf("noop: expected 200, got %d %s", rec.Code, rec.Body.String())
	}
	body = nil
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["started"] != false || body["targets"] != float64(0) {
		t.Fatalf("unexpected noop body: %v", body)
	}

	// Conflict → 409.
	srv.SetNodeRollFunc(func() (int, bool, error) { return 0, false, ErrNodeRollInProgress })
	if rec := post(); rec.Code != http.StatusConflict {
		t.Fatalf("conflict: expected 409, got %d %s", rec.Code, rec.Body.String())
	}

	// Validation error → 400.
	srv.SetNodeRollFunc(func() (int, bool, error) { return 0, false, errors.New("dev build") })
	if rec := post(); rec.Code != http.StatusBadRequest {
		t.Fatalf("bad request: expected 400, got %d %s", rec.Code, rec.Body.String())
	}
}
