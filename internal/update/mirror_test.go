package update

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDownloadAssetResumesAfterUnexpectedEOF(t *testing.T) {
	payload := bytes.Repeat([]byte("cordloom-resume-chunk-"), 512)
	wantSum := sha256.Sum256(payload)
	wantHex := hex.EncodeToString(wantSum[:])
	cut := len(payload) * 2 / 5

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		if n == 1 {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload[:cut])
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			hj, ok := w.(http.Hijacker)
			if ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
				}
			}
			return
		}
		rng := r.Header.Get("Range")
		if !strings.HasPrefix(rng, "bytes=") || !strings.HasSuffix(rng, "-") {
			t.Errorf("expected Range header on retry, got %q", rng)
			http.Error(w, "bad range", http.StatusBadRequest)
			return
		}
		start, err := strconv.Atoi(strings.TrimSuffix(strings.TrimPrefix(rng, "bytes="), "-"))
		if err != nil || start <= 0 || start >= len(payload) {
			t.Errorf("unexpected range start %d (err=%v)", start, err)
			http.Error(w, "bad range", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		rest := payload[start:]
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, len(payload)-1, len(payload)))
		w.Header().Set("Content-Length", strconv.Itoa(len(rest)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(rest)
	}))
	defer srv.Close()

	c := &ReleaseClient{retryDelay: 10 * time.Millisecond}
	dest := filepath.Join(t.TempDir(), "cordloom-linux-amd64")
	gotSum, err := c.DownloadAsset(context.Background(), &ReleaseAsset{
		Name:               "cordloom-linux-amd64",
		BrowserDownloadURL: srv.URL + "/asset",
		Size:               int64(len(payload)),
	}, dest)
	if err != nil {
		t.Fatalf("DownloadAsset: %v", err)
	}
	if gotSum != wantHex {
		t.Fatalf("sha256=%s, want %s", gotSum, wantHex)
	}
	got, err := os.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("downloaded bytes mismatch: len=%d want=%d", len(got), len(payload))
	}
	if hits.Load() != 2 {
		t.Fatalf("expected 2 requests (initial + resume), got %d", hits.Load())
	}
}

func TestDownloadAssetRestartsWhenServerIgnoresRange(t *testing.T) {
	payload := bytes.Repeat([]byte("full-restart-"), 256)
	wantSum := sha256.Sum256(payload)
	wantHex := hex.EncodeToString(wantSum[:])

	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload[:len(payload)/3])
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
				}
			}
			return
		}
		// Ignore Range and return full 200 OK body.
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	c := &ReleaseClient{retryDelay: 10 * time.Millisecond}
	dest := filepath.Join(t.TempDir(), "cordloom-linux-amd64")
	gotSum, err := c.DownloadAsset(context.Background(), &ReleaseAsset{
		Name:               "cordloom-linux-amd64",
		BrowserDownloadURL: srv.URL + "/asset",
		Size:               int64(len(payload)),
	}, dest)
	if err != nil {
		t.Fatalf("DownloadAsset: %v", err)
	}
	if gotSum != wantHex {
		t.Fatalf("sha256=%s, want %s", gotSum, wantHex)
	}
	got, err := os.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("downloaded bytes mismatch: len=%d want=%d", len(got), len(payload))
	}
}

func TestDownloadReleaseAssetMirrorFirstAndFallback(t *testing.T) {
	payload := []byte("signed-mirror-binary")
	wantSum := sha256.Sum256(payload)
	wantHex := hex.EncodeToString(wantSum[:])

	var mirrorAuth atomic.Value
	var mirrorHits, upstreamHits atomic.Int32
	var upstreamAuth atomic.Value
	var mirrorFail atomic.Bool

	mirror := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mirrorHits.Add(1)
		mirrorAuth.Store(r.Header.Get("Authorization"))
		if mirrorFail.Load() {
			http.NotFound(w, r)
			return
		}
		if r.URL.Path != "/api/worker/update/releases/v0.5.2/cordloom-linux-amd64" {
			t.Errorf("unexpected mirror path %q", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(payload)
	}))
	defer mirror.Close()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		upstreamAuth.Store(r.Header.Get("Authorization"))
		_, _ = w.Write(payload)
	}))
	defer upstream.Close()

	c := &ReleaseClient{
		Mirrors:    []MirrorSource{{BaseURL: mirror.URL, Token: "secret-worker-tok"}},
		retryDelay: 10 * time.Millisecond,
	}
	asset := &ReleaseAsset{
		Name:               "cordloom-linux-amd64",
		BrowserDownloadURL: upstream.URL + "/asset",
		Size:               int64(len(payload)),
	}

	// 1. Mirror succeeds → upstream untouched, Bearer token sent to mirror.
	dest1 := filepath.Join(t.TempDir(), "bin1")
	sum1, err := c.DownloadReleaseAsset(context.Background(), "v0.5.2", asset, dest1)
	if err != nil || sum1 != wantHex {
		t.Fatalf("mirror download failed: sum=%s err=%v", sum1, err)
	}
	if mirrorHits.Load() != 1 || upstreamHits.Load() != 0 {
		t.Fatalf("expected mirror=1 upstream=0, got mirror=%d upstream=%d", mirrorHits.Load(), upstreamHits.Load())
	}
	if got, _ := mirrorAuth.Load().(string); got != "Bearer secret-worker-tok" {
		t.Fatalf("mirror auth = %q, want Bearer secret-worker-tok", got)
	}

	// 2. Mirror returns 404 → falls back to upstream WITHOUT sending Bearer token.
	mirrorFail.Store(true)
	dest2 := filepath.Join(t.TempDir(), "bin2")
	sum2, err := c.DownloadReleaseAsset(context.Background(), "v0.5.2", asset, dest2)
	if err != nil || sum2 != wantHex {
		t.Fatalf("fallback download failed: sum=%s err=%v", sum2, err)
	}
	if upstreamHits.Load() != 1 {
		t.Fatalf("expected upstream=1 on fallback, got %d", upstreamHits.Load())
	}
	if got, _ := upstreamAuth.Load().(string); got != "" {
		t.Fatalf("mirror token leaked to upstream: %q", got)
	}
}

func TestLatestReleaseMirrorFirstAndFallback(t *testing.T) {
	var mirrorFail atomic.Bool
	var upstreamHits atomic.Int32

	mirror := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if mirrorFail.Load() {
			http.Error(w, "down", http.StatusBadGateway)
			return
		}
		if r.URL.Path != "/api/worker/update/latest" || r.Header.Get("Authorization") != "Bearer mtok" {
			http.Error(w, "bad req", http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(ReleaseInfo{TagName: "v0.5.2", Name: "mirror"})
	}))
	defer mirror.Close()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		if r.Header.Get("Authorization") != "" {
			t.Errorf("mirror token leaked to upstream: %q", r.Header.Get("Authorization"))
		}
		_ = json.NewEncoder(w).Encode(ReleaseInfo{TagName: "v0.5.2", Name: "upstream"})
	}))
	defer upstream.Close()

	c := &ReleaseClient{
		BaseURL: upstream.URL,
		Repo:    "o/r",
		Mirrors: []MirrorSource{{BaseURL: mirror.URL, Token: "mtok"}},
	}
	rel, err := c.LatestRelease(context.Background())
	if err != nil || rel.Name != "mirror" || upstreamHits.Load() != 0 {
		t.Fatalf("expected mirror metadata, got rel=%+v err=%v upstreamHits=%d", rel, err, upstreamHits.Load())
	}

	mirrorFail.Store(true)
	rel2, err := c.LatestRelease(context.Background())
	if err != nil || rel2.Name != "upstream" || upstreamHits.Load() != 1 {
		t.Fatalf("expected upstream fallback, got rel=%+v err=%v upstreamHits=%d", rel2, err, upstreamHits.Load())
	}
}

func TestMirrorServesCachedOnDemandAndRejectsBadPaths(t *testing.T) {
	binData := []byte("cross-platform-darwin-arm64-binary")
	var tagHits, dlHits atomic.Int32

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/o/r/releases/tags/v0.5.2":
			tagHits.Add(1)
			time.Sleep(50 * time.Millisecond) // allow concurrent single-flight callers to coalesce
			_ = json.NewEncoder(w).Encode(ReleaseInfo{
				TagName: "v0.5.2",
				Assets: []ReleaseAsset{{
					Name:               "cordloom-darwin-arm64",
					BrowserDownloadURL: srv.URL + "/dl/cordloom-darwin-arm64",
					Size:               int64(len(binData)),
				}},
			})
		case "/dl/cordloom-darwin-arm64":
			dlHits.Add(1)
			_, _ = w.Write(binData)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	dir := t.TempDir()
	fg := newFakeGitHub(t, &ReleaseInfo{TagName: "v0.5.2"}, nil)
	m := newTestManager(t, fg, dir, nil)
	m.opts.Client = &ReleaseClient{BaseURL: srv.URL, Repo: "o/r", retryDelay: 10 * time.Millisecond}

	// Reject disallowed tags/filenames.
	for _, tc := range []struct{ tag, asset string }{
		{"../etc", "SHA256SUMS.txt"},
		{"v1.0.0-rc1", "SHA256SUMS.txt"},
		{"v0.5.2", "evil.sh"},
		{"v0.5.2", "../secret"},
	} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/worker/update/releases/x/y", nil)
		m.ServeMirrorAsset(rec, req, tc.tag, tc.asset)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for (%q, %q), got %d", tc.tag, tc.asset, rec.Code)
		}
	}

	// Two concurrent requests for uncached asset coalesce into a single upstream fetch.
	errCh := make(chan int, 2)
	for i := 0; i < 2; i++ {
		go func() {
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/api/worker/update/releases/v0.5.2/cordloom-darwin-arm64", nil)
			m.ServeMirrorAsset(rec, req, "v0.5.2", "cordloom-darwin-arm64")
			errCh <- rec.Code
		}()
	}
	for i := 0; i < 2; i++ {
		if code := <-errCh; code != http.StatusOK {
			t.Fatalf("expected 200 from mirror fetch, got %d", code)
		}
	}
	if tagHits.Load() != 1 || dlHits.Load() != 1 {
		t.Fatalf("expected single-flight fetch (tag=1, dl=1), got tag=%d dl=%d", tagHits.Load(), dlHits.Load())
	}

	// Subsequent Range request serves 206 Partial Content straight from disk cache.
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/worker/update/releases/v0.5.2/cordloom-darwin-arm64", nil)
	req.Header.Set("Range", "bytes=0-13")
	m.ServeMirrorAsset(rec, req, "v0.5.2", "cordloom-darwin-arm64")
	if rec.Code != http.StatusPartialContent || rec.Body.String() != string(binData[:14]) {
		t.Fatalf("expected 206 partial content %q, got code=%d body=%q", string(binData[:14]), rec.Code, rec.Body.String())
	}
	if dlHits.Load() != 1 {
		t.Fatalf("expected cached asset to avoid upstream hit, dlHits=%d", dlHits.Load())
	}
}
