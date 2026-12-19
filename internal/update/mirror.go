package update

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

const mirrorLatestTTL = 60 * time.Second

var (
	mirrorAssetRe   = regexp.MustCompile(`^cordloom-(linux|darwin|windows)-(amd64|arm64)(\.exe)?$`)
	errMirrorNotFnd = errors.New("release asset not found")
)

type mirrorCall struct {
	done chan struct{}
	err  error
}

// validateMirrorTag accepts only plain stable semver tags (no prerelease, no traversal).
func validateMirrorTag(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.ContainsAny(trimmed, `/\`) {
		return "", false
	}
	sv, err := ParseSemver(trimmed)
	if err != nil || sv.pre != "" {
		return "", false
	}
	return "v" + strings.TrimPrefix(trimmed, "v"), true
}

// validateMirrorAsset restricts mirrored filenames to signed release artifacts.
func validateMirrorAsset(name string) bool {
	if name == sumsAssetName || name == sigAssetName {
		return true
	}
	return mirrorAssetRe.MatchString(name)
}

// ServeMirrorLatest returns cached latest release metadata (60s TTL) to
// connected workers so they don't exhaust GitHub API rate limits.
func (m *Manager) ServeMirrorLatest(w http.ResponseWriter, r *http.Request) {
	now := m.opts.Now()
	m.mirrorMu.Lock()
	if m.mirrorLatest != nil && now.Sub(m.mirrorLatestAt) < mirrorLatestTTL {
		cp := *m.mirrorLatest
		m.mirrorMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(&cp)
		return
	}
	m.mirrorMu.Unlock()

	rel, err := m.opts.Client.LatestRelease(r.Context())
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadGateway)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	m.mirrorMu.Lock()
	m.mirrorLatest = rel
	m.mirrorLatestAt = m.opts.Now()
	m.mirrorMu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rel)
}

// ServeMirrorAsset serves a release artifact from the Hub's local cache,
// fetching it on demand (single-flight) from upstream when absent. Workers
// still verify the official Ed25519 signature and SHA256 locally.
func (m *Manager) ServeMirrorAsset(w http.ResponseWriter, r *http.Request, rawTag, asset string) {
	normTag, ok := validateMirrorTag(rawTag)
	if !ok || !validateMirrorAsset(asset) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid release tag or asset name"})
		return
	}
	cachePath := filepath.Join(m.opts.Dir, normTag, asset)
	if _, err := os.Stat(cachePath); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		}
		if err := m.fetchMirrorAssetSingleFlight(r.Context(), normTag, asset, cachePath); err != nil {
			w.Header().Set("Content-Type", "application/json")
			switch {
			case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
				w.WriteHeader(http.StatusRequestTimeout)
			case errors.Is(err, errMirrorNotFnd):
				w.WriteHeader(http.StatusNotFound)
			default:
				w.WriteHeader(http.StatusBadGateway)
			}
			_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
			return
		}
	}

	f, err := os.Open(cachePath)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	http.ServeContent(w, r, asset, fi.ModTime(), f)
}

func (m *Manager) fetchMirrorAssetSingleFlight(waitCtx context.Context, normTag, asset, cachePath string) error {
	key := normTag + "/" + asset
	m.mirrorMu.Lock()
	if m.mirrorInFlight == nil {
		m.mirrorInFlight = make(map[string]*mirrorCall)
	}
	call, exists := m.mirrorInFlight[key]
	if !exists {
		call = &mirrorCall{done: make(chan struct{})}
		m.mirrorInFlight[key] = call
		go func() {
			defer func() {
				m.mirrorMu.Lock()
				delete(m.mirrorInFlight, key)
				m.mirrorMu.Unlock()
				close(call.done)
			}()
			fetchCtx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
			defer cancel()
			rel, err := m.opts.Client.ReleaseByTag(fetchCtx, normTag)
			if err != nil {
				call.err = fmt.Errorf("fetch release %s: %w", normTag, err)
				return
			}
			ra := rel.FindAsset(asset)
			if ra == nil {
				call.err = fmt.Errorf("%w: %s/%s", errMirrorNotFnd, normTag, asset)
				return
			}
			if _, err := m.opts.Client.DownloadAsset(fetchCtx, ra, cachePath); err != nil {
				call.err = err
				return
			}
		}()
	}
	m.mirrorMu.Unlock()

	select {
	case <-call.done:
		return call.err
	case <-waitCtx.Done():
		return waitCtx.Err()
	}
}
