package update

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/store"
	"cordloom/internal/version"
)

// fakeGitHub serves /repos/o/r/releases/latest plus /dl/<asset> payloads.
type fakeGitHub struct {
	srv      *httptest.Server
	requests atomic.Int32 // release API hits
	dlHits   atomic.Int32 // asset download hits
	rel      *ReleaseInfo
	files    map[string][]byte
}

func newFakeGitHub(t *testing.T, rel *ReleaseInfo, files map[string][]byte) *fakeGitHub {
	t.Helper()
	fg := &fakeGitHub{rel: rel, files: files}
	mux := http.NewServeMux()
	mux.HandleFunc("/repos/o/r/releases/latest", func(w http.ResponseWriter, r *http.Request) {
		fg.requests.Add(1)
		// Rewrite asset download URLs to this test server.
		cp := *rel
		cp.Assets = append([]ReleaseAsset(nil), rel.Assets...)
		for i := range cp.Assets {
			cp.Assets[i].BrowserDownloadURL = fg.srv.URL + "/dl/" + cp.Assets[i].Name
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(cp)
	})
	mux.HandleFunc("/dl/", func(w http.ResponseWriter, r *http.Request) {
		fg.dlHits.Add(1)
		name := strings.TrimPrefix(r.URL.Path, "/dl/")
		b, ok := files[name]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Length", fmt.Sprint(len(b)))
		_, _ = w.Write(b)
	})
	fg.srv = httptest.NewServer(mux)
	t.Cleanup(fg.srv.Close)
	return fg
}

func assetNames() []string {
	return []string{
		version.AssetName(),
		"SHA256SUMS.txt",
		"SHA256SUMS.txt.sig",
	}
}

// signedRelease builds a release payload: binary bytes + manifest + valid
// ed25519 signature over the manifest. mutate may tamper with files before
// the release asset list is finalized.
func signedRelease(t *testing.T, tag string, priv ed25519.PrivateKey, mutate func(map[string][]byte)) (*ReleaseInfo, map[string][]byte) {
	t.Helper()
	binName := version.AssetName()
	binBytes := []byte("#!/bin/sh\necho cordloom " + tag + "\n")
	sum := sha256.Sum256(binBytes)
	manifest := fmt.Sprintf("%s  %s\n%s  SHA256SUMS.txt.sig\n", hex.EncodeToString(sum[:]), binName, strings.Repeat("0", 64))
	sig := SignManifest(priv, []byte(manifest))

	files := map[string][]byte{
		binName:              binBytes,
		"SHA256SUMS.txt":     []byte(manifest),
		"SHA256SUMS.txt.sig": sig,
	}
	if mutate != nil {
		mutate(files)
	}
	rel := &ReleaseInfo{
		TagName:     tag,
		Name:        "Cordloom " + tag,
		Body:        "release notes for " + tag,
		PublishedAt: "2026-01-02T03:04:05Z",
	}
	for _, n := range assetNames() {
		rel.Assets = append(rel.Assets, ReleaseAsset{Name: n, Size: int64(len(files[n]))})
	}
	return rel, files
}

func newTestManager(t *testing.T, fg *fakeGitHub, dir string, verifyKey ed25519.PublicKey) *Manager {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "cordloom.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	m, err := NewManager(Options{
		Store:              st,
		Client:             &ReleaseClient{BaseURL: fg.srv.URL, Repo: "o/r"},
		Dir:                dir,
		VerifyKey:          verifyKey,
		DefaultEnabled:     true,
		DefaultIntervalMin: 30,
	})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

func setReleaseVersion(t *testing.T, v string) {
	t.Helper()
	old := version.Version
	version.Version = v
	t.Cleanup(func() { version.Version = old })
}

func TestManagerDrainsRolledBackMarker(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	fg := newFakeGitHub(t, &ReleaseInfo{TagName: "v0.3.0"}, nil)
	dbPath := filepath.Join(t.TempDir(), "cordloom.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	root := t.TempDir()
	marker := `{"to":"v9.9.9","prev_ver":"v0.3.0","at":1700000000}`
	if err := os.WriteFile(RolledBackMarkerPath(root), []byte(marker), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := NewManager(Options{
		Store:       st,
		Client:      &ReleaseClient{BaseURL: fg.srv.URL, Repo: "o/r"},
		Dir:         t.TempDir(),
		VerifyKey:   pub,
		Suppression: &Suppression{Root: root, Failed: map[string]int64{}},
	})
	if err != nil {
		t.Fatal(err)
	}
	var found bool
	for _, ev := range m.Status().Events {
		if ev.Kind == "rolled_back" && ev.Version == "v9.9.9" {
			found = true
			if !strings.Contains(ev.Detail, "v0.3.0") {
				t.Fatalf("rollback detail missing restored version: %q", ev.Detail)
			}
		}
	}
	if !found {
		t.Fatal("rolled_back audit event missing")
	}
	if _, err := os.Stat(RolledBackMarkerPath(root)); !os.IsNotExist(err) {
		t.Fatal("marker not consumed")
	}
}

func TestManagerUpToDate(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	rel := &ReleaseInfo{TagName: "v0.3.0", Name: "Cordloom v0.3.0"}
	fg := newFakeGitHub(t, rel, nil)
	m := newTestManager(t, fg, t.TempDir(), pub)

	m.check(context.Background(), false)
	st := m.Status()
	if st.LastResult != "ok" {
		t.Fatalf("LastResult=%q want ok (err=%q)", st.LastResult, st.LastError)
	}
	if st.Pending != nil {
		t.Fatal("pending set for up-to-date release")
	}
	if st.Latest == nil || st.Latest.Version != "v0.3.0" {
		t.Fatalf("latest not recorded: %+v", st.Latest)
	}
}

func TestManagerDownloadVerified(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	rel, files := signedRelease(t, "v0.4.0", priv, nil)
	fg := newFakeGitHub(t, rel, files)
	m := newTestManager(t, fg, t.TempDir(), pub)
	m.check(context.Background(), false)
	st := m.Status()
	if st.LastResult != "downloaded" {
		t.Fatalf("LastResult=%q err=%q", st.LastResult, st.LastError)
	}
	if st.Pending == nil || st.Pending.Version != "v0.4.0" {
		t.Fatalf("pending missing: %+v", st.Pending)
	}
	if st.Pending.Size == 0 {
		t.Fatal("pending size not recorded")
	}
	if _, err := os.Stat(st.Pending.Path); err != nil {
		t.Fatalf("staged binary missing: %v", err)
	}
	fi, _ := os.Stat(st.Pending.Path)
	if fi.Mode().Perm()&0o111 == 0 {
		t.Fatal("staged binary is not executable")
	}
	if st.Latest == nil || st.Latest.Unsigned {
		t.Fatalf("latest should be signed: %+v", st.Latest)
	}
	// Second check hits the API again but must not re-download assets.
	before := fg.dlHits.Load()
	m.check(context.Background(), false)
	if fg.dlHits.Load() != before {
		t.Fatal("re-download attempted for already-pending version")
	}
}

func TestManagerUnsignedReleaseRefused(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	rel := &ReleaseInfo{
		TagName: "v0.4.0",
		Assets: []ReleaseAsset{
			{Name: version.AssetName(), Size: 10},
		},
	}
	fg := newFakeGitHub(t, rel, map[string][]byte{version.AssetName(): []byte("bin")})
	m := newTestManager(t, fg, t.TempDir(), pub)

	m.check(context.Background(), false)
	st := m.Status()
	if st.Pending != nil {
		t.Fatal("unsigned release must never become pending")
	}
	if st.Latest == nil || !st.Latest.Unsigned {
		t.Fatalf("latest should be flagged unsigned: %+v", st.Latest)
	}
	if !strings.Contains(st.LastError, "unsigned") && st.LastResult != "unsigned" {
		t.Fatalf("expected unsigned refusal, got result=%q err=%q", st.LastResult, st.LastError)
	}
}

func TestManagerBadSignatureRefused(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	_, otherPriv, _ := ed25519.GenerateKey(rand.Reader)
	rel, files := signedRelease(t, "v0.4.0", priv, func(m map[string][]byte) {
		// Re-sign the manifest with a DIFFERENT key → verification must fail.
		manifest := m["SHA256SUMS.txt"]
		m["SHA256SUMS.txt.sig"] = SignManifest(otherPriv, manifest)
	})
	fg := newFakeGitHub(t, rel, files)
	m := newTestManager(t, fg, t.TempDir(), pub)

	m.check(context.Background(), false)
	st := m.Status()
	if st.Pending != nil {
		t.Fatal("badly-signed release must never become pending")
	}
	if st.LastResult != "verify_failed" {
		t.Fatalf("LastResult=%q want verify_failed (err=%q)", st.LastResult, st.LastError)
	}
}

func TestManagerShaMismatchRefused(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	rel, files := signedRelease(t, "v0.4.0", priv, func(m map[string][]byte) {
		m[version.AssetName()] = []byte("tampered-binary")
	})
	fg := newFakeGitHub(t, rel, files)
	m := newTestManager(t, fg, t.TempDir(), pub)

	m.check(context.Background(), false)
	st := m.Status()
	if st.Pending != nil {
		t.Fatal("sha-mismatched release must never become pending")
	}
	if st.LastResult != "verify_failed" {
		t.Fatalf("LastResult=%q want verify_failed (err=%q)", st.LastResult, st.LastError)
	}
}

func TestManagerDevBuildSkips(t *testing.T) {
	setReleaseVersion(t, "dev")
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	rel := &ReleaseInfo{TagName: "v9.9.9"}
	fg := newFakeGitHub(t, rel, nil)
	m := newTestManager(t, fg, t.TempDir(), pub)

	m.check(context.Background(), true) // even manual checks skip dev builds
	if fg.requests.Load() != 0 {
		t.Fatal("dev build must not hit the release API")
	}
	if m.Status().LastResult != "skipped" {
		t.Fatalf("LastResult=%q want skipped", m.Status().LastResult)
	}
}

func TestManagerDisabledAutoButManualWorks(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	rel := &ReleaseInfo{TagName: "v0.3.0"}
	fg := newFakeGitHub(t, rel, nil)
	m := newTestManager(t, fg, t.TempDir(), pub)

	ctx := context.Background()
	if err := m.opts.Store.SetSetting(ctx, settingEnabled, "0"); err != nil {
		t.Fatal(err)
	}
	if m.Enabled() {
		t.Fatal("Enabled() should be false after DB override")
	}
	m.check(ctx, false) // automatic path respects the switch
	if fg.requests.Load() != 0 {
		t.Fatal("disabled auto-update must not check the release API")
	}
	m.check(ctx, true) // manual check still works
	if fg.requests.Load() != 1 {
		t.Fatalf("manual check should hit API once, got %d", fg.requests.Load())
	}
}

func TestManagerPrereleaseIgnored(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	rel := &ReleaseInfo{TagName: "v0.4.0-rc.1", Prerelease: true}
	fg := newFakeGitHub(t, rel, nil)
	m := newTestManager(t, fg, t.TempDir(), pub)

	m.check(context.Background(), false)
	st := m.Status()
	if st.LastResult != "skipped" || st.Pending != nil {
		t.Fatalf("prerelease should be skipped: result=%q pending=%+v", st.LastResult, st.Pending)
	}
}

func TestManagerIntervalClampAndBackoff(t *testing.T) {
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	fg := newFakeGitHub(t, &ReleaseInfo{TagName: "v0.3.0"}, nil)
	m := newTestManager(t, fg, t.TempDir(), pub)
	ctx := context.Background()

	if got := m.Interval(); got != 30*time.Minute {
		t.Fatalf("default interval=%v want 30m", got)
	}
	_ = m.opts.Store.SetSetting(ctx, settingIntervalMin, "2")
	if got := m.Interval(); got != 5*time.Minute {
		t.Fatalf("clamped low interval=%v want 5m", got)
	}
	_ = m.opts.Store.SetSetting(ctx, settingIntervalMin, "99999")
	if got := m.Interval(); got != 1440*time.Minute {
		t.Fatalf("clamped high interval=%v want 1440m", got)
	}
	_ = m.opts.Store.SetSetting(ctx, settingIntervalMin, "45")
	if got := m.Interval(); got != 45*time.Minute {
		t.Fatalf("custom interval=%v want 45m", got)
	}

	// Failure backoff: interval * 2^failCount capped at 24h.
	// Current interval is 45m → 45m<<4 = 12h (< cap).
	m.mu.Lock()
	m.state.FailCount = 10
	m.mu.Unlock()
	if got := m.nextDelay(); got != 12*time.Hour {
		t.Fatalf("backoff delay=%v want 12h", got)
	}
	// At the 1440m ceiling the same shift exceeds 24h → capped.
	_ = m.opts.Store.SetSetting(ctx, settingIntervalMin, "1440")
	m.mu.Lock()
	m.state.FailCount = 10
	m.mu.Unlock()
	if got := m.nextDelay(); got != maxBackoff {
		t.Fatalf("backoff cap=%v want %v", got, maxBackoff)
	}
	// FailCount=1 at 1440m → 48h, still capped at 24h.
	m.mu.Lock()
	m.state.FailCount = 1
	m.mu.Unlock()
	if got := m.nextDelay(); got != maxBackoff {
		t.Fatalf("backoff cap=%v want %v", got, maxBackoff)
	}
}

func TestManagerCancelPending(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	rel, files := signedRelease(t, "v0.4.0", priv, nil)
	fg := newFakeGitHub(t, rel, files)
	m := newTestManager(t, fg, t.TempDir(), pub)

	m.check(context.Background(), false)
	if m.Status().Pending == nil {
		t.Fatal("setup: expected pending after verified download")
	}
	pendingPath := m.Status().Pending.Path
	m.CancelPending()
	st := m.Status()
	if st.Pending != nil {
		t.Fatal("pending not cleared")
	}
	if _, err := os.Stat(pendingPath); !os.IsNotExist(err) {
		t.Fatal("staged payload not removed")
	}
}

func TestManagerMissingManifestEntryRefused(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	// Manifest signed correctly but does NOT list the binary asset.
	rel, files := signedRelease(t, "v0.4.0", priv, func(m map[string][]byte) {
		manifest := "0000000000000000000000000000000000000000000000000000000000000000  SHA256SUMS.txt.sig\n"
		m["SHA256SUMS.txt"] = []byte(manifest)
		m["SHA256SUMS.txt.sig"] = SignManifest(priv, []byte(manifest))
	})
	fg := newFakeGitHub(t, rel, files)
	m := newTestManager(t, fg, t.TempDir(), pub)

	m.check(context.Background(), false)
	st := m.Status()
	if st.Pending != nil {
		t.Fatal("asset missing from signed manifest must never become pending")
	}
	if st.LastResult != "verify_failed" {
		t.Fatalf("LastResult=%q want verify_failed (err=%q)", st.LastResult, st.LastError)
	}
	// Staged directory for the failed tag must be cleaned up.
	if _, err := os.Stat(filepath.Join(m.opts.Dir, "v0.4.0")); !os.IsNotExist(err) {
		t.Fatal("failed-version payload directory was not cleaned")
	}
}

func TestManagerCancelDuringDownload(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	rel, files := signedRelease(t, "v0.4.0", priv, nil)

	// Slow binary endpoint: block until the test releases it, guaranteeing
	// the cancel lands while the download is in flight.
	release := make(chan struct{})
	fg := newFakeGitHub(t, rel, files)
	// Wrap: replace /dl handler behavior by serving through a gate for the bin.
	binName := version.AssetName()
	fg.srv.Close()
	mux := http.NewServeMux()
	mux.HandleFunc("/repos/o/r/releases/latest", func(w http.ResponseWriter, r *http.Request) {
		fg.requests.Add(1)
		cp := *rel
		cp.Assets = append([]ReleaseAsset(nil), rel.Assets...)
		for i := range cp.Assets {
			cp.Assets[i].BrowserDownloadURL = fg.srv.URL + "/dl/" + cp.Assets[i].Name
		}
		_ = json.NewEncoder(w).Encode(cp)
	})
	mux.HandleFunc("/dl/", func(w http.ResponseWriter, r *http.Request) {
		fg.dlHits.Add(1)
		name := strings.TrimPrefix(r.URL.Path, "/dl/")
		if name == binName {
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		b, ok := files[name]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Length", fmt.Sprint(len(b)))
		_, _ = w.Write(b)
	})
	fg.srv = httptest.NewServer(mux)
	defer fg.srv.Close()

	m := newTestManager(t, fg, t.TempDir(), pub)
	done := make(chan struct{})
	go func() { m.check(context.Background(), false); close(done) }()

	// Wait until the binary download is actually in flight.
	deadline := time.Now().Add(5 * time.Second)
	for m.Status().Downloading != true && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !m.Status().Downloading {
		t.Fatal("download never started")
	}
	m.CancelPending()
	close(release)
	<-done

	st := m.Status()
	if st.Pending != nil {
		t.Fatal("cancelled download must not leave a pending payload")
	}
	if st.LastResult != "cancelled" {
		t.Fatalf("LastResult=%q want cancelled (err=%q)", st.LastResult, st.LastError)
	}
}

func TestManagerFirstDelayHonorsPersistedNextCheck(t *testing.T) {
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	fg := newFakeGitHub(t, &ReleaseInfo{TagName: "v0.3.0"}, nil)
	m := newTestManager(t, fg, t.TempDir(), pub)

	future := time.Now().Add(2 * time.Hour).Unix()
	m.mu.Lock()
	m.state.NextCheckAt = future
	m.mu.Unlock()
	d := m.firstDelay()
	if d < 110*time.Minute || d > 130*time.Minute {
		t.Fatalf("firstDelay=%v want ~2h honoring persisted NextCheckAt", d)
	}

	// Past NextCheckAt → fall back to the short first-check delay.
	m.mu.Lock()
	m.state.NextCheckAt = time.Now().Add(-time.Hour).Unix()
	m.mu.Unlock()
	if d := m.firstDelay(); d > time.Minute {
		t.Fatalf("firstDelay=%v want <=1m for elapsed schedule", d)
	}
}

func TestManagerConcurrentCheckGuarded(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	// Slow release endpoint to widen the race window.
	var hits atomic.Int32
	mux := http.NewServeMux()
	srv := httptest.NewServer(mux)
	defer srv.Close()
	mux.HandleFunc("/repos/o/r/releases/latest", func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(50 * time.Millisecond)
		_ = json.NewEncoder(w).Encode(&ReleaseInfo{TagName: "v0.3.0"})
	})
	dbPath := filepath.Join(t.TempDir(), "cordloom.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.CheckpointAndClose() }()
	m, err := NewManager(Options{
		Store: st, Dir: t.TempDir(), VerifyKey: pub,
		Client: &ReleaseClient{BaseURL: srv.URL, Repo: "o/r"},
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{}, 2)
	go func() { m.check(context.Background(), true); done <- struct{}{} }()
	go func() { m.check(context.Background(), true); done <- struct{}{} }()
	<-done
	<-done
	if hits.Load() != 1 {
		t.Fatalf("concurrent checks hit API %d times, want 1", hits.Load())
	}
}

func TestManagerStatusShape(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	fg := newFakeGitHub(t, &ReleaseInfo{TagName: "v0.3.0"}, nil)
	m := newTestManager(t, fg, t.TempDir(), pub)
	st := m.Status()
	if st.CurrentVersion != "v0.3.0" {
		t.Fatalf("current_version=%q", st.CurrentVersion)
	}
	if st.Platform == "" || !strings.Contains(st.Platform, "/") {
		t.Fatalf("platform=%q", st.Platform)
	}
	if st.IsDev {
		t.Fatal("release version reported as dev")
	}
	if st.RunMode == "" {
		t.Fatal("run mode not reported")
	}
}

func TestOnTimerReschedulesFromPostCheckState(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, _, _ := ed25519.GenerateKey(rand.Reader)

	// Failing release endpoint → check error → FailCount=1 → nextDelay=60m.
	failSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failSrv.Close()
	dbPath := filepath.Join(t.TempDir(), "cordloom.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.CheckpointAndClose() }()
	m, err := NewManager(Options{
		Store: st, Dir: t.TempDir(), VerifyKey: pub,
		Client:         &ReleaseClient{BaseURL: failSrv.URL, Repo: "o/r"},
		DefaultEnabled: true, DefaultIntervalMin: 30,
	})
	if err != nil {
		t.Fatal(err)
	}

	m.onTimer(context.Background())
	status := m.Status()
	if status.FailCount != 1 {
		t.Fatalf("FailCount=%d want 1", status.FailCount)
	}
	// Timer must be re-armed from the POST-check state: ~60m out, not the
	// pre-check 30m that the old tick() would have scheduled.
	want := time.Now().Add(60 * time.Minute).Unix()
	if status.NextCheckAt <= 0 || status.NextCheckAt < want-90 || status.NextCheckAt > want+90 {
		t.Fatalf("NextCheckAt=%d want ~%d (60m backoff)", status.NextCheckAt, want)
	}
	m.mu.Lock()
	armed := m.timer != nil
	m.mu.Unlock()
	if !armed {
		t.Fatal("timer not re-armed after onTimer")
	}
}

func TestNotifySettingsChangedPersistsNextCheck(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	fg := newFakeGitHub(t, &ReleaseInfo{TagName: "v0.3.0"}, nil)
	m := newTestManager(t, fg, t.TempDir(), pub)
	ctx := context.Background()

	m.NotifySettingsChanged()
	raw, ok := m.opts.Store.GetSetting(ctx, settingState)
	if !ok {
		t.Fatal("update_state not persisted")
	}
	var p persisted
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		t.Fatal(err)
	}
	want := time.Now().Add(30 * time.Minute).Unix()
	if p.NextCheckAt < want-60 || p.NextCheckAt > want+60 {
		t.Fatalf("persisted NextCheckAt=%d want ~%d", p.NextCheckAt, want)
	}

	// Interval edit → next schedule follows the new interval.
	_ = m.opts.Store.SetSetting(ctx, settingIntervalMin, "60")
	m.NotifySettingsChanged()
	raw, _ = m.opts.Store.GetSetting(ctx, settingState)
	_ = json.Unmarshal([]byte(raw), &p)
	want = time.Now().Add(60 * time.Minute).Unix()
	if p.NextCheckAt < want-60 || p.NextCheckAt > want+60 {
		t.Fatalf("after interval change NextCheckAt=%d want ~%d", p.NextCheckAt, want)
	}
}

func TestManagerCancelInCompletionWindow(t *testing.T) {
	setReleaseVersion(t, "v0.3.0")
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	rel, files := signedRelease(t, "v0.4.0", priv, nil)
	fg := newFakeGitHub(t, rel, files)
	m := newTestManager(t, fg, t.TempDir(), pub)

	// Land the cancel after verification but before the pending mark.
	dlAlmostDone = func() { m.CancelPending() }
	defer func() { dlAlmostDone = nil }()

	m.check(context.Background(), false)
	st := m.Status()
	if st.Pending != nil {
		t.Fatal("cancel in completion window must not leave pending")
	}
	if st.LastResult != "cancelled" {
		t.Fatalf("LastResult=%q want cancelled (err=%q)", st.LastResult, st.LastError)
	}
	if _, err := os.Stat(filepath.Join(m.opts.Dir, "v0.4.0")); !os.IsNotExist(err) {
		t.Fatal("cancelled payload directory was not removed")
	}
	if st.FailCount != 0 {
		t.Fatalf("user cancel must not count as failure, FailCount=%d", st.FailCount)
	}
}

func TestManagerPrunesStalePendingOnBootAndUpToDateCheck(t *testing.T) {
	setReleaseVersion(t, "v0.5.0")
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	fg := newFakeGitHub(t, &ReleaseInfo{TagName: "v0.5.0", Name: "v0.5.0"}, nil)
	dbPath := filepath.Join(t.TempDir(), "cordloom.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	ctx := context.Background()

	// Seed a stale pending payload matching the running version (v0.5.0).
	staleDir := t.TempDir()
	staleRaw, _ := json.Marshal(persisted{
		Pending: &PendingInfo{Version: "v0.5.0", Path: filepath.Join(staleDir, "v0.5.0", "bin")},
	})
	if err := st.SetSetting(ctx, settingState, string(staleRaw)); err != nil {
		t.Fatal(err)
	}
	m, err := NewManager(Options{
		Store:              st,
		Client:             &ReleaseClient{BaseURL: fg.srv.URL, Repo: "o/r"},
		Dir:                t.TempDir(),
		VerifyKey:          pub,
		DefaultEnabled:     true,
		DefaultIntervalMin: 30,
	})
	if err != nil {
		t.Fatal(err)
	}
	if p := m.PendingSnapshot(); p != nil {
		t.Fatalf("expected stale pending v0.5.0 cleared on boot, got %+v", p)
	}
	rawAfter, _ := st.GetSetting(ctx, settingState)
	var pAfter persisted
	if err := json.Unmarshal([]byte(rawAfter), &pAfter); err != nil {
		t.Fatal(err)
	}
	if pAfter.Pending != nil {
		t.Fatalf("expected persisted pending cleared on boot, got %+v", pAfter.Pending)
	}

	// A strictly newer pending payload (v0.6.0) must be preserved on boot.
	newerRaw, _ := json.Marshal(persisted{
		Pending: &PendingInfo{Version: "v0.6.0", Path: filepath.Join(staleDir, "v0.6.0", "bin")},
	})
	if err := st.SetSetting(ctx, settingState, string(newerRaw)); err != nil {
		t.Fatal(err)
	}
	m2, err := NewManager(Options{
		Store:              st,
		Client:             &ReleaseClient{BaseURL: fg.srv.URL, Repo: "o/r"},
		Dir:                t.TempDir(),
		VerifyKey:          pub,
		DefaultEnabled:     true,
		DefaultIntervalMin: 30,
	})
	if err != nil {
		t.Fatal(err)
	}
	if p := m2.PendingSnapshot(); p == nil || p.Version != "v0.6.0" {
		t.Fatalf("expected newer pending v0.6.0 preserved on boot, got %+v", p)
	}

	// An already-up-to-date check must clear stale pending (v0.5.0).
	m2.SetPendingForTest(PendingInfo{Version: "v0.5.0", Path: filepath.Join(staleDir, "v0.5.0", "bin")})
	m2.check(ctx, true)
	if p := m2.PendingSnapshot(); p != nil {
		t.Fatalf("expected stale pending cleared on up-to-date check, got %+v", p)
	}
}
