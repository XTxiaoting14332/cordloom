package update

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"cordloom/internal/store"
	"cordloom/internal/version"
)

// manager.go — the auto-update engine: periodic GitHub release checks,
// verified background downloads, persisted state, an audit log, and the
// P1-1 idle gate that detects a safe version-switch window (idle.go).
// Installation and rollback arrive in P1-2/P1-3; a verified download is
// marked "pending" and is NEVER executed by this package alone.

const (
	settingEnabled      = "update_enabled"
	settingIntervalMin  = "update_interval_min"
	settingState        = "update_state"
	minCheckIntervalMin = 5
	maxCheckIntervalMin = 1440
	maxBackoff          = 24 * time.Hour
)

// Options configures a Manager.
type Options struct {
	Store  *store.Store
	Client *ReleaseClient // nil → defaults (public GitHub repo)
	Dir    string         // download directory for verified payloads
	Now    func() time.Time
	Logger *slog.Logger
	// DefaultEnabled/DefaultIntervalMin come from config file; DB settings
	// (written by the WebUI) override them at runtime.
	DefaultEnabled     bool
	DefaultIntervalMin int
	// VerifyKey overrides the embedded release public key (tests only).
	VerifyKey ed25519.PublicKey
	// ActivityProbe samples in-flight daemon work for the idle gate (P1-1).
	// nil means idle can never be confirmed — fail closed, never switch.
	ActivityProbe ProbeFunc
	// Switch hooks engage entry protection and perform the version switch
	// (P1-2). nil or nil Switch leaves the manager in detect-only mode.
	Switch *SwitchHooks
	// Suppression, when set, blocks auto-install of versions that already
	// failed an upgrade (crash-loop protection, P1-3). Shared with the
	// boot-time rollback path via the on-disk suppressed.json.
	Suppression *Suppression
	// IdleWindow is the continuous idle time required before a switch
	// attempt (default 60s). IdlePoll is the probe cadence (default 5s).
	IdleWindow time.Duration
	IdlePoll   time.Duration
}

// PendingInfo describes a downloaded, signature-verified release awaiting
// the P1 installer.
type PendingInfo struct {
	Version string `json:"version"`
	Path    string `json:"path"`
	Size    int64  `json:"size"`
	// SHA256 is the manifest-verified payload digest recorded at download
	// time. The installer re-hashes the on-disk payload and refuses to
	// install when it is absent (unverified persisted state) or mismatched.
	SHA256 string `json:"sha256,omitempty"`
	Notes  string `json:"notes"`
	// Reason explains why it has not been installed yet. In P0 this is
	// always the honest "installer not yet enabled" note.
	Reason string `json:"reason"`
}

// LatestInfo describes the newest release seen at last check.
type LatestInfo struct {
	Version     string `json:"version"`
	Name        string `json:"name"`
	Notes       string `json:"notes"`
	PublishedAt string `json:"published_at"`
	AssetName   string `json:"asset_name"`
	Unsigned    bool   `json:"unsigned"`
}

// Status is the API-facing snapshot.
type Status struct {
	CurrentVersion string       `json:"current_version"`
	Commit         string       `json:"commit"`
	BuildDate      string       `json:"build_date"`
	Platform       string       `json:"platform"`
	RunMode        string       `json:"run_mode"`
	IsDev          bool         `json:"is_dev"`
	Enabled        bool         `json:"enabled"`
	IntervalMin    int          `json:"interval_min"`
	LastCheckAt    int64        `json:"last_check_at"`
	NextCheckAt    int64        `json:"next_check_at"`
	Latest         *LatestInfo  `json:"latest,omitempty"`
	Pending        *PendingInfo `json:"pending,omitempty"`
	Checking       bool         `json:"checking"`
	Downloading    bool         `json:"downloading"`
	LastError      string       `json:"last_error"`
	FailCount      int          `json:"fail_count"`
	LastResult     string       `json:"last_result"`
	// P1-1 idle-gate snapshot: continuous idle time while a payload is
	// pending, the last probe sample, and switch/drain state.
	IdleForSec    int64               `json:"idle_for_sec"`
	IdleWindowSec int64               `json:"idle_window_sec"`
	ReadyToSwitch bool                `json:"ready_to_switch"`
	Switching     bool                `json:"switching"`
	Draining      bool                `json:"draining"`
	Activity      map[string]int      `json:"activity,omitempty"`
	Events        []store.UpdateEvent `json:"events,omitempty"`
}

// persisted is the JSON blob stored under settings["update_state"].
type persisted struct {
	LastCheckAt int64        `json:"last_check_at"`
	NextCheckAt int64        `json:"next_check_at"`
	Latest      *LatestInfo  `json:"latest,omitempty"`
	Pending     *PendingInfo `json:"pending,omitempty"`
	LastError   string       `json:"last_error"`
	FailCount   int          `json:"fail_count"`
	LastResult  string       `json:"last_result"`
}

// Manager owns the check/download lifecycle.
type Manager struct {
	opts        Options
	state       persisted
	mu          sync.Mutex
	checking    bool
	checkDone   chan struct{}
	downloading bool
	cancelDl    context.CancelFunc
	dlCancelReq bool // user asked to cancel while a download is in flight
	timer       *time.Timer
	changed     chan struct{}
	stopCh      chan struct{}
	stopOnce    sync.Once
	// P1-1 idle-gate state (all under mu).
	idleSince     time.Time
	idleFor       time.Duration
	lastActivity  map[string]int
	switching     bool
	draining      bool
	readyNotified bool
	probeGap      bool // last probe tick errored/busy: next idle tick re-anchors fresh
	// Hub-side untrusted mirror cache state (protected by mirrorMu).
	mirrorMu       sync.Mutex
	mirrorLatest   *ReleaseInfo
	mirrorLatestAt time.Time
	mirrorInFlight map[string]*mirrorCall
}

// NewManager builds a Manager and loads persisted state.
func NewManager(opts Options) (*Manager, error) {
	if opts.Store == nil {
		return nil, fmt.Errorf("update manager requires a store")
	}
	if opts.Client == nil {
		opts.Client = &ReleaseClient{}
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.DefaultIntervalMin <= 0 {
		opts.DefaultIntervalMin = 30
	}
	m := &Manager{
		opts:    opts,
		changed: make(chan struct{}, 1),
		stopCh:  make(chan struct{}),
	}
	m.loadState()
	m.drainRolledBackMarker()
	return m, nil
}

// drainRolledBackMarker converts the on-disk rollback marker (written by
// Journal.MarkRolledBack on either the in-child or supervisor path) into a
// one-shot audit event, then removes it. Runs once at boot; a missing or
// corrupt marker is ignored.
func (m *Manager) drainRolledBackMarker() {
	if m.opts.Suppression == nil || m.opts.Suppression.Root == "" {
		return
	}
	p := RolledBackMarkerPath(m.opts.Suppression.Root)
	b, err := os.ReadFile(p)
	if err != nil {
		return
	}
	_ = os.Remove(p)
	var mk RolledBackMarker
	if err := json.Unmarshal(b, &mk); err != nil {
		return
	}
	m.record("rolled_back", mk.To, fmt.Sprintf("health check failed; restored %s", mk.PrevVer))
}

func (m *Manager) loadState() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	raw, ok := m.opts.Store.GetSetting(ctx, settingState)
	if !ok || raw == "" {
		return
	}
	_ = json.Unmarshal([]byte(raw), &m.state)
	if m.pruneStalePendingLocked() {
		m.saveState()
	}
}

func (m *Manager) pruneStalePendingLocked() bool {
	if m.state.Pending == nil || version.IsDev() {
		return false
	}
	if IsNewerVersion(m.state.Pending.Version, version.Version) {
		return false
	}
	m.state.Pending = nil
	m.idleSince = time.Time{}
	m.idleFor = 0
	m.readyNotified = false
	m.probeGap = false
	return true
}

func (m *Manager) saveState() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b, err := json.Marshal(&m.state)
	if err != nil {
		return
	}
	if err := m.opts.Store.SetSetting(ctx, settingState, string(b)); err != nil {
		m.opts.Logger.Warn("persist update state failed", "err", err)
	}
}

func (m *Manager) record(kind, ver, detail string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := m.opts.Store.AddUpdateEvent(ctx, kind, ver, detail); err != nil {
		m.opts.Logger.Warn("record update event failed", "err", err)
	}
}

// Enabled resolves auto-update on/off: DB setting > config default.
func (m *Manager) Enabled() bool {
	en, err := m.EnabledStrict()
	if err != nil {
		return m.opts.DefaultEnabled
	}
	return en
}

// EnabledStrict is Enabled but reports settings-read failures instead of
// silently falling back — the install path must refuse to proceed when
// the on/off flag cannot be read.
func (m *Manager) EnabledStrict() (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	raw, ok, err := m.opts.Store.GetSettingStrict(ctx, settingEnabled)
	if err != nil {
		return false, fmt.Errorf("read %s: %w", settingEnabled, err)
	}
	if ok {
		switch strings.ToLower(strings.TrimSpace(raw)) {
		case "1", "true", "on", "yes":
			return true, nil
		case "0", "false", "off", "no":
			return false, nil
		}
	}
	return m.opts.DefaultEnabled, nil
}

// SetPendingForTest injects a pending payload into persisted state
// (tests only — production pending marks come from verified downloads).
func (m *Manager) SetPendingForTest(p PendingInfo) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state.Pending = &p
}

// PendingSnapshot returns a copy of the pending payload, or nil.
func (m *Manager) PendingSnapshot() *PendingInfo {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state.Pending == nil {
		return nil
	}
	p := *m.state.Pending
	return &p
}

// Suppressed reports whether version already failed an upgrade.
func (m *Manager) Suppressed(v string) bool {
	return m.opts.Suppression != nil && m.opts.Suppression.IsSuppressed(v, m.opts.Now(), 0)
}

// Interval resolves the check interval: DB setting (clamped 5–1440) >
// config default.
func (m *Manager) Interval() time.Duration {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if n := m.opts.Store.GetSettingInt(ctx, settingIntervalMin, 0); n > 0 {
		return time.Duration(clampInt(n, minCheckIntervalMin, maxCheckIntervalMin)) * time.Minute
	}
	return time.Duration(clampInt(m.opts.DefaultIntervalMin, minCheckIntervalMin, maxCheckIntervalMin)) * time.Minute
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// NotifyChanged wakes the scheduler loop so interval/enabled edits apply
// without a restart. Called by the WebUI settings handler.
func (m *Manager) NotifyChanged() {
	select {
	case m.changed <- struct{}{}:
	default:
	}
}

// NotifySettingsChanged persists a fresh NextCheckAt derived from the new
// settings, then wakes the loop. Keeps the in-memory timer, the persisted
// schedule and the WebUI display in agreement.
func (m *Manager) NotifySettingsChanged() {
	m.mu.Lock()
	m.state.NextCheckAt = m.opts.Now().Add(m.nextDelay()).Unix()
	m.saveState()
	m.mu.Unlock()
	m.NotifyChanged()
}

// Run is the background loop: first check shortly after boot, then on the
// configured interval until ctx is cancelled. It also drives the P1-1 idle
// gate that watches for a safe version-switch window.
func (m *Manager) Run(ctx context.Context) {
	go m.idleLoop(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-m.changed:
			m.reschedule(ctx)
		case <-m.timerCh():
			m.onTimer(ctx)
		}
	}
}

// timerCh returns the current timer's channel, initialising a short first
// delay on first use.
func (m *Manager) timerCh() <-chan time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.timer == nil {
		m.timer = time.NewTimer(m.firstDelay())
	}
	return m.timer.C
}

func (m *Manager) firstDelay() time.Duration {
	// Honor a persisted schedule: if the daemon restarted before the stored
	// NextCheckAt, wait for it instead of hammering the API every boot.
	now := m.opts.Now()
	if m.state.NextCheckAt > now.Unix() {
		return time.Duration(m.state.NextCheckAt-now.Unix()) * time.Second
	}
	d := m.Interval()
	if d > time.Minute {
		return time.Minute
	}
	return d
}

// reschedule is called with the loop mutex discipline: it only runs from
// Run's single goroutine, so plain timer swaps are safe.
func (m *Manager) reschedule(ctx context.Context) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.timer != nil {
		m.timer.Stop()
	}
	m.timer = time.NewTimer(m.nextDelay())
}

// nextDelay computes when the next automatic check should fire, honoring
// failure backoff: interval * 2^failCount capped at 24h.
func (m *Manager) nextDelay() time.Duration {
	d := m.Interval()
	if m.state.FailCount > 0 {
		shift := m.state.FailCount
		if shift > 4 {
			shift = 4
		}
		d = d << shift
		if d > maxBackoff {
			d = maxBackoff
		}
	}
	return d
}

// onTimer handles a fired automatic check. The next timer is armed only
// AFTER the check completes, so failure backoff and interval edits are
// reflected in both the real timer and the persisted NextCheckAt.
func (m *Manager) onTimer(ctx context.Context) {
	m.mu.Lock()
	if m.timer != nil {
		m.timer.Stop()
	}
	m.timer = nil
	m.mu.Unlock()

	if m.Enabled() {
		m.check(ctx, false)
	}
	m.reschedule(ctx)
}

// CheckNow triggers an immediate check (manual "check now" button). It is
// asynchronous: callers get the current Status right away. When it finishes
// it re-plans the automatic schedule so a manual failure backoff or a fresh
// NextCheckAt is honored by the timer too.
func (m *Manager) CheckNow() {
	m.startManualCheck()
}

func (m *Manager) startManualCheck() (<-chan struct{}, bool) {
	m.mu.Lock()
	if m.checking {
		ch := m.checkDone
		m.mu.Unlock()
		return ch, false
	}
	ch := make(chan struct{})
	m.checking = true
	m.checkDone = ch
	m.mu.Unlock()

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
		defer cancel()
		m.runCheckBody(ctx, true, ch)
		m.NotifyChanged()
	}()
	return ch, true
}

// CheckSync waits for any in-flight check to finish, runs a fresh check cycle
// and waits for it to complete (or for ctx to be cancelled), returning Status.
// The underlying check runs detached like CheckNow so cancelling a coordination
// wait never pollutes FailCount with spurious context-canceled errors.
func (m *Manager) CheckSync(ctx context.Context) Status {
	for {
		ch, started := m.startManualCheck()
		if ch != nil {
			select {
			case <-ch:
			case <-ctx.Done():
				return m.Status()
			}
		}
		if started {
			return m.Status()
		}
	}
}

// SuppressVersion records a failed upgrade target so the manager never
// auto-installs it again (and clears any pending payload for it).
func (m *Manager) SuppressVersion(v string) {
	if m.opts.Suppression == nil {
		return
	}
	m.opts.Suppression.Suppress(v, m.opts.Now())
	_ = m.opts.Suppression.Save()
	m.mu.Lock()
	if m.state.Pending != nil && m.state.Pending.Version == v {
		m.state.Pending = nil
		m.idleSince = time.Time{}
		m.idleFor = 0
		m.readyNotified = false
		m.probeGap = false
		m.saveState()
	}
	m.mu.Unlock()
}

// CancelPending drops a downloaded-but-not-installed update and its files.
// If a download is still in flight it is aborted and the pending payload is
// never resurrected once the aborted transfer unwinds.
func (m *Manager) CancelPending() {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.downloading {
		m.dlCancelReq = true
		if m.cancelDl != nil {
			m.cancelDl()
		}
	}
	if m.state.Pending != nil {
		_ = os.RemoveAll(filepath.Dir(m.state.Pending.Path))
		m.state.Pending = nil
		m.idleSince = time.Time{}
		m.idleFor = 0
		m.readyNotified = false
		m.probeGap = false
		m.saveState()
		m.record("cancelled", "", "pending update discarded")
	}
}

// Shutdown stops timers and any in-flight download.
func (m *Manager) Shutdown() {
	m.stopOnce.Do(func() { close(m.stopCh) })
	m.mu.Lock()
	if m.timer != nil {
		m.timer.Stop()
	}
	if m.cancelDl != nil {
		m.cancelDl()
	}
	m.mu.Unlock()
}

// Status returns the API snapshot.
func (m *Manager) Status() Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := Status{
		CurrentVersion: version.Version,
		Commit:         version.Commit,
		BuildDate:      version.Date,
		Platform:       PlatformString(),
		RunMode:        RunMode(),
		IsDev:          version.IsDev(),
		Enabled:        m.Enabled(),
		IntervalMin:    int(m.Interval() / time.Minute),
		LastCheckAt:    m.state.LastCheckAt,
		NextCheckAt:    m.state.NextCheckAt,
		Latest:         m.state.Latest,
		Pending:        m.state.Pending,
		Checking:       m.checking,
		Downloading:    m.downloading,
		LastError:      m.state.LastError,
		FailCount:      m.state.FailCount,
		LastResult:     m.state.LastResult,
		IdleForSec:     int64(m.idleFor / time.Second),
		IdleWindowSec:  int64(m.idleWindow() / time.Second),
		ReadyToSwitch:  m.readyNotified,
		Switching:      m.switching,
		Draining:       m.draining,
	}
	if m.lastActivity != nil {
		st.Activity = make(map[string]int, len(m.lastActivity))
		for k, v := range m.lastActivity {
			st.Activity[k] = v
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if evs, err := m.opts.Store.ListUpdateEvents(ctx, 20); err == nil {
		st.Events = evs
	}
	return st
}

// PlatformString renders GOOS/GOARCH for display.
func PlatformString() string {
	return version.Platform()
}

// check runs one release-check cycle. manual=true bypasses the enabled
// gate (the WebUI "check now" button works even when auto-update is off).
func (m *Manager) check(ctx context.Context, manual bool) {
	m.mu.Lock()
	if m.checking {
		m.mu.Unlock()
		return
	}
	ch := make(chan struct{})
	m.checking = true
	m.checkDone = ch
	m.mu.Unlock()
	m.runCheckBody(ctx, manual, ch)
}

func (m *Manager) runCheckBody(ctx context.Context, manual bool, ch chan struct{}) {
	defer func() {
		m.mu.Lock()
		m.checking = false
		m.checkDone = nil
		close(ch)
		m.mu.Unlock()
	}()

	if version.IsDev() {
		m.finishCheck("skipped", "", "development build has no release version")
		return
	}
	if !manual && !m.Enabled() {
		return
	}

	rel, err := m.opts.Client.LatestRelease(ctx)
	if err != nil {
		m.failCheck(fmt.Sprintf("check failed: %v", err))
		return
	}
	if rel.Draft || rel.Prerelease {
		m.finishCheck("skipped", rel.TagName, "draft/prerelease ignored")
		return
	}
	if !IsNewerVersion(rel.TagName, version.Version) {
		m.mu.Lock()
		m.pruneStalePendingLocked()
		m.state.Latest = &LatestInfo{
			Version:     rel.TagName,
			Name:        rel.Name,
			Notes:       truncate(rel.Body, 4000),
			PublishedAt: rel.PublishedAt,
		}
		m.mu.Unlock()
		m.finishCheck("ok", rel.TagName, "already up to date")
		return
	}

	// Newer release found — ensure a verified payload is staged.
	asset := version.AssetName()
	ra := rel.FindAsset(asset)
	if ra == nil {
		m.failCheck(fmt.Sprintf("release %s has no asset for %s", rel.TagName, asset))
		return
	}
	// A version that already failed an upgrade is suppressed: never
	// download or attempt it again automatically (crash-loop protection).
	if m.opts.Suppression != nil && m.opts.Suppression.IsSuppressed(rel.TagName, m.opts.Now(), 0) {
		m.mu.Lock()
		if m.state.Pending != nil && m.state.Pending.Version == rel.TagName {
			m.state.Pending = nil
			m.idleSince = time.Time{}
			m.idleFor = 0
			m.readyNotified = false
			m.probeGap = false
			m.saveState()
		}
		m.mu.Unlock()
		m.finishCheck("ok", rel.TagName, "suppressed: version failed a previous upgrade")
		return
	}
	wantPending := rel.TagName
	m.mu.Lock()
	upToDate := m.state.Pending != nil && m.state.Pending.Version == wantPending
	m.mu.Unlock()
	if upToDate {
		m.finishCheck("ok", rel.TagName, "verified download already pending")
		return
	}

	if err := m.downloadAndVerify(ctx, rel, ra); err != nil {
		var ve *verifyError
		if errors.As(err, &ve) {
			return // already recorded with its own backoff semantics
		}
		if m.consumeDlCancel() || errors.Is(err, context.Canceled) {
			m.finishCheck("cancelled", rel.TagName, "download cancelled")
			return
		}
		m.failCheck(err.Error())
		return
	}
}

// consumeDlCancel reports and clears a pending user cancel request.
func (m *Manager) consumeDlCancel() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.dlCancelReq
	m.dlCancelReq = false
	return c
}

// verifyError marks failures that downloadAndVerify already persisted
// (signature/manifest refusal) so check() does not double-count backoff.
type verifyError struct{ msg string }

func (e *verifyError) Error() string { return e.msg }

// dlAlmostDone is a test-only hook fired after the binary verifies and
// before the pending mark, letting tests land a cancel inside the
// completion window. Always nil in production.
var dlAlmostDone func()

// downloadAndVerify fetches manifest+signature+binary, verifies both, and
// records the payload as pending. Caller holds no locks.
func (m *Manager) downloadAndVerify(ctx context.Context, rel *ReleaseInfo, ra *ReleaseAsset) error {
	tag := strings.TrimPrefix(rel.TagName, "v")
	dir := filepath.Join(m.opts.Dir, "v"+tag)
	binPath := filepath.Join(dir, ra.Name)

	m.mu.Lock()
	m.downloading = true
	m.dlCancelReq = false
	dlCtx, cancel := context.WithCancel(ctx)
	m.cancelDl = cancel
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.downloading = false
		m.cancelDl = nil
		m.mu.Unlock()
	}()

	// 1. Manifest + signature (small files).
	sumsAsset := rel.FindAsset(sumsAssetName)
	sigAsset := rel.FindAsset(sigAssetName)
	if sumsAsset == nil || sigAsset == nil {
		return m.rejectUnsigned(rel, "release lacks SHA256SUMS/signature assets")
	}
	sumsPath := filepath.Join(dir, sumsAssetName)
	sigPath := filepath.Join(dir, sigAssetName)
	if _, err := m.opts.Client.DownloadReleaseAsset(dlCtx, rel.TagName, sumsAsset, sumsPath); err != nil {
		return fmt.Errorf("download manifest: %w", err)
	}
	if _, err := m.opts.Client.DownloadReleaseAsset(dlCtx, rel.TagName, sigAsset, sigPath); err != nil {
		return fmt.Errorf("download signature: %w", err)
	}
	manifest, err := os.ReadFile(sumsPath)
	if err != nil {
		return err
	}
	sigBytes, err := os.ReadFile(sigPath)
	if err != nil {
		return err
	}

	pub := m.opts.VerifyKey
	if pub == nil {
		pub, err = ReleasePublicKey()
		if err != nil {
			return err
		}
	}
	if err := VerifyManifestSignature(pub, manifest, sigBytes); err != nil {
		return m.rejectSigned(rel, fmt.Sprintf("signature verification failed: %v", err))
	}
	sums, err := ParseSHA256SUMS(manifest)
	if err != nil {
		return m.rejectSigned(rel, fmt.Sprintf("bad manifest: %v", err))
	}

	// 2. Binary. The signed manifest MUST cover this exact asset — a missing
	// entry is a refusal, not a skip (fail-closed).
	sum, err := m.opts.Client.DownloadReleaseAsset(dlCtx, rel.TagName, ra, binPath)
	if err != nil {
		return fmt.Errorf("download %s: %w", ra.Name, err)
	}
	want, ok := sums[ra.Name]
	if !ok {
		return m.rejectSigned(rel, fmt.Sprintf("%s missing from signed SHA256SUMS", ra.Name))
	}
	if sum != want {
		return m.rejectSigned(rel, fmt.Sprintf("%s sha256 mismatch", ra.Name))
	}
	fi, err := os.Stat(binPath)
	if err != nil {
		return err
	}
	// Payloads are executables; make the staged binary runnable for P1.
	_ = os.Chmod(binPath, 0o755)

	// 3. Mark pending — but never resurrect a payload the user cancelled
	// while the last bytes were in flight. State writes stay under m.mu.
	if dlAlmostDone != nil {
		dlAlmostDone()
	}
	m.mu.Lock()
	if m.dlCancelReq {
		m.dlCancelReq = false
		m.state.LastResult = "cancelled"
		m.saveState()
		m.mu.Unlock()
		_ = os.RemoveAll(dir)
		m.record("cancelled", rel.TagName, "download cancelled before install")
		return &verifyError{msg: "download cancelled"}
	}
	defer m.mu.Unlock()
	m.state.Pending = &PendingInfo{
		Version: rel.TagName,
		Path:    binPath,
		Size:    fi.Size(),
		SHA256:  want,
		Notes:   truncate(rel.Body, 4000),
		Reason:  "downloaded and verified; installs automatically after the idle window",
	}
	m.idleSince = time.Time{}
	m.idleFor = 0
	m.readyNotified = false
	m.probeGap = false
	m.state.Latest = &LatestInfo{
		Version: rel.TagName, Name: rel.Name, Notes: truncate(rel.Body, 4000),
		PublishedAt: rel.PublishedAt, AssetName: ra.Name,
	}
	m.state.LastError = ""
	m.state.FailCount = 0
	m.state.LastResult = "downloaded"
	m.state.LastCheckAt = m.opts.Now().Unix()
	m.state.NextCheckAt = m.opts.Now().Add(m.Interval()).Unix()
	m.saveState()
	m.record("downloaded", rel.TagName, fmt.Sprintf("%s verified (%d bytes)", ra.Name, fi.Size()))
	m.opts.Logger.Info("update downloaded and verified", "version", rel.TagName, "size", fi.Size())
	return nil
}

// rejectUnsigned/rejectSigned record a verification refusal. They return a
// plain error so the check is marked failed; unsigned releases are NOT
// retried every cycle — LastResult distinguishes them.
func (m *Manager) rejectUnsigned(rel *ReleaseInfo, why string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state.Latest = &LatestInfo{
		Version: rel.TagName, Name: rel.Name, Notes: truncate(rel.Body, 4000),
		PublishedAt: rel.PublishedAt, Unsigned: true,
	}
	m.state.LastError = why + "; auto-install refused"
	m.state.LastResult = "unsigned"
	m.state.LastCheckAt = m.opts.Now().Unix()
	m.state.NextCheckAt = m.opts.Now().Add(m.Interval()).Unix()
	m.saveState()
	m.record("failed", rel.TagName, m.state.LastError)
	return &verifyError{msg: m.state.LastError}
}

func (m *Manager) rejectSigned(rel *ReleaseInfo, why string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	// Remove any partially staged payload.
	if m.state.Pending != nil && m.state.Pending.Version == rel.TagName {
		m.state.Pending = nil
		m.idleSince = time.Time{}
		m.idleFor = 0
		m.readyNotified = false
		m.probeGap = false
	}
	m.state.LastError = why
	m.state.LastResult = "verify_failed"
	m.state.FailCount++
	m.state.LastCheckAt = m.opts.Now().Unix()
	m.state.NextCheckAt = m.opts.Now().Add(m.nextDelay()).Unix()
	// Drop the partially staged payload directory for this tag.
	_ = os.RemoveAll(filepath.Join(m.opts.Dir, "v"+strings.TrimPrefix(rel.TagName, "v")))
	m.saveState()
	m.record("failed", rel.TagName, why)
	return &verifyError{msg: why}
}

func (m *Manager) finishCheck(result, ver, detail string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state.LastResult = result
	m.state.LastError = ""
	if result == "ok" || result == "skipped" {
		m.state.FailCount = 0
	}
	m.state.LastCheckAt = m.opts.Now().Unix()
	m.state.NextCheckAt = m.opts.Now().Add(m.nextDelay()).Unix()
	m.saveState()
	m.record(result, ver, detail)
}

func (m *Manager) failCheck(msg string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.state.LastError = msg
	m.state.LastResult = "error"
	m.state.FailCount++
	m.state.LastCheckAt = m.opts.Now().Unix()
	m.state.NextCheckAt = m.opts.Now().Add(m.nextDelay()).Unix()
	m.saveState()
	m.record("failed", "", msg)
	m.opts.Logger.Warn("update check failed", "err", msg, "fail_count", m.state.FailCount)
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

// --- helpers shared with cmd/sumsign ---

// SignManifest produces the raw ed25519 signature over the manifest bytes.
// Used by tests and cmd/sumsign; production signing happens in CI.
func SignManifest(priv ed25519.PrivateKey, manifest []byte) []byte {
	return ed25519.Sign(priv, manifest)
}

// EncodeSigBase64 renders a signature for the .sig asset (base64, one line).
func EncodeSigBase64(sig []byte) string {
	return base64.StdEncoding.EncodeToString(sig)
}
