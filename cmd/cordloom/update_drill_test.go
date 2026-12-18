package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/runtime"
	"cordloom/internal/scheduler"
	"cordloom/internal/store"
	"cordloom/internal/update"
	"cordloom/internal/version"
)

// drillSignKey is a throwaway release-signing keypair; every staged
// payload gets a manifest signed with it, mirroring production releases.
var (
	drillSignPriv = func() ed25519.PrivateKey {
		_, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			panic(err)
		}
		return priv
	}()
	drillSignPub = drillSignPriv.Public().(ed25519.PublicKey)
)

// upgradeDrillFixture wires switchVersion against temp dirs: a temp install
// root, temp download dir, temp SQLite DB and a mock-free scheduler. The
// service restart and self-stop are captured, never executed.
type upgradeDrillFixture struct {
	root    string
	dlDir   string
	st      *store.Store
	sched   *scheduler.Scheduler
	mgr     *update.Manager
	inst    *update.Installer
	journal *update.Journal
	svc     update.Service
	spec    update.StandaloneSpec
	deps    upgradeDeps

	restarted      bool
	exited         bool
	probeBusy      bool
	supervisorErr  error
	supervisorSpec update.StandaloneSpec
	supervisorCall int
}

func newUpgradeDrill(t *testing.T) *upgradeDrillFixture {
	t.Helper()
	ctx := context.Background()
	root := t.TempDir()
	dlDir := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "cordloom.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	coord := approval.NewCoordinator(st, nil)
	sched := scheduler.New(st, map[string]runtime.Runtime{}, coord, nil, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	mgr, err := update.NewManager(update.Options{Store: st, Dir: dlDir, DefaultEnabled: true})
	if err != nil {
		t.Fatal(err)
	}
	inst := &update.Installer{Root: root, TrustedDir: dlDir, VerifyKey: drillSignPub}
	journal := &update.Journal{Root: root}
	supp, err := update.LoadSuppression(root)
	if err != nil {
		t.Fatal(err)
	}
	f := &upgradeDrillFixture{
		root: root, dlDir: dlDir, st: st, sched: sched, mgr: mgr,
		inst: inst, journal: journal,
		svc:  update.Service{Kind: update.ServiceNone},
		spec: update.StandaloneSpec{InstallRoot: root, Args: []string{"-config", "x.toml"}, Dir: t.TempDir()},
	}
	f.deps = upgradeDeps{
		mgr: mgr, inst: inst, journal: journal, svc: f.svc, spec: f.spec,
		gate: sched, st: st, currentVersion: "v1.0.0", log: slog.Default(),
		probe: func(context.Context) (map[string]int, error) {
			if f.probeBusy {
				return map[string]int{"late_work": 1}, nil
			}
			return map[string]int{}, nil
		},
		restartFn: func(context.Context) error {
			f.restarted = true
			return nil
		},
		exitFn: func() { f.exited = true },
		supervisorFn: func(spec update.StandaloneSpec) error {
			f.supervisorCall++
			f.supervisorSpec = spec
			return f.supervisorErr
		},
	}
	_ = supp
	_ = ctx
	return f
}

func (f *upgradeDrillFixture) writePayload(t *testing.T, ver, content string) update.PendingInfo {
	t.Helper()
	dir := filepath.Join(f.dlDir, "dl-"+ver)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, version.AssetName())
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(content))
	sumHex := hex.EncodeToString(sum[:])
	// Signed manifest + signature beside the payload, as the release
	// pipeline publishes them — install now re-verifies both.
	manifest := []byte(sumHex + "  " + version.AssetName() + "\n")
	if err := os.WriteFile(filepath.Join(dir, "SHA256SUMS.txt"), manifest, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "SHA256SUMS.txt.sig"),
		[]byte(update.EncodeSigBase64(update.SignManifest(drillSignPriv, manifest))+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return update.PendingInfo{Version: ver, Path: p, SHA256: sumHex, Size: int64(len(content))}
}

// seedV1 installs v1.0.0 through the real installer so the drill has a
// legitimate "previous version" to roll back to.
func (f *upgradeDrillFixture) seedV1(t *testing.T) {
	t.Helper()
	p := f.writePayload(t, "v1.0.0", "v1-binary")
	if _, err := f.inst.Install(context.Background(), p, ""); err != nil {
		t.Fatal(err)
	}
}

func TestSwitchDrillSuccess(t *testing.T) {
	f := newUpgradeDrill(t)
	f.seedV1(t)
	pend := f.writePayload(t, "v2.0.0", "v2-binary")
	f.mgr.SetPendingForTest(pend)

	if err := switchVersion(context.Background(), pend, f.deps); err != nil {
		t.Fatalf("switchVersion: %v", err)
	}
	if !f.restarted || !f.exited {
		t.Fatal("restart/exit handoff not reached")
	}
	// Launch entry now resolves to v2.
	bin, err := f.inst.BinPath()
	if err != nil {
		t.Fatal(err)
	}
	if bin != f.inst.Current().Payload || f.inst.Current().Version != "v2.0.0" {
		t.Fatalf("launch entry not on v2: bin=%q rec=%+v", bin, f.inst.Current())
	}
	// Consistent DB backup exists and opens.
	if _, err := os.Stat(f.journal.BackupDatabasePath("v2.0.0")); err != nil {
		t.Fatalf("backup missing: %v", err)
	}
	bst, err := store.Open(f.journal.BackupDatabasePath("v2.0.0"))
	if err != nil {
		t.Fatalf("backup does not open: %v", err)
	}
	_ = bst.CheckpointAndClose()
	// Journal records the in-flight transaction for next-boot recovery.
	rec, err := f.journal.Load()
	if err != nil || rec == nil {
		t.Fatalf("journal not persisted: rec=%v err=%v", rec, err)
	}
	if rec.State != update.UpgradeInstalled || rec.From != "v1.0.0" || rec.To != "v2.0.0" {
		t.Fatalf("journal record wrong: %+v", rec)
	}
	if rec.PrevBin == "" || rec.PrevVer != "v1.0.0" {
		t.Fatalf("rollback pointers missing: %+v", rec)
	}
	// Writes stayed frozen through the handoff.
	if !f.sched.WritesFrozen() {
		t.Fatal("writesFrozen released on the success path")
	}
}

func TestSwitchDrillDisabledRefusesBeforeDiskWrites(t *testing.T) {
	f := newUpgradeDrill(t)
	f.seedV1(t)
	pend := f.writePayload(t, "v2.0.0", "v2")
	f.mgr.SetPendingForTest(pend)
	if err := f.st.SetSetting(context.Background(), "update_enabled", "false"); err != nil {
		t.Fatal(err)
	}
	if f.mgr.Enabled() {
		t.Fatal("manager still enabled after setting false")
	}
	if err := switchVersion(context.Background(), pend, f.deps); err == nil {
		t.Fatal("switch proceeded while auto-update disabled")
	}
	// Nothing touched: no versions dir for v2, no journal, no backup.
	if _, err := os.Stat(f.inst.VersionDirForTest("v2.0.0")); !os.IsNotExist(err) {
		t.Fatal("disabled switch staged files")
	}
	if rec, _ := f.journal.Load(); rec != nil {
		t.Fatal("disabled switch wrote a journal record")
	}
	if f.restarted || f.exited {
		t.Fatal("disabled switch reached restart")
	}
}

func TestSwitchDrillHandoffProbeBusyRollsBack(t *testing.T) {
	f := newUpgradeDrill(t)
	f.seedV1(t)
	pend := f.writePayload(t, "v2.0.0", "v2")
	f.mgr.SetPendingForTest(pend)
	f.probeBusy = true

	err := switchVersion(context.Background(), pend, f.deps)
	if err == nil {
		t.Fatal("busy handoff probe did not abort")
	}
	if f.restarted {
		t.Fatal("restart attempted despite busy probe")
	}
	// Launch entry restored to v1 and journal aborted.
	bin, _ := f.inst.BinPath()
	if bin != f.inst.VersionBinaryForTest("v1.0.0") {
		t.Fatalf("rollback did not restore v1 entry: %q", bin)
	}
	if rec, _ := f.journal.Load(); rec != nil {
		t.Fatalf("journal left active after abort: %+v", rec)
	}
	if f.sched.WritesFrozen() {
		t.Fatal("writesFrozen not released on abort")
	}
}

func TestSwitchDrillCorruptPayloadRefused(t *testing.T) {
	f := newUpgradeDrill(t)
	f.seedV1(t)
	pend := f.writePayload(t, "v2.0.0", "v2")
	f.mgr.SetPendingForTest(pend)
	// Tamper: rewrite the payload after recording its hash.
	if err := os.WriteFile(pend.Path, []byte("tampered"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := switchVersion(context.Background(), pend, f.deps); err == nil {
		t.Fatal("corrupt payload was installed")
	}
	if _, err := os.Stat(f.inst.VersionDirForTest("v2.0.0")); !os.IsNotExist(err) {
		t.Fatal("corrupt payload left staged files")
	}
}

// First upgrade from an install.sh-style plain binary: the launch entry
// is a regular file, not a link into versions/. The switch must preserve
// it BEFORE swapping so abort/rollback paths have a real binary to
// re-point at — the pre-fix behavior re-linked the entry to itself (ELOOP).
func TestSwitchDrillPlainEntryFirstUpgrade(t *testing.T) {
	f := newUpgradeDrill(t)
	// Plain binary at the launch entry — NO versions/ layout, NO prior
	// Install. This is exactly what install.sh deploys.
	entry := filepath.Join(f.root, "cordloom")
	oldBin := []byte("v1-plain-binary")
	if err := os.WriteFile(entry, oldBin, 0o755); err != nil {
		t.Fatal(err)
	}
	pend := f.writePayload(t, "v2.0.0", "v2-binary")
	f.mgr.SetPendingForTest(pend)

	if err := switchVersion(context.Background(), pend, f.deps); err != nil {
		t.Fatalf("switchVersion: %v", err)
	}
	// The old binary was preserved under versions/v1.0.0 before the swap.
	preserved := filepath.Join(f.root, "versions", "v1.0.0", "cordloom")
	if b, err := os.ReadFile(preserved); err != nil || string(b) != string(oldBin) {
		t.Fatalf("previous binary not preserved: %q err=%v", b, err)
	}
	// Journal rollback pointer must be the PRESERVED file, never the entry.
	rec, err := f.journal.Load()
	if err != nil || rec == nil {
		t.Fatalf("journal missing: %v", err)
	}
	if rec.PrevBin == "" || filepath.Base(filepath.Dir(rec.PrevBin)) != "v1.0.0" {
		t.Fatalf("PrevBin not preserved version path: %q", rec.PrevBin)
	}
	// Entry resolves to v2.
	bin, err := f.inst.BinPath()
	if err != nil || bin != f.inst.VersionBinaryForTest("v2.0.0") {
		t.Fatalf("entry not on v2: %q err=%v", bin, err)
	}
}

func TestSwitchDrillPlainEntryAbortRestoresRealBinary(t *testing.T) {
	f := newUpgradeDrill(t)
	entry := filepath.Join(f.root, "cordloom")
	oldBin := []byte("v1-plain-binary")
	if err := os.WriteFile(entry, oldBin, 0o755); err != nil {
		t.Fatal(err)
	}
	pend := f.writePayload(t, "v2.0.0", "v2-binary")
	f.mgr.SetPendingForTest(pend)
	f.probeBusy = true // force the post-install abort path

	if err := switchVersion(context.Background(), pend, f.deps); err == nil {
		t.Fatal("busy probe did not abort")
	}
	// Entry must resolve to the PRESERVED v1 binary — a real file, not a
	// self-referential link, and not the new v2.
	bin, err := f.inst.BinPath()
	if err != nil {
		t.Fatalf("BinPath after abort: %v", err)
	}
	preserved := filepath.Join(f.root, "versions", "v1.0.0", "cordloom")
	pabs, _ := filepath.Abs(preserved)
	if bin != pabs {
		t.Fatalf("abort left entry at %q, want preserved %q", bin, pabs)
	}
	if b, err := os.ReadFile(bin); err != nil || string(b) != string(oldBin) {
		t.Fatalf("rolled-back binary content wrong: %q err=%v", b, err)
	}
	// No self-link: resolving the entry must yield a regular file.
	fi, err := os.Stat(bin)
	if err != nil || fi.IsDir() {
		t.Fatalf("rolled-back target unreadable: %v", err)
	}
}

// A managed-service restart that fails AND whose unit does not respawn on
// clean exit must ABORT the switch: entry restored, writes unfrozen, this
// process keeps running — the service never goes offline.
func TestSwitchDrillManagedRestartFailsAborts(t *testing.T) {
	f := newUpgradeDrill(t)
	f.seedV1(t)
	pend := f.writePayload(t, "v2.0.0", "v2")
	f.mgr.SetPendingForTest(pend)
	// Bogus unit: systemctl restart fails, LoadState is not "always".
	f.deps.svc = update.Service{Kind: update.ServiceSystemdUser, Unit: "cordloom-drill-nonexistent.service"}
	f.deps.restartFn = nil // exercise the REAL service path

	if err := switchVersion(context.Background(), pend, f.deps); err == nil {
		t.Fatal("switch succeeded despite failed service restart")
	}
	if f.exited {
		t.Fatal("process exited without a confirmed takeover")
	}
	bin, _ := f.inst.BinPath()
	if bin != f.inst.VersionBinaryForTest("v1.0.0") {
		t.Fatalf("entry not restored to v1: %q", bin)
	}
	if f.sched.WritesFrozen() {
		t.Fatal("writesFrozen not released on handoff abort")
	}
}

// Standalone handoff: supervisor spawn that cannot be confirmed aborts
// the switch instead of exiting into the void. The spec must carry our
// PID so the supervisor waits for our exit before spawning the new
// version.
func TestSwitchDrillSupervisorUnconfirmedAborts(t *testing.T) {
	f := newUpgradeDrill(t)
	f.seedV1(t)
	pend := f.writePayload(t, "v2.0.0", "v2")
	f.mgr.SetPendingForTest(pend)
	f.deps.restartFn = nil
	f.deps.svc = update.Service{Kind: update.ServiceNone}
	f.supervisorErr = errors.New("no heartbeat")

	if err := switchVersion(context.Background(), pend, f.deps); err == nil {
		t.Fatal("switch succeeded without confirmed supervisor")
	}
	if f.exited {
		t.Fatal("exited without supervisor")
	}
	if f.supervisorCall != 1 || f.supervisorSpec.WaitPID != os.Getpid() {
		t.Fatalf("supervisor spec wrong: calls=%d waitpid=%d", f.supervisorCall, f.supervisorSpec.WaitPID)
	}
	bin, _ := f.inst.BinPath()
	if bin != f.inst.VersionBinaryForTest("v1.0.0") {
		t.Fatalf("entry not restored: %q", bin)
	}
	if f.sched.WritesFrozen() {
		t.Fatal("writesFrozen not released")
	}
}

func TestSwitchDrillSupervisorConfirmedExits(t *testing.T) {
	f := newUpgradeDrill(t)
	f.seedV1(t)
	pend := f.writePayload(t, "v2.0.0", "v2")
	f.mgr.SetPendingForTest(pend)
	f.deps.restartFn = nil
	f.deps.svc = update.Service{Kind: update.ServiceNone}

	if err := switchVersion(context.Background(), pend, f.deps); err != nil {
		t.Fatalf("switchVersion: %v", err)
	}
	if !f.exited || f.supervisorCall != 1 {
		t.Fatalf("handoff incomplete: exited=%v calls=%d", f.exited, f.supervisorCall)
	}
}

// installFakeSystemctl puts a stub `systemctl` first in PATH. restartRC
// is the exit code for `systemctl [--user] restart`; restartPolicy is
// what `--property=Restart` reports ("always"/"on-failure"). Unit
// LoadState queries report "loaded" so detection-style probes pass.
func installFakeSystemctl(t *testing.T, restartRC int, restartPolicy string) {
	t.Helper()
	binDir := t.TempDir()
	policy := restartPolicy
	if policy == "" {
		policy = "always"
	}
	fake := "#!/bin/sh\n" +
		"case \" $* \" in\n" +
		"  *\" restart \"*) exit " + strconv.Itoa(restartRC) + ";;\n" +
		"  *\"--property=Restart\"*) echo " + policy + "; exit 0;;\n" +
		"  *\"--property=LoadState\"*) echo loaded; exit 0;;\n" +
		"esac\nexit 1\n"
	if err := os.WriteFile(filepath.Join(binDir, "systemctl"), []byte(fake), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// A managed systemd unit whose `systemctl restart` is DENIED — the
// non-privileged service-account case — still completes the switch when
// the unit policy respawns on clean exit (Restart=always, as shipped):
// the process exits and systemd brings the new version up. No sudo.
func TestSwitchDrillSystemdRestartDeniedRespawnAlways(t *testing.T) {
	f := newUpgradeDrill(t)
	f.seedV1(t)
	pend := f.writePayload(t, "v2.0.0", "v2")
	f.mgr.SetPendingForTest(pend)
	installFakeSystemctl(t, 1, "always")
	f.deps.svc = update.Service{Kind: update.ServiceSystemdSystem, Unit: "cordloom.service"}
	f.deps.restartFn = nil // exercise the REAL service path

	if err := switchVersion(context.Background(), pend, f.deps); err != nil {
		t.Fatalf("switchVersion: %v", err)
	}
	if !f.exited {
		t.Fatal("process did not exit for the respawn handoff")
	}
	bin, _ := f.inst.BinPath()
	if bin != f.inst.VersionBinaryForTest("v2.0.0") {
		t.Fatalf("entry not on v2: %q", bin)
	}
}

// Same denied restart but the unit does NOT respawn on clean exit
// (legacy on-failure unit): nobody can take over → the switch aborts,
// entry restored, writes unfrozen, this process keeps running.
func TestSwitchDrillSystemdRestartDeniedNoRespawnAborts(t *testing.T) {
	f := newUpgradeDrill(t)
	f.seedV1(t)
	pend := f.writePayload(t, "v2.0.0", "v2")
	f.mgr.SetPendingForTest(pend)
	installFakeSystemctl(t, 1, "on-failure")
	f.deps.svc = update.Service{Kind: update.ServiceSystemdSystem, Unit: "cordloom.service"}
	f.deps.restartFn = nil

	if err := switchVersion(context.Background(), pend, f.deps); err == nil {
		t.Fatal("switch succeeded with no possible takeover")
	}
	if f.exited {
		t.Fatal("exited without a confirmed takeover")
	}
	bin, _ := f.inst.BinPath()
	if bin != f.inst.VersionBinaryForTest("v1.0.0") {
		t.Fatalf("entry not restored to v1: %q", bin)
	}
	if f.sched.WritesFrozen() {
		t.Fatal("writesFrozen not released on handoff abort")
	}
}

// The pending payload identity is re-verified immediately before install:
// a cancel/re-download during the window aborts before any binary write.
func TestSwitchDrillPendingChangedAborts(t *testing.T) {
	f := newUpgradeDrill(t)
	f.seedV1(t)
	pend := f.writePayload(t, "v2.0.0", "v2")
	f.mgr.SetPendingForTest(pend)
	// Simulate cancel+redownload: pending now points elsewhere.
	other := f.writePayload(t, "v3.0.0", "v3")
	f.mgr.SetPendingForTest(other)

	if err := switchVersion(context.Background(), pend, f.deps); err == nil {
		t.Fatal("switch proceeded with stale pending identity")
	}
	if _, err := os.Stat(f.inst.VersionDirForTest("v2.0.0")); !os.IsNotExist(err) {
		t.Fatal("stale pending still staged v2")
	}
	bin, _ := f.inst.BinPath()
	if bin != f.inst.VersionBinaryForTest("v1.0.0") {
		t.Fatalf("entry moved: %q", bin)
	}
}

// The commit timer is armed only after readiness; once armed it waits
// out the deadline, commits the journal and releases business writes.
func TestUpgradeCommitTimerCommitsAndReleases(t *testing.T) {
	f := newUpgradeDrill(t)
	f.sched.SetUpdateDraining(true)
	j := &update.Journal{Root: f.root}
	rec := &update.UpgradeRecord{
		ID: "v2.0.0", From: "v1.0.0", To: "v2.0.0",
		State: update.UpgradeHealthPending, Boots: 1,
		DeadlineAt: time.Now().Add(-time.Second).Unix(), // already due
		Created:    time.Now().Unix(),
	}
	if err := j.Save(rec); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		runUpgradeCommitTimer(rec, j, f.sched, slog.Default())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("commit timer never resolved")
	}
	if l, _ := j.Load(); l != nil {
		t.Fatal("journal not committed after deadline")
	}
	if f.sched.UpdateDraining() {
		t.Fatal("business writes still draining after commit")
	}
}

// A journal resolved externally (supervisor commit-on-behalf or a
// rollback) releases writes WITHOUT this process committing.
func TestUpgradeCommitTimerExternalResolutionReleases(t *testing.T) {
	f := newUpgradeDrill(t)
	f.sched.SetUpdateDraining(true)
	j := &update.Journal{Root: f.root} // empty — already resolved
	rec := &update.UpgradeRecord{
		ID: "v2.0.0", From: "v1.0.0", To: "v2.0.0",
		State: update.UpgradeHealthPending, Boots: 1,
		DeadlineAt: time.Now().Add(-time.Second).Unix(),
		Created:    time.Now().Unix(),
	}

	done := make(chan struct{})
	go func() {
		runUpgradeCommitTimer(rec, j, f.sched, slog.Default())
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("commit timer stuck on resolved journal")
	}
	if f.sched.UpdateDraining() {
		t.Fatal("writes still draining after external resolution")
	}
}

func TestSwitchDrillSupervisedSkipsSystemdRestart(t *testing.T) {
	t.Setenv(update.SupervisorEnv, "1")
	f := newUpgradeDrill(t)
	f.seedV1(t)
	pend := f.writePayload(t, "v2.0.0", "v2")
	f.mgr.SetPendingForTest(pend)
	// Broken systemctl would fail if called — supervised path must bypass it.
	installFakeSystemctl(t, 1, "no")
	f.deps.svc = update.Service{Kind: update.ServiceSystemdUser, Unit: "nonexistent-should-not-restart.service"}
	f.deps.restartFn = nil

	if err := switchVersion(context.Background(), pend, f.deps); err != nil {
		t.Fatalf("supervised switchVersion failed: %v", err)
	}
	if !f.exited {
		t.Fatal("supervised switchVersion must exit child cleanly for supervisor handoff")
	}
	bin, _ := f.inst.BinPath()
	if bin != f.inst.VersionBinaryForTest("v2.0.0") {
		t.Fatalf("entry not swapped to v2: %q", bin)
	}
}

func TestPostRollbackBootRestoresCorruptDBFromBackup(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	dbPath := filepath.Join(t.TempDir(), "db", "cordloom.db")

	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SetSetting(ctx, "canary_key", "pre-upgrade-ok"); err != nil {
		t.Fatal(err)
	}

	j := &update.Journal{Root: root}
	backupPath := j.BackupDatabasePath("v2.0.0")
	if err := os.MkdirAll(filepath.Dir(backupPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := st.BackupTo(ctx, backupPath); err != nil {
		t.Fatal(err)
	}
	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}
	backupSHA, err := sha256FileHex(backupPath)
	if err != nil {
		t.Fatal(err)
	}

	prevBin := filepath.Join(root, "versions", "v1.0.0", "cordloom")
	if err := os.MkdirAll(filepath.Dir(prevBin), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(prevBin, []byte("v1"), 0o755); err != nil {
		t.Fatal(err)
	}
	rec, err := j.Begin("v2.0.0", "v1.0.0", "v2.0.0", backupPath, backupSHA, prevBin, "v1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	inst := &update.Installer{Root: root}
	if err := update.RollbackUpgrade(inst, rec); err != nil {
		t.Fatal(err)
	}
	// upgrade.json is cleared on rollback, so upgradeHold is nil on the next boot.
	if l, _ := j.Load(); l != nil {
		t.Fatalf("expected journal cleared on rollback, got %+v", l)
	}

	// Simulate the failed v2 binary leaving a corrupted database on disk.
	if err := os.WriteFile(dbPath, []byte("not-a-sqlite-database"), 0o600); err != nil {
		t.Fatal(err)
	}

	restored, err := openStoreWithUpgradeRestore(ctx, dbPath, root, nil, slog.Default())
	if err != nil {
		t.Fatalf("post-rollback openStoreWithUpgradeRestore failed: %v", err)
	}
	defer restored.CheckpointAndClose()

	all, err := restored.GetAllSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if all["canary_key"] != "pre-upgrade-ok" {
		t.Fatalf("restored DB missing pre-upgrade setting: %+v", all)
	}
	failedMatches, _ := filepath.Glob(dbPath + ".failed-*")
	if len(failedMatches) == 0 {
		t.Fatal("expected failed DB scene preserved under .failed-*")
	}
}
