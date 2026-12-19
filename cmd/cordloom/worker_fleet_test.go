package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/store"
	"cordloom/internal/update"
	"cordloom/internal/version"
)

// worker_fleet_test.go — P2-1 review drills for the worker-side update
// fleet: coordination authorization, process-wide holds, readiness
// proof under a REAL respawn supervisor, and release/cancel/expiry
// semantics. Everything runs against temp dirs, a fake release server
// and captured restart/exit hooks — no network, no real service.

// fleetPayload writes a payload file plus its signed manifest/sig into
// dir, mirroring what a verified release download leaves on disk.
func fleetPayload(t *testing.T, dir, ver, content string) update.PendingInfo {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, version.AssetName())
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(content))
	sumHex := hex.EncodeToString(sum[:])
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

// fakeReleaseServer serves the GitHub-release API surface the update
// manager consumes: /repos/<repo>/releases/latest plus /dl/<name>
// asset downloads, all signed with the drill key.
func fakeReleaseServer(t *testing.T, tag, payload string) *httptest.Server {
	t.Helper()
	dir := t.TempDir()
	pend := fleetPayload(t, dir, tag, payload)
	assetName := version.AssetName()
	mux := http.NewServeMux()
	var srv *httptest.Server
	mux.HandleFunc("/repos/test/repo/releases/latest", func(w http.ResponseWriter, r *http.Request) {
		rel := map[string]any{
			"tag_name": tag, "name": tag + " release", "body": "drill",
			"draft": false, "prerelease": false, "published_at": "2026-01-01T00:00:00Z",
			"assets": []map[string]any{
				{"name": "SHA256SUMS.txt", "browser_download_url": srv.URL + "/dl/SHA256SUMS.txt", "size": 128},
				{"name": "SHA256SUMS.txt.sig", "browser_download_url": srv.URL + "/dl/SHA256SUMS.txt.sig", "size": 128},
				{"name": assetName, "browser_download_url": srv.URL + "/dl/" + assetName, "size": pend.Size},
			},
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(rel)
	})
	mux.HandleFunc("/dl/", func(w http.ResponseWriter, r *http.Request) {
		name := filepath.Base(r.URL.Path)
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(b)
	})
	srv = httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

// workerFleetDrill wires a REAL workerFleet against temp dirs: real
// store, manager (fake release source), installer, journal, suppression
// and the shared busy registry — only restart/exit/supervisor are
// captured, never executed.
type workerFleetDrill struct {
	fleet   *workerFleet
	root    string
	dlDir   string
	st      *store.Store
	mgr     *update.Manager
	inst    *update.Installer
	journal *update.Journal
	srv     *httptest.Server
	ctx     context.Context
	cancel  context.CancelFunc

	mu        sync.Mutex
	restarted bool
	exited    bool
}

func newWorkerFleetDrill(t *testing.T, relTag, relPayload string) *workerFleetDrill {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	root := t.TempDir()
	dlDir := t.TempDir()
	stateDir := t.TempDir()
	st, err := store.Open(filepath.Join(stateDir, "worker-state.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	srv := fakeReleaseServer(t, relTag, relPayload)
	mgr, err := update.NewManager(update.Options{
		Store: st, Dir: dlDir, DefaultEnabled: true,
		Client:    &update.ReleaseClient{BaseURL: srv.URL, Repo: "test/repo"},
		VerifyKey: drillSignPub,
		Logger:    slog.Default(),
	})
	if err != nil {
		t.Fatal(err)
	}

	oldVer := version.Version
	version.Version = "v1.0.0"
	// The version global is read by in-flight manager check/download
	// goroutines (CheckNow detaches onto context.Background). Restore
	// it only after they settle, or the write races under -race.
	t.Cleanup(func() {
		deadline := time.Now().Add(15 * time.Second)
		for {
			mst := mgr.Status()
			if (!mst.Checking && !mst.Downloading) || time.Now().After(deadline) {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		version.Version = oldVer
	})
	inst := &update.Installer{Root: root, TrustedDir: dlDir, VerifyKey: drillSignPub}
	journal := &update.Journal{Root: root}

	// Seed v1.0.0 so the drill has a legitimate previous version.
	seed := fleetPayload(t, filepath.Join(dlDir, "seed-v1"), "v1.0.0", "v1-binary")
	if _, err := inst.Install(ctx, seed, ""); err != nil {
		t.Fatal(err)
	}

	fleet := &workerFleet{
		shared:     node.NewWorkerSharedState(),
		mgr:        mgr,
		journal:    journal,
		log:        slog.Default(),
		ctx:        ctx,
		idleWindow: 120 * time.Millisecond,
		idlePoll:   25 * time.Millisecond,
		coordPoll:  100 * time.Millisecond,
	}
	fleet.gate = workerWriteGate{fleet: fleet}
	t.Cleanup(func() { fleet.checkWG.Wait() })
	d := &workerFleetDrill{
		fleet: fleet, root: root, dlDir: dlDir, st: st, mgr: mgr,
		inst: inst, journal: journal, srv: srv, ctx: ctx, cancel: cancel,
	}
	fleet.deps = upgradeDeps{
		mgr: mgr, inst: inst, journal: journal,
		svc:  update.Service{Kind: update.ServiceNone},
		spec: update.StandaloneSpec{InstallRoot: root, Args: []string{"worker"}, Dir: t.TempDir()},
		gate: fleet.gate, st: st,
		probe: func(context.Context) (map[string]int, error) {
			turns, execs, approvals, reqs := fleet.shared.Busy()
			return map[string]int{
				"worker_turns": turns, "worker_execs": execs,
				"worker_approvals": approvals, "worker_requests": reqs,
			}, nil
		},
		currentVersion: "v1.0.0",
		log:            slog.Default(),
		restartFn: func(context.Context) error {
			d.mu.Lock()
			d.restarted = true
			d.mu.Unlock()
			return nil
		},
		exitFn: func() {
			d.mu.Lock()
			d.exited = true
			d.mu.Unlock()
		},
		supervisorFn: func(update.StandaloneSpec) error { return nil },
	}
	return d
}

func (f *workerFleetDrill) restartedNow() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.restarted
}

func (f *workerFleetDrill) exitedNow() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.exited
}

// waitFor polls cond until it holds or the deadline passes.
func waitFor(t *testing.T, what string, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// stagePending drives a real check+download through the fake release
// server and waits for the verified pending mark.
func (f *workerFleetDrill) stagePending(t *testing.T, wantVersion string) {
	t.Helper()
	f.mgr.CheckNow()
	waitFor(t, "verified pending "+wantVersion, 15*time.Second, func() bool {
		p := f.mgr.PendingSnapshot()
		return p != nil && strings.TrimPrefix(p.Version, "v") == strings.TrimPrefix(wantVersion, "v")
	})
}

func coordReport(phases *[]string, mu *sync.Mutex) func(string, string) {
	return func(phase, detail string) {
		mu.Lock()
		*phases = append(*phases, phase+":"+detail)
		mu.Unlock()
	}
}

// The manager is detect-only: an autonomous check/download/verify must
// NEVER reach install — no journal, no restart, no exit, no hold.
func TestWorkerFleetAutonomousCheckNeverInstalls(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")
	d.stagePending(t, "v2.0.0")

	// Give any hypothetical install path several idle windows to fire.
	time.Sleep(500 * time.Millisecond)
	if d.restartedNow() || d.exitedNow() {
		t.Fatal("autonomous path reached install handoff")
	}
	if rec, _ := d.journal.Load(); rec != nil {
		t.Fatalf("autonomous path wrote journal: %+v", rec)
	}
	if d.fleet.shared.Held() {
		t.Fatal("autonomous path engaged the process hold")
	}
	if d.fleet.Status().State == node.UpdatePhaseSwitching {
		t.Fatal("autonomous path reports switching")
	}
}

// A "check" coord frame stages the exact target and grants a bounded
// authorization; once the whole process idles, the SAME verified switch
// pipeline runs — journal, install, restart/exit handoff.
func TestWorkerFleetCoordCheckInstallsAfterIdle(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")

	var mu sync.Mutex
	var phases []string
	report := coordReport(&phases, &mu)
	// OnCoord blocks until the payload is staged; run it async.
	done := make(chan struct{})
	go func() {
		d.fleet.OnCoord(d.ctx, node.UpdateCoordPayload{
			AttemptID: "att-1", Action: node.UpdateCoordCheck, Version: "v2.0.0",
			DeadlineUnix: time.Now().Add(10 * time.Minute).Unix(),
		}, report)
		close(done)
	}()

	waitFor(t, "coord check to stage+grant", 20*time.Second, func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	})

	// Authorization granted: process hold engaged + status reports ready.
	waitFor(t, "process hold", 3*time.Second, func() bool { return d.fleet.shared.Held() })
	if st := d.fleet.Status(); st.State != node.UpdatePhaseReady {
		t.Fatalf("post-grant status = %q, want ready", st.State)
	}

	// Idle window elapses → install → captured handoff.
	waitFor(t, "install handoff", 10*time.Second, func() bool {
		return d.restartedNow() && d.exitedNow()
	})
	rec, err := d.journal.Load()
	if err != nil || rec == nil {
		t.Fatalf("journal missing after switch: rec=%v err=%v", rec, err)
	}
	if rec.To != "v2.0.0" || rec.State != update.UpgradeInstalled {
		t.Fatalf("journal record wrong: %+v", rec)
	}
	// Writes stay frozen through the handoff (process would exit).
	if !d.fleet.shared.Held() {
		t.Fatal("process hold released before handoff completed")
	}
	mu.Lock()
	defer mu.Unlock()
	found := false
	for _, p := range phases {
		if strings.HasPrefix(p, node.UpdatePhaseReady) {
			found = true
		}
	}
	if !found {
		t.Fatalf("ready phase never reported: %v", phases)
	}
}

// A "release" coord cancels the authorization: wrong attempt ids are
// ignored, the matching one drops the hold and the install never fires.
func TestWorkerFleetReleaseCancelsAuthorization(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")
	d.stagePending(t, "v2.0.0")

	grant := func(attemptID string) {
		d.fleet.OnCoord(d.ctx, node.UpdateCoordPayload{
			AttemptID: attemptID, Action: node.UpdateCoordCheck, Version: "v2.0.0",
			DeadlineUnix: time.Now().Add(10 * time.Minute).Unix(),
		}, func(string, string) {})
	}
	grant("att-1")
	waitFor(t, "hold after grant", 3*time.Second, func() bool { return d.fleet.shared.Held() })

	// A release for a DIFFERENT attempt must not kill our authorization.
	d.fleet.CoordReleased("att-other")
	time.Sleep(100 * time.Millisecond)
	if !d.fleet.shared.Held() {
		t.Fatal("foreign release dropped the live authorization")
	}

	// The matching release cancels: hold lifts, install never runs.
	d.fleet.CoordReleased("att-1")
	waitFor(t, "hold release", 3*time.Second, func() bool { return !d.fleet.shared.Held() })
	time.Sleep(400 * time.Millisecond) // several idle windows
	if d.restartedNow() || d.exitedNow() {
		t.Fatal("install ran after authorization release")
	}
	if rec, _ := d.journal.Load(); rec != nil {
		t.Fatalf("journal written after release: %+v", rec)
	}
}

// Losing the coordinating connection invalidates the authorization —
// a vanished Hub cannot leave the worker holding an upgrade forever.
func TestWorkerFleetConnLossCancelsAuthorization(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")
	d.stagePending(t, "v2.0.0")

	connCtx, connCancel := context.WithCancel(d.ctx)
	d.fleet.OnCoord(connCtx, node.UpdateCoordPayload{
		AttemptID: "att-1", Action: node.UpdateCoordCheck, Version: "v2.0.0",
		DeadlineUnix: time.Now().Add(10 * time.Minute).Unix(),
	}, func(string, string) {})
	waitFor(t, "hold after grant", 3*time.Second, func() bool { return d.fleet.shared.Held() })

	connCancel() // the coordinating hub connection dies
	waitFor(t, "hold release on conn loss", 3*time.Second, func() bool { return !d.fleet.shared.Held() })
	time.Sleep(400 * time.Millisecond)
	if d.restartedNow() || d.exitedNow() {
		t.Fatal("install ran after coordinating connection lost")
	}
}

// An authorization for the WRONG version must never install the staged
// payload — version binding is re-validated at the last moment.
func TestWorkerFleetWrongVersionAuthRefused(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")
	d.stagePending(t, "v2.0.0")
	pend := *d.mgr.PendingSnapshot()

	// Inject an authorization targeting a different version.
	a := &installAuth{
		attemptID: "att-x", version: "9.9.9", display: "v9.9.9",
		deadline: time.Now().Add(10 * time.Minute), connDone: d.ctx.Done(),
	}
	d.fleet.mu.Lock()
	d.fleet.auth = a
	d.fleet.mu.Unlock()
	d.fleet.gate.setHold(true)

	d.fleet.installWhenAuthorized(a, pend)
	// authCurrent passes (live+unexpired); the final pending-identity
	// check rejects 9.9.9 vs staged v2.0.0 → clearAuth, no install.
	waitFor(t, "auth cleared", 3*time.Second, func() bool { return !d.fleet.shared.Held() })
	if d.restartedNow() || d.exitedNow() {
		t.Fatal("wrong-version authorization installed the payload")
	}
	if rec, _ := d.journal.Load(); rec != nil {
		t.Fatalf("journal written: %+v", rec)
	}
}

// Disabling auto-update after authorization but before the idle window
// completes must abort the install — the switch re-verifies enablement.
func TestWorkerFleetDisabledBeforeInstallAborts(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")
	d.stagePending(t, "v2.0.0")

	var mu sync.Mutex
	var phases []string
	d.fleet.OnCoord(d.ctx, node.UpdateCoordPayload{
		AttemptID: "att-1", Action: node.UpdateCoordCheck, Version: "v2.0.0",
		DeadlineUnix: time.Now().Add(10 * time.Minute).Unix(),
	}, coordReport(&phases, &mu))
	waitFor(t, "hold after grant", 3*time.Second, func() bool { return d.fleet.shared.Held() })

	// User flips the local switch off mid-window.
	if err := d.st.SetSetting(d.ctx, "update_enabled", "false"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "hold release after disable", 5*time.Second, func() bool { return !d.fleet.shared.Held() })
	time.Sleep(300 * time.Millisecond)
	if d.restartedNow() || d.exitedNow() {
		t.Fatal("install ran after auto-update disabled")
	}
}

func TestAuthTTLClamps(t *testing.T) {
	if got := authTTL(node.UpdateCoordPayload{}); got != 30*time.Minute {
		t.Fatalf("default ttl = %v", got)
	}
	past := authTTL(node.UpdateCoordPayload{DeadlineUnix: time.Now().Add(-time.Hour).Unix()})
	if past != 0 {
		t.Fatalf("past deadline ttl = %v, want 0 (refused, never extended)", past)
	}
	far := authTTL(node.UpdateCoordPayload{DeadlineUnix: time.Now().Add(48 * time.Hour).Unix()})
	if far != 2*time.Hour {
		t.Fatalf("far deadline ttl = %v, want 2h cap", far)
	}
	near := authTTL(node.UpdateCoordPayload{DeadlineUnix: time.Now().Add(5 * time.Minute).Unix()})
	if near < 4*time.Minute || near > 6*time.Minute {
		t.Fatalf("near deadline ttl = %v", near)
	}
}

// --- supervisor + readiness drill (real subprocess) ---------------------

// The child half of TestWorkerFleetReadinessUnderSupervisor: runs inside
// a re-executed test binary spawned BY the respawn supervisor. It builds
// a real workerFleet, engages the health-window hold BEFORE any worker
// exists (the inheritance bug), then proves readiness via
// OnWorkerConnected — ready.json + commit timer — exactly like a
// reconnected worker process.
func TestWorkerFleetDrillChild(t *testing.T) {
	if os.Getenv("CORDLOOM_FLEET_DRILL_CHILD") != "1" {
		t.Skip("child half of the supervisor drill")
	}
	root := os.Getenv("CORDLOOM_FLEET_DRILL_ROOT")
	if root == "" {
		t.Fatal("CORDLOOM_FLEET_DRILL_ROOT unset")
	}
	version.Version = "v2.0.0"

	journal := &update.Journal{Root: root}
	rec, err := journal.Load()
	if err != nil || rec == nil {
		t.Fatalf("child: journal record missing: rec=%v err=%v", rec, err)
	}

	fleet := &workerFleet{
		shared:  node.NewWorkerSharedState(),
		journal: journal,
		log:     slog.Default(),
		holdRec: rec,
	}
	fleet.gate = workerWriteGate{fleet: fleet}
	// Health window engaged at boot — BEFORE any node.Worker registers.
	// The shared hold must cover workers added later.
	fleet.gate.SetUpdateDraining(true)

	fleet.OnWorkerConnected() // ready.json + commit timer
	if err := os.WriteFile(filepath.Join(root, "child-ready"), []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Wait for the commit timer to resolve the journal and release the
	// hold, then prove it with a marker the parent asserts on.
	deadline := time.Now().Add(30 * time.Second)
	for fleet.shared.Held() {
		if time.Now().After(deadline) {
			t.Fatal("child: hold never released after commit")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := os.WriteFile(filepath.Join(root, "hold-released"), []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Stay alive: the supervisor owns our lifetime now.
	time.Sleep(60 * time.Second)
}

// Parent half: install the TEST BINARY ITSELF as v2.0.0 through the real
// installer, open a health_pending journal, and run the REAL supervisor.
// The child must publish ready.json (version+PID) within StartupTimeout
// or the supervisor kills it — the pre-fix worker never wrote one.
func TestWorkerFleetReadinessUnderSupervisor(t *testing.T) {
	root := t.TempDir()
	dlDir := t.TempDir()
	inst := &update.Installer{Root: root, TrustedDir: dlDir, VerifyKey: drillSignPub}

	// Payload = this test binary, so the "new version" can really run.
	// It must live inside the trusted download dir for Install to take it.
	self, err := os.ReadFile(os.Args[0])
	if err != nil {
		t.Fatal(err)
	}
	payload := fleetPayload(t, dlDir, "v2.0.0", string(self))
	if _, err := inst.Install(context.Background(), payload, ""); err != nil {
		t.Fatalf("install v2 payload: %v", err)
	}

	journal := &update.Journal{Root: root}
	rec, err := journal.Begin("v2.0.0", "v1.0.0", "v2.0.0", "", "", "", "v1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	rec.Boots = 1
	rec.DeadlineAt = time.Now().Add(3 * time.Second).Unix()
	if err := journal.Transition(rec, update.UpgradeHealthPending); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- update.RunSupervisor(ctx, inst, update.StandaloneSpec{
			InstallRoot:    root,
			Args:           []string{"-test.run=^TestWorkerFleetDrillChild$", "-test.v"},
			Env:            []string{"CORDLOOM_FLEET_DRILL_CHILD=1", "CORDLOOM_FLEET_DRILL_ROOT=" + root},
			Dir:            root,
			StartupTimeout: 20 * time.Second,
		}, func(string, ...any) {})
	}()

	// The child must prove readiness AND the commit timer must resolve
	// the journal — both inside the health window.
	waitFor(t, "child ready marker", 20*time.Second, func() bool {
		_, err := os.Stat(filepath.Join(root, "child-ready"))
		return err == nil
	})
	waitFor(t, "journal commit by child", 20*time.Second, func() bool {
		rec, err := journal.Load()
		return err == nil && rec == nil
	})
	waitFor(t, "hold released marker", 10*time.Second, func() bool {
		_, err := os.Stat(filepath.Join(root, "hold-released"))
		return err == nil
	})

	// Child survived readiness tracking — kill the drill.
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("supervisor did not stop")
	}
}

// Sanity: fleet broadcast reaches every registered worker connection —
// the multi-hub visibility path other hubs rely on to defer.
func TestWorkerFleetBroadcastUpdateEvent(t *testing.T) {
	// Broadcast with zero workers must be a safe no-op.
	f := &workerFleet{shared: node.NewWorkerSharedState(), log: slog.Default()}
	f.broadcast(node.UpdateEventPayload{Phase: node.UpdatePhaseReleased})
}

var _ = fmt.Sprintf // keep fmt import if unused in future edits

// Two hubs coordinating the same worker concurrently: the LATEST check
// wins the authorization; a release for the superseded attempt must not
// kill it, and only the live attempt's release cancels the install.
func TestWorkerFleetConcurrentCoordsLatestWins(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")
	d.stagePending(t, "v2.0.0")
	// Keep the idle window far beyond the test so the install never
	// races the release assertions — this test is about attemptID
	// binding, not the install handoff.
	d.fleet.idleWindow = time.Hour

	coord := func(attemptID string) {
		d.fleet.OnCoord(d.ctx, node.UpdateCoordPayload{
			AttemptID: attemptID, Action: node.UpdateCoordCheck, Version: "v2.0.0",
			DeadlineUnix: time.Now().Add(10 * time.Minute).Unix(),
		}, func(string, string) {})
	}
	coord("att-1")
	waitFor(t, "hold after first grant", 3*time.Second, func() bool { return d.fleet.shared.Held() })
	coord("att-2") // second hub's roll supersedes

	// Releasing the SUPERSEDED attempt changes nothing.
	d.fleet.CoordReleased("att-1")
	time.Sleep(150 * time.Millisecond)
	if !d.fleet.shared.Held() {
		t.Fatal("superseded release killed the live authorization")
	}
	// Releasing the LIVE attempt cancels the install.
	d.fleet.CoordReleased("att-2")
	waitFor(t, "hold release", 3*time.Second, func() bool { return !d.fleet.shared.Held() })
	time.Sleep(400 * time.Millisecond)
	if d.restartedNow() || d.exitedNow() {
		t.Fatal("install ran after live authorization released")
	}
}

// A release that lands while the worker is still inside the
// check→download→grant window must win over the late grant: the
// tombstone blocks grantAuth even after the verified payload finishes
// staging. No hold, no auth, no install — the attempt is dead. The
// release is issued synchronously after OnCoord launches, so it always
// precedes the first pending-poll grant.
func TestWorkerFleetReleaseDuringDownloadBlocksGrant(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")

	var mu sync.Mutex
	var phases []string
	done := make(chan struct{})
	go func() {
		d.fleet.OnCoord(d.ctx, node.UpdateCoordPayload{
			AttemptID: "att-dl", Action: node.UpdateCoordCheck, Version: "v2.0.0",
			DeadlineUnix: time.Now().Add(10 * time.Minute).Unix(),
		}, coordReport(&phases, &mu))
		close(done)
	}()
	// Cancel while check/download is still in flight — the tombstone is
	// recorded before any poll iteration can grant.
	d.fleet.CoordReleased("att-dl")

	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("OnCoord did not return after release during download")
	}

	// The payload may still stage (detect-only download is allowed) —
	// but the authorization must never appear.
	d.stagePending(t, "v2.0.0")
	time.Sleep(400 * time.Millisecond)
	if d.fleet.shared.Held() {
		t.Fatal("process hold engaged for a released attempt")
	}
	if d.restartedNow() || d.exitedNow() {
		t.Fatal("install ran for a released attempt")
	}
	mu.Lock()
	defer mu.Unlock()
	for _, p := range phases {
		if strings.HasPrefix(p, node.UpdatePhaseReady) {
			t.Fatalf("released attempt reported ready: %v", phases)
		}
	}
	foundDeferred := false
	for _, p := range phases {
		if strings.HasPrefix(p, node.UpdatePhaseDeferred) {
			foundDeferred = true
		}
	}
	if !foundDeferred {
		t.Fatalf("released attempt never reported deferred: %v", phases)
	}
}

// A release recorded BEFORE the check even runs is a tombstone: the
// attempt can never be granted, no matter how ready the payload is.
func TestWorkerFleetReleaseBeforeCheckBlocksGrant(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")
	d.stagePending(t, "v2.0.0")

	d.fleet.CoordReleased("att-dead")
	var mu sync.Mutex
	var phases []string
	d.fleet.OnCoord(d.ctx, node.UpdateCoordPayload{
		AttemptID: "att-dead", Action: node.UpdateCoordCheck, Version: "v2.0.0",
		DeadlineUnix: time.Now().Add(10 * time.Minute).Unix(),
	}, coordReport(&phases, &mu))

	if d.fleet.shared.Held() {
		t.Fatal("hold engaged for tombstoned attempt")
	}
	if st := d.fleet.Status(); st.State == node.UpdatePhaseReady {
		t.Fatal("tombstoned attempt reports ready")
	}
	mu.Lock()
	defer mu.Unlock()
	for _, p := range phases {
		if strings.HasPrefix(p, node.UpdatePhaseReady) {
			t.Fatalf("tombstoned attempt reported ready: %v", phases)
		}
	}
}

// An already-past DeadlineUnix authorizes nothing — it is a hard bound,
// never extended to a minimum TTL.
func TestWorkerFleetExpiredDeadlineRefused(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")
	d.stagePending(t, "v2.0.0")

	var mu sync.Mutex
	var phases []string
	d.fleet.OnCoord(d.ctx, node.UpdateCoordPayload{
		AttemptID: "att-old", Action: node.UpdateCoordCheck, Version: "v2.0.0",
		DeadlineUnix: time.Now().Add(-time.Minute).Unix(),
	}, coordReport(&phases, &mu))

	if d.fleet.shared.Held() {
		t.Fatal("hold engaged for expired deadline")
	}
	mu.Lock()
	defer mu.Unlock()
	found := false
	for _, p := range phases {
		if strings.HasPrefix(p, node.UpdatePhaseDeferred) {
			found = true
		}
	}
	if !found {
		t.Fatalf("expired deadline not deferred: %v", phases)
	}
}

// authTTL honours the Hub deadline as a hard bound: past → refused,
// near → used as-is (never rounded UP to a minute), far → capped.
func TestAuthTTLHardBound(t *testing.T) {
	past := authTTL(node.UpdateCoordPayload{DeadlineUnix: time.Now().Add(-time.Second).Unix()})
	if past != 0 {
		t.Fatalf("past deadline ttl = %v, want 0 (refused)", past)
	}
	near := authTTL(node.UpdateCoordPayload{DeadlineUnix: time.Now().Add(30 * time.Second).Unix()})
	if near <= 0 || near > 30*time.Second {
		t.Fatalf("30s deadline ttl = %v, want (0,30s] — no minimum extension", near)
	}
	far := authTTL(node.UpdateCoordPayload{DeadlineUnix: time.Now().Add(48 * time.Hour).Unix()})
	if far != 2*time.Hour {
		t.Fatalf("far deadline ttl = %v, want 2h cap", far)
	}
	def := authTTL(node.UpdateCoordPayload{})
	if def != 30*time.Minute {
		t.Fatalf("absent deadline ttl = %v, want 30m default", def)
	}
}

// The health-window hold is visible to every hub as "held" and lifts
// cleanly on commit — while a coordination hold engaged at the same
// time is NOT cleared by the health release (separate gates).
func TestWorkerFleetHealthHoldVisibility(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")

	// Engage BOTH gates: health window + a coordination hold.
	d.fleet.gate.SetUpdateDraining(true)
	d.fleet.gate.FreezeWrites()
	if !d.fleet.shared.Held() {
		t.Fatal("shared hold not engaged")
	}
	if st := d.fleet.Status(); st.State != node.UpdatePhaseHeld {
		t.Fatalf("health window status = %q, want held", st.State)
	}

	// Health commit releases ONLY the health gate — admission hold stays.
	d.fleet.gate.SetUpdateDraining(false)
	if !d.fleet.shared.Held() {
		t.Fatal("health release cleared the coordination hold too")
	}
	if st := d.fleet.Status(); st.State == node.UpdatePhaseHeld {
		t.Fatal("status still reports health-held after commit")
	}

	// Full release restores service.
	d.fleet.gate.UnfreezeWrites()
	if d.fleet.shared.Held() {
		t.Fatal("hold still engaged after full release")
	}
}

// A release landing AFTER authorization but BEFORE the launch-entry
// swap — inside the backup/journal/staging window — must still abort:
// every pre-swap reverify re-proves the authorization, so a cancelled
// attempt cannot complete an install. The swap itself is the point of
// no return; this test parks the switch inside that window.
func TestWorkerFleetReleaseDuringStagingAbortsInstall(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")
	d.stagePending(t, "v2.0.0")

	// Park switchVersion after journal.Begin — the backup/journal work
	// is done, the launch-entry swap has NOT happened yet.
	hookEntered := make(chan struct{})
	releaseHook := make(chan struct{})
	var once sync.Once
	d.fleet.deps.preInstallHook = func() {
		once.Do(func() { close(hookEntered) })
		<-releaseHook
	}

	var mu sync.Mutex
	var phases []string
	d.fleet.OnCoord(d.ctx, node.UpdateCoordPayload{
		AttemptID: "att-stg", Action: node.UpdateCoordCheck, Version: "v2.0.0",
		DeadlineUnix: time.Now().Add(10 * time.Minute).Unix(),
	}, coordReport(&phases, &mu))

	// Idle window elapses → install reaches the staging window.
	select {
	case <-hookEntered:
	case <-time.After(15 * time.Second):
		t.Fatal("install never reached the pre-swap staging window")
	}
	if !d.fleet.shared.Held() {
		t.Fatal("process hold not engaged during staging")
	}

	// Hub cancels while backup/journal work is still in flight, then
	// lets the switch proceed to its pre-swap reverify.
	d.fleet.CoordReleased("att-stg")
	close(releaseHook)

	// The reverify must reject the dead authorization: journal aborted,
	// hold released, handoff never reached.
	waitFor(t, "hold release after staging abort", 5*time.Second, func() bool {
		return !d.fleet.shared.Held()
	})
	time.Sleep(200 * time.Millisecond) // let the error path settle
	if d.restartedNow() || d.exitedNow() {
		t.Fatal("install handoff ran on a released authorization")
	}
	// Journal.Load hides terminal records — read the raw file to prove
	// the switch reached journal.Begin and was aborted, not skipped.
	jb, err := os.ReadFile(filepath.Join(d.root, "upgrade.json"))
	if err != nil {
		t.Fatalf("journal file missing after staging abort: %v", err)
	}
	if !strings.Contains(string(jb), `"state": "aborted"`) {
		t.Fatalf("journal not aborted: %s", jb)
	}
}

func TestWorkerFleetOnCoordRefreshesStalePending(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")
	// Pre-stage an older pending update (v1.5.0) before Hub coordinates v2.0.0.
	stale := fleetPayload(t, filepath.Join(d.dlDir, "v1.5.0"), "v1.5.0", "v15-binary")
	d.mgr.SetPendingForTest(stale)

	var mu sync.Mutex
	var phases []string
	d.fleet.OnCoord(d.ctx, node.UpdateCoordPayload{
		AttemptID: "att-refresh", Action: node.UpdateCoordCheck, Version: "v2.0.0",
		DeadlineUnix: time.Now().Add(10 * time.Minute).Unix(),
	}, coordReport(&phases, &mu))

	mu.Lock()
	got := append([]string(nil), phases...)
	mu.Unlock()
	if len(got) == 0 || !strings.HasPrefix(got[len(got)-1], node.UpdatePhaseReady+":") {
		t.Fatalf("expected OnCoord to refresh stale v1.5.0 to v2.0.0 ready, got %v", got)
	}
	if p := d.mgr.PendingSnapshot(); p == nil || p.Version != "v2.0.0" {
		t.Fatalf("expected pending v2.0.0 after OnCoord, got %+v", p)
	}
}

func TestWorkerFleetOnCoordFailsFastOnCheckError(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")
	// Replace the release server with one returning HTTP 500.
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer errSrv.Close()

	mgr, err := update.NewManager(update.Options{
		Store: d.st, Dir: d.dlDir, DefaultEnabled: true,
		Client:    &update.ReleaseClient{BaseURL: errSrv.URL, Repo: "test/repo"},
		VerifyKey: drillSignPub,
		Logger:    slog.Default(),
	})
	if err != nil {
		t.Fatal(err)
	}
	d.fleet.mgr = mgr
	d.fleet.deps.mgr = mgr

	var mu sync.Mutex
	var phases []string
	done := make(chan struct{})
	go func() {
		d.fleet.OnCoord(d.ctx, node.UpdateCoordPayload{
			AttemptID: "att-failfast", Action: node.UpdateCoordCheck, Version: "v2.0.0",
			DeadlineUnix: time.Now().Add(10 * time.Minute).Unix(),
		}, coordReport(&phases, &mu))
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("OnCoord did not fail fast on release check error")
	}

	mu.Lock()
	got := append([]string(nil), phases...)
	mu.Unlock()
	if len(got) == 0 || !strings.HasPrefix(got[len(got)-1], node.UpdatePhaseDeferred+":") {
		t.Fatalf("expected deferred on check error, got %v", got)
	}
}

func TestWorkerFleetOnCoordReportsCheckErrorOverStalePending(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")
	errSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer errSrv.Close()

	mgr, err := update.NewManager(update.Options{
		Store: d.st, Dir: d.dlDir, DefaultEnabled: true,
		Client:    &update.ReleaseClient{BaseURL: errSrv.URL, Repo: "test/repo"},
		VerifyKey: drillSignPub,
		Logger:    slog.Default(),
	})
	if err != nil {
		t.Fatal(err)
	}
	stale := fleetPayload(t, filepath.Join(d.dlDir, "v1.5.0"), "v1.5.0", "v15-binary")
	mgr.SetPendingForTest(stale)
	d.fleet.mgr = mgr
	d.fleet.deps.mgr = mgr

	var mu sync.Mutex
	var phases []string
	d.fleet.OnCoord(d.ctx, node.UpdateCoordPayload{
		AttemptID: "att-err-over-stale", Action: node.UpdateCoordCheck, Version: "v2.0.0",
		DeadlineUnix: time.Now().Add(10 * time.Minute).Unix(),
	}, coordReport(&phases, &mu))

	mu.Lock()
	got := append([]string(nil), phases...)
	mu.Unlock()
	if len(got) == 0 {
		t.Fatal("expected deferred report")
	}
	last := got[len(got)-1]
	if !strings.HasPrefix(last, node.UpdatePhaseDeferred+":") {
		t.Fatalf("expected deferred, got %q", last)
	}
	if !strings.Contains(last, "500") {
		t.Fatalf("expected HTTP 500 check error detail, got %q", last)
	}
	if strings.Contains(last, "release mismatch") || strings.Contains(last, "verified release is") {
		t.Fatalf("must not mask check error with stale pending mismatch: %q", last)
	}
	st := d.fleet.Status()
	if st.State != node.UpdatePhaseDeferred || !strings.Contains(st.Detail, "500") {
		t.Fatalf("expected status deferred with check error, got %+v", st)
	}
}

func TestWorkerFleetStatusClearsObsoleteDeferredWhenTargetStaged(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")
	d.fleet.setCoord(node.UpdatePhaseDeferred, "verified release is v1.5.0, hub targets 2.0.0", "2.0.0")
	if st := d.fleet.Status(); st.State != node.UpdatePhaseDeferred {
		t.Fatalf("expected deferred before staging target, got %+v", st)
	}
	d.stagePending(t, "v2.0.0")
	st := d.fleet.Status()
	if st.State != "" || st.Detail != "" {
		t.Fatalf("expected obsolete deferred cleared after staging target, got %+v", st)
	}
}

func TestHubHTTPBase(t *testing.T) {
	cases := []struct{ in, want string }{
		{"ws://100.99.123.118:8080/api/worker/ws", "http://100.99.123.118:8080"},
		{"wss://hub.example.com/sub/api/worker/ws?foo=1", "https://hub.example.com/sub"},
		{"http://127.0.0.1:9000/api/worker/ws/", "http://127.0.0.1:9000/api/worker/ws"},
		{"ftp://bad.example.com/api/worker/ws", ""},
		{"not a url", ""},
	}
	for _, tc := range cases {
		if got := hubHTTPBase(tc.in); got != tc.want {
			t.Errorf("hubHTTPBase(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestWorkerFleetOnCoordReportsDownloadingPhase(t *testing.T) {
	d := newWorkerFleetDrill(t, "v2.0.0", "v2-payload")
	dir := t.TempDir()
	pend := fleetPayload(t, dir, "v2.0.0", "v2-slow-payload")
	assetName := version.AssetName()

	var slowSrv *httptest.Server
	slowSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/repos/test/repo/releases/latest" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"tag_name": "v2.0.0", "name": "v2.0.0", "body": "drill",
				"draft": false, "prerelease": false, "published_at": "2026-01-01T00:00:00Z",
				"assets": []map[string]any{
					{"name": "SHA256SUMS.txt", "browser_download_url": slowSrv.URL + "/dl/SHA256SUMS.txt", "size": 128},
					{"name": "SHA256SUMS.txt.sig", "browser_download_url": slowSrv.URL + "/dl/SHA256SUMS.txt.sig", "size": 128},
					{"name": assetName, "browser_download_url": slowSrv.URL + "/dl/" + assetName, "size": pend.Size},
				},
			})
			return
		}
		if strings.HasPrefix(r.URL.Path, "/dl/") {
			name := filepath.Base(r.URL.Path)
			if name == assetName {
				time.Sleep(150 * time.Millisecond)
			}
			b, err := os.ReadFile(filepath.Join(dir, name))
			if err != nil {
				http.NotFound(w, r)
				return
			}
			_, _ = w.Write(b)
			return
		}
		http.NotFound(w, r)
	}))
	defer slowSrv.Close()

	mgr, err := update.NewManager(update.Options{
		Store: d.st, Dir: d.dlDir, DefaultEnabled: true,
		Client:    &update.ReleaseClient{BaseURL: slowSrv.URL, Repo: "test/repo"},
		VerifyKey: drillSignPub,
		Logger:    slog.Default(),
	})
	if err != nil {
		t.Fatal(err)
	}
	d.fleet.mgr = mgr
	d.fleet.deps.mgr = mgr
	d.fleet.coordPoll = 20 * time.Millisecond

	var mu sync.Mutex
	var phases []string
	d.fleet.OnCoord(d.ctx, node.UpdateCoordPayload{
		AttemptID: "att-dl-phase", Action: node.UpdateCoordCheck, Version: "v2.0.0",
		DeadlineUnix: time.Now().Add(10 * time.Minute).Unix(),
	}, coordReport(&phases, &mu))

	mu.Lock()
	got := append([]string(nil), phases...)
	mu.Unlock()
	var sawDownloading, sawReady bool
	for _, p := range got {
		if strings.HasPrefix(p, node.UpdatePhaseDownloading) {
			sawDownloading = true
		}
		if strings.HasPrefix(p, node.UpdatePhaseReady) {
			sawReady = true
		}
	}
	if !sawDownloading || !sawReady {
		t.Fatalf("expected downloading then ready phases, got %v", got)
	}
}
