package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/user"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cordloom/internal/config"
	"cordloom/internal/node"
	"cordloom/internal/store"
	"cordloom/internal/update"
	"cordloom/internal/version"
)

// worker_update.go — P2-1: the worker side of Hub-coordinated rolling
// upgrades.
//
// A worker process NEVER accepts a URL, binary or command from the Hub.
// update_coord "check" only asks the local update.Manager to re-run its
// own configured release pipeline: same trusted source, same signed
// manifest + payload hash verification, same journal/supervisor/
// rollback machinery as the Hub daemon. The Hub decides WHEN; the
// worker's local auto_update setting decides WHETHER.
//
// workerFleet is the single process-wide update coordinator: it
// implements writeGate (connection holds around the switch),
// node.WorkerUpdater (hello status + "check" handling) and
// node.WorkerConnectListener (commit timer armed on real handshake).

type workerFleet struct {
	shared  *node.WorkerSharedState
	mgr     *update.Manager
	journal *update.Journal
	gate    workerWriteGate
	log     *slog.Logger

	mu          sync.Mutex
	workers     []*node.Worker
	coordState  string // coord-driven override: "", checking, deferred
	coordDetail string
	coordTarget string

	upgrading atomic.Bool
	armed     atomic.Bool
	holdRec   *update.UpgradeRecord
}

// workerWriteGate fans write protection out to every node.Worker in
// the process. A worker has no scheduler — its "business writes" are
// hub RPCs, gated per-connection by hold flags.
type workerWriteGate struct {
	fleet *workerFleet
}

func (g workerWriteGate) setHold(on bool) {
	g.fleet.mu.Lock()
	workers := append([]*node.Worker(nil), g.fleet.workers...)
	g.fleet.mu.Unlock()
	for _, w := range workers {
		w.SetUpdateHold(on)
	}
}

func (g workerWriteGate) FreezeWrites()             { g.setHold(true) }
func (g workerWriteGate) UnfreezeWrites()           { g.setHold(false) }
func (g workerWriteGate) SetUpdateDraining(on bool) { g.setHold(on) }
func (g workerWriteGate) ResumeUnconsumedHumanWork(context.Context) {
}
func (g workerWriteGate) ResumePendingChains() {}

func (f *workerFleet) addWorker(w *node.Worker) {
	f.mu.Lock()
	f.workers = append(f.workers, w)
	f.mu.Unlock()
}

func (f *workerFleet) broadcast(ev node.UpdateEventPayload) {
	f.mu.Lock()
	workers := append([]*node.Worker(nil), f.workers...)
	f.mu.Unlock()
	for _, w := range workers {
		w.BroadcastUpdateEvent(ev)
	}
}

// --- node.WorkerUpdater -------------------------------------------------

func (f *workerFleet) Status() node.NodeUpdateInfo {
	info := node.NodeUpdateInfo{Capable: f.mgr != nil}
	if f.mgr == nil {
		return info
	}
	info.Enabled = f.mgr.Enabled()
	f.mu.Lock()
	state, detail, target := f.coordState, f.coordDetail, f.coordTarget
	f.mu.Unlock()
	if state == "" {
		st := f.mgr.Status()
		switch {
		case st.Switching || st.Draining:
			state = node.UpdatePhaseSwitching
		case st.Downloading:
			state = node.UpdatePhaseDownloading
		case st.Checking:
			state = node.UpdatePhaseChecking
		case st.Pending != nil:
			state = node.UpdatePhaseReady
			target = st.Pending.Version
		}
		if state == "" && st.LastResult == "switch_failed" {
			state = node.UpdatePhaseFailed
			detail = st.LastError
		}
	}
	info.State, info.Detail, info.Target = state, detail, target
	return info
}

func (f *workerFleet) setCoord(state, detail, target string) {
	f.mu.Lock()
	f.coordState, f.coordDetail, f.coordTarget = state, detail, target
	f.mu.Unlock()
}

// OnCoord handles Hub -> Worker update_coord frames that need the host
// process. hold/release are handled inside the node package; only
// "check" lands here. It runs on a per-connection goroutine.
func (f *workerFleet) OnCoord(ctx context.Context, coord node.UpdateCoordPayload, report func(phase, detail string)) {
	target := strings.TrimPrefix(strings.TrimSpace(coord.Version), "v")
	if f.mgr == nil {
		report(node.UpdatePhaseDeferred, "worker update manager unavailable")
		return
	}
	if !f.upgrading.CompareAndSwap(false, true) {
		report(node.UpdatePhaseDeferred, "another upgrade attempt is already running")
		return
	}
	defer f.upgrading.Store(false)

	en, err := f.mgr.EnabledStrict()
	if err != nil || !en {
		f.setCoord(node.UpdatePhaseDeferred, "worker auto-update disabled", target)
		report(node.UpdatePhaseDeferred, "worker auto-update disabled")
		return
	}
	f.setCoord(node.UpdatePhaseChecking, "", target)

	// Ask the local manager for its normal check cycle, then wait for a
	// VERIFIED pending payload matching the Hub's target. The manager
	// downloads from its own configured release source and verifies the
	// signed manifest + asset hash — the Hub never ships bytes.
	f.mgr.CheckNow()
	deadline := time.Now().Add(12 * time.Minute)
	for {
		p := f.mgr.PendingSnapshot()
		if p != nil {
			pv := strings.TrimPrefix(p.Version, "v")
			if pv == target {
				break
			}
			f.setCoord(node.UpdatePhaseDeferred,
				fmt.Sprintf("verified release is %s, hub targets %s", p.Version, coord.Version), target)
			report(node.UpdatePhaseDeferred,
				fmt.Sprintf("release mismatch: pending %s, target %s", p.Version, coord.Version))
			return
		}
		if time.Now().After(deadline) {
			f.setCoord(node.UpdatePhaseDeferred, "release check timed out", target)
			report(node.UpdatePhaseDeferred, "release check/download timed out")
			return
		}
		select {
		case <-ctx.Done():
			f.setCoord("", "", "")
			return
		case <-time.After(2 * time.Second):
		}
	}

	// Verified payload staged for exactly the target version. Clear the
	// coord override so Status() derives live phases (ready → switching)
	// from the manager, then let the manager's own idle gate drive the
	// switch: its ActivityProbe covers every hub connection's in-flight
	// work, so the switch fires only once the whole process is idle.
	f.setCoord("", "", "")
	report(node.UpdatePhaseReady, "verified payload staged; waiting for idle window")
}

// OnWorkerConnected arms the upgrade commit timer after a real hub
// handshake — the worker-side mirror of "commit only after readiness".
func (f *workerFleet) OnWorkerConnected() {
	if f.holdRec == nil || !f.armed.CompareAndSwap(false, true) {
		return
	}
	go runUpgradeCommitTimer(f.holdRec, f.journal, f.gate, f.log)
}

// --- construction --------------------------------------------------------

// workerStateDir resolves where a worker keeps update state. Explicit
// config wins; otherwise a per-user directory — never inside
// workspace_root, which holds task worktrees.
func workerStateDir(configured string) string {
	if d := strings.TrimSpace(configured); d != "" {
		return d
	}
	if cfgDir, err := os.UserConfigDir(); err == nil && cfgDir != "" {
		return filepath.Join(cfgDir, "cordloom-worker")
	}
	if u, err := user.Current(); err == nil && u.HomeDir != "" {
		return filepath.Join(u.HomeDir, ".cordloom-worker")
	}
	return "./.cordloom-worker-state"
}

// workerAutoUpdateEnabled ANDs the per-spec local authorization: every
// configured worker entry must leave auto_update unset or true.
func workerAutoUpdateEnabled(specs []config.WorkerConfig) bool {
	for _, s := range specs {
		if s.AutoUpdate != nil && !*s.AutoUpdate {
			return false
		}
	}
	return true
}

// setupWorkerFleet builds the process-wide update stack BEFORE the
// node.Worker objects exist: state store, installer, journal,
// suppression, service detection, boot recovery, then the manager.
// Returns (fleet, exitCode): exitCode < 0 means "continue boot"; >= 0
// means the boot-upgrade path already arranged the process exit.
func setupWorkerFleet(ctx context.Context, daemonArgs []string, specs []config.WorkerConfig, logger *slog.Logger) (*workerFleet, int) {
	stateDir := workerStateDir("")
	for _, s := range specs {
		if d := strings.TrimSpace(s.StateDir); d != "" {
			stateDir = d
			break
		}
	}

	exePath, _ := os.Executable()
	installRoot := update.DetectInstallRoot(exePath)
	updInstaller := &update.Installer{Root: installRoot, TrustedDir: filepath.Join(stateDir, "updates")}
	journal := &update.Journal{Root: installRoot}
	svc := update.DetectService(ctx)
	wd, _ := os.Getwd()
	spec := update.StandaloneSpec{
		InstallRoot: installRoot,
		Args:        append([]string{"worker"}, daemonArgs...),
		Env:         os.Environ(),
		Dir:         wd,
	}

	fleet := &workerFleet{
		shared:  node.NewWorkerSharedState(),
		journal: journal,
		log:     logger,
	}
	fleet.gate = workerWriteGate{fleet: fleet}

	// Boot-time upgrade recovery — same journal semantics as the Hub:
	// hold writes inside a health window, roll a failed target back,
	// abort a half-finished install. Worker "readiness" is a completed
	// hub handshake, so the commit timer arms in OnWorkerConnected.
	bootOutcome, bootRec, bootErr := journal.RecoverOnBoot(version.Version, update.HealthWindow, update.MaxHealthBoots)
	switch {
	case bootErr != nil:
		logger.Error("worker upgrade journal recovery failed", "component", "update", "err", bootErr)
	case bootOutcome == update.BootHold:
		fleet.holdRec = bootRec
		fleet.gate.SetUpdateDraining(true)
		logger.Info("worker upgrade health window engaged",
			"component", "update", "to", bootRec.To, "boots", bootRec.Boots)
	case bootOutcome == update.BootRollback:
		logger.Warn("worker upgrade target failed health checks; rolling back",
			"component", "update", "to", bootRec.To, "prev", bootRec.PrevVer, "boots", bootRec.Boots)
		if rbErr := update.RollbackUpgrade(updInstaller, bootRec); rbErr != nil {
			logger.Error("worker upgrade rollback failed; journal kept for retry", "component", "update", "err", rbErr)
			return fleet, 1
		}
		restarted := false
		if svc.Kind == update.ServiceSystemdSystem || svc.Kind == update.ServiceSystemdUser ||
			svc.Kind == update.ServiceLaunchd || svc.Kind == update.ServiceWindowsTask {
			if err := svc.Restart(ctx); err == nil {
				restarted = true
			} else {
				logger.Warn("worker service restart for rollback failed", "component", "update", "err", err)
			}
		}
		if !restarted {
			switch {
			case update.IsSupervised():
				requestSelfStop()
			case (svc.Kind == update.ServiceSystemdSystem || svc.Kind == update.ServiceSystemdUser ||
				svc.Kind == update.ServiceLaunchd || svc.Kind == update.ServiceWindowsTask) && svc.WillRespawnOnExit(ctx):
				requestSelfStop()
			case svc.Kind == update.ServiceSystemdSystem || svc.Kind == update.ServiceSystemdUser ||
				svc.Kind == update.ServiceLaunchd || svc.Kind == update.ServiceWindowsTask:
				logger.Error("worker rollback restart unconfirmed; exiting non-zero for manager retry",
					"component", "update", "unit", svc.Unit)
				return fleet, 1
			default:
				if err := update.EnsureSupervisor(updInstaller, spec, svc); err != nil {
					logger.Error("worker rollback supervisor spawn failed", "component", "update", "err", err)
					return fleet, 1
				}
				requestSelfStop()
			}
		}
		return fleet, 0
	case bootOutcome == update.BootAbort:
		logger.Info("worker aborted incomplete upgrade transaction",
			"component", "update", "to", bootRec.To)
	}

	st, err := store.Open(filepath.Join(stateDir, "worker-state.db"))
	if err != nil {
		logger.Warn("worker update state store unavailable; auto-update disabled", "component", "update", "err", err)
		return fleet, -1
	}

	suppression, supErr := update.LoadSuppression(installRoot)
	if supErr != nil {
		logger.Warn("worker upgrade suppression file unreadable; treating as empty", "component", "update", "err", supErr)
		suppression = &update.Suppression{Root: installRoot, Failed: map[string]int64{}}
	}

	probe := func(context.Context) (map[string]int, error) {
		turns, execs, approvals, reqs := fleet.shared.Busy()
		return map[string]int{
			"worker_turns":     turns,
			"worker_execs":     execs,
			"worker_approvals": approvals,
			"worker_requests":  reqs,
		}, nil
	}

	var mgr *update.Manager
	mgr, mgrErr := update.NewManager(update.Options{
		Store:              st,
		Dir:                filepath.Join(stateDir, "updates"),
		DefaultEnabled:     workerAutoUpdateEnabled(specs),
		DefaultIntervalMin: 30,
		Logger:             logger,
		ActivityProbe:      probe,
		Suppression:        suppression,
		Switch: &update.SwitchHooks{
			BeginDrain: func(context.Context) error {
				fleet.gate.FreezeWrites()
				return nil
			},
			EndDrain: func() {
				fleet.gate.UnfreezeWrites()
				fleet.broadcast(node.UpdateEventPayload{Phase: node.UpdatePhaseReleased})
			},
			Switch: func(sctx context.Context, p update.PendingInfo) error {
				fleet.broadcast(node.UpdateEventPayload{
					Phase: node.UpdatePhaseSwitching, Version: p.Version,
					Detail: "verified payload installed; restarting",
				})
				err := switchVersion(sctx, p, upgradeDeps{
					mgr:            mgr,
					inst:           updInstaller,
					journal:        journal,
					svc:            svc,
					spec:           spec,
					gate:           fleet.gate,
					st:             st,
					probe:          probe,
					currentVersion: version.Version,
					log:            logger,
				})
				if err != nil {
					fleet.broadcast(node.UpdateEventPayload{
						Phase: node.UpdatePhaseFailed, Version: p.Version,
						Detail: err.Error(),
					})
				}
				return err
			},
		},
	})
	if mgrErr != nil {
		logger.Warn("worker auto-update disabled: init failed", "component", "update", "err", mgrErr)
		return fleet, -1
	}
	fleet.mgr = mgr
	return fleet, -1
}

// runWorkerFleet starts the manager loop and returns its shutdown.
func (f *workerFleet) run(ctx context.Context) {
	if f.mgr != nil {
		go f.mgr.Run(ctx)
	}
}
