package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"syscall"
	"time"

	"cordloom/internal/store"
	"cordloom/internal/update"
)

// update.go — P1-2/P1-3 wiring: the respawn supervisor entry point, the
// boot-time upgrade recovery and the real Switch hook.

// writeGate is the business-write protection surface switchVersion and
// the commit timer need. *scheduler.Scheduler implements it for the Hub;
// the worker process implements it with connection holds (a worker has
// no scheduler — the Hub owns admission).
type writeGate interface {
	FreezeWrites()
	UnfreezeWrites()
	SetUpdateDraining(on bool)
	ResumeUnconsumedHumanWork(ctx context.Context)
	ResumePendingChains()
	ResumeOutcomeUnknownThreads(ctx context.Context)
}

// upgradeDeps bundles everything switchVersion needs.
type upgradeDeps struct {
	mgr            *update.Manager
	inst           *update.Installer
	journal        *update.Journal
	svc            update.Service
	spec           update.StandaloneSpec
	gate           writeGate
	st             *store.Store
	probe          update.ProbeFunc
	currentVersion string
	log            *slog.Logger
	// restartFn/exitFn are test seams: when set they replace the real
	// service/supervisor restart and self-stop so drills can observe the
	// handoff without replacing the process.
	restartFn func(ctx context.Context) error
	exitFn    func()
	// supervisorFn replaces EnsureSupervisor in drills so tests never
	// spawn a real detached supervisor.
	supervisorFn func(spec update.StandaloneSpec) error
	// authRecheck is an optional extra guard run inside every pre-swap
	// reverify — workers use it to keep the coordinated install
	// authorization (attempt validity, deadline, conn liveness, release
	// state) checked right up to the launch-entry swap. The swap itself
	// is the point of no return: once it succeeds the install completes.
	authRecheck func() error
	// preInstallHook is a test seam invoked after journal.Begin and
	// before the first reverify, letting drills pause inside the
	// backup/staging window to prove cancellation still aborts.
	preInstallHook func()
}

// runSupervisor implements `cordloom __supervise --root=<dir> -- <args>`:
// the respawn loop for unmanaged installs. It re-resolves the stable launch
// entry on every spawn so version swaps take effect automatically.
func runSupervisor(args []string) int {
	root, daemonArgs, ok := update.ParseSupervisedArgs(args)
	if !ok {
		fmt.Fprintln(os.Stderr, "usage: cordloom __supervise --root=<install-root> -- <daemon args>")
		return 2
	}
	if root == "" {
		root = update.InstallRootFromEnv()
	}
	if root == "" {
		fmt.Fprintln(os.Stderr, "__supervise requires --root or CORDLOOM_INSTALL_ROOT")
		return 2
	}
	wd, _ := os.Getwd()
	inst := &update.Installer{Root: root}
	spec := update.StandaloneSpec{InstallRoot: root, Args: daemonArgs, Env: os.Environ(), Dir: wd}
	// The replaced process's PID rides in the environment: the supervisor
	// waits for it to fully exit before the first spawn so the new version
	// never races the old one's port/DB holds.
	if p := os.Getenv(update.WaitPIDEnv); p != "" {
		if pid, err := strconv.Atoi(p); err == nil && pid > 0 {
			spec.WaitPID = pid
		}
	}
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := update.RunSupervisor(ctx, inst, spec, func(f string, a ...any) {
		log.Info(fmt.Sprintf(f, a...))
	}); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("supervisor exited", "err", err)
		return 1
	}
	return 0
}

// requestSelfStop asks this process to shut down through the normal signal
// path so deferred cleanup (store checkpoint, Discord close) still runs.
// Callers fall back to a hard exit if signal delivery is unavailable.
func requestSelfStop() {
	p, err := os.FindProcess(os.Getpid())
	if err != nil {
		os.Exit(0)
	}
	if runtime.GOOS == "windows" {
		_ = p.Signal(os.Interrupt)
	} else {
		_ = p.Signal(syscall.SIGTERM)
	}
	// Give the graceful path a moment, then hard-exit as a fallback.
	time.AfterFunc(20*time.Second, func() { os.Exit(0) })
}

// runUpgradeCommitTimer waits out the health-window deadline, then commits
// the upgrade journal — releasing business writes only after the journal
// resolves. It is launched ONLY after the daemon proved real readiness
// (store, scheduler, Discord, HTTP listener), so a boot that never gets
// there cannot commit; the independent supervisor owns that failure path.
//
// Commit retry loop: a failed commit must NEVER release business writes —
// the upgrade stays unconfirmed and the daemon keeps draining until the
// journal resolves (this process, a later retry, or the supervisor
// committing on our behalf past its grace window).
func runUpgradeCommitTimer(rec *update.UpgradeRecord, j *update.Journal, gate writeGate, log *slog.Logger) {
	delay := time.Until(time.Unix(rec.DeadlineAt, 0))
	if delay < 0 {
		delay = 0
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	<-timer.C
	for {
		fresh, err := j.Load()
		switch {
		case err != nil:
			log.Error("upgrade journal reload failed; writes stay frozen", "component", "update", "err", err)
		case fresh == nil:
			// Resolved externally — committed by the supervisor
			// or cleared by a rollback.
			goto resolved
		default:
			if err := j.Commit(fresh); err != nil {
				log.Error("upgrade commit failed; writes stay frozen, retrying", "component", "update", "err", err)
				time.Sleep(15 * time.Second)
				continue
			}
			log.Info("upgrade committed", "component", "update", "to", fresh.To)
			goto resolved
		}
		time.Sleep(15 * time.Second)
	}
resolved:
	gate.SetUpdateDraining(false)
	gate.ResumeUnconsumedHumanWork(context.Background())
	gate.ResumePendingChains()
	gate.ResumeOutcomeUnknownThreads(context.Background())
}

func probeBusy(counts map[string]int) bool {
	for _, n := range counts {
		if n > 0 {
			return true
		}
	}
	return false
}

func sha256FileHex(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// switchVersion is the real Switch hook: it re-validates that the update is
// still wanted, freezes all new business writes, takes a consistent DB
// backup, records the persisted upgrade transaction, installs the verified
// payload through the atomic launch-entry swap, then hands off to the
// service manager or respawn supervisor and asks this process to exit.
//
// Ordering guarantees:
//   - settings/pending re-checked before touching disk;
//   - backup precedes any binary mutation;
//   - journal 'installed' is written only after the launch entry swapped;
//   - business writes stay frozen until the new version commits health.
func switchVersion(ctx context.Context, p update.PendingInfo, d upgradeDeps) error {
	if d.mgr == nil || d.inst == nil || d.journal == nil || d.gate == nil || d.st == nil {
		return errors.New("upgrade dependencies incomplete; refusing install")
	}
	en, err := d.mgr.EnabledStrict()
	if err != nil {
		return fmt.Errorf("cannot verify auto-update setting: %w", err)
	}
	if !en {
		return errors.New("auto-update was disabled before install")
	}
	// A version that already failed an upgrade is never retried.
	if d.mgr.Suppressed(p.Version) {
		return fmt.Errorf("version %s is suppressed after a previous failed upgrade", p.Version)
	}
	d.gate.FreezeWrites()
	// On success the process exits with writes still frozen — admissions
	// stay blocked through shutdown so nothing new starts mid-teardown.
	// Only failure paths unfreeze for a retry after a fresh idle window.
	succeeded := false
	defer func() {
		if !succeeded {
			d.gate.UnfreezeWrites()
		}
	}()

	upID := update.SanitizeUpgradeID(p.Version)
	backupPath := d.journal.BackupDatabasePath(upID)
	if err := os.MkdirAll(filepath.Dir(backupPath), 0o755); err != nil {
		return err
	}
	var backupSHA string
	if d.st != nil {
		if err := d.st.BackupTo(ctx, backupPath); err != nil {
			return fmt.Errorf("consistent database backup: %w", err)
		}
		backupSHA, _ = sha256FileHex(backupPath)
	}

	prevBin, _ := d.inst.BinPath()
	prevVer := d.currentVersion
	// First upgrade from a plain-binary install (install.sh layout): the
	// launch entry IS the running binary. Preserve it under versions/
	// BEFORE the swap — afterwards BinPath would resolve the entry to the
	// NEW version, and RollbackTo(entry) would self-destruct the link.
	if prevBin != "" && d.inst.LaunchEntryIsBinary() {
		preserved, perr := d.inst.PreserveCurrentBinary(prevVer)
		if perr != nil {
			return fmt.Errorf("preserve running binary for rollback: %w", perr)
		}
		if preserved != "" {
			prevBin = preserved
		}
	}
	rec, err := d.journal.Begin(upID, prevVer, p.Version, backupPath, backupSHA, prevBin, prevVer)
	if err != nil {
		return fmt.Errorf("persist upgrade transaction: %w", err)
	}
	if d.preInstallHook != nil {
		d.preInstallHook()
	}
	abort := func(err error) error {
		_ = d.journal.Transition(rec, update.UpgradeAborted)
		// Best-effort: if the launch entry already moved, point it back so
		// the still-running old version stays authoritative.
		if prevBin != "" && prevVer != "" {
			_ = d.inst.RollbackTo(prevBin, prevVer, "")
		}
		return err
	}

	// Final pre-install re-verification: the install authorization (when
	// coordinated), the enabled flag, the pending payload's identity
	// (version + hash + path — a cancel/re-download since the idle window
	// must abort) and suppression are re-read NOW, immediately before any
	// binary mutation. The SAME check runs again inside InstallGuarded
	// after staging, immediately before the launch-entry swap — the last
	// possible abort point; once the entry swaps the install is committed.
	reverify := func() error {
		// Coordinated installs additionally prove their authorization is
		// still live — release/deadline/conn loss during backup, staging
		// or journal work must abort before the launch-entry swap.
		if d.authRecheck != nil {
			if err := d.authRecheck(); err != nil {
				return err
			}
		}
		en, err := d.mgr.EnabledStrict()
		if err != nil {
			return fmt.Errorf("cannot re-verify auto-update setting: %w", err)
		}
		if !en {
			return errors.New("auto-update disabled during switch")
		}
		cur := d.mgr.PendingSnapshot()
		if cur == nil || cur.Version != p.Version || cur.SHA256 != p.SHA256 || cur.Path != p.Path {
			return errors.New("pending update changed or was cancelled before install")
		}
		if d.mgr.Suppressed(p.Version) {
			return fmt.Errorf("version %s suppressed before install", p.Version)
		}
		return nil
	}
	if err := reverify(); err != nil {
		return abort(err)
	}

	if _, err := d.inst.InstallGuarded(ctx, p, d.currentVersion, reverify); err != nil {
		return abort(fmt.Errorf("install %s: %w", p.Version, err))
	}
	if err := d.journal.Transition(rec, update.UpgradeInstalled); err != nil {
		// The link already swapped; recovery on next boot resolves it.
		d.log.Warn("journal transition to installed failed", "err", err)
	}

	// Final handoff probe: entry protection is fully engaged and writes are
	// frozen, so anything still counted here means work slipped in — abort
	// rather than restart under it.
	if d.probe != nil {
		pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		counts, perr := d.probe(pctx)
		cancel()
		if perr != nil || probeBusy(counts) {
			return abort(errors.New("in-flight work detected at switch handoff"))
		}
	}

	exitSelf := func() {
		if d.exitFn != nil {
			d.exitFn()
		} else {
			requestSelfStop()
		}
	}

	if d.restartFn != nil {
		// Test seam: the drill decides whether handoff "succeeded".
		if err := d.restartFn(ctx); err != nil {
			return abort(fmt.Errorf("restart handoff: %w", err))
		}
		succeeded = true
		exitSelf()
		return nil
	}

	managed := d.svc.Kind == update.ServiceSystemdSystem || d.svc.Kind == update.ServiceSystemdUser ||
		d.svc.Kind == update.ServiceLaunchd || d.svc.Kind == update.ServiceWindowsTask
	if update.IsSupervised() {
		// Already running under `cordloom __supervise` (including systemd
		// units whose ExecStart invokes __supervise): exiting cleanly hands
		// off directly to the respawn supervisor without sending SIGTERM to
		// our own supervisor via `systemctl restart`.
		d.log.Info("supervised child exiting for version handoff")
	} else if managed {
		// Explicit restart first — systemctl --user / launchctl kickstart
		// work without elevated rights for the owner. When that fails, a
		// unit whose policy respawns on clean exit(0) still provides a
		// safe handoff; anything else means NOBODY confirmed taking over,
		// so the switch is undone and THIS process keeps running — the
		// service never goes offline for a failed upgrade.
		if err := d.svc.Restart(ctx); err != nil {
			d.log.Warn("service restart failed", "err", err)
			if !d.svc.WillRespawnOnExit(ctx) {
				return abort(fmt.Errorf("service restart failed and unit %s does not respawn on exit: %w", d.svc.Unit, err))
			}
			d.log.Info("unit respawns on clean exit; handing off", "unit", d.svc.Unit)
		}
	} else {
		// Standalone: a VERIFIED respawn supervisor must exist before we
		// exit — EnsureSupervisor waits for its heartbeat, and the
		// supervisor itself waits for THIS pid to exit (WaitPID) before
		// spawning the new version, so port/DB are never double-held.
		spec := d.spec
		spec.WaitPID = os.Getpid()
		ensure := d.supervisorFn
		if ensure == nil {
			ensure = func(s update.StandaloneSpec) error {
				return update.EnsureSupervisor(d.inst, s, d.svc)
			}
		}
		if err := ensure(spec); err != nil {
			return abort(fmt.Errorf("respawn supervisor not confirmed: %w", err))
		}
	}
	exitSelf()
	succeeded = true
	return nil
}

// openStoreWithUpgradeRestore opens the SQLite store and, when booting inside
// an upgrade health window OR on the first boot after a rollback, restores
// the hash- and integrity-verified pre-upgrade backup if opening or
// QuickCheck fails.
func openStoreWithUpgradeRestore(ctx context.Context, dbPath, installRoot string, upgradeHold *update.UpgradeRecord, logger *slog.Logger) (*store.Store, error) {
	if logger == nil {
		logger = slog.Default()
	}
	var backupPath, backupSHA string
	if upgradeHold != nil && upgradeHold.BackupPath != "" {
		backupPath = upgradeHold.BackupPath
		backupSHA = upgradeHold.BackupSHA
	} else if mk, err := update.LoadRolledBackMarker(installRoot); err == nil && mk != nil && mk.BackupPath != "" {
		backupPath = mk.BackupPath
		backupSHA = mk.BackupSHA
	}

	st, err := store.Open(dbPath)
	if err != nil && backupPath != "" {
		logger.Warn("store open failed during upgrade/rollback; attempting verified backup restore",
			"component", "update", "err", err, "backup", backupPath)
		if rerr := store.RestoreBackup(dbPath, backupPath, backupSHA); rerr != nil {
			logger.Error("upgrade backup restore failed", "component", "update", "err", rerr)
		} else {
			logger.Warn("pre-upgrade database backup restored; failed database preserved alongside",
				"component", "update", "db", dbPath)
			st, err = store.Open(dbPath)
		}
	}
	if err != nil {
		logger.Error("open store failed", "component", "store", "err", err)
		return nil, err
	}

	if upgradeHold != nil || backupPath != "" {
		if qerr := st.QuickCheck(ctx); qerr != nil {
			logger.Error("store integrity check failed during upgrade/rollback; restoring backup",
				"component", "update", "err", qerr)
			_ = st.CheckpointAndClose()
			if backupPath == "" {
				return nil, qerr
			}
			if rerr := store.RestoreBackup(dbPath, backupPath, backupSHA); rerr != nil {
				logger.Error("upgrade backup restore failed", "component", "update", "err", rerr)
				return nil, rerr
			}
			st, err = store.Open(dbPath)
			if err != nil {
				logger.Error("open store failed after backup restore", "component", "store", "err", err)
				return nil, err
			}
		}
	}
	return st, nil
}
