package update

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// supervisor.go — P1-2/P1-3: non-service-manager auto-recovery plus
// INDEPENDENT upgrade health supervision.
//
// When no init system supervises the daemon, the respawn supervisor keeps
// it alive: it launches the CURRENT versioned binary through the stable
// launch entry on every iteration, so an upgrade swap takes effect on the
// next respawn with no further coordination. The supervisor itself is a
// hidden `cordloom __supervise` invocation — the same binary, so it needs
// no separate artifact.
//
// Upgrade safety properties this loop guarantees:
//   - WaitPID: the first spawn waits for the replaced process to fully
//     exit, so the new version never races the old one for the port/DB.
//   - Health watch: while an upgrade journal is active, each spawn must
//     produce a ready file (written by the child only after store open,
//     migrations, scheduler and the HTTP listener are up) within
//     StartupTimeout. Crashes before ready, startup hangs and repeated
//     fast exits are counted HERE — independent of the target binary —
//     and trip an automatic rollback to the journal's previous version.
//   - Heartbeat: a fresh supervisor.heartbeat proves a live supervisor so
//     EnsureSupervisor never spawns a duplicate.

// StandaloneSpec carries everything the respawn supervisor needs to
// relaunch the daemon identically after an upgrade (or a crash).
type StandaloneSpec struct {
	InstallRoot string
	Args        []string // daemon args (without argv[0] and without -- separator)
	Env         []string
	Dir         string
	// WaitPID, when >0, is the PID of the process being replaced: the
	// supervisor waits for it to exit before the FIRST spawn so the new
	// version never overlaps the old one's port/DB holds.
	WaitPID int
	// StartupTimeout bounds how long a journal-tracked spawn may take to
	// prove readiness before it is killed and counted as a failed boot.
	// 0 → StartupTimeoutDefault.
	StartupTimeout time.Duration
}

// SupervisorEnv marks a child process as supervised so the Switch path
// knows it only needs to exit — the parent respawns it.
const SupervisorEnv = "CORDLOOM_SUPERVISED"

// WaitPIDEnv carries the replaced process's PID to a fresh supervisor.
const WaitPIDEnv = "CORDLOOM_WAIT_PID"

// ReadyFileEnv tells the daemon where to publish its readiness record.
const ReadyFileEnv = "CORDLOOM_READY_FILE"

// IsSupervised reports whether this process was launched by the respawn
// supervisor.
func IsSupervised() bool {
	return os.Getenv(SupervisorEnv) == "1"
}

// RestartDelay is the base backoff between supervisor respawns; it doubles
// on consecutive fast failures up to maxRestartDelay.
const (
	restartDelayBase = 2 * time.Second
	restartDelayMax  = 30 * time.Second
)

// StartupTimeoutDefault bounds target-version boot during an upgrade:
// config parse, store open+migration, Discord connect and the HTTP bind
// must all complete and publish the ready file within this window.
const StartupTimeoutDefault = 120 * time.Second

// waitPIDTimeout bounds how long the supervisor waits for the replaced
// process to exit. Generous enough for graceful shutdown (Discord drain,
// store checkpoint); on expiry the spawn proceeds — the health watch and
// port conflict still protect against a real double-instance.
const waitPIDTimeout = 120 * time.Second

// commitGrace is how long past the journal deadline the supervisor waits
// for the CHILD to commit before committing on its behalf. The child's
// own timer fires at the deadline; this covers scheduling slack and a
// transient journal-write failure without masking a genuinely wedged
// process. A var (not const) so tests can shrink it.
var commitGrace = 60 * time.Second

// shutdownGrace bounds how long the supervisor waits after forwarding
// SIGTERM to its child before escalating to SIGKILL on the process group.
// A var (not const) so tests can shorten it.
var shutdownGrace = 15 * time.Second

// preBootCrashLimit matches the journal's MaxHealthBoots: that many
// ready-less exits means the target cannot boot at all → rollback.
const preBootCrashLimit = MaxHealthBoots

// RestartBackoff computes the nth respawn delay (n starts at 1).
func RestartBackoff(n int) time.Duration {
	d := restartDelayBase
	for i := 1; i < n && d < restartDelayMax; i++ {
		d *= 2
	}
	if d > restartDelayMax {
		d = restartDelayMax
	}
	return d
}

// ParseSupervisedArgs splits `cordloom __supervise --root=<dir> -- <args>`.
// Everything after a literal "--" is the daemon argument vector; ok reports
// whether the separator was found.
func ParseSupervisedArgs(args []string) (root string, daemonArgs []string, ok bool) {
	for i, a := range args {
		if a == "--" {
			return root, args[i+1:], true
		}
		if strings.HasPrefix(a, "--root=") {
			root = strings.TrimPrefix(a, "--root=")
		}
	}
	return "", nil, false
}

// SupervisedMarker returns the env addition marking a supervised child.
func SupervisedMarker() string {
	return SupervisorEnv + "=1"
}

// --- heartbeat -----------------------------------------------------------

func heartbeatPath(root string) string {
	return filepath.Join(root, "supervisor.heartbeat")
}

type heartbeatRecord struct {
	PID int   `json:"pid"`
	At  int64 `json:"at"` // unix millis
}

func writeHeartbeat(root string) {
	rec := heartbeatRecord{PID: os.Getpid(), At: time.Now().UnixMilli()}
	b, err := json.Marshal(rec)
	if err != nil {
		return
	}
	tmp := heartbeatPath(root) + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err == nil {
		_ = os.Rename(tmp, heartbeatPath(root))
	}
}

// heartbeatFresh reports whether a supervisor heartbeat exists and is
// younger than maxAge — proof a supervisor process is (probably) alive.
func heartbeatFresh(root string, maxAge time.Duration) bool {
	b, err := os.ReadFile(heartbeatPath(root))
	if err != nil {
		return false
	}
	var rec heartbeatRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		return false
	}
	return time.Since(time.UnixMilli(rec.At)) < maxAge
}

// supervisorAlive treats a heartbeat younger than this as a live
// supervisor. The writer ticks every few seconds, so 20s is generous.
const supervisorAliveWindow = 20 * time.Second

// --- readiness -----------------------------------------------------------

// readyRecord is what the daemon publishes via CORDLOOM_READY_FILE once
// store, scheduler and the HTTP listener are all up.
type readyRecord struct {
	Version string `json:"version"`
	PID     int    `json:"pid"`
	At      int64  `json:"at"`
}

// WriteReadyFile atomically publishes this process's readiness record.
// Called by the daemon after the web listener is bound.
func WriteReadyFile(path, ver string) error {
	rec := readyRecord{Version: ver, PID: os.Getpid(), At: time.Now().UnixMilli()}
	b, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// ReadReadyFile loads a readiness record; missing/corrupt → error.
func ReadReadyFile(path string) (readyRecord, error) {
	var rec readyRecord
	b, err := os.ReadFile(path)
	if err != nil {
		return rec, err
	}
	if err := json.Unmarshal(b, &rec); err != nil {
		return rec, err
	}
	return rec, nil
}

// --- process helpers -----------------------------------------------------

// waitPIDGone blocks until pid exits or the timeout elapses. It is used
// once per supervisor lifetime for the replaced process.
func waitPIDGone(ctx context.Context, pid int, timeout time.Duration) {
	if pid <= 0 || pidGone(pid) {
		return
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if pidGone(pid) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// --- the respawn loop ----------------------------------------------------

// RunSupervisor is the respawn loop behind `cordloom __supervise`. It
// resolves the launch entry fresh on every spawn (picking up version swaps
// automatically), forwards stdio, backs off exponentially on rapid
// failures, and — while an upgrade journal is active — supervises the
// target's readiness independently and rolls back on boot failure.
func RunSupervisor(ctx context.Context, inst *Installer, spec StandaloneSpec, logf func(format string, args ...any)) error {
	if inst == nil {
		return fmt.Errorf("supervisor requires an installer")
	}
	log := func(format string, args ...any) {
		if logf != nil {
			logf(format, args...)
		}
	}
	if spec.StartupTimeout <= 0 {
		spec.StartupTimeout = StartupTimeoutDefault
	}

	// Heartbeat proves liveness to EnsureSupervisor for the supervisor's
	// whole lifetime — including long healthy child uptimes.
	go func() {
		t := time.NewTicker(5 * time.Second)
		defer t.Stop()
		writeHeartbeat(inst.Root)
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				writeHeartbeat(inst.Root)
			}
		}
	}()

	// First spawn only: wait for the replaced process to let go of the
	// port/DB before the new version starts.
	if spec.WaitPID > 0 {
		log("supervisor: waiting for replaced pid %d to exit", spec.WaitPID)
		waitPIDGone(ctx, spec.WaitPID, waitPIDTimeout)
		spec.WaitPID = 0
	}

	failures := 0
	preBootCrashes := 0
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		// Journal-driven recovery BEFORE spawning: a health_pending record
		// past its boot budget or deadline means the target already failed
		// — roll back here (the child may be too broken to do it itself).
		if rec, err := (&Journal{Root: inst.Root}).Load(); err == nil && rec != nil &&
			(rec.State == UpgradeHealthPending || rec.State == UpgradeInstalled) &&
			recPastBudget(rec, time.Now()) {
			if rbErr := RollbackUpgrade(inst, rec); rbErr != nil {
				log("supervisor: upgrade rollback failed (will retry): %v", rbErr)
				if !sleepCtx(ctx, RestartBackoff(failures+1)) {
					return ctx.Err()
				}
				failures++
				continue
			}
			log("supervisor: rolled back failed upgrade to %s (suppressed %s)", rec.PrevVer, rec.To)
			preBootCrashes = 0
			failures = 0
			continue // re-resolve the entry — now the previous version
		}

		bin, err := inst.BinPath()
		if err != nil {
			log("supervisor: resolve launch entry: %v", err)
			if !sleepCtx(ctx, RestartBackoff(failures+1)) {
				return ctx.Err()
			}
			failures++
			continue
		}

		// While a journal upgrade is in flight, this spawn IS the health
		// check: it must publish a matching ready record within
		// StartupTimeout. Stale files from previous boots are removed so a
		// leftover record cannot fake readiness.
		var readyPath, wantVer string
		var journalActive bool
		if rec, err := (&Journal{Root: inst.Root}).Load(); err == nil && rec != nil &&
			(rec.State == UpgradeInstalled || rec.State == UpgradeHealthPending) && rec.To != "" {
			journalActive = true
			wantVer = rec.To
			readyPath = filepath.Join(inst.Root, "ready.json")
			_ = os.Remove(readyPath)
		}

		cmd := exec.Command(bin, spec.Args...)
		cmd.Dir = spec.Dir
		cmd.Env = append(append([]string{}, spec.Env...), SupervisedMarker())
		if journalActive {
			cmd.Env = append(cmd.Env, ReadyFileEnv+"="+readyPath)
		}
		cmd.Stdin = os.Stdin
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
		setChildProcAttr(cmd)

		start := time.Now()
		if err := cmd.Start(); err != nil {
			log("supervisor: spawn %s: %v", bin, err)
			if journalActive {
				preBootCrashes++
				if preBootCrashes >= preBootCrashLimit {
					if rec, _ := (&Journal{Root: inst.Root}).Load(); rec != nil {
						if rbErr := RollbackUpgrade(inst, rec); rbErr != nil {
							log("supervisor: spawn-failure rollback failed: %v", rbErr)
						} else {
							log("supervisor: rolled back %s after %d boot failures", rec.To, preBootCrashes)
						}
					}
					preBootCrashes = 0
				}
			}
			if !sleepCtx(ctx, RestartBackoff(failures+1)) {
				return ctx.Err()
			}
			failures++
			continue
		}

		waitCh := make(chan error, 1)
		go func() { waitCh <- cmd.Wait() }()

		// Wait for: child exit, readiness proof (journal tracked), startup
		// timeout (journal tracked), or supervisor shutdown. While tracked,
		// the journal is re-read every ~500ms: resolution by anyone stops
		// the watch, and a health_pending record past its deadline plus
		// commitGrace means the CHILD failed to commit — the supervisor
		// commits on its behalf (a file operation it can always perform).
		var runErr error
		ready := false
		tracked := journalActive
		watchJournal := journalActive
		startupDeadline := start.Add(spec.StartupTimeout)
		var jrec *UpgradeRecord
		var lastJCheck time.Time
		poll := time.NewTicker(100 * time.Millisecond)
	waitLoop:
		for {
			select {
			case runErr = <-waitCh:
				break waitLoop
			case <-ctx.Done():
				stopChildGracefully(cmd, waitCh, shutdownGrace)
				return ctx.Err()
			case <-poll.C:
				now := time.Now()
				if watchJournal && now.Sub(lastJCheck) > 500*time.Millisecond {
					lastJCheck = now
					j := &Journal{Root: inst.Root}
					if fresh, err := j.Load(); err == nil {
						jrec = fresh
						if jrec == nil {
							watchJournal = false // resolved by child/rollback
						}
					}
				}
				if !tracked {
					continue
				}
				if !ready {
					if rec, err := ReadReadyFile(readyPath); err == nil &&
						rec.Version == wantVer && rec.PID == cmd.Process.Pid {
						ready = true
						preBootCrashes = 0
						failures = 0
						continue
					}
					if now.After(startupDeadline) {
						log("supervisor: %s produced no readiness in %s; killing", wantVer, spec.StartupTimeout)
						killChildGroup(cmd)
						runErr = <-waitCh
						break waitLoop
					}
				} else if watchJournal && jrec != nil &&
					jrec.State == UpgradeHealthPending && jrec.DeadlineAt > 0 &&
					now.Unix() >= jrec.DeadlineAt+int64(commitGrace.Seconds()) {
					// The child stayed up and proved ready but never
					// committed — its timer may be wedged or the journal
					// write keeps failing. Commit on its behalf; failure
					// just retries on the next tick.
					if err := (&Journal{Root: inst.Root}).Commit(jrec); err != nil {
						log("supervisor: commit on behalf of %s failed: %v", jrec.To, err)
					} else {
						log("supervisor: committed upgrade to %s on behalf of child", jrec.To)
						watchJournal = false
					}
				}
			}
		}
		poll.Stop()

		uptime := time.Since(start)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if tracked && !ready {
			// Exited (or was killed) before proving readiness: config
			// panic, exec failure, port conflict — count it independently
			// of whatever the journal saw.
			preBootCrashes++
			log("supervisor: child exited before readiness (crash %d/%d, uptime=%s)",
				preBootCrashes, preBootCrashLimit, uptime.Round(time.Millisecond))
			if preBootCrashes >= preBootCrashLimit {
				if rec, _ := (&Journal{Root: inst.Root}).Load(); rec != nil {
					if rbErr := RollbackUpgrade(inst, rec); rbErr != nil {
						log("supervisor: crash rollback failed: %v", rbErr)
					} else {
						log("supervisor: rolled back %s after %d pre-ready crashes", rec.To, preBootCrashes)
					}
				}
				preBootCrashes = 0
			}
		} else {
			log("supervisor: child %s exited (err=%v, uptime=%s, ready=%v)", bin, runErr, uptime.Round(time.Millisecond), ready)
		}

		// A child that stayed up for a while counts as healthy: reset the
		// backoff so routine restarts do not escalate the delay.
		if uptime > restartDelayMax {
			failures = 0
		} else {
			failures++
		}
		if !sleepCtx(ctx, RestartBackoff(failures)) {
			return ctx.Err()
		}
	}
}

// stopChildGracefully asks the supervised child process group to exit
// cleanly (SIGTERM) and only escalates to SIGKILL after grace elapses.
func stopChildGracefully(cmd *exec.Cmd, waitCh <-chan error, grace time.Duration) {
	terminateChildGroup(cmd)
	if grace <= 0 {
		grace = 15 * time.Second
	}
	t := time.NewTimer(grace)
	defer t.Stop()
	select {
	case <-waitCh:
		return
	case <-t.C:
		killChildGroup(cmd)
		<-waitCh
	}
}

// recPastBudget reports whether a journal record has exhausted its boot
// budget or health deadline — the point where the previous holder can no
// longer be trusted to commit.
func recPastBudget(rec *UpgradeRecord, now time.Time) bool {
	if rec == nil {
		return false
	}
	if rec.State == UpgradeInstalled {
		// Still waiting for the FIRST target boot; the child-side
		// RecoverOnBoot adopts it. Only intervene if it is ancient —
		// a fresh 'installed' record means the handoff just happened.
		return now.Unix()-rec.Updated > int64(StartupTimeoutDefault/time.Second)*2
	}
	return rec.Boots > MaxHealthBoots || now.Unix() >= rec.DeadlineAt
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// SpawnDetachedSupervisor launches `cordloom __supervise` detached from
// this process so it survives our exit. exe is the current executable —
// any cordloom build can act as supervisor because __supervise only needs
// the stable launch entry, not the newest code.
func SpawnDetachedSupervisor(inst *Installer, spec StandaloneSpec) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	args := []string{"__supervise", "--root=" + inst.Root, "--"}
	args = append(args, spec.Args...)
	cmd := exec.Command(exe, args...)
	cmd.Env = append(append([]string{}, spec.Env...), SupervisedMarker())
	if spec.WaitPID > 0 {
		cmd.Env = append(cmd.Env, WaitPIDEnv+"="+strconv.Itoa(spec.WaitPID))
	}
	cmd.Dir = spec.Dir
	cmd.Stdin = nil
	cmd.Stdout = nil
	cmd.Stderr = nil
	setDetachedProcAttr(cmd)
	// Resolve through /dev/null so the supervisor is not tied to our stdio.
	devNull, err := os.OpenFile(os.DevNull, os.O_RDWR, 0)
	if err != nil {
		return err
	}
	defer devNull.Close()
	cmd.Stdin = devNull
	cmd.Stdout = devNull
	cmd.Stderr = devNull
	return cmd.Start()
}

// EnsureSupervisor guarantees exactly one respawn supervisor for
// standalone (unmanaged) deployments: a fresh heartbeat means one already
// runs; this process being supervised means its parent owns respawn;
// otherwise a detached supervisor is spawned and its first heartbeat is
// awaited — returning an error when no supervisor can be confirmed, so
// the caller can abort the switch instead of exiting into the void.
func EnsureSupervisor(inst *Installer, spec StandaloneSpec, svc Service) error {
	switch svc.Kind {
	case ServiceSystemdSystem, ServiceSystemdUser, ServiceLaunchd, ServiceWindowsTask:
		return nil // init system owns respawn
	}
	if IsSupervised() {
		return nil // our parent respawns us
	}
	if heartbeatFresh(inst.Root, supervisorAliveWindow) {
		return nil // a supervisor is already alive
	}
	if err := SpawnDetachedSupervisor(inst, spec); err != nil {
		return err
	}
	// Wait for the new supervisor's first heartbeat (it writes one at
	// startup, before its first spawn decision).
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if heartbeatFresh(inst.Root, supervisorAliveWindow) {
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("supervisor spawned but no heartbeat within 5s")
}

// InstallRootFromEnv resolves the install root for supervisor mode.
func InstallRootFromEnv() string {
	return os.Getenv("CORDLOOM_INSTALL_ROOT")
}

// SanitizeVersion strips characters that could escape the versions dir.
func SanitizeVersion(v string) string {
	return filepath.Base(strings.TrimSpace(v))
}
