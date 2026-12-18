package update

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"time"
)

// service.go — P1-2: detect how the daemon is supervised and restart it
// through that mechanism after a version switch. Restarting via the
// service manager preserves the launch command, arguments, environment,
// working directory and user identity exactly — the unit/schedule/label
// never changes, only the binary the stable launch entry resolves to.

// ServiceKind identifies the supervision mechanism.
type ServiceKind int

const (
	// ServiceUnknown means detection could not decide; callers should fall
	// back to the standalone supervisor.
	ServiceUnknown ServiceKind = iota
	ServiceSystemdSystem
	ServiceSystemdUser
	ServiceLaunchd
	ServiceWindowsTask
	ServiceNone // explicitly unmanaged — standalone supervisor applies
)

func (k ServiceKind) String() string {
	switch k {
	case ServiceSystemdSystem:
		return "systemd-system"
	case ServiceSystemdUser:
		return "systemd-user"
	case ServiceLaunchd:
		return "launchd"
	case ServiceWindowsTask:
		return "windows-task"
	case ServiceNone:
		return "none"
	default:
		return "unknown"
	}
}

// Service describes the detected supervision mechanism.
type Service struct {
	Kind ServiceKind
	// Unit is the systemd unit name, launchd label or scheduled task name.
	Unit string
}

// DetectService inspects the process environment to determine how the
// daemon is supervised. It is best-effort: an explicit override via
// CORDLOOM_SERVICE_KIND / CORDLOOM_SERVICE_UNIT wins, then OS-specific
// detection, then ServiceNone (standalone supervisor).
func DetectService(ctx context.Context) Service {
	if k, u := os.Getenv("CORDLOOM_SERVICE_KIND"), os.Getenv("CORDLOOM_SERVICE_UNIT"); k != "" {
		return Service{Kind: parseServiceKind(k), Unit: u}
	}
	switch runtime.GOOS {
	case "linux":
		return detectSystemd(ctx)
	case "darwin":
		return detectLaunchd()
	case "windows":
		return detectWindowsTask(ctx)
	default:
		return Service{Kind: ServiceNone}
	}
}

func parseServiceKind(s string) ServiceKind {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "systemd-system", "system":
		return ServiceSystemdSystem
	case "systemd-user", "user":
		return ServiceSystemdUser
	case "launchd":
		return ServiceLaunchd
	case "windows-task", "task":
		return ServiceWindowsTask
	case "none", "standalone":
		return ServiceNone
	default:
		return ServiceUnknown
	}
}

// detectSystemd reads /proc/self/cgroup for the supervising .service unit
// and decides user vs system scope from the cgroup path.
func detectSystemd(ctx context.Context) Service {
	b, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return Service{Kind: ServiceNone}
	}
	var unit string
	userScope := false
	for _, line := range strings.Split(string(b), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		path := fields[2]
		if strings.Contains(path, "user@") {
			userScope = true
		}
		// The unit is the LAST *.service component in the path.
		for _, comp := range strings.Split(path, "/") {
			if strings.HasSuffix(comp, ".service") {
				unit = comp
			}
		}
	}
	if unit == "" {
		return Service{Kind: ServiceNone}
	}
	// Confirm the manager actually answers before claiming supervision.
	if !commandOK(ctx, 3*time.Second, "systemctl", append([]string{"--user"}, systemctlProbeArgs()...)...) {
		if userScope {
			return Service{Kind: ServiceNone}
		}
	}
	if userScope {
		return Service{Kind: ServiceSystemdUser, Unit: unit}
	}
	if commandOK(ctx, 3*time.Second, "systemctl", systemctlProbeArgs()...) {
		return Service{Kind: ServiceSystemdSystem, Unit: unit}
	}
	return Service{Kind: ServiceNone}
}

func systemctlProbeArgs() []string {
	return []string{"is-system-running", "--quiet"}
}

func commandOK(ctx context.Context, timeout time.Duration, name string, args ...string) bool {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, name, args...)
	return cmd.Run() == nil
}

// detectLaunchd uses XPC_SERVICE_NAME, which launchd sets to the job label.
func detectLaunchd() Service {
	label := strings.TrimSpace(os.Getenv("XPC_SERVICE_NAME"))
	if label == "" {
		return Service{Kind: ServiceNone}
	}
	return Service{Kind: ServiceLaunchd, Unit: label}
}

// detectWindowsTask looks for a scheduled task named cordloom (override via
// CORDLOOM_TASK_NAME); absence means unmanaged.
func detectWindowsTask(ctx context.Context) Service {
	name := strings.TrimSpace(os.Getenv("CORDLOOM_TASK_NAME"))
	if name == "" {
		name = "Cordloom"
	}
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(cctx, "schtasks", "/query", "/tn", name)
	if cmd.Run() != nil {
		return Service{Kind: ServiceNone}
	}
	return Service{Kind: ServiceWindowsTask, Unit: name}
}

// Restart restarts the supervised daemon through its detected mechanism.
// It returns an error for ServiceNone/Unknown — callers must use the
// standalone supervisor path instead.
func (s Service) Restart(ctx context.Context) error {
	if s.Unit == "" {
		return fmt.Errorf("no service unit detected")
	}
	switch s.Kind {
	case ServiceSystemdSystem:
		return runCmd(ctx, 30*time.Second, "systemctl", "restart", s.Unit)
	case ServiceSystemdUser:
		return runCmd(ctx, 30*time.Second, "systemctl", "--user", "restart", s.Unit)
	case ServiceLaunchd:
		uid := os.Getuid()
		return runCmd(ctx, 30*time.Second, "launchctl", "kickstart", "-k", fmt.Sprintf("gui/%d/%s", uid, s.Unit))
	case ServiceWindowsTask:
		// End then run: /end is asynchronous, give the old process a moment
		// to release the port/DB before the new instance starts.
		_ = runCmd(ctx, 15*time.Second, "schtasks", "/end", "/tn", s.Unit)
		time.Sleep(1500 * time.Millisecond)
		return runCmd(ctx, 30*time.Second, "schtasks", "/run", "/tn", s.Unit)
	default:
		return fmt.Errorf("service kind %s cannot restart", s.Kind)
	}
}

func runCmd(ctx context.Context, timeout time.Duration, name string, args ...string) error {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, name, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, strings.TrimSpace(string(out)))
	}
	return nil
}

// StandaloneSpec carries everything the respawn supervisor needs to
// relaunch the daemon identically after an upgrade (or a crash).
type StandaloneSpec struct {
	InstallRoot string
	Args        []string // daemon args (without argv[0] and without -- separator)
	Env         []string
	Dir         string
}

// SupervisorEnv marks a child process as supervised so the Switch path
// knows it only needs to exit — the parent respawns it.
const SupervisorEnv = "CORDLOOM_SUPERVISED"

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
