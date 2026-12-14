package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"cordloom/internal/config"
	"cordloom/internal/discord"
	"cordloom/internal/store"
	"github.com/bwmarrin/discordgo"
)

// writeTestConfig renders a minimal valid config. An empty [discord] section
// leaves bot_token unset, so the Discord gateway stays disabled and no real
// network credentials are needed.
func writeTestConfig(t *testing.T, dir, webuiAddr string) string {
	t.Helper()
	cfg := fmt.Sprintf(`
[server]
webui_addr = %q
workspace_root = %q
db_path = %q
log_dir = %q
`, webuiAddr,
		filepath.Join(dir, "ws"),
		filepath.Join(dir, "db", "agent-channel.db"),
		filepath.Join(dir, "logs"))
	path := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(path, []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func reserveAddr(t *testing.T) (addr string, release func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return ln.Addr().String(), func() { _ = ln.Close() }
}

// captureStdout redirects os.Stdout while fn runs so daemon log output can be
// asserted on. The daemon logger binds os.Stdout inside runWithArgs, so the
// swap must happen before fn starts.
func captureStdout(t *testing.T, fn func() int) (int, string) {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	defer func() { os.Stdout = old }()

	var buf bytes.Buffer
	copyDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(&buf, r)
		close(copyDone)
	}()

	done := make(chan int, 1)
	go func() { done <- fn() }()
	var code int
	select {
	case code = <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("fn did not return in time")
	}

	_ = w.Close()
	<-copyDone
	_ = r.Close()
	os.Stdout = old
	return code, buf.String()
}

func TestRunBadConfigReturnsNonZero(t *testing.T) {
	code := runWithArgs([]string{"-config", filepath.Join(t.TempDir(), "missing.toml")})
	if code == 0 {
		t.Fatal("expected non-zero exit code for missing config")
	}
}

func TestRunWebUIPortConflictReturnsNonZero(t *testing.T) {
	addr, release := reserveAddr(t)
	defer release()

	dir := t.TempDir()
	cfgPath := writeTestConfig(t, dir, addr)

	code, out := captureStdout(t, func() int {
		return runWithArgs([]string{"-config", cfgPath, "-default-runtime", "mock"})
	})
	if code == 0 {
		t.Fatal("expected non-zero exit code on webui port conflict")
	}
	if strings.Contains(out, "daemon ready") {
		t.Fatalf("daemon ready must not be logged when listen fails, got:\n%s", out)
	}
	if !strings.Contains(out, "webui server failed") {
		t.Fatalf("expected webui server failed log, got:\n%s", out)
	}
}

func TestRunSignalShutdownReturnsZero(t *testing.T) {
	addr, release := reserveAddr(t)
	release() // free the port for the daemon to bind

	dir := t.TempDir()
	cfgPath := writeTestConfig(t, dir, addr)

	done := make(chan int, 1)
	go func() {
		done <- runWithArgs([]string{"-config", cfgPath, "-default-runtime", "mock"})
	}()

	// Wait until the WebUI is actually serving: this proves Listen succeeded
	// and the daemon reached its main select loop.
	healthURL := "http://" + addr + "/api/health"
	deadline := time.Now().Add(15 * time.Second)
	for {
		resp, err := http.Get(healthURL)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("webui did not become healthy in time")
		}
		time.Sleep(50 * time.Millisecond)
	}
	// signal.Notify is registered right after the webui goroutine starts;
	// give it a moment so SIGTERM cannot hit the default terminate action.
	time.Sleep(300 * time.Millisecond)

	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}

	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("expected exit code 0 on signal shutdown, got %d", code)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("runWithArgs did not return after SIGTERM")
	}
}

// On a successful bind the daemon must log "daemon ready" exactly once, after
// the listener is confirmed up — and "webui listening" must appear as well.
func TestRunReadyLoggedOnceOnSuccess(t *testing.T) {
	addr, release := reserveAddr(t)
	release() // free the port for the daemon to bind

	dir := t.TempDir()
	cfgPath := writeTestConfig(t, dir, addr)

	type result struct {
		code int
		out  string
	}
	resCh := make(chan result, 1)
	go func() {
		code, out := captureStdout(t, func() int {
			return runWithArgs([]string{"-config", cfgPath, "-default-runtime", "mock"})
		})
		resCh <- result{code, out}
	}()

	healthURL := "http://" + addr + "/api/health"
	deadline := time.Now().Add(15 * time.Second)
	for {
		resp, err := http.Get(healthURL)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("webui did not become healthy in time")
		}
		time.Sleep(50 * time.Millisecond)
	}
	// signal.Notify registers right after the serve goroutine starts; give it
	// a moment so SIGTERM cannot hit the default terminate action.
	time.Sleep(300 * time.Millisecond)

	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}

	select {
	case res := <-resCh:
		if res.code != 0 {
			t.Fatalf("expected exit code 0 on signal shutdown, got %d", res.code)
		}
		if n := strings.Count(res.out, "daemon ready"); n != 1 {
			t.Fatalf("expected exactly one daemon ready log, got %d:\n%s", n, res.out)
		}
		if !strings.Contains(res.out, "webui listening") {
			t.Fatalf("expected webui listening log, got:\n%s", res.out)
		}
	case <-time.After(90 * time.Second):
		t.Fatal("runWithArgs did not return after SIGTERM")
	}
}

// fakeRoleAPI is a minimal Discord REST stand-in for the startup role-sync
// path. It satisfies discord's unexported roleAPI interface structurally and
// counts GuildRoles calls — one per sync pass per guild — so tests can assert
// exactly how many sync passes the daemon submitted.
type fakeRoleAPI struct {
	mu              sync.Mutex
	channel         map[string]*discordgo.Channel
	roles           map[string]map[string]*discordgo.Role
	guildRolesCalls int32
	nextID          int
}

func newFakeRoleAPI() *fakeRoleAPI {
	return &fakeRoleAPI{
		channel: make(map[string]*discordgo.Channel),
		roles:   make(map[string]map[string]*discordgo.Role),
	}
}

func (f *fakeRoleAPI) Guild(guildID string, _ ...discordgo.RequestOption) (*discordgo.Guild, error) {
	return &discordgo.Guild{ID: guildID, Name: "test-guild"}, nil
}

func (f *fakeRoleAPI) GuildRoles(guildID string, _ ...discordgo.RequestOption) ([]*discordgo.Role, error) {
	atomic.AddInt32(&f.guildRolesCalls, 1)
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*discordgo.Role
	for _, r := range f.roles[guildID] {
		out = append(out, r)
	}
	return out, nil
}

func (f *fakeRoleAPI) GuildRoleCreate(guildID string, data *discordgo.RoleParams, _ ...discordgo.RequestOption) (*discordgo.Role, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextID++
	r := &discordgo.Role{ID: fmt.Sprintf("role-%d", f.nextID), Name: data.Name}
	if data.Mentionable != nil {
		r.Mentionable = *data.Mentionable
	}
	if f.roles[guildID] == nil {
		f.roles[guildID] = make(map[string]*discordgo.Role)
	}
	f.roles[guildID][r.ID] = r
	return r, nil
}

func (f *fakeRoleAPI) GuildRoleEdit(guildID, roleID string, data *discordgo.RoleParams, _ ...discordgo.RequestOption) (*discordgo.Role, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.roles[guildID][roleID]
	if !ok {
		return nil, fmt.Errorf("unknown role %s", roleID)
	}
	if data.Name != "" {
		r.Name = data.Name
	}
	if data.Mentionable != nil {
		r.Mentionable = *data.Mentionable
	}
	return r, nil
}

func (f *fakeRoleAPI) Channel(channelID string, _ ...discordgo.RequestOption) (*discordgo.Channel, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch, ok := f.channel[channelID]
	if !ok {
		return nil, fmt.Errorf("unknown channel %s", channelID)
	}
	return ch, nil
}

// setupRoleSyncFixture returns a real *discord.RoleManager backed by a fake
// Discord API and a seeded temp store (agents + one bound channel resolving
// to guild g1), for injection through roleManagerProvider.
func setupRoleSyncFixture(t *testing.T) (*discord.RoleManager, *fakeRoleAPI) {
	t.Helper()
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{
		Defaults: config.Defaults{
			MaxConcurrentRuns:  1,
			MaxIdleACPProcs:    1,
			TurnBudget:         12,
			TurnTimeoutMin:     15,
			ApprovalTimeoutMin: 5,
			ACPIdleTimeoutMin:  10,
		},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "general"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	api := newFakeRoleAPI()
	api.channel["dc-1"] = &discordgo.Channel{ID: "dc-1", GuildID: "g1"}
	rm := discord.NewRoleManager(st, api, nil)
	t.Cleanup(func() {
		rm.Shutdown(time.Second)
		_ = st.CheckpointAndClose()
	})
	return rm, api
}

func withRoleManager(t *testing.T, rm *discord.RoleManager) {
	t.Helper()
	old := roleManagerProvider
	roleManagerProvider = func(*discord.Client) *discord.RoleManager { return rm }
	t.Cleanup(func() { roleManagerProvider = old })
}

func waitForCondition(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A WebUI port conflict must abort startup before any role sync is submitted:
// the injected manager's fake API has to see zero GuildRoles calls.
func TestRunPortConflictSubmitsZeroRoleSyncs(t *testing.T) {
	addr, release := reserveAddr(t)
	defer release()

	dir := t.TempDir()
	cfgPath := writeTestConfig(t, dir, addr)
	rm, api := setupRoleSyncFixture(t)
	withRoleManager(t, rm)

	code, _ := captureStdout(t, func() int {
		return runWithArgs([]string{"-config", cfgPath, "-default-runtime", "mock"})
	})
	if code == 0 {
		t.Fatal("expected non-zero exit code on webui port conflict")
	}
	// Give any erroneously submitted sync a moment to reach the API.
	time.Sleep(200 * time.Millisecond)
	if got := atomic.LoadInt32(&api.guildRolesCalls); got != 0 {
		t.Fatalf("port conflict must submit zero role syncs, got %d guild role list calls", got)
	}
}

// On a successful bind the startup path submits exactly one auto sync pass:
// one guild resolution plus one GuildRoles call for the single bound guild.
func TestRunReadySubmitsExactlyOneRoleSync(t *testing.T) {
	addr, release := reserveAddr(t)
	release() // free the port for the daemon to bind

	dir := t.TempDir()
	cfgPath := writeTestConfig(t, dir, addr)
	rm, api := setupRoleSyncFixture(t)
	withRoleManager(t, rm)

	done := make(chan int, 1)
	go func() {
		done <- runWithArgs([]string{"-config", cfgPath, "-default-runtime", "mock"})
	}()

	healthURL := "http://" + addr + "/api/health"
	waitForCondition(t, "webui health", func() bool {
		resp, err := http.Get(healthURL)
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})

	// The startup sync is asynchronous; wait until it reaches the Discord API.
	waitForCondition(t, "startup role sync", func() bool {
		return atomic.LoadInt32(&api.guildRolesCalls) > 0
	})
	// Exactly one pass was submitted, so exactly one GuildRoles call per guild
	// is expected; a second submission would show up as another call.
	time.Sleep(200 * time.Millisecond)
	if got := atomic.LoadInt32(&api.guildRolesCalls); got != 1 {
		t.Fatalf("expected exactly one role sync pass, got %d guild role list calls", got)
	}

	time.Sleep(300 * time.Millisecond) // let signal.Notify register
	if err := syscall.Kill(syscall.Getpid(), syscall.SIGTERM); err != nil {
		t.Fatalf("send SIGTERM: %v", err)
	}
	select {
	case code := <-done:
		if code != 0 {
			t.Fatalf("expected exit code 0 on signal shutdown, got %d", code)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("runWithArgs did not return after SIGTERM")
	}
}
