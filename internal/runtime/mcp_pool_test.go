package runtime

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/config"
	"cordloom/internal/store"
)

// countingMCPServer is a sessionless Streamable-HTTP-ish JSON-RPC MCP endpoint
// that records per-method counts and can inject delays or failures.
type countingMCPServer struct {
	srv *httptest.Server

	initialize  atomic.Int32
	listTools   atomic.Int32
	callTool    atomic.Int32
	inFlight    atomic.Int32
	maxInFlight atomic.Int32
	deleted     atomic.Int32

	delay    time.Duration
	failCall atomic.Bool
	dead     atomic.Bool
	tools    []map[string]any
}

func newCountingMCPServer(t testing.TB, tools []map[string]any) *countingMCPServer {
	t.Helper()
	c := &countingMCPServer{tools: tools}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "DELETE" {
			c.deleted.Add(1)
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method == "GET" {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var req map[string]any
		if err := json.Unmarshal(body, &req); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mid, hasID := req["id"]
		method, _ := req["method"].(string)
		if !hasID {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		if c.dead.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		cur := c.inFlight.Add(1)
		for {
			old := c.maxInFlight.Load()
			if cur <= old || c.maxInFlight.CompareAndSwap(old, cur) {
				break
			}
		}
		defer c.inFlight.Add(-1)
		if method == "initialize" && c.delay > 0 {
			time.Sleep(c.delay)
		}
		w.Header().Set("Content-Type", "application/json")
		var result any
		switch method {
		case "initialize":
			c.initialize.Add(1)
			result = map[string]any{
				"protocolVersion": "2025-06-18",
				"capabilities":    map[string]any{"tools": map[string]any{}},
				"serverInfo":      map[string]any{"name": "counting", "version": "0.0.1"},
			}
		case "ping":
			result = map[string]any{}
		case "tools/list":
			c.listTools.Add(1)
			result = map[string]any{"tools": c.tools}
		case "tools/call":
			c.callTool.Add(1)
			if c.failCall.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			result = map[string]any{
				"content": []map[string]any{{"type": "text", "text": "pong"}},
				"isError": false,
			}
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0", "id": mid,
				"error": map[string]any{"code": -32601, "message": "method not found"},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0", "id": mid, "result": result,
		})
	}))
	t.Cleanup(c.srv.Close)
	return c
}

func countingTools() []map[string]any {
	return []map[string]any{
		httpToolDefJSON("ping", "Ping", map[string]any{"type": "object"}),
	}
}

func httpMCPConfig(name, url string) config.MCPServer {
	return config.MCPServer{
		Name:      name,
		Transport: "http",
		URL:       url,
		Tools:     []string{"ping"},
	}
}

func newTestAPIRuntime(t *testing.T, servers []config.MCPServer, mutate func(*APIRuntimeOptions)) *APIRuntime {
	t.Helper()
	opts := APIRuntimeOptions{
		Provider:   "openai",
		MCPServers: servers,
	}
	if mutate != nil {
		mutate(&opts)
	}
	rt := NewAPIRuntime(opts)
	t.Cleanup(rt.Shutdown)
	return rt
}

func prepareAndClose(t *testing.T, rt *APIRuntime) {
	t.Helper()
	st := rt.prepareMCPTools(context.Background(), "auto", nil)
	if st == nil {
		t.Fatal("expected mcp turn state")
	}
	st.close()
}

func TestMCPPoolReusesConnectionAndToolDiscovery(t *testing.T) {
	srv := newCountingMCPServer(t, countingTools())
	rt := newTestAPIRuntime(t, []config.MCPServer{httpMCPConfig("s1", srv.srv.URL)}, nil)

	prepareAndClose(t, rt)
	prepareAndClose(t, rt)
	prepareAndClose(t, rt)

	if got := srv.initialize.Load(); got != 1 {
		t.Fatalf("expected 1 initialize across 3 turns, got %d", got)
	}
	if got := srv.listTools.Load(); got != 1 {
		t.Fatalf("expected 1 tools/list across 3 turns, got %d", got)
	}
	stats := rt.MCPStats()
	if stats.Connects != 1 || stats.ReuseHits != 2 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if stats.Entries != 1 {
		t.Fatalf("expected 1 pooled entry, got %d", stats.Entries)
	}
}

func TestMCPPoolNoReuseConnectsPerTurn(t *testing.T) {
	srv := newCountingMCPServer(t, countingTools())
	cfg := httpMCPConfig("s1", srv.srv.URL)
	cfg.NoReuse = true
	rt := newTestAPIRuntime(t, []config.MCPServer{cfg}, nil)

	prepareAndClose(t, rt)
	prepareAndClose(t, rt)

	if got := srv.initialize.Load(); got != 2 {
		t.Fatalf("no_reuse should connect per turn, got %d initializes", got)
	}
}

func TestMCPPoolDisabledKeepsLegacyLifecycle(t *testing.T) {
	srv := newCountingMCPServer(t, countingTools())
	rt := newTestAPIRuntime(t, []config.MCPServer{httpMCPConfig("s1", srv.srv.URL)}, func(o *APIRuntimeOptions) {
		o.MCPIdleTimeout = -1
	})

	prepareAndClose(t, rt)
	prepareAndClose(t, rt)

	if got := srv.initialize.Load(); got != 2 {
		t.Fatalf("pooling disabled should connect per turn, got %d", got)
	}
	if stats := rt.MCPStats(); stats.Entries != 0 {
		t.Fatalf("disabled pool should hold no entries: %+v", stats)
	}
}

func TestMCPPoolSingleflightConcurrentAcquire(t *testing.T) {
	srv := newCountingMCPServer(t, countingTools())
	pool := NewMCPPool(MCPPoolOptions{})
	defer pool.Close()
	cfg := httpMCPConfig("s1", srv.srv.URL)

	const n = 8
	var wg sync.WaitGroup
	errs := make(chan error, n)
	sessions := make([]*mcpServerSession, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			s, err := pool.acquire(context.Background(), cfg)
			if err != nil {
				errs <- err
				return
			}
			sessions[i] = s
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("acquire: %v", err)
	}
	for _, s := range sessions {
		s.release()
	}

	if got := srv.initialize.Load(); got != 1 {
		t.Fatalf("singleflight should connect once, got %d initializes", got)
	}
	stats := pool.Stats()
	if stats.Connects != 1 || stats.WaitJoins == 0 {
		t.Fatalf("expected 1 connect and wait joins, got %+v", stats)
	}
}

func TestMCPPoolParallelInitBounded(t *testing.T) {
	const delay = 120 * time.Millisecond
	mk := func(name string) (*countingMCPServer, config.MCPServer) {
		s := newCountingMCPServer(t, countingTools())
		s.delay = delay
		return s, httpMCPConfig(name, s.srv.URL)
	}
	s1, c1 := mk("s1")
	s2, c2 := mk("s2")
	s3, c3 := mk("s3")
	servers := []config.MCPServer{c1, c2, c3}

	// Bounded at 2: wall time ~2*delay, never 3 concurrent initializes.
	rt := newTestAPIRuntime(t, servers, func(o *APIRuntimeOptions) {
		o.MCPConnectParallelism = 2
	})
	start := time.Now()
	prepareAndClose(t, rt)
	elapsed := time.Since(start)
	for _, s := range []*countingMCPServer{s1, s2, s3} {
		if got := s.maxInFlight.Load(); got > 2 {
			t.Fatalf("parallelism=2 exceeded: max in-flight %d", got)
		}
	}
	if elapsed >= 3*delay {
		t.Fatalf("bounded parallel init took %v, expected ~%v", elapsed, 2*delay)
	}

	// Sequential (parallelism=1) serializes connects.
	rt2 := newTestAPIRuntime(t, servers, func(o *APIRuntimeOptions) {
		o.MCPConnectParallelism = 1
	})
	start = time.Now()
	prepareAndClose(t, rt2)
	elapsed = time.Since(start)
	for _, s := range []*countingMCPServer{s1, s2, s3} {
		if got := s.maxInFlight.Load(); got > 1 {
			t.Fatalf("parallelism=1 should serialize, max in-flight %d", got)
		}
	}
	if elapsed < 3*delay {
		t.Fatalf("sequential init took %v, expected >= %v", elapsed, 3*delay)
	}
}

func TestMCPPoolSingleServerFailureDoesNotBlockOthers(t *testing.T) {
	good := newCountingMCPServer(t, countingTools())
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer bad.Close()

	rt := newTestAPIRuntime(t, []config.MCPServer{
		httpMCPConfig("bad", bad.URL),
		httpMCPConfig("good", good.srv.URL),
	}, nil)

	var notices []string
	st := rt.prepareMCPTools(context.Background(), "auto", func(ev Event) {
		if ev.Kind == "notice" {
			notices = append(notices, ev.Text)
		}
	})
	defer st.close()

	if len(st.tools) == 0 {
		t.Fatal("healthy server tools should still be advertised")
	}
	if len(notices) == 0 {
		t.Fatal("expected unavailable notice for bad server")
	}
	if good.initialize.Load() != 1 {
		t.Fatalf("good server should have connected once, got %d", good.initialize.Load())
	}
}

func TestMCPPoolCredentialRotationInvalidates(t *testing.T) {
	srv := newCountingMCPServer(t, countingTools())
	cfg := httpMCPConfig("s1", srv.srv.URL)
	cfg.HeadersEnv = map[string]string{"Authorization": "MCP_POOL_TEST_TOKEN"}

	t.Setenv("MCP_POOL_TEST_TOKEN", "token-one")
	rt := newTestAPIRuntime(t, []config.MCPServer{cfg}, nil)
	prepareAndClose(t, rt)
	prepareAndClose(t, rt)
	if got := srv.initialize.Load(); got != 1 {
		t.Fatalf("same credentials should reuse, got %d", got)
	}

	// Rotating the referenced env var changes the fingerprint: a fresh
	// connection replaces the stale one instead of reusing old credentials.
	if err := os.Setenv("MCP_POOL_TEST_TOKEN", "token-two"); err != nil {
		t.Fatal(err)
	}
	prepareAndClose(t, rt)
	if got := srv.initialize.Load(); got != 2 {
		t.Fatalf("credential rotation should reconnect, got %d initializes", got)
	}
}

func TestMCPPoolConfigChangeInvalidates(t *testing.T) {
	srv := newCountingMCPServer(t, countingTools())
	pool := NewMCPPool(MCPPoolOptions{})
	defer pool.Close()

	s1, err := pool.acquire(context.Background(), httpMCPConfig("s1", srv.srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	s1.release()

	// Different URL => different pool key => new connection on the same pool.
	s2, err := pool.acquire(context.Background(), httpMCPConfig("s1", srv.srv.URL+"/v2"))
	if err != nil {
		t.Fatal(err)
	}
	s2.release()
	if got := srv.initialize.Load(); got != 2 {
		t.Fatalf("config change should produce a new connection, got %d", got)
	}
	if got := pool.Stats().Entries; got != 2 {
		t.Fatalf("expected 2 distinct pooled entries, got %d", got)
	}
}

func TestMCPPoolIdleReclaim(t *testing.T) {
	srv := newCountingMCPServer(t, countingTools())
	pool := NewMCPPool(MCPPoolOptions{IdleTimeout: 60 * time.Millisecond})
	defer pool.Close()
	cfg := httpMCPConfig("s1", srv.srv.URL)

	s, err := pool.acquire(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	s.release()
	if got := pool.Stats().Entries; got != 1 {
		t.Fatalf("expected 1 entry while leased-idle, got %d", got)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if pool.Stats().Entries == 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	stats := pool.Stats()
	if stats.Entries != 0 || stats.IdleEvictions != 1 {
		t.Fatalf("idle entry not reclaimed: %+v", stats)
	}
}

func TestMCPPoolDisconnectEvictsAndReconnects(t *testing.T) {
	srv := newCountingMCPServer(t, countingTools())
	rt := newTestAPIRuntime(t, []config.MCPServer{httpMCPConfig("s1", srv.srv.URL)}, nil)

	// Acquire a pooled session and bind it as a readonly tool.
	pool := rt.mcpPool
	sess, err := pool.acquire(context.Background(), httpMCPConfig("s1", srv.srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	binding := &mcpToolBinding{
		server:   "s1",
		tool:     "ping",
		readonly: true,
		sess:     sess,
	}
	agent := store.Agent{ID: "a", Mode: "auto"}
	thread := store.Thread{ID: "th", WorkspacePath: t.TempDir()}

	out, isErr := rt.execMCPTool(context.Background(), agent, thread, binding, map[string]any{})
	if isErr || out != "pong" {
		t.Fatalf("first call failed: %q isErr=%v", out, isErr)
	}
	sess.release()

	// Server starts failing transport: the call errors and the pooled entry
	// is evicted so the next turn reconnects.
	srv.failCall.Store(true)
	_, isErr = rt.execMCPTool(context.Background(), agent, thread, binding, map[string]any{})
	if !isErr {
		t.Fatal("expected tool error on dead server")
	}
	if got := pool.Stats().Entries; got != 0 {
		t.Fatalf("dead connection should be evicted, entries=%d", got)
	}

	srv.failCall.Store(false)
	prepareAndClose(t, rt)
	if got := srv.initialize.Load(); got != 2 {
		t.Fatalf("next turn should reconnect, got %d initializes", got)
	}
}

func TestMCPPoolCloseDrains(t *testing.T) {
	srv := newCountingMCPServer(t, countingTools())
	pool := NewMCPPool(MCPPoolOptions{})
	cfg := httpMCPConfig("s1", srv.srv.URL)

	s, err := pool.acquire(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	pool.Close()
	pool.Close() // idempotent

	if _, err := pool.acquire(context.Background(), cfg); err == nil {
		t.Fatal("acquire after Close should fail")
	}
	s.release() // release on closed entry is a no-op
	if got := pool.Stats().Entries; got != 0 {
		t.Fatalf("pool should be empty after Close, entries=%d", got)
	}
}

func TestMCPPoolStaleToolListRefresh(t *testing.T) {
	srv := newCountingMCPServer(t, countingTools())
	pool := NewMCPPool(MCPPoolOptions{})
	defer pool.Close()
	cfg := httpMCPConfig("s1", srv.srv.URL)

	s, err := pool.acquire(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.release()
	if got := srv.listTools.Load(); got != 1 {
		t.Fatalf("expected 1 list, got %d", got)
	}

	// Simulate a tools/list_changed notification marking discovery stale.
	key := mcpPoolKey(cfg)
	pool.mu.Lock()
	pool.entries[key].toolsStale = true
	pool.mu.Unlock()

	// Next acquire re-lists on the same connection (no reconnect).
	s2, err := pool.acquire(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	s2.release()
	if got := srv.initialize.Load(); got != 1 {
		t.Fatalf("stale refresh should reuse connection, got %d initializes", got)
	}
	if got := srv.listTools.Load(); got != 2 {
		t.Fatalf("stale refresh should re-list tools, got %d", got)
	}
	if got := pool.Stats().ListRefreshes; got != 1 {
		t.Fatalf("expected 1 list refresh, got %d", got)
	}
}

func TestMCPPoolAcquireCancel(t *testing.T) {
	srv := newCountingMCPServer(t, countingTools())
	srv.delay = 500 * time.Millisecond
	pool := NewMCPPool(MCPPoolOptions{ConnectTimeout: 5 * time.Second})
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	if _, err := pool.acquire(ctx, httpMCPConfig("s1", srv.srv.URL)); err == nil {
		t.Fatal("expected cancelled acquire to fail")
	}
	if got := pool.Stats().Entries; got != 0 {
		t.Fatalf("cancelled connect should not install entry, entries=%d", got)
	}
}

// Benchmarks provide reproducible cold-start vs reuse and parallel vs
// sequential init comparisons (acceptance: observable init-cost evidence).

func BenchmarkMCPPoolReuseHit(b *testing.B) {
	srv := newCountingMCPServer(b, countingTools())
	pool := NewMCPPool(MCPPoolOptions{})
	defer pool.Close()
	cfg := httpMCPConfig("s1", srv.srv.URL)

	s, err := pool.acquire(context.Background(), cfg)
	if err != nil {
		b.Fatal(err)
	}
	s.release()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s, err := pool.acquire(context.Background(), cfg)
		if err != nil {
			b.Fatal(err)
		}
		s.release()
	}
}

func BenchmarkMCPPoolColdConnect(b *testing.B) {
	srv := newCountingMCPServer(b, countingTools())
	pool := NewMCPPool(MCPPoolOptions{})
	defer pool.Close()
	cfg := httpMCPConfig("s1", srv.srv.URL)
	key := mcpPoolKey(cfg)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		pool.mu.Lock()
		if e := pool.entries[key]; e != nil {
			pool.removeEntryLocked(e)
		}
		pool.mu.Unlock()
		s, err := pool.acquire(context.Background(), cfg)
		if err != nil {
			b.Fatal(err)
		}
		s.release()
	}
}

func benchmarkPrepare(b *testing.B, parallelism int) {
	const delay = 5 * time.Millisecond
	var servers []config.MCPServer
	for _, name := range []string{"s1", "s2", "s3"} {
		s := newCountingMCPServer(b, countingTools())
		s.delay = delay
		servers = append(servers, httpMCPConfig(name, s.srv.URL))
	}
	rt := NewAPIRuntime(APIRuntimeOptions{
		Provider:              "openai",
		MCPServers:            servers,
		MCPConnectParallelism: parallelism,
	})
	defer rt.Shutdown()

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Evict all entries so every iteration pays a cold connect.
		pool := rt.mcpPool
		pool.mu.Lock()
		var entries []*mcpPoolEntry
		for _, e := range pool.entries {
			pool.removeEntryLocked(e)
			entries = append(entries, e)
		}
		pool.mu.Unlock()
		for _, e := range entries {
			_ = e.session.Close()
		}
		st := rt.prepareMCPTools(context.Background(), "auto", nil)
		if st == nil {
			b.Fatal("expected mcp turn state")
		}
		st.close()
	}
}

func BenchmarkMCPPrepareParallel(b *testing.B)   { benchmarkPrepare(b, 4) }
func BenchmarkMCPPrepareSequential(b *testing.B) { benchmarkPrepare(b, 1) }
