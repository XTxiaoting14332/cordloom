package webui

import (
	"bufio"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/discord"
	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/scheduler"
	"cordloom/internal/store"
	"cordloom/internal/update"
	"cordloom/internal/version"
	"cordloom/internal/workspace"
)

//go:embed all:static
var staticFS embed.FS

const sessionCookieName = "ac_token"

type Server struct {
	addr          string
	token         string
	logDir        string
	store         *store.Store
	sched         *scheduler.Scheduler
	coord         *approval.Coordinator
	wsMgr         *workspace.Manager
	nodeMgr       *node.Manager
	modelDisc     *runtime.ModelDiscoverer
	providerCfgFn runtime.ProviderConfigFunc
	logger        *slog.Logger
	// getAllSettingsFn reads the settings map; a field (not a direct store
	// call) so tests can inject read-back failures after a successful write.
	getAllSettingsFn func(ctx context.Context) (map[string]string, error)
	// roleMgr syncs Discord mention roles; nil when no bot token is configured.
	roleMgr discordRoleManager
	// updateMgr drives the auto-updater; nil disables the /api/update routes.
	updateMgr *update.Manager
	// nodeRollFn triggers a manual catch-up roll of lagging workers; nil returns 503.
	nodeRollFn func() (int, bool, error)

	previews storagePreviewStore

	httpSrv *http.Server
	handler http.Handler
}

func (s *Server) SetWorkspaceManager(m *workspace.Manager) {
	s.wsMgr = m
}

func (s *Server) SetNodeManager(m *node.Manager) {
	s.nodeMgr = m
}

func (s *Server) SetUpdateManager(m *update.Manager) {
	s.updateMgr = m
}

// ErrNodeRollInProgress is returned by the node roll callback when a catch-up
// roll is already executing.
var ErrNodeRollInProgress = errors.New("node roll already in progress")

func (s *Server) SetNodeRollFunc(fn func() (int, bool, error)) {
	s.nodeRollFn = fn
}

func (s *Server) SetModelDiscoverer(d *runtime.ModelDiscoverer) {
	if d != nil {
		s.modelDisc = d
	}
}

func (s *Server) SetProviderConfigResolver(fn runtime.ProviderConfigFunc) {
	if fn != nil {
		s.providerCfgFn = fn
	}
}

func NewServer(addr, token, logDir string, st *store.Store, sched *scheduler.Scheduler, coord *approval.Coordinator, logger *slog.Logger) *Server {
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{
		addr:   addr,
		token:  token,
		logDir: logDir,
		store:  st,
		sched:  sched,
		coord:  coord,
		logger: logger,
	}
	s.providerCfgFn = s.defaultProviderConfig
	s.getAllSettingsFn = st.GetAllSettings
	s.modelDisc = runtime.NewModelDiscoverer(runtime.ModelDiscovererOptions{
		ProviderConfigFn: func(ctx context.Context, provider string) runtime.ProviderConfig {
			return s.resolveProviderConfig(ctx, provider)
		},
	})
	s.handler = s.accessLog(s.routes())
	s.httpSrv = &http.Server{
		Addr:              addr,
		Handler:           s.handler,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s
}

// Listen binds the configured address synchronously so the caller can confirm
// the socket is actually accepting before reporting readiness.
func (s *Server) Listen() (net.Listener, error) {
	if s.token == "" && !isLoopbackAddr(s.addr) {
		s.logger.Warn("SECURITY WARNING: webui_token is empty on a non-loopback address!", "addr", s.addr)
	}
	ln, err := net.Listen("tcp", s.addr)
	if err != nil {
		return nil, fmt.Errorf("webui listen %s: %w", s.addr, err)
	}
	s.logger.Info("webui listening", "addr", s.addr)
	return ln, nil
}

// Serve runs the HTTP server on an already-bound listener.
func (s *Server) Serve(ln net.Listener) error {
	err := s.httpSrv.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *Server) Start() error {
	ln, err := s.Listen()
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

// statusRecorder captures the response status for access logging.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := r.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("underlying ResponseWriter does not implement http.Hijacker")
	}
	return h.Hijack()
}

func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}

// accessLog logs request method, path (never the query string), status, and
// duration. Successful requests are debug-level so routine polling stays
// quiet; failures are warn/error.
func (s *Server) accessLog(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		attrs := []any{
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"duration_ms", time.Since(start).Milliseconds(),
		}
		switch {
		case rec.status >= 500:
			s.logger.Error("http request failed", attrs...)
		case rec.status >= 400:
			s.logger.Warn("http request failed", attrs...)
		default:
			s.logger.Debug("http request", attrs...)
		}
	})
}

func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpSrv.Shutdown(ctx)
}

func (s *Server) Handler() http.Handler {
	return s.handler
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /api/health", s.handleHealth)
	mux.HandleFunc("POST /api/login", s.handleLogin)
	mux.HandleFunc("POST /api/logout", s.handleLogout)
	mux.HandleFunc("GET /api/worker/ws", s.handleWorkerWS)
	mux.HandleFunc("GET /api/worker/update/latest", s.handleWorkerUpdateLatest)
	mux.HandleFunc("GET /api/worker/update/releases/{tag}/{asset}", s.handleWorkerUpdateAsset)

	mux.Handle("GET /api/overview", s.requireAuth(http.HandlerFunc(s.handleOverview)))
	mux.Handle("GET /api/nodes", s.requireAuth(http.HandlerFunc(s.handleListNodes)))
	mux.Handle("GET /api/nodes/load", s.requireAuth(http.HandlerFunc(s.handleNodeLoad)))
	mux.Handle("GET /api/runtimes", s.requireAuth(http.HandlerFunc(s.handleListRuntimes)))
	mux.Handle("GET /api/runtimes/{id}/models", s.requireAuth(http.HandlerFunc(s.handleListRuntimeModels)))
	mux.Handle("POST /api/runtimes/{id}/models", s.requireAuth(http.HandlerFunc(s.handleProbeRuntimeModels)))

	mux.Handle("GET /api/agents", s.requireAuth(http.HandlerFunc(s.handleListAgents)))
	mux.Handle("POST /api/agents", s.requireAuth(http.HandlerFunc(s.handleCreateAgent)))
	mux.Handle("PUT /api/agents/{id}", s.requireAuth(http.HandlerFunc(s.handleUpdateAgent)))
	mux.Handle("DELETE /api/agents/{id}", s.requireAuth(http.HandlerFunc(s.handleDeleteAgent)))
	mux.Handle("PUT /api/agents/{id}/role-binding", s.requireAuth(http.HandlerFunc(s.handleSetAgentRoleBinding)))
	mux.Handle("GET /api/discord/roles", s.requireAuth(http.HandlerFunc(s.handleDiscordRolesOverview)))
	mux.Handle("GET /api/discord/guilds/{guildID}/roles", s.requireAuth(http.HandlerFunc(s.handleGuildRoles)))
	mux.Handle("POST /api/discord/roles/sync", s.requireAuth(http.HandlerFunc(s.handleSyncDiscordRoles)))
	mux.Handle("POST /api/avatars", s.requireAuth(http.HandlerFunc(s.handleUploadAvatar)))
	mux.HandleFunc("GET /avatars/{name}", s.handleServeAvatar)

	mux.Handle("GET /api/channels", s.requireAuth(http.HandlerFunc(s.handleListChannels)))
	mux.Handle("POST /api/channels", s.requireAuth(http.HandlerFunc(s.handleCreateChannel)))
	mux.Handle("PUT /api/channels/{id}", s.requireAuth(http.HandlerFunc(s.handleUpdateChannel)))
	mux.Handle("DELETE /api/channels/{id}", s.requireAuth(http.HandlerFunc(s.handleDeleteChannel)))
	mux.Handle("POST /api/channels/{id}/reset-webhook", s.requireAuth(http.HandlerFunc(s.handleResetWebhook)))
	mux.Handle("GET /api/channels/{id}/memory", s.requireAuth(http.HandlerFunc(s.handleGetChannelMemory)))
	mux.Handle("PUT /api/channels/{id}/memory", s.requireAuth(s.drainGuard(http.HandlerFunc(s.handlePutChannelMemory))))
	mux.Handle("GET /api/workspace/inspect", s.requireAuth(http.HandlerFunc(s.handleInspectWorkspacePath)))

	mux.Handle("GET /api/threads", s.requireAuth(http.HandlerFunc(s.handleListThreads)))
	mux.Handle("GET /api/threads/{id}/messages", s.requireAuth(http.HandlerFunc(s.handleListThreadMessages)))
	mux.Handle("POST /api/threads/{id}/messages", s.requireAuth(http.HandlerFunc(s.handlePostThreadMessage)))
	mux.Handle("GET /api/threads/{id}/diff", s.requireAuth(http.HandlerFunc(s.handleThreadDiff)))
	mux.Handle("GET /api/threads/{id}/batches", s.requireAuth(http.HandlerFunc(s.handleListThreadBatches)))
	mux.Handle("GET /api/threads/{id}/task-graphs", s.requireAuth(http.HandlerFunc(s.handleListThreadTaskGraphs)))
	mux.Handle("POST /api/threads/{id}/task-board", s.requireAuth(s.drainGuard(http.HandlerFunc(s.handleSubmitThreadTaskBoard))))
	mux.Handle("GET /api/threads/{id}/workflow-runs", s.requireAuth(http.HandlerFunc(s.handleListThreadWorkflowRuns)))
	mux.Handle("PUT /api/threads/{id}/node", s.requireAuth(s.drainGuard(http.HandlerFunc(s.handleUpdateThreadNode))))
	mux.Handle("POST /api/threads/{id}/retry-unknown", s.requireAuth(http.HandlerFunc(s.handleRetryUnknownThread)))
	mux.Handle("POST /api/threads/{id}/resolve-unknown", s.requireAuth(http.HandlerFunc(s.handleResolveUnknownThread)))
	mux.Handle("POST /api/threads/{id}/stop", s.requireAuth(http.HandlerFunc(s.handleStopThread)))
	mux.Handle("POST /api/threads/{id}/reset", s.requireAuth(s.drainGuard(http.HandlerFunc(s.handleResetThread))))
	mux.Handle("DELETE /api/threads/{id}", s.requireAuth(s.drainGuard(http.HandlerFunc(s.handleDeleteThread))))

	mux.Handle("GET /api/cleanups", s.requireAuth(http.HandlerFunc(s.handleListCleanups)))
	mux.Handle("POST /api/cleanups/{id}/retry", s.requireAuth(s.drainGuard(http.HandlerFunc(s.handleRetryCleanup))))
	mux.Handle("DELETE /api/cleanups/{id}", s.requireAuth(s.drainGuard(http.HandlerFunc(s.handleDeleteCleanup))))

	mux.Handle("GET /api/storage/overview", s.requireAuth(http.HandlerFunc(s.handleStorageOverview)))
	mux.Handle("POST /api/storage/scan", s.requireAuth(http.HandlerFunc(s.handleStorageScan)))
	mux.Handle("POST /api/storage/cleanup/preview", s.requireAuth(http.HandlerFunc(s.handleStorageCleanupPreview)))
	mux.Handle("POST /api/storage/cleanup/execute", s.requireAuth(s.drainGuard(http.HandlerFunc(s.handleStorageCleanupExecute))))
	mux.Handle("POST /api/storage/worktrees/{id}/syncback/preview", s.requireAuth(http.HandlerFunc(s.handleSyncbackPreview)))
	mux.Handle("POST /api/storage/worktrees/{id}/syncback/execute", s.requireAuth(s.drainGuard(http.HandlerFunc(s.handleSyncbackExecute))))

	mux.Handle("GET /api/runs", s.requireAuth(http.HandlerFunc(s.handleListRuns)))
	mux.Handle("GET /api/runs/{id}/log", s.requireAuth(http.HandlerFunc(s.handleRunLog)))

	mux.Handle("GET /api/approvals", s.requireAuth(http.HandlerFunc(s.handleListApprovals)))
	mux.Handle("POST /api/approvals/{id}/approve", s.requireAuth(http.HandlerFunc(s.handleDecideApproval("approved"))))
	mux.Handle("POST /api/approvals/{id}/reject", s.requireAuth(http.HandlerFunc(s.handleDecideApproval("rejected"))))

	mux.Handle("GET /api/settings", s.requireAuth(http.HandlerFunc(s.handleGetSettings)))
	mux.Handle("PUT /api/settings", s.requireAuth(http.HandlerFunc(s.handlePutSettings)))

	mux.Handle("GET /api/update", s.requireAuth(http.HandlerFunc(s.handleGetUpdate)))
	mux.Handle("POST /api/update/check", s.requireAuth(http.HandlerFunc(s.handleUpdateCheck)))
	mux.Handle("POST /api/update/cancel", s.requireAuth(http.HandlerFunc(s.handleUpdateCancel)))
	mux.Handle("POST /api/update/roll-nodes", s.requireAuth(http.HandlerFunc(s.handleUpdateRollNodes)))

	sub, _ := fs.Sub(staticFS, "static")
	fileServer := http.FileServer(http.FS(sub))
	mux.Handle("/", fileServer)

	return mux
}

func (s *Server) checkToken(candidate string) bool {
	if s.token == "" {
		return true
	}
	if len(candidate) != len(s.token) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(candidate), []byte(s.token)) == 1
}

func (s *Server) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.token == "" {
			next.ServeHTTP(w, r)
			return
		}
		if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
			tok := strings.TrimPrefix(auth, "Bearer ")
			if s.checkToken(tok) {
				next.ServeHTTP(w, r)
				return
			}
		}
		if c, err := r.Cookie(sessionCookieName); err == nil {
			if s.checkToken(c.Value) {
				next.ServeHTTP(w, r)
				return
			}
		}
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
	})
}

// drainGuard rejects workspace-mutating and thread-lifecycle endpoints
// while an update drain is engaged, so no new independent business write
// can race the switch window. Read-only routes stay reachable, posting a
// thread message still persists for post-restart recovery, and stop
// remains allowed because it helps the drain converge.
func (s *Server) drainGuard(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.sched != nil && (s.sched.UpdateDraining() || s.sched.WritesFrozen()) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "system is updating; retry after the update completes"})
			return
		}
		next(w, r)
	}
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	authed := s.token == ""
	if !authed {
		if auth := r.Header.Get("Authorization"); strings.HasPrefix(auth, "Bearer ") {
			authed = s.checkToken(strings.TrimPrefix(auth, "Bearer "))
		} else if c, err := r.Cookie(sessionCookieName); err == nil {
			authed = s.checkToken(c.Value)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":            true,
		"token_enabled": s.token != "",
		"authenticated": authed,
	})
}

func (s *Server) handleLogin(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Token string `json:"token"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
		return
	}
	if !s.checkToken(body.Token) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "invalid token"})
		return
	}
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    s.token,
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
		MaxAge:   86400 * 7,
	})
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleLogout(w http.ResponseWriter, _ *http.Request) {
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     "/",
		HttpOnly: true,
		SameSite: http.SameSiteStrictMode,
		MaxAge:   -1,
	})
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleOverview(w http.ResponseWriter, r *http.Request) {
	var queue scheduler.QueueSnapshot
	authHealth := map[string]string{}
	if s.sched != nil {
		queue = s.sched.QueueStatus(r.Context())
		authHealth = s.sched.AuthHealth()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"queue":       queue,
		"auth_health": authHealth,
	})
}

func (s *Server) defaultProviderConfig(ctx context.Context, provider string) runtime.ProviderConfig {
	var all map[string]string
	if s.store != nil {
		all, _ = s.store.GetAllSettings(ctx)
	}
	return runtime.ResolveProviderConfig(provider, all, runtime.ProviderConfig{})
}

func (s *Server) resolveProviderConfig(ctx context.Context, provider string) runtime.ProviderConfig {
	if s.providerCfgFn != nil {
		return s.providerCfgFn(ctx, provider)
	}
	return s.defaultProviderConfig(ctx, provider)
}

func (s *Server) handleListRuntimes(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	filterNode := strings.TrimSpace(r.URL.Query().Get("node_id"))

	localCLI := map[string]bool{}
	for _, rtID := range []string{"acp", "codex", "claude", "devin", "opencode", "kimi", "pi"} {
		if bin := node.CLIBinaryForRuntime(rtID); bin != "" {
			_, err := exec.LookPath(bin)
			localCLI[rtID] = err == nil
		}
	}

	// Aggregate available online nodes per runtime across Hub (local) + online remote Workers.
	availNodes := map[string][]string{}
	addNodeRT := func(rtID, nid string) {
		for _, existing := range availNodes[rtID] {
			if existing == nid {
				return
			}
		}
		availNodes[rtID] = append(availNodes[rtID], nid)
	}
	for rtID, ok := range localCLI {
		if ok {
			addNodeRT(rtID, node.LocalNodeID)
		}
	}
	addNodeRT("mock", node.LocalNodeID)

	remoteNodeRTs := map[string]map[string]bool{}
	if s.nodeMgr != nil {
		for _, n := range s.nodeMgr.ListNodes() {
			if !n.Online || n.IsLocal {
				continue
			}
			rtSet := make(map[string]bool, len(n.Runtimes))
			for _, rtID := range n.Runtimes {
				rtSet[rtID] = true
				addNodeRT(rtID, n.ID)
			}
			remoteNodeRTs[n.ID] = rtSet
		}
	}

	cliAvailable := func(rtID string) (bool, []string) {
		nodes := availNodes[rtID]
		if filterNode != "" && filterNode != "all" {
			if filterNode == node.LocalNodeID {
				return localCLI[rtID], nodes
			}
			rtSet := remoteNodeRTs[filterNode]
			return rtSet != nil && rtSet[rtID], nodes
		}
		return len(nodes) > 0, nodes
	}

	hasAgentKey := map[string]bool{}
	if s.store != nil {
		if list, err := s.store.ListAgents(ctx, false); err == nil {
			for _, ag := range list {
				if strings.TrimSpace(ag.APIKey) != "" {
					hasAgentKey[ag.Runtime] = true
				}
			}
		}
	}

	apiStatus := func(provider string) (bool, string) {
		cfg := s.resolveProviderConfig(ctx, provider)
		if strings.TrimSpace(cfg.APIKey) != "" {
			return true, ""
		}
		if hasAgentKey[provider] {
			return true, "仅 Agent 独立配置"
		}
		return false, "未配置密钥"
	}

	openAIReady, openAILabel := apiStatus("openai")
	anthropicReady, anthropicLabel := apiStatus("anthropic")
	geminiReady, geminiLabel := apiStatus("gemini")

	acpAvail, acpNodes := cliAvailable("acp")
	codexAvail, codexNodes := cliAvailable("codex")
	claudeAvail, claudeNodes := cliAvailable("claude")
	devinAvail, devinNodes := cliAvailable("devin")
	opencodeAvail, opencodeNodes := cliAvailable("opencode")
	kimiAvail, kimiNodes := cliAvailable("kimi")
	piAvail, piNodes := cliAvailable("pi")

	writeJSON(w, http.StatusOK, []map[string]any{
		{
			"id":                "acp",
			"name":              "Antigravity CLI",
			"command":           "agy acp",
			"category":          "cli",
			"available":         acpAvail,
			"available_nodes":   acpNodes,
			"unavailable_label": "未安装",
			"recommended":       true,
		},
		{
			"id":                "codex",
			"name":              "Codex CLI",
			"command":           "codex exec",
			"category":          "cli",
			"available":         codexAvail,
			"available_nodes":   codexNodes,
			"unavailable_label": "未安装",
			"recommended":       true,
		},
		{
			"id":                "claude",
			"name":              "Claude Code",
			"command":           "claude -p",
			"category":          "cli",
			"available":         claudeAvail,
			"available_nodes":   claudeNodes,
			"unavailable_label": "未安装",
			"recommended":       true,
		},
		{
			"id":                "devin",
			"name":              "Devin ACP",
			"command":           "devin acp",
			"category":          "cli",
			"available":         devinAvail,
			"available_nodes":   devinNodes,
			"unavailable_label": "未安装",
			"recommended":       false,
		},
		{
			"id":                "opencode",
			"name":              "OpenCode ACP",
			"command":           "opencode acp",
			"category":          "cli",
			"available":         opencodeAvail,
			"available_nodes":   opencodeNodes,
			"unavailable_label": "未安装",
			"recommended":       false,
		},
		{
			"id":                "kimi",
			"name":              "Kimi Code",
			"command":           "kimi acp",
			"category":          "cli",
			"available":         kimiAvail,
			"available_nodes":   kimiNodes,
			"unavailable_label": "未安装",
			"recommended":       false,
			"mode_hint":         "plan→Plan；accept-edits→Default（敏感操作走审批）；auto→Auto（自动批准敏感操作）",
		},
		{
			"id":                "pi",
			"name":              "Pi",
			"command":           "pi --mode rpc",
			"category":          "cli",
			"available":         piAvail,
			"available_nodes":   piNodes,
			"unavailable_label": "未安装",
			"recommended":       false,
			"mode_hint":         "Pi 无内置审批：plan/accept-edits/auto 分别映射为只读/禁 shell/默认工具集",
		},
		{
			"id":                "openai",
			"name":              "OpenAI API",
			"command":           "direct api",
			"category":          "api",
			"available":         openAIReady,
			"unavailable_label": openAILabel,
			"recommended":       false,
		},
		{
			"id":                "anthropic",
			"name":              "Anthropic API",
			"command":           "direct api",
			"category":          "api",
			"available":         anthropicReady,
			"unavailable_label": anthropicLabel,
			"recommended":       false,
		},
		{
			"id":                "gemini",
			"name":              "Gemini API",
			"command":           "direct api",
			"category":          "api",
			"available":         geminiReady,
			"unavailable_label": geminiLabel,
			"recommended":       false,
		},
		{
			"id":                "mock",
			"name":              "Mock Runtime",
			"command":           "built-in",
			"category":          "builtin",
			"available":         true,
			"available_nodes":   availNodes["mock"],
			"unavailable_label": "",
			"recommended":       false,
		},
	})
}

func normalizeRuntimeModelNodeID(raw string) string {
	id := strings.TrimSpace(raw)
	if id == "all" {
		return ""
	}
	return id
}

func (s *Server) modelDiscoverer() *runtime.ModelDiscoverer {
	if s.modelDisc == nil {
		s.modelDisc = runtime.NewModelDiscoverer(runtime.ModelDiscovererOptions{
			ProviderConfigFn: func(ctx context.Context, provider string) runtime.ProviderConfig {
				return s.resolveProviderConfig(ctx, provider)
			},
		})
	}
	return s.modelDisc
}

func (s *Server) discoverRuntimeModels(ctx context.Context, rtID string, refresh bool) (runtime.ModelListResult, error) {
	return s.modelDiscoverer().Discover(ctx, rtID, refresh)
}

type runtimeModelProbeCandidate struct {
	nodeID string
	probe  func() (runtime.ModelListResult, error)
}

type runtimeModelProbeFailure struct {
	nodeID string
	res    runtime.ModelListResult
	err    error
}

func (s *Server) probeRuntimeModelsOnNode(ctx context.Context, nodeID, rtID string, refresh bool) (runtime.ModelListResult, error) {
	if node.NormalizeNodeID(nodeID) == node.LocalNodeID {
		return s.discoverRuntimeModels(ctx, rtID, refresh)
	}
	if s.nodeMgr == nil {
		return runtime.ModelListResult{Runtime: rtID}, fmt.Errorf("%w: %s", node.ErrNodeOffline, node.NormalizeNodeID(nodeID))
	}
	execNode, err := s.nodeMgr.Get(nodeID)
	if err != nil {
		return runtime.ModelListResult{Runtime: rtID}, err
	}
	return execNode.DiscoverModels(ctx, rtID, refresh)
}

func (s *Server) probeCLIModelsWithFallback(ctx context.Context, rtID, bin string, refresh bool) (runtime.ModelListResult, error) {
	remotes := s.nodeMgr.FindNodesWithRuntime(rtID)
	_, lookErr := exec.LookPath(bin)
	if lookErr != nil && len(remotes) == 0 {
		return s.discoverRuntimeModels(ctx, rtID, refresh)
	}

	disc := s.modelDiscoverer()
	candidates := []runtimeModelProbeCandidate{{nodeID: node.LocalNodeID}}
	if lookErr == nil {
		candidates[0].probe = func() (runtime.ModelListResult, error) {
			return disc.Discover(ctx, rtID, refresh)
		}
	} else {
		missingErr := fmt.Errorf("%s not found: %w", bin, lookErr)
		candidates[0].probe = func() (runtime.ModelListResult, error) {
			return runtime.ModelListResult{Runtime: rtID}, missingErr
		}
	}
	for _, remote := range remotes {
		execNode := remote
		nodeID := execNode.Info().ID
		if nodeID == "" {
			nodeID = "unknown"
		}
		candidates = append(candidates, runtimeModelProbeCandidate{
			nodeID: nodeID,
			probe: func() (runtime.ModelListResult, error) {
				return execNode.DiscoverModels(ctx, rtID, refresh)
			},
		})
	}

	failures := make([]runtimeModelProbeFailure, 0, len(candidates))
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return runtime.ModelListResult{Runtime: rtID, Error: err.Error()}, err
		}
		res, err := candidate.probe()
		if err == nil {
			return res, nil
		}
		if ctx.Err() != nil {
			if res.Runtime == "" {
				res.Runtime = rtID
			}
			return res, ctx.Err()
		}
		failures = append(failures, runtimeModelProbeFailure{nodeID: candidate.nodeID, res: res, err: err})
	}

	if len(failures) == 1 {
		res := failures[0].res
		if res.Runtime == "" {
			res.Runtime = rtID
		}
		return res, failures[0].err
	}
	parts := make([]string, 0, len(failures))
	for _, failure := range failures {
		parts = append(parts, fmt.Sprintf("%s: %v", failure.nodeID, failure.err))
	}
	aggErr := errors.New(strings.Join(parts, "; "))
	return runtime.ModelListResult{Runtime: rtID, Error: aggErr.Error()}, aggErr
}

func (s *Server) probeRuntimeModels(ctx context.Context, rtID, nodeID string, refresh bool) (runtime.ModelListResult, error) {
	nodeID = normalizeRuntimeModelNodeID(nodeID)
	if nodeID != "" {
		return s.probeRuntimeModelsOnNode(ctx, nodeID, rtID, refresh)
	}
	if bin := node.CLIBinaryForRuntime(rtID); bin != "" && s.nodeMgr != nil {
		return s.probeCLIModelsWithFallback(ctx, rtID, bin, refresh)
	}
	return s.discoverRuntimeModels(ctx, rtID, refresh)
}

func (s *Server) handleListRuntimeModels(w http.ResponseWriter, r *http.Request) {
	rtID := strings.TrimSpace(r.PathValue("id"))
	switch rtID {
	case "acp", "codex", "claude", "devin", "opencode", "kimi", "pi", "openai", "anthropic", "gemini", "mock":
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unknown runtime"})
		return
	}

	qRefresh := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("refresh")))
	forceRefresh := qRefresh == "1" || qRefresh == "true"
	reqNodeID := r.URL.Query().Get("node_id")

	res, err := s.probeRuntimeModels(r.Context(), rtID, reqNodeID, forceRefresh)
	writeModelProbeResult(w, rtID, res, err)
}

func (s *Server) handleProbeRuntimeModels(w http.ResponseWriter, r *http.Request) {
	rtID := strings.TrimSpace(r.PathValue("id"))
	switch rtID {
	case "acp", "codex", "claude", "devin", "opencode", "kimi", "pi", "openai", "anthropic", "gemini", "mock":
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "unknown runtime"})
		return
	}

	var req struct {
		APIBaseURL string `json:"api_base_url"`
		APIKey     string `json:"api_key"`
		AgentID    string `json:"agent_id"`
		NodeID     string `json:"node_id"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&req)
	reqNodeID := normalizeRuntimeModelNodeID(r.URL.Query().Get("node_id"))
	if reqNodeID == "" {
		reqNodeID = req.NodeID
	}

	switch rtID {
	case "openai", "anthropic", "gemini":
		disc := s.modelDiscoverer()
		key := strings.TrimSpace(req.APIKey)
		if strings.Contains(key, "***") {
			key = ""
		}
		base := strings.TrimRight(strings.TrimSpace(req.APIBaseURL), "/")
		if req.AgentID != "" && (key == "" || base == "") && s.store != nil {
			if ag, err := s.store.GetAgent(r.Context(), req.AgentID); err == nil {
				if key == "" {
					key = strings.TrimSpace(ag.APIKey)
				}
				if base == "" {
					base = strings.TrimRight(strings.TrimSpace(ag.APIBaseURL), "/")
				}
			}
		}
		if key == "" || base == "" {
			fallback := s.resolveProviderConfig(r.Context(), rtID)
			if key == "" {
				key = fallback.APIKey
			}
			if base == "" {
				base = fallback.BaseURL
			}
		}
		res, err := disc.DiscoverWithProviderConfig(r.Context(), rtID, runtime.ProviderConfig{
			APIKey:  key,
			BaseURL: base,
		})
		writeModelProbeResult(w, rtID, res, err)
		return
	default:
		res, err := s.probeRuntimeModels(r.Context(), rtID, reqNodeID, true)
		writeModelProbeResult(w, rtID, res, err)
	}
}

func writeModelProbeResult(w http.ResponseWriter, rtID string, res runtime.ModelListResult, err error) {
	if res.Runtime == "" {
		res.Runtime = rtID
	}
	if res.Models == nil {
		res.Models = []runtime.ModelOption{}
	}
	if err != nil {
		res.Error = err.Error()
	}
	writeJSON(w, http.StatusOK, res)
}

// --- Agents ---

func sanitizeAgent(a store.Agent) store.Agent {
	rawKey := strings.TrimSpace(a.APIKey)
	a.APIKeySet = rawKey != ""
	a.APIKey = runtime.MaskSecret(rawKey)
	return a
}

func (s *Server) handleListAgents(w http.ResponseWriter, r *http.Request) {
	list, err := s.store.ListAgents(r.Context(), false)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if list == nil {
		list = []store.Agent{}
	}
	for i := range list {
		list[i] = sanitizeAgent(list[i])
	}
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) handleCreateAgent(w http.ResponseWriter, r *http.Request) {
	var a store.Agent
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&a); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if a.ID == "" {
		a.ID = fmt.Sprintf("ag-%d", time.Now().UnixNano())
	}
	if a.Name == "" || a.Runtime == "" || a.Mode == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "name, runtime, mode are required"})
		return
	}
	a.APIBaseURL = strings.TrimRight(strings.TrimSpace(a.APIBaseURL), "/")
	a.APIKey = strings.TrimSpace(a.APIKey)
	if strings.Contains(a.APIKey, "***") {
		a.APIKey = ""
	}
	if err := s.store.CreateAgent(r.Context(), a); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	s.maybeTriggerRoleSync(r.Context())
	writeJSON(w, http.StatusCreated, sanitizeAgent(a))
}

func (s *Server) handleUpdateAgent(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	existing, err := s.store.GetAgent(r.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	var body struct {
		store.Agent
		ClearAPIKey bool `json:"clear_api_key"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	a := body.Agent
	a.ID = id
	a.APIBaseURL = strings.TrimRight(strings.TrimSpace(a.APIBaseURL), "/")
	rawKey := strings.TrimSpace(a.APIKey)
	if body.ClearAPIKey {
		a.APIKey = ""
	} else if rawKey == "" || strings.Contains(rawKey, "***") {
		a.APIKey = existing.APIKey
	} else {
		a.APIKey = rawKey
	}

	if err := s.store.UpdateAgent(r.Context(), a); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	s.maybeTriggerRoleSync(r.Context())
	writeJSON(w, http.StatusOK, sanitizeAgent(a))
}

func (s *Server) handleDeleteAgent(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	qForce := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("force")))
	force := qForce == "1" || qForce == "true"
	reassignTo := strings.TrimSpace(r.URL.Query().Get("reassign_to"))

	if force || reassignTo != "" {
		if reassignTo != "" {
			if reassignTo == id {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "cannot reassign channels to the agent being deleted"})
				return
			}
			if _, err := s.store.GetAgent(r.Context(), reassignTo); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "target reassign agent not found"})
				return
			}
		}
		if err := s.store.DeleteAgentForce(r.Context(), id, reassignTo); err != nil {
			if errors.Is(err, store.ErrNotFound) {
				writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		s.maybeTriggerRoleSync(r.Context())
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
		return
	}

	err := s.store.DeleteAgent(r.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrAgentInUse) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "该 Agent 正在被频道设为默认响应角色，请先改绑或确认强制删除"})
			return
		}
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	s.maybeTriggerRoleSync(r.Context())
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// --- Channels ---

type channelResponse struct {
	store.Channel
	WorkspaceMode string `json:"workspace_mode,omitempty"`
	WorkspaceNote string `json:"workspace_note,omitempty"`
}

func (s *Server) handleWorkerWS(w http.ResponseWriter, r *http.Request) {
	if s.nodeMgr == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "node manager not configured"})
		return
	}
	s.nodeMgr.HandleWorkerWS(w, r)
}

func (s *Server) handleWorkerUpdateLatest(w http.ResponseWriter, r *http.Request) {
	if s.nodeMgr == nil || !s.nodeMgr.AuthorizeWorkerRequest(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized worker token"})
		return
	}
	if s.updateMgr == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "update manager unavailable"})
		return
	}
	s.updateMgr.ServeMirrorLatest(w, r)
}

func (s *Server) handleWorkerUpdateAsset(w http.ResponseWriter, r *http.Request) {
	if s.nodeMgr == nil || !s.nodeMgr.AuthorizeWorkerRequest(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized worker token"})
		return
	}
	if s.updateMgr == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "update manager unavailable"})
		return
	}
	s.updateMgr.ServeMirrorAsset(w, r, r.PathValue("tag"), r.PathValue("asset"))
}

func (s *Server) handleListNodes(w http.ResponseWriter, _ *http.Request) {
	var infos []node.NodeInfo
	if s.nodeMgr == nil {
		infos = []node.NodeInfo{{
			ID:      node.LocalNodeID,
			Name:    "本机 (Hub)",
			Online:  true,
			IsLocal: true,
		}}
	} else {
		infos = s.nodeMgr.ListNodes()
	}
	// The local Hub entry otherwise carries no update fields — synthesize
	// them from the update manager so the node list shows Hub and Worker
	// update state through the same shape.
	if s.updateMgr != nil {
		st := s.updateMgr.Status()
		for i := range infos {
			if !infos[i].IsLocal {
				continue
			}
			infos[i].Version = version.Version
			infos[i].Update = hubNodeUpdateInfo(st)
		}
	}
	writeJSON(w, http.StatusOK, infos)
}

// hubNodeUpdateInfo maps the Hub's own update-manager snapshot onto the
// worker update-info shape so /api/nodes consumers render one node list.
// State tokens deliberately overlap the worker vocabulary; "pending" and
// "draining" are Hub-local phases workers never report.
func hubNodeUpdateInfo(st update.Status) node.NodeUpdateInfo {
	info := node.NodeUpdateInfo{Capable: true, Enabled: st.Enabled}
	switch {
	case st.Switching:
		info.State = node.UpdatePhaseSwitching
	case st.Draining:
		info.State = "draining"
	case st.Checking:
		info.State = node.UpdatePhaseChecking
	case st.Downloading:
		info.State = node.UpdatePhaseDownloading
	case st.Pending != nil:
		info.State = "pending"
		info.Target = st.Pending.Version
	}
	if info.State == "" && st.LastError != "" && st.Pending == nil {
		info.Detail = st.LastError
	} else if st.Pending != nil && !st.ReadyToSwitch && !st.Switching && !st.Draining {
		info.Detail = fmt.Sprintf("verified payload staged; idle %ds/%ds", st.IdleForSec, st.IdleWindowSec)
	}
	return info
}

// handleNodeLoad returns per-node execution load (active slots, in-flight
// DAG tasks, queued turns) for the WebUI capacity view. Requires the
// scheduler; without one it reports an empty list rather than failing.
func (s *Server) handleNodeLoad(w http.ResponseWriter, r *http.Request) {
	if s.sched == nil {
		writeJSON(w, http.StatusOK, []scheduler.NodeLoadInfo{})
		return
	}
	out, err := s.sched.NodeLoadSnapshot(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) inspectPathOnNode(ctx context.Context, nodeID, repoPath string, localWorktreeEnabled bool) (workspace.LocalPathInfo, error) {
	nid := node.NormalizeNodeID(nodeID)
	if s.nodeMgr != nil && nid != node.LocalNodeID {
		exec, err := s.nodeMgr.Get(nid)
		if err != nil {
			return workspace.LocalPathInfo{
				Path:                 strings.TrimSpace(repoPath),
				Mode:                 "offline",
				Reason:               fmt.Sprintf("执行节点 %s 当前离线，无法实时校验远端目录", nid),
				LocalWorktreeEnabled: localWorktreeEnabled,
			}, err
		}
		return exec.InspectLocalPathWithOptions(ctx, repoPath, localWorktreeEnabled)
	}
	return workspace.InspectLocalPathWithOptions(ctx, repoPath, localWorktreeEnabled), nil
}

func (s *Server) buildChannelResponse(_ context.Context, ch store.Channel) channelResponse {
	ch.WebhookURL = discord.MaskWebhookURL(ch.WebhookURL)
	ch.NodeID = node.NormalizeNodeID(ch.NodeID)
	resp := channelResponse{Channel: ch}
	switch {
	case strings.TrimSpace(ch.RepoPath) != "" && ch.LocalWorktreeEnabled:
		resp.WorkspaceMode = "local"
		resp.WorkspaceNote = "本地路径（已启用托管隔离），不修改原目录且不自动推送"
	case strings.TrimSpace(ch.RepoPath) != "":
		resp.WorkspaceMode = "local"
		resp.WorkspaceNote = "本地路径，打开频道配置时按需校验"
	case strings.TrimSpace(ch.RepoURL) != "":
		resp.WorkspaceMode = "remote"
		resp.WorkspaceNote = "远程仓库，将以隔离 Worktree 模式运行"
	default:
		resp.WorkspaceMode = "empty"
		resp.WorkspaceNote = "未绑定仓库，将使用隔离空工作区"
	}
	return resp
}

func (s *Server) validateChannelRepoPath(ctx context.Context, nodeID, repoPath string, localWorktreeEnabled bool) error {
	if strings.TrimSpace(repoPath) == "" {
		return nil
	}
	info, err := s.inspectPathOnNode(ctx, nodeID, repoPath, localWorktreeEnabled)
	if err != nil {
		if errors.Is(err, node.ErrNodeOffline) {
			// Allow saving channel configuration while a remote worker is temporarily offline.
			return nil
		}
		if errors.Is(err, node.ErrLocalWorktreeUnsupported) {
			if info.Reason != "" {
				return errors.New(info.Reason)
			}
			return fmt.Errorf("执行节点 %s 版本较旧，不支持托管本地工作树隔离，请升级 Worker 后再启用", node.NormalizeNodeID(nodeID))
		}
		return err
	}
	if info.Mode == "unsupported" {
		return errors.New(info.Reason)
	}
	if info.Mode == "invalid" {
		return fmt.Errorf("本地仓库路径无效：%s（%s）", info.Path, info.Reason)
	}
	return nil
}

func (s *Server) handleInspectWorkspacePath(w http.ResponseWriter, r *http.Request) {
	rawToggle := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("local_worktree_enabled")))
	localWorktreeEnabled := rawToggle == "true" || rawToggle == "1"
	info, _ := s.inspectPathOnNode(r.Context(), r.URL.Query().Get("node_id"), r.URL.Query().Get("path"), localWorktreeEnabled)
	writeJSON(w, http.StatusOK, info)
}

func (s *Server) handleListChannels(w http.ResponseWriter, r *http.Request) {
	list, err := s.store.ListChannels(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	out := make([]channelResponse, 0, len(list))
	for _, ch := range list {
		out = append(out, s.buildChannelResponse(r.Context(), ch))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleCreateChannel(w http.ResponseWriter, r *http.Request) {
	var c store.Channel
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&c); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if c.ID == "" {
		c.ID = fmt.Sprintf("ch-%d", time.Now().UnixNano())
	}
	c.NodeID = node.NormalizeNodeID(c.NodeID)
	if c.DiscordChannelID == "" || c.DefaultAgentID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "discord_channel_id and default_agent_id are required"})
		return
	}
	if err := validateChannelVerifyTasks(&c); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.validateChannelRepoPath(r.Context(), c.NodeID, c.RepoPath, c.LocalWorktreeEnabled); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.store.CreateChannel(r.Context(), c); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusCreated, s.buildChannelResponse(r.Context(), c))
}

func (s *Server) handleUpdateChannel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	var c store.Channel
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&c); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	c.ID = id
	c.NodeID = node.NormalizeNodeID(c.NodeID)
	if err := validateChannelVerifyTasks(&c); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.validateChannelRepoPath(r.Context(), c.NodeID, c.RepoPath, c.LocalWorktreeEnabled); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.store.UpdateChannel(r.Context(), c); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, s.buildChannelResponse(r.Context(), c))
}

// validateChannelVerifyTasks applies the same rules as the config-file seed
// (config.ValidateVerifyTaskSet) so WebUI-created channels cannot store
// duplicate/empty task names that would confuse name-keyed result grouping.
// Trimmed names are written back onto the channel before persistence.
func validateChannelVerifyTasks(c *store.Channel) error {
	tasks := make([]config.VerifyTask, 0, len(c.VerifyTasks))
	for _, t := range c.VerifyTasks {
		tasks = append(tasks, config.VerifyTask{
			Name:          t.Name,
			Command:       t.Command,
			Enabled:       t.Enabled,
			TimeoutSec:    t.TimeoutSec,
			Trigger:       t.Trigger,
			Required:      t.Required,
			MaxConcurrent: t.MaxConcurrent,
		})
	}
	if err := config.ValidateVerifyTaskSet(tasks, c.VerifyMaxConcurrent); err != nil {
		return err
	}
	for i := range tasks {
		c.VerifyTasks[i].Name = tasks[i].Name
	}
	return nil
}

func (s *Server) handleDeleteChannel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.store.DeleteChannel(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleResetWebhook(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.store.UpdateChannelWebhook(r.Context(), id, ""); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleGetChannelMemory(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.store.GetChannel(r.Context(), id); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	if s.wsMgr == nil {
		writeJSON(w, http.StatusOK, map[string]any{"content": "", "prompt_limit": workspace.DefaultMemoryMax})
		return
	}
	content, err := s.wsMgr.ReadChannelMemory(id, 64*1024)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"content": content, "prompt_limit": workspace.DefaultMemoryMax})
}

func (s *Server) handlePutChannelMemory(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.store.GetChannel(r.Context(), id); err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	if s.wsMgr == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "workspace manager unavailable"})
		return
	}
	var body struct {
		Content string `json:"content"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 128*1024)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if err := s.wsMgr.WriteChannelMemory(id, body.Content); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

// --- Threads & Runs ---

func (s *Server) handleListThreads(w http.ResponseWriter, r *http.Request) {
	limit, err := parsePageLimit(r, 100)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	before, err := threadsCursorParam(r)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	list, hasMore, err := s.store.ListThreadsPage(r.Context(), before, limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if list == nil {
		list = []store.Thread{}
	}
	next := ""
	if hasMore && len(list) > 0 {
		last := list[len(list)-1]
		next = encodePageCursor(cursorScopeThreads, nil, last.UpdatedAt, last.ID)
	}
	setPageHeaders(w, hasMore, next)
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) handleThreadDiff(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	th, err := s.store.GetThread(r.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	ch, _ := s.store.GetChannel(r.Context(), th.ChannelID)

	var diff workspace.DiffSummary
	var nodeError string
	if th.WorkspaceType == "worktree" && th.WorkspacePath != "" {
		nid := strings.TrimSpace(th.NodeID)
		switch {
		case nid == "":
			nodeError = "该存量 Thread 的执行节点归属不明，请先为其绑定执行节点"
		case s.nodeMgr != nil && nid != node.LocalNodeID:
			exec, nErr := s.nodeMgr.Get(nid)
			if nErr != nil {
				nodeError = fmt.Sprintf("执行节点 %s 当前离线，无法读取工作区 Diff", nid)
			} else if d, err := exec.CollectDiff(r.Context(), th.WorkspacePath, th.BaseRef, 512*1024); err != nil {
				nodeError = fmt.Sprintf("读取节点 %s Diff 失败：%v", nid, err)
			} else {
				diff = d
			}
		case nid == node.LocalNodeID:
			if d, err := workspace.CollectDiff(r.Context(), th.WorkspacePath, th.BaseRef, 512*1024); err != nil {
				nodeError = fmt.Sprintf("读取本地 Diff 失败：%v", err)
			} else {
				diff = d
			}
		default:
			nodeError = fmt.Sprintf("节点管理器未配置，无法读取节点 %s 的工作区 Diff", nid)
		}
	}
	pending, _ := s.store.GetPendingApprovalByThread(r.Context(), th.ID)
	compareURL := workspace.GitHubCompareURL(ch.RepoURL, th.BaseRef, th.BranchName)

	resp := map[string]any{
		"thread":           th,
		"diff":             diff,
		"compare_url":      compareURL,
		"pending_approval": pending,
	}
	if nodeError != "" {
		resp["node_error"] = nodeError
	}
	writeJSON(w, http.StatusOK, resp)
}

// threadBatchWithStats embeds a batch row with its aggregated run timings.
type threadBatchWithStats struct {
	store.ThreadBatch
	Stats store.BatchStats `json:"stats"`
}

func (s *Server) handleListThreadBatches(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.store.GetThread(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	batches, err := s.store.ListThreadBatches(r.Context(), id, 20)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	out := make([]threadBatchWithStats, 0, len(batches))
	for _, b := range batches {
		stats, err := s.store.BatchRunStats(r.Context(), b.ID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		out = append(out, threadBatchWithStats{ThreadBatch: b, Stats: stats})
	}
	writeJSON(w, http.StatusOK, out)
}

// dagTaskView is the API shape of one DAG task: deps decoded from JSON and
// duration derived from start/finish timestamps.
type dagTaskView struct {
	store.DagTask
	DepIDs       []string `json:"dep_ids"`
	AgentPoolIDs []string `json:"agent_pool_ids"`
	DurationS    int64    `json:"duration_s"`
}

// taskGraphView pairs a persisted graph with its tasks for the WebUI DAG
// display.
type taskGraphView struct {
	store.TaskGraph
	Tasks []dagTaskView `json:"tasks"`
}

// handleListThreadTaskGraphs returns persisted DAG task graphs (newest
// first) with their tasks — status, executor, deps, timing, results —
// for the WebUI dependency view.
func (s *Server) handleListThreadTaskGraphs(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.store.GetThread(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	graphs, err := s.store.ListTaskGraphs(r.Context(), id, 20)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	out := make([]taskGraphView, 0, len(graphs))
	for _, g := range graphs {
		tasks, err := s.store.ListDagTasks(r.Context(), g.ID)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		view := taskGraphView{TaskGraph: g, Tasks: make([]dagTaskView, 0, len(tasks))}
		for _, t := range tasks {
			deps, _ := store.DagTaskDeps(t)
			if deps == nil {
				deps = []string{}
			}
			poolIDs, _ := store.DagTaskAgentPool(t)
			if poolIDs == nil {
				poolIDs = []string{}
			}
			dur := int64(0)
			if t.StartedAt > 0 && t.FinishedAt > t.StartedAt {
				dur = t.FinishedAt - t.StartedAt
			}
			view.Tasks = append(view.Tasks, dagTaskView{
				DagTask:      t,
				DepIDs:       deps,
				AgentPoolIDs: poolIDs,
				DurationS:    dur,
			})
		}
		out = append(out, view)
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleSubmitThreadTaskBoard(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.store.GetThread(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if s.sched == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "scheduler unavailable"})
		return
	}
	var req scheduler.SubmitBoardRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 256*1024)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	res, err := s.sched.SubmitBoardTasks(r.Context(), id, req)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		if strings.Contains(err.Error(), "draining or shutting down") {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

// handleListThreadWorkflowRuns returns automated verification run records for
// a thread — status, duration, exit code and sanitized output tail — so the
// WebUI can show what the workflow runner did without agent turns.
func (s *Server) handleListThreadWorkflowRuns(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.store.GetThread(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	limit := 100
	if v := r.URL.Query().Get("limit"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 && n <= 500 {
			limit = n
		}
	}
	runs, err := s.store.ListWorkflowRuns(r.Context(), id, limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, runs)
}

func (s *Server) handleUpdateThreadNode(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	th, err := s.store.GetThread(r.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	var body struct {
		NodeID string `json:"node_id"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	nid := strings.TrimSpace(body.NodeID)
	if nid == "" || strings.ContainsAny(nid, " \t\r\n/") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid node_id"})
		return
	}
	if existing := strings.TrimSpace(th.NodeID); existing != "" && existing != nid {
		writeJSON(w, http.StatusConflict, map[string]string{"error": fmt.Sprintf("thread is already bound to node %q", existing)})
		return
	}
	if err := s.store.UpdateThreadNodeID(r.Context(), id, nid); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	updated, err := s.store.GetThread(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleRetryUnknownThread(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if s.sched == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "scheduler not configured"})
		return
	}
	err := s.sched.RetryUnknownThread(r.Context(), id)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrNotFound):
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		case errors.Is(err, store.ErrNoUnknownOutcome):
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		default:
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleResolveUnknownThread(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if s.sched == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "scheduler not configured"})
		return
	}
	err := s.sched.ResolveUnknownThread(r.Context(), id)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrNotFound):
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		case errors.Is(err, store.ErrNoUnknownOutcome):
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		default:
			writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleStopThread(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	stopped := false
	if s.sched != nil {
		stopped = s.sched.StopThread(r.Context(), id)
	}
	writeJSON(w, http.StatusOK, map[string]bool{"stopped": stopped})
}

func (s *Server) handleResetThread(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if s.sched != nil {
		if err := s.sched.ResetThread(r.Context(), id); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
	} else {
		if _, err := s.store.ResetThreadSeq(r.Context(), id); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleListThreadMessages(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.store.GetThread(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	limit, err := parsePageLimit(r, 200)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	var beforeID int64
	if raw := strings.TrimSpace(r.URL.Query().Get("before_id")); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid before_id %q: expected positive integer", raw)})
			return
		}
		beforeID = n
	}
	msgs, hasMore, err := s.store.ListThreadMessagesBefore(r.Context(), id, beforeID, limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if msgs == nil {
		msgs = []store.Message{}
	}
	next := ""
	if hasMore && len(msgs) > 0 {
		next = strconv.FormatInt(msgs[0].ID, 10)
	}
	setPageHeaders(w, hasMore, next)
	writeJSON(w, http.StatusOK, msgs)
}

func (s *Server) handlePostThreadMessage(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.store.GetThread(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	var body struct {
		Content string `json:"content"`
	}
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	content := strings.TrimSpace(body.Content)
	if content == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "content is required"})
		return
	}
	if s.sched != nil {
		if err := s.sched.HandleHumanMessage(r.Context(), id, content, fmt.Sprintf("webui-%d", time.Now().UnixNano())); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
	} else {
		if _, _, err := s.store.InsertMessage(r.Context(), store.Message{
			ThreadID:   id,
			AuthorType: "human",
			AuthorID:   "human",
			Kind:       "speech",
			Content:    content,
		}); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) cleanupWorkspaceOnNode(ctx context.Context, nodeID, wsPath, wsType string) error {
	nid := strings.TrimSpace(nodeID)
	if nid == "" {
		return errors.New("thread execution node is unknown")
	}
	if s.nodeMgr != nil && nid != node.LocalNodeID {
		exec, err := s.nodeMgr.Get(nid)
		if err != nil {
			return err
		}
		return exec.CleanupWorkspace(ctx, wsPath, wsType)
	}
	if nid != node.LocalNodeID {
		return fmt.Errorf("%w: %s", node.ErrNodeOffline, nid)
	}
	if s.wsMgr != nil {
		return s.wsMgr.Cleanup(ctx, wsPath, wsType)
	}
	if s.nodeMgr != nil {
		exec, err := s.nodeMgr.Get(nid)
		if err != nil {
			return err
		}
		return exec.CleanupWorkspace(ctx, wsPath, wsType)
	}
	return errors.New("workspace manager not configured")
}

func (s *Server) handleDeleteThread(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	th, err := s.store.GetThread(r.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if s.sched != nil {
		_ = s.sched.ResetThread(r.Context(), id)
	}
	cleanupDeferred := false
	if th.WorkspacePath != "" && th.WorkspaceType != "dir" {
		nid := strings.TrimSpace(th.NodeID)
		if cErr := s.cleanupWorkspaceOnNode(r.Context(), nid, th.WorkspacePath, th.WorkspaceType); cErr != nil {
			s.logger.Warn("deferring thread workspace cleanup",
				"thread_id", id, "node_id", nid, "path", th.WorkspacePath, "err", cErr)
			if err := s.store.CreatePendingCleanup(r.Context(), store.PendingCleanup{
				ID:            fmt.Sprintf("cln-%d", time.Now().UnixNano()),
				ThreadID:      th.ID,
				NodeID:        nid,
				WorkspacePath: th.WorkspacePath,
				WorkspaceType: th.WorkspaceType,
				LastError:     cErr.Error(),
			}); err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
				return
			}
			cleanupDeferred = true
		}
	}
	if err := s.store.DeleteThread(r.Context(), id); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":               true,
		"cleanup_deferred": cleanupDeferred,
	})
}

func (s *Server) handleListCleanups(w http.ResponseWriter, r *http.Request) {
	items, err := s.store.ListPendingCleanups(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if items == nil {
		items = []store.PendingCleanup{}
	}
	writeJSON(w, http.StatusOK, items)
}

func (s *Server) handleRetryCleanup(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	c, err := s.store.GetPendingCleanup(r.Context(), id)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	var body struct {
		NodeID string `json:"node_id"`
	}
	_ = json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&body)
	targetNode := strings.TrimSpace(body.NodeID)
	if targetNode == "" {
		targetNode = strings.TrimSpace(c.NodeID)
	}
	if targetNode == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "node_id is required to retry unknown-node cleanup"})
		return
	}
	if err := s.cleanupWorkspaceOnNode(r.Context(), targetNode, c.WorkspacePath, c.WorkspaceType); err != nil {
		_ = s.store.MarkPendingCleanupError(r.Context(), c.ID, err.Error())
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	_ = s.store.DeletePendingCleanup(r.Context(), c.ID)
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleDeleteCleanup(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.store.DeletePendingCleanup(r.Context(), id); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
}

func (s *Server) handleListRuns(w http.ResponseWriter, r *http.Request) {
	threadID := r.URL.Query().Get("thread_id")
	limit, err := parsePageLimit(r, 100)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	before, err := runsCursorParam(r, threadID)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	list, hasMore, err := s.store.ListRunsPage(r.Context(), threadID, before, limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if list == nil {
		list = []store.Run{}
	}
	next := ""
	if hasMore && len(list) > 0 {
		last := list[len(list)-1]
		next = encodePageCursor(cursorScopeRuns, []string{threadID}, last.StartedAt, last.ID)
	}
	setPageHeaders(w, hasMore, next)
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) handleRunLog(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	run, err := s.store.GetRun(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	if run.LogPath == "" || s.logDir == "" {
		writeJSON(w, http.StatusOK, map[string]string{"log": ""})
		return
	}

	absLogDir, err := filepath.Abs(s.logDir)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	absPath, err := filepath.Abs(run.LogPath)
	if err != nil {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "invalid log path"})
		return
	}
	rel, err := filepath.Rel(absLogDir, absPath)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "log path outside log_dir"})
		return
	}

	tailLines := 200
	if n, err := strconv.Atoi(r.URL.Query().Get("tail")); err == nil && n > 0 && n <= 2000 {
		tailLines = n
	}
	text, err := readTailBounded(absPath, 256*1024, tailLines)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"log": text})
}

func readTailBounded(path string, maxBytes int64, maxLines int) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return "", err
	}
	size := info.Size()
	offset := int64(0)
	if size > maxBytes {
		offset = size - maxBytes
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return "", err
	}
	buf, err := io.ReadAll(io.LimitReader(f, maxBytes))
	if err != nil {
		return "", err
	}
	lines := strings.Split(string(buf), "\n")
	if offset > 0 && len(lines) > 1 {
		lines = lines[1:] // drop partial first line
	}
	if len(lines) > maxLines {
		lines = lines[len(lines)-maxLines:]
	}
	return strings.Join(lines, "\n"), nil
}

// --- Approvals ---

func (s *Server) handleListApprovals(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	threadID := r.URL.Query().Get("thread_id")
	limit, err := parsePageLimit(r, 100)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	before, err := approvalsCursorParam(r, status, threadID)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	list, hasMore, err := s.store.ListApprovalsPage(r.Context(), status, threadID, before, limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if list == nil {
		list = []store.Approval{}
	}
	next := ""
	if hasMore && len(list) > 0 {
		last := list[len(list)-1]
		next = encodePageCursor(cursorScopeApprovals, []string{status, threadID}, last.CreatedAt, last.ID)
	}
	setPageHeaders(w, hasMore, next)
	writeJSON(w, http.StatusOK, list)
}

func (s *Server) handleDecideApproval(decision string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		var app store.Approval
		var err error
		if s.coord != nil {
			app, err = s.coord.Decide(r.Context(), id, decision)
		} else {
			app, err = s.store.DecideApproval(r.Context(), id, decision)
		}
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
				return
			}
			if errors.Is(err, store.ErrAlreadyDecided) {
				writeJSON(w, http.StatusConflict, map[string]string{"error": err.Error()})
				return
			}
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, app)
	}
}

// --- Settings ---

func sanitizeSettingsMap(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		if strings.Contains(strings.ToLower(k), "api_key") || strings.Contains(strings.ToLower(k), "secret") || strings.Contains(strings.ToLower(k), "token") {
			out[k] = runtime.MaskSecret(v)
		} else {
			out[k] = v
		}
	}
	return out
}

func (s *Server) handleGetSettings(w http.ResponseWriter, r *http.Request) {
	m, err := s.getAllSettingsFn(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, sanitizeSettingsMap(m))
}

func (s *Server) handlePutSettings(w http.ResponseWriter, r *http.Request) {
	var body map[string]string
	if err := json.NewDecoder(io.LimitReader(r.Body, 16*1024)).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	allowedInt := map[string]bool{
		"max_concurrent_runs":  true,
		"max_idle_acp_procs":   true,
		"max_warm_procs":       true,
		"turn_budget":          true,
		"turn_timeout_min":     true,
		"approval_timeout_min": true,
		"acp_idle_timeout_min": true,
	}
	allowedBool := map[string]bool{
		roleSyncSettingKey:       true,
		"update_enabled":         true,
		"git_co_author_enabled":  true,
		sessionSummaryEnabledKey: true,
	}
	validated := make(map[string]string, len(body))
	var unknown []string
	for k, v := range body {
		if k == "update_interval_min" {
			n, err := strconv.Atoi(strings.TrimSpace(v))
			if err != nil || n < 5 || n > 1440 {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "update_interval_min must be an integer in [5, 1440]"})
				return
			}
			validated[k] = strconv.Itoa(n)
			continue
		}
		if _, ok := contextIntSettingRules[k]; ok {
			normalized, err := normalizeContextIntSetting(k, v)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			validated[k] = normalized
			continue
		}
		if k == sessionSummaryProviderKey {
			normalized, err := normalizeSummaryProvider(v)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			validated[k] = normalized
			continue
		}
		if k == sessionSummaryModelKey {
			normalized, err := normalizeSummaryModel(v)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			validated[k] = normalized
			continue
		}
		if k == sessionSummarySourceKey {
			normalized, err := normalizeSummarySource(v)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			validated[k] = normalized
			continue
		}
		if k == sessionSummaryNodeKey {
			normalized, err := s.normalizeSummaryNode(v)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			validated[k] = normalized
			continue
		}
		if k == sessionSummaryRuntimeKey {
			normalized, err := normalizeSummaryRuntime(v)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			validated[k] = normalized
			continue
		}
		if allowedBool[k] {
			switch strings.ToLower(strings.TrimSpace(v)) {
			case "1", "true", "on", "yes":
				validated[k] = "1"
			case "0", "false", "off", "no":
				validated[k] = "0"
			default:
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid boolean for %s", k)})
				return
			}
			continue
		}
		if !allowedInt[k] {
			unknown = append(unknown, k)
			continue
		}
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil || n <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid positive integer for %s", k)})
			return
		}
		validated[k] = strconv.Itoa(n)
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("unknown setting keys: %s", strings.Join(unknown, ", "))})
		return
	}
	if contextSettingTouched(body) {
		current, err := s.store.GetAllSettings(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if err := validateEffectiveSummarySettings(current, validated); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
	}
	if err := s.store.SetSettings(r.Context(), validated); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	// Re-enabling role sync should reconcile promptly rather than wait for restart.
	if validated[roleSyncSettingKey] == "1" {
		s.triggerRoleSync()
	}
	// Update settings take effect without restart: persist a fresh
	// NextCheckAt and wake the check loop.
	if _, ok := validated["update_enabled"]; ok {
		if s.updateMgr != nil {
			s.updateMgr.NotifySettingsChanged()
		}
	}
	if _, ok := validated["update_interval_min"]; ok {
		if s.updateMgr != nil {
			s.updateMgr.NotifySettingsChanged()
		}
	}

	m, err := s.getAllSettingsFn(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, sanitizeSettingsMap(m))
}

// --- Auto-update ---

func (s *Server) handleGetUpdate(w http.ResponseWriter, r *http.Request) {
	if s.updateMgr == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "update manager unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, s.updateMgr.Status())
}

func (s *Server) handleUpdateCheck(w http.ResponseWriter, r *http.Request) {
	if s.updateMgr == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "update manager unavailable"})
		return
	}
	s.updateMgr.CheckNow()
	writeJSON(w, http.StatusOK, s.updateMgr.Status())
}

func (s *Server) handleUpdateCancel(w http.ResponseWriter, r *http.Request) {
	if s.updateMgr == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "update manager unavailable"})
		return
	}
	s.updateMgr.CancelPending()
	writeJSON(w, http.StatusOK, s.updateMgr.Status())
}

func (s *Server) handleUpdateRollNodes(w http.ResponseWriter, r *http.Request) {
	if s.nodeRollFn == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "node roll unavailable"})
		return
	}
	targets, started, err := s.nodeRollFn()
	if errors.Is(err, ErrNodeRollInProgress) {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "节点同步升级正在进行中"})
		return
	}
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if !started {
		writeJSON(w, http.StatusOK, map[string]any{
			"started": false,
			"targets": 0,
			"message": "当前没有需要同步升级的在线节点",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"started": true,
		"targets": targets,
		"message": fmt.Sprintf("已触发 %d 个落后节点的同步升级", targets),
	})
}

const maxAvatarBytes = 4 * 1024 * 1024

var validAvatarNameRe = regexp.MustCompile(`^[a-f0-9]{16,64}\.(png|jpg|webp|gif)$`)

func (s *Server) avatarDir() string {
	if strings.TrimSpace(s.logDir) != "" {
		return filepath.Join(s.logDir, "avatars")
	}
	return filepath.Join(os.TempDir(), "agent-channel-avatars")
}

func (s *Server) handleUploadAvatar(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxAvatarBytes+64*1024)
	if err := r.ParseMultipartForm(maxAvatarBytes + 64*1024); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "图片过大（最大 4MB）或表单格式错误"})
		return
	}
	file, _, err := r.FormFile("file")
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "缺少 file 字段"})
		return
	}
	defer file.Close()

	data, err := io.ReadAll(io.LimitReader(file, maxAvatarBytes+1))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if len(data) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "图片文件为空"})
		return
	}
	if len(data) > maxAvatarBytes {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "图片大小不能超过 4MB"})
		return
	}

	mimeType := http.DetectContentType(data)
	var ext string
	switch mimeType {
	case "image/png":
		ext = ".png"
	case "image/jpeg":
		ext = ".jpg"
	case "image/webp":
		ext = ".webp"
	case "image/gif":
		ext = ".gif"
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("不支持的图片格式 (%s)，请使用 PNG/JPG/WebP/GIF", mimeType)})
		return
	}

	sum := sha256.Sum256(data)
	filename := hex.EncodeToString(sum[:12]) + ext
	dir := s.avatarDir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	dest := filepath.Join(dir, filename)
	if err := os.WriteFile(dest, data, 0o644); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	writeJSON(w, http.StatusCreated, map[string]string{
		"url": "/avatars/" + filename,
	})
}

func (s *Server) handleServeAvatar(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if !validAvatarNameRe.MatchString(name) {
		http.NotFound(w, r)
		return
	}
	fullPath := filepath.Join(s.avatarDir(), name)
	if _, err := os.Stat(fullPath); err != nil {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	http.ServeFile(w, r, fullPath)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
