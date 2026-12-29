package runtime

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"
	"time"
)

// ModelOption describes one selectable model exposed by a runtime.
type ModelOption struct {
	ID            string   `json:"id"`
	Name          string   `json:"name"`
	IsDefault     bool     `json:"is_default,omitempty"`
	Efforts       []string `json:"efforts,omitempty"`
	DefaultEffort string   `json:"default_effort,omitempty"`
}

// ModelListResult represents the discovered models for a runtime.
type ModelListResult struct {
	Runtime        string        `json:"runtime"`
	Models         []ModelOption `json:"models"`
	DefaultModel   string        `json:"default_model,omitempty"`
	DefaultEfforts []string      `json:"default_efforts,omitempty"`
	DefaultEffort  string        `json:"default_effort,omitempty"`
	Cached         bool          `json:"cached"`
	Error          string        `json:"error,omitempty"`
}

// ModelDiscovererOptions configures how runtime models are probed and cached.
type ModelDiscovererOptions struct {
	ACPCommand       string
	ACPArgs          []string
	DevinCommand     string
	DevinArgs        []string
	OpenCodeCommand  string
	OpenCodeArgs     []string
	KimiCommand      string
	KimiArgs         []string
	PiCommand        string
	PiArgs           []string
	CodexCommand     string
	ClaudeCommand    string
	ProviderConfigFn ProviderConfigFunc
	HTTPClient       *http.Client
	TTL              time.Duration
	ProbeTimeout     time.Duration
}

type cachedModelEntry struct {
	result    ModelListResult
	expiresAt time.Time
}

type modelFlight struct {
	done chan struct{}
	res  ModelListResult
	err  error
}

// ModelDiscoverer probes available models from all supported CLI/ACP/API runtimes with TTL caching and single-flight dedup.
type ModelDiscoverer struct {
	acpCmd        string
	acpArgs       []string
	devinCmd      string
	devinArgs     []string
	opencodeCmd   string
	opencodeArgs  []string
	kimiCmd       string
	kimiArgs      []string
	piCmd         string
	piArgs        []string
	codexCmd      string
	claudeCmd     string
	providerCfgFn ProviderConfigFunc
	httpClient    *http.Client
	ttl           time.Duration
	probeTimeout  time.Duration

	mu       sync.Mutex
	cache    map[string]cachedModelEntry
	inflight map[string]*modelFlight
}

// NewModelDiscoverer creates a ModelDiscoverer with sensible defaults.
func NewModelDiscoverer(opts ModelDiscovererOptions) *ModelDiscoverer {
	if opts.ACPCommand == "" {
		opts.ACPCommand = "agy"
	}
	if len(opts.ACPArgs) == 0 && opts.ACPCommand == "agy" {
		opts.ACPArgs = []string{"acp"}
	}
	if opts.DevinCommand == "" {
		opts.DevinCommand = "devin"
	}
	if len(opts.DevinArgs) == 0 && opts.DevinCommand == "devin" {
		opts.DevinArgs = []string{"acp"}
	}
	if opts.OpenCodeCommand == "" {
		opts.OpenCodeCommand = "opencode"
	}
	if len(opts.OpenCodeArgs) == 0 && opts.OpenCodeCommand == "opencode" {
		opts.OpenCodeArgs = []string{"acp"}
	}
	if opts.KimiCommand == "" {
		opts.KimiCommand = "kimi"
	}
	if len(opts.KimiArgs) == 0 && opts.KimiCommand == "kimi" {
		opts.KimiArgs = []string{"acp"}
	}
	if opts.PiCommand == "" {
		opts.PiCommand = "pi"
	}
	if len(opts.PiArgs) == 0 && opts.PiCommand == "pi" {
		opts.PiArgs = []string{"--mode", "rpc"}
	}
	if opts.CodexCommand == "" {
		opts.CodexCommand = "codex"
	}
	if opts.ClaudeCommand == "" {
		opts.ClaudeCommand = "claude"
	}
	if opts.HTTPClient == nil {
		opts.HTTPClient = &http.Client{Timeout: 15 * time.Second}
	}
	if opts.TTL <= 0 {
		opts.TTL = 10 * time.Minute
	}
	if opts.ProbeTimeout <= 0 {
		opts.ProbeTimeout = 15 * time.Second
	}
	return &ModelDiscoverer{
		acpCmd:        opts.ACPCommand,
		acpArgs:       append([]string(nil), opts.ACPArgs...),
		devinCmd:      opts.DevinCommand,
		devinArgs:     append([]string(nil), opts.DevinArgs...),
		opencodeCmd:   opts.OpenCodeCommand,
		opencodeArgs:  append([]string(nil), opts.OpenCodeArgs...),
		kimiCmd:       opts.KimiCommand,
		kimiArgs:      append([]string(nil), opts.KimiArgs...),
		piCmd:         opts.PiCommand,
		piArgs:        append([]string(nil), opts.PiArgs...),
		codexCmd:      opts.CodexCommand,
		claudeCmd:     opts.ClaudeCommand,
		providerCfgFn: opts.ProviderConfigFn,
		httpClient:    opts.HTTPClient,
		ttl:           opts.TTL,
		probeTimeout:  opts.ProbeTimeout,
		cache:         make(map[string]cachedModelEntry),
		inflight:      make(map[string]*modelFlight),
	}
}

// Invalidate drops the cached model list for runtimeID.
func (d *ModelDiscoverer) Invalidate(runtimeID string) {
	d.mu.Lock()
	delete(d.cache, runtimeID)
	d.mu.Unlock()
}

// InvalidateAll clears all cached model lists.
func (d *ModelDiscoverer) InvalidateAll() {
	d.mu.Lock()
	clear(d.cache)
	d.mu.Unlock()
}

// Discover returns models for any supported runtimeID.
func (d *ModelDiscoverer) Discover(ctx context.Context, runtimeID string, forceRefresh bool) (ModelListResult, error) {
	switch runtimeID {
	case "mock":
		return ModelListResult{
			Runtime:      "mock",
			DefaultModel: "mock-default",
			Models: []ModelOption{
				{ID: "mock-default", Name: "Mock Default", IsDefault: true},
			},
			Cached: false,
		}, nil
	case "acp", "codex", "claude", "devin", "opencode", "kimi", "pi", "openai", "anthropic", "gemini":
	default:
		return ModelListResult{}, fmt.Errorf("unknown runtime: %s", runtimeID)
	}

	d.mu.Lock()
	if !forceRefresh {
		if ent, ok := d.cache[runtimeID]; ok && time.Now().Before(ent.expiresAt) {
			res := ent.result
			res.Cached = true
			res.Models = append([]ModelOption(nil), ent.result.Models...)
			d.mu.Unlock()
			return res, nil
		}
	}
	if fl, ok := d.inflight[runtimeID]; ok {
		d.mu.Unlock()
		select {
		case <-ctx.Done():
			return ModelListResult{Runtime: runtimeID, Error: ctx.Err().Error()}, ctx.Err()
		case <-fl.done:
			res := fl.res
			res.Models = append([]ModelOption(nil), fl.res.Models...)
			return res, fl.err
		}
	}

	fl := &modelFlight{done: make(chan struct{})}
	d.inflight[runtimeID] = fl
	d.mu.Unlock()

	go func() {
		probeCtx, cancel := context.WithTimeout(context.Background(), d.probeTimeout)
		defer cancel()

		var res ModelListResult
		var err error
		switch runtimeID {
		case "acp":
			res, err = d.probeACP(probeCtx, "acp", d.acpCmd, d.acpArgs)
		case "devin":
			res, err = d.probeACP(probeCtx, "devin", d.devinCmd, d.devinArgs)
		case "opencode":
			res, err = d.probeACP(probeCtx, "opencode", d.opencodeCmd, d.opencodeArgs)
		case "kimi":
			res, err = d.probeACP(probeCtx, "kimi", d.kimiCmd, d.kimiArgs)
		case "pi":
			res, err = d.probePi(probeCtx)
		case "codex":
			res, err = d.probeCodex(probeCtx)
		case "claude":
			res, err = d.probeClaude(probeCtx)
		case "openai", "anthropic", "gemini":
			res, err = d.probeAPIModels(probeCtx, runtimeID)
		}
		res.Runtime = runtimeID
		res.Cached = false

		d.mu.Lock()
		delete(d.inflight, runtimeID)
		if err == nil && len(res.Models) > 0 {
			cacheCopy := res
			cacheCopy.Models = append([]ModelOption(nil), res.Models...)
			d.cache[runtimeID] = cachedModelEntry{
				result:    cacheCopy,
				expiresAt: time.Now().Add(d.ttl),
			}
		}
		fl.res = res
		fl.err = err
		close(fl.done)
		d.mu.Unlock()
	}()

	select {
	case <-ctx.Done():
		return ModelListResult{Runtime: runtimeID, Error: ctx.Err().Error()}, ctx.Err()
	case <-fl.done:
		res := fl.res
		res.Models = append([]ModelOption(nil), fl.res.Models...)
		return res, fl.err
	}
}

func (d *ModelDiscoverer) probeACP(ctx context.Context, runtimeID, command string, args []string) (ModelListResult, error) {
	if _, err := exec.LookPath(command); err != nil {
		return ModelListResult{}, fmt.Errorf("%s not found: %w", command, err)
	}
	tmpDir, err := os.MkdirTemp("", "ac-model-probe-*")
	if err != nil {
		return ModelListResult{}, err
	}
	defer os.RemoveAll(tmpDir)

	p, cleanup, err := startProbeProc(command, args, tmpDir)
	if err != nil {
		return ModelListResult{}, err
	}
	defer cleanup()

	if _, err := p.call(ctx, 1, "initialize", map[string]any{
		"protocolVersion":    1,
		"clientCapabilities": map[string]any{},
		"clientInfo": map[string]any{
			"name":    "agent-channel",
			"version": "0.1.0",
		},
	}); err != nil {
		return ModelListResult{}, fmt.Errorf("%s initialize: %w", runtimeID, err)
	}

	rawSess, err := p.call(ctx, 2, "session/new", map[string]any{
		"cwd":        tmpDir,
		"mcpServers": []any{},
	})
	if err != nil {
		return ModelListResult{}, fmt.Errorf("%s session/new: %w", runtimeID, err)
	}

	var parsed struct {
		Models *struct {
			CurrentModelID  string `json:"currentModelId"`
			AvailableModels []struct {
				ModelID string `json:"modelId"`
				Name    string `json:"name"`
			} `json:"availableModels"`
		} `json:"models"`
		ConfigOptions []struct {
			ID           string `json:"id"`
			Category     string `json:"category"`
			CurrentValue string `json:"currentValue"`
			Options      []struct {
				Value string `json:"value"`
				Name  string `json:"name"`
			} `json:"options"`
		} `json:"configOptions"`
	}
	if err := json.Unmarshal(rawSess, &parsed); err != nil {
		return ModelListResult{}, fmt.Errorf("parse %s models: %w", runtimeID, err)
	}

	seen := make(map[string]struct{})
	var models []ModelOption
	var defaultModel string

	var thoughtLevels []string
	var defaultThought string
	var cfgModelOpt *struct {
		ID           string `json:"id"`
		Category     string `json:"category"`
		CurrentValue string `json:"currentValue"`
		Options      []struct {
			Value string `json:"value"`
			Name  string `json:"name"`
		} `json:"options"`
	}
	for i := range parsed.ConfigOptions {
		opt := &parsed.ConfigOptions[i]
		if (opt.ID == "thought_level" || opt.Category == "thought_level" ||
			opt.ID == "thinking" || opt.Category == "thinking") && len(opt.Options) > 0 {
			defaultThought = strings.TrimSpace(opt.CurrentValue)
			for _, lv := range opt.Options {
				v := strings.TrimSpace(lv.Value)
				if v != "" {
					thoughtLevels = append(thoughtLevels, v)
				}
			}
		}
		if (opt.ID == "model" || opt.Category == "model") && len(opt.Options) > 0 && cfgModelOpt == nil {
			cfgModelOpt = opt
		}
	}

	availSet := make(map[string]struct{})
	if parsed.Models != nil {
		for _, m := range parsed.Models.AvailableModels {
			if id := strings.TrimSpace(m.ModelID); id != "" {
				availSet[id] = struct{}{}
			}
		}
	}

	var defaultEfforts []string
	var defaultEffort string

	// Prefer configOptions[id=model] (base models + thought_level) when present (agy, devin, opencode).
	if cfgModelOpt != nil {
		defaultModel = strings.TrimSpace(cfgModelOpt.CurrentValue)
		for _, item := range cfgModelOpt.Options {
			id := strings.TrimSpace(item.Value)
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			name := strings.TrimSpace(item.Name)
			if name == "" {
				name = id
			}

			var efforts []string
			var modelDefEffort string
			if len(thoughtLevels) > 0 {
				if len(availSet) > 0 {
					for _, lv := range thoughtLevels {
						if _, ok := availSet[id+"-"+lv]; ok {
							efforts = append(efforts, lv)
						}
					}
					if len(efforts) > 0 && defaultThought != "" {
						for _, lv := range efforts {
							if lv == defaultThought {
								modelDefEffort = defaultThought
								break
							}
						}
					}
				} else {
					// Devin ACP omits models.availableModels and shares thought_level across models.
					efforts = append([]string(nil), thoughtLevels...)
					modelDefEffort = defaultThought
				}
			}
			isDef := defaultModel != "" && id == defaultModel
			if isDef && len(efforts) > 0 {
				defaultEfforts = append([]string(nil), efforts...)
				defaultEffort = modelDefEffort
			}
			models = append(models, ModelOption{
				ID:            id,
				Name:          name,
				IsDefault:     isDef,
				Efforts:       efforts,
				DefaultEffort: modelDefEffort,
			})
		}
	}

	// Fallback for minimal ACP servers exposing only models.availableModels.
	if len(models) == 0 && parsed.Models != nil && len(parsed.Models.AvailableModels) > 0 {
		defaultModel = strings.TrimSpace(parsed.Models.CurrentModelID)
		for _, m := range parsed.Models.AvailableModels {
			id := strings.TrimSpace(m.ModelID)
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			name := strings.TrimSpace(m.Name)
			if name == "" {
				name = id
			}
			models = append(models, ModelOption{
				ID:        id,
				Name:      name,
				IsDefault: defaultModel != "" && id == defaultModel,
			})
		}
	}

	if len(models) == 0 {
		return ModelListResult{}, fmt.Errorf("%s returned no models", runtimeID)
	}
	return ModelListResult{
		Runtime:        runtimeID,
		Models:         models,
		DefaultModel:   defaultModel,
		DefaultEfforts: defaultEfforts,
		DefaultEffort:  defaultEffort,
	}, nil
}

func (d *ModelDiscoverer) probeCodex(ctx context.Context) (ModelListResult, error) {
	if _, err := exec.LookPath(d.codexCmd); err != nil {
		return ModelListResult{}, fmt.Errorf("%s not found: %w", d.codexCmd, err)
	}

	p, cleanup, err := startProbeProc(d.codexCmd, []string{"app-server"}, "")
	if err != nil {
		return ModelListResult{}, err
	}
	defer cleanup()

	if _, err := p.call(ctx, 1, "initialize", map[string]any{
		"clientInfo": map[string]any{
			"name":    "agent-channel",
			"version": "0.1.0",
		},
		"capabilities": map[string]any{},
	}); err != nil {
		return ModelListResult{}, fmt.Errorf("codex initialize: %w", err)
	}

	if err := p.notify("initialized", map[string]any{}); err != nil {
		return ModelListResult{}, fmt.Errorf("codex initialized: %w", err)
	}

	seen := make(map[string]struct{})
	var models []ModelOption
	var defaultModel string
	var defaultEfforts []string
	var defaultEffort string
	cursor := ""
	nextID := 2

	for page := 0; page < 5; page++ {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		rawList, err := p.call(ctx, nextID, "model/list", params)
		nextID++
		if err != nil {
			return ModelListResult{}, fmt.Errorf("codex model/list: %w", err)
		}

		var parsed struct {
			Data []struct {
				ID                        string `json:"id"`
				Model                     string `json:"model"`
				DisplayName               string `json:"displayName"`
				Hidden                    bool   `json:"hidden"`
				IsDefault                 bool   `json:"isDefault"`
				DefaultReasoningEffort    string `json:"defaultReasoningEffort"`
				SupportedReasoningEfforts []struct {
					ReasoningEffort string `json:"reasoningEffort"`
				} `json:"supportedReasoningEfforts"`
			} `json:"data"`
			NextCursor string `json:"nextCursor"`
		}
		if err := json.Unmarshal(rawList, &parsed); err != nil {
			return ModelListResult{}, fmt.Errorf("parse codex model/list: %w", err)
		}

		for _, item := range parsed.Data {
			if item.Hidden {
				continue
			}
			id := strings.TrimSpace(item.ID)
			if id == "" {
				id = strings.TrimSpace(item.Model)
			}
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			name := strings.TrimSpace(item.DisplayName)
			if name == "" {
				name = id
			}
			var efforts []string
			for _, se := range item.SupportedReasoningEfforts {
				if e := strings.TrimSpace(se.ReasoningEffort); e != "" {
					efforts = append(efforts, e)
				}
			}
			defEff := strings.TrimSpace(item.DefaultReasoningEffort)
			if item.IsDefault && defaultModel == "" {
				defaultModel = id
				defaultEfforts = append([]string(nil), efforts...)
				defaultEffort = defEff
			}
			models = append(models, ModelOption{
				ID:            id,
				Name:          name,
				IsDefault:     item.IsDefault,
				Efforts:       efforts,
				DefaultEffort: defEff,
			})
		}

		if strings.TrimSpace(parsed.NextCursor) == "" {
			break
		}
		cursor = parsed.NextCursor
	}

	if len(models) == 0 {
		return ModelListResult{}, errors.New("codex returned no models")
	}
	return ModelListResult{
		Runtime:        "codex",
		Models:         models,
		DefaultModel:   defaultModel,
		DefaultEfforts: defaultEfforts,
		DefaultEffort:  defaultEffort,
	}, nil
}

func (d *ModelDiscoverer) probeClaude(ctx context.Context) (ModelListResult, error) {
	if _, err := exec.LookPath(d.claudeCmd); err != nil {
		return ModelListResult{}, fmt.Errorf("%s not found: %w", d.claudeCmd, err)
	}
	tmpDir, err := os.MkdirTemp("", "ac-claude-probe-*")
	if err != nil {
		return ModelListResult{}, err
	}
	defer os.RemoveAll(tmpDir)

	cmd := exec.Command(d.claudeCmd, "-p", "--input-format", "stream-json", "--output-format", "stream-json", "--verbose")
	cmd.Dir = tmpDir
	setProcGroup(cmd)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return ModelListResult{}, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return ModelListResult{}, err
	}
	stderrTail := newTailBuffer(procStderrTailBytes)
	cmd.Stderr = stderrTail

	if err := cmd.Start(); err != nil {
		return ModelListResult{}, fmt.Errorf("start %s: %w", d.claudeCmd, err)
	}
	pgid := cmd.Process.Pid
	tuneChildOOMScore(pgid, 500)
	doneCh := make(chan struct{})
	waitErrCh := make(chan error, 1)
	go func() {
		waitErrCh <- cmd.Wait()
		close(doneCh)
	}()

	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			_ = stdin.Close()
			select {
			case <-doneCh:
				return
			case <-time.After(1 * time.Second):
			}
			killProcessGroup(pgid, doneCh)
			<-doneCh
		})
	}
	defer cleanup()

	linesCh := make(chan string, 16)
	nonJSONTail := newTailBuffer(procStderrTailBytes)
	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for sc.Scan() {
			linesCh <- sc.Text()
		}
		close(linesCh)
	}()

	reqBytes, _ := json.Marshal(map[string]any{
		"type":       "control_request",
		"request_id": "req-1",
		"request":    map[string]any{"subtype": "initialize"},
	})
	if _, err := stdin.Write(append(reqBytes, '\n')); err != nil {
		return ModelListResult{}, err
	}

	for {
		select {
		case <-ctx.Done():
			return ModelListResult{}, ctx.Err()
		case line, ok := <-linesCh:
			if !ok {
				var werr error
				select {
				case werr = <-waitErrCh:
				case <-time.After(3 * time.Second):
				}
				detail := joinErrorDetails(strings.TrimSpace(stderrTail.String()),
					strings.TrimSpace(nonJSONTail.String()))
				if werr != nil {
					return ModelListResult{}, fmt.Errorf("claude probe exited: %w%s",
						werr, detailSuffix(detail))
				}
				if detail != "" {
					return ModelListResult{}, fmt.Errorf("claude probe exited (%s)", detail)
				}
				return ModelListResult{}, errors.New("claude probe exited without response")
			}
			var env struct {
				Type     string `json:"type"`
				Response struct {
					Subtype   string `json:"subtype"`
					RequestID string `json:"request_id"`
					Error     string `json:"error"`
					Response  struct {
						Models []struct {
							Value                 string   `json:"value"`
							ResolvedModel         string   `json:"resolvedModel"`
							DisplayName           string   `json:"displayName"`
							SupportsEffort        bool     `json:"supportsEffort"`
							SupportedEffortLevels []string `json:"supportedEffortLevels"`
						} `json:"models"`
					} `json:"response"`
				} `json:"response"`
			}
			if err := json.Unmarshal([]byte(line), &env); err != nil {
				_, _ = nonJSONTail.Write(append([]byte(line), '\n'))
				continue
			}
			if env.Type != "control_response" || env.Response.RequestID != "req-1" {
				continue
			}
			if env.Response.Error != "" {
				return ModelListResult{}, fmt.Errorf("claude control error: %s", env.Response.Error)
			}

			var defaultModel string
			var defaultEfforts []string
			seen := make(map[string]struct{})
			var models []ModelOption
			for _, m := range env.Response.Response.Models {
				val := strings.TrimSpace(m.Value)
				resolved := strings.TrimSpace(m.ResolvedModel)
				var efforts []string
				if m.SupportsEffort {
					for _, lv := range m.SupportedEffortLevels {
						if t := strings.TrimSpace(lv); t != "" {
							efforts = append(efforts, t)
						}
					}
				}
				if val == "default" {
					if resolved != "" {
						defaultModel = resolved
					}
					defaultEfforts = efforts
					continue
				}
				id := resolved
				if id == "" {
					id = val
				}
				if id == "" {
					continue
				}
				if _, dup := seen[id]; dup {
					continue
				}
				seen[id] = struct{}{}
				name := strings.TrimSpace(m.DisplayName)
				if name == "" {
					name = id
				}
				models = append(models, ModelOption{
					ID:        id,
					Name:      name,
					IsDefault: defaultModel != "" && id == defaultModel,
					Efforts:   efforts,
				})
			}
			if len(models) == 0 && defaultModel != "" {
				models = append(models, ModelOption{ID: defaultModel, Name: defaultModel, IsDefault: true, Efforts: defaultEfforts})
			}
			if len(models) == 0 {
				return ModelListResult{}, errors.New("claude returned no models")
			}
			return ModelListResult{
				Runtime:        "claude",
				Models:         models,
				DefaultModel:   defaultModel,
				DefaultEfforts: defaultEfforts,
			}, nil
		}
	}
}

// DiscoverWithProviderConfig probes direct API models using an explicit per-agent credential/endpoint pair without global cache pollution.
func (d *ModelDiscoverer) DiscoverWithProviderConfig(ctx context.Context, provider string, cfg ProviderConfig) (ModelListResult, error) {
	switch provider {
	case "openai", "anthropic", "gemini":
	default:
		return ModelListResult{}, fmt.Errorf("provider config not supported for runtime: %s", provider)
	}
	probeCtx, cancel := context.WithTimeout(ctx, d.probeTimeout)
	defer cancel()
	return d.probeAPIModelsWithConfig(probeCtx, provider, cfg)
}

func (d *ModelDiscoverer) probeAPIModels(ctx context.Context, provider string) (ModelListResult, error) {
	var cfg ProviderConfig
	if d.providerCfgFn != nil {
		cfg = d.providerCfgFn(ctx, provider)
	}
	return d.probeAPIModelsWithConfig(ctx, provider, cfg)
}

func (d *ModelDiscoverer) probeAPIModelsWithConfig(ctx context.Context, provider string, cfg ProviderConfig) (ModelListResult, error) {
	cfg.APIKey = strings.TrimSpace(cfg.APIKey)
	cfg.BaseURL = strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if (cfg.APIKey == "" || cfg.BaseURL == "") && d.providerCfgFn != nil {
		fallback := d.providerCfgFn(ctx, provider)
		if cfg.APIKey == "" {
			cfg.APIKey = strings.TrimSpace(fallback.APIKey)
		}
		if cfg.BaseURL == "" {
			cfg.BaseURL = strings.TrimRight(strings.TrimSpace(fallback.BaseURL), "/")
		}
	}
	if cfg.BaseURL == "" {
		cfg.BaseURL = DefaultProviderBaseURL(provider)
	}
	if cfg.APIKey == "" {
		return ModelListResult{}, fmt.Errorf("%s API Key 未配置，请先填写 API Key", provider)
	}

	var endpoint string
	headers := map[string]string{}
	switch provider {
	case "openai":
		endpoint = cfg.BaseURL + "/models"
		headers["Authorization"] = "Bearer " + cfg.APIKey
	case "anthropic":
		endpoint = strings.TrimSuffix(cfg.BaseURL, "/v1") + "/v1/models"
		headers["x-api-key"] = cfg.APIKey
		headers["anthropic-version"] = "2023-06-01"
	case "gemini":
		endpoint = strings.TrimSuffix(cfg.BaseURL, "/v1beta") + "/v1beta/models"
		headers["x-goog-api-key"] = cfg.APIKey
	default:
		return ModelListResult{}, fmt.Errorf("unknown api provider: %s", provider)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return ModelListResult{}, err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := d.httpClient.Do(req)
	if err != nil {
		return ModelListResult{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	if err != nil {
		return ModelListResult{}, err
	}
	if resp.StatusCode >= 400 {
		return ModelListResult{}, fmt.Errorf("HTTP %d: %s", resp.StatusCode, extractAPIErrorMessage(body))
	}

	seen := make(map[string]struct{})
	var models []ModelOption
	defModel := defaultProviderModel(provider)
	var apiEfforts []string
	switch provider {
	case "openai":
		apiEfforts = []string{"low", "medium", "high"}
	case "anthropic":
		apiEfforts = []string{"low", "medium", "high", "max"}
	case "gemini":
		apiEfforts = []string{"low", "medium", "high"}
	}

	switch provider {
	case "openai":
		var parsed struct {
			Data []struct {
				ID string `json:"id"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil {
			return ModelListResult{}, fmt.Errorf("parse openai models: %w", err)
		}
		for _, m := range parsed.Data {
			id := strings.TrimSpace(m.ID)
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			models = append(models, ModelOption{ID: id, Name: id, IsDefault: id == defModel, Efforts: apiEfforts})
		}
		sort.Slice(models, func(i, j int) bool { return models[i].ID < models[j].ID })

	case "anthropic":
		var parsed struct {
			Data []struct {
				ID          string `json:"id"`
				DisplayName string `json:"display_name"`
			} `json:"data"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil {
			return ModelListResult{}, fmt.Errorf("parse anthropic models: %w", err)
		}
		for _, m := range parsed.Data {
			id := strings.TrimSpace(m.ID)
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			name := strings.TrimSpace(m.DisplayName)
			if name == "" {
				name = id
			}
			models = append(models, ModelOption{ID: id, Name: name, IsDefault: id == defModel, Efforts: apiEfforts})
		}

	case "gemini":
		var parsed struct {
			Models []struct {
				Name                       string   `json:"name"`
				DisplayName                string   `json:"displayName"`
				SupportedGenerationMethods []string `json:"supportedGenerationMethods"`
			} `json:"models"`
		}
		if err := json.Unmarshal(body, &parsed); err != nil {
			return ModelListResult{}, fmt.Errorf("parse gemini models: %w", err)
		}
		for _, m := range parsed.Models {
			supportsGen := false
			for _, method := range m.SupportedGenerationMethods {
				if method == "generateContent" {
					supportsGen = true
					break
				}
			}
			if !supportsGen {
				continue
			}
			id := strings.TrimPrefix(strings.TrimSpace(m.Name), "models/")
			if id == "" {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			name := strings.TrimSpace(m.DisplayName)
			if name == "" {
				name = id
			}
			models = append(models, ModelOption{ID: id, Name: name, IsDefault: id == defModel, Efforts: apiEfforts})
		}
	}

	if len(models) == 0 {
		return ModelListResult{}, fmt.Errorf("%s returned no models", provider)
	}
	return ModelListResult{
		Runtime:        provider,
		Models:         models,
		DefaultModel:   defModel,
		DefaultEfforts: apiEfforts,
	}, nil
}

type probeProc struct {
	cmd    *exec.Cmd
	pgid   int
	stdin  io.WriteCloser
	done   chan struct{}
	stderr *tailBuffer
	// stdoutTail keeps non-JSON stdout noise; waitErr is the cmd.Wait
	// result written before done closes.
	stdoutTail *tailBuffer
	waitErr    error

	msgCh chan probeRPCMsg
	errCh chan error
}

type probeRPCMsg struct {
	ID     json.RawMessage `json:"id,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *rpcError       `json:"error,omitempty"`
}

func startProbeProc(command string, args []string, dir string) (*probeProc, func(), error) {
	cmd := exec.Command(command, args...)
	if dir != "" {
		cmd.Dir = dir
	}
	setProcGroup(cmd)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, nil, err
	}

	stderrTail := newTailBuffer(procStderrTailBytes)
	stdoutTail := newTailBuffer(procStderrTailBytes)
	p := &probeProc{
		cmd:        cmd,
		stdin:      stdin,
		done:       make(chan struct{}),
		stderr:     stderrTail,
		stdoutTail: stdoutTail,
		msgCh:      make(chan probeRPCMsg, 32),
		errCh:      make(chan error, 1),
	}
	cmd.Stderr = stderrTail

	if err := cmd.Start(); err != nil {
		return nil, nil, fmt.Errorf("start %s: %w", command, err)
	}
	p.pgid = cmd.Process.Pid
	tuneChildOOMScore(cmd.Process.Pid, 500)

	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" {
				continue
			}
			var msg probeRPCMsg
			if err := json.Unmarshal([]byte(line), &msg); err != nil {
				_, _ = stdoutTail.Write(append([]byte(line), '\n'))
				continue
			}
			p.msgCh <- msg
		}
		close(p.msgCh)
	}()

	go func() {
		waitErr := cmd.Wait()
		p.waitErr = waitErr
		close(p.done)
		p.errCh <- waitErr
	}()

	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			_ = p.stdin.Close()
			select {
			case <-p.done:
				return
			case <-time.After(1 * time.Second):
			}
			killProcessGroup(p.pgid, p.done)
			<-p.done
		})
	}
	return p, cleanup, nil
}

func (p *probeProc) notify(method string, params any) error {
	b, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  params,
	})
	if err != nil {
		return err
	}
	_, err = p.stdin.Write(append(b, '\n'))
	return err
}

func (p *probeProc) call(ctx context.Context, id int, method string, params any) (json.RawMessage, error) {
	b, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
		"params":  params,
	})
	if err != nil {
		return nil, err
	}
	if _, err := p.stdin.Write(append(b, '\n')); err != nil {
		select {
		case <-p.done:
			return nil, exitError("probe process", p.waitErr,
				p.stderr.String(), p.stdoutTail.String())
		default:
			return nil, err
		}
	}

	wantID := fmt.Sprintf("%d", id)
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case msg, ok := <-p.msgCh:
			if !ok {
				// stdout ended; give cmd.Wait a moment to record the exit
				// status, then report exit error + stderr/stdout tails.
				select {
				case <-p.done:
					return nil, exitError("probe process", p.waitErr,
						p.stderr.String(), p.stdoutTail.String())
				case <-time.After(3 * time.Second):
					return nil, errors.New("probe process exited")
				}
			}
			gotID := strings.TrimSpace(string(msg.ID))
			if gotID != wantID {
				continue
			}
			if msg.Error != nil {
				return nil, fmt.Errorf("rpc error %d: %s", msg.Error.Code, msg.Error.Message)
			}
			return msg.Result, nil
		}
	}
}

// piProbeProc is a minimal client for `pi --mode rpc` used only for model discovery.
type piProbeProc struct {
	cmd    *exec.Cmd
	pgid   int
	stdin  io.WriteCloser
	done   chan struct{}
	stderr *tailBuffer
	// stdoutTail keeps non-JSON stdout noise; waitErr is the cmd.Wait
	// result written before done closes.
	stdoutTail *tailBuffer
	waitErr    error

	msgCh chan piProbeMsg
}

type piProbeMsg struct {
	Type    string          `json:"type"`
	ID      string          `json:"id"`
	Command string          `json:"command"`
	Success bool            `json:"success"`
	Data    json.RawMessage `json:"data"`
	Error   string          `json:"error"`
}

func startPiProbeProc(command string, args []string, dir string) (*piProbeProc, func(), error) {
	cmd := exec.Command(command, args...)
	if dir != "" {
		cmd.Dir = dir
	}
	setProcGroup(cmd)

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, nil, err
	}

	stderrTail := newTailBuffer(procStderrTailBytes)
	stdoutTail := newTailBuffer(procStderrTailBytes)
	p := &piProbeProc{
		cmd:        cmd,
		stdin:      stdin,
		done:       make(chan struct{}),
		stderr:     stderrTail,
		stdoutTail: stdoutTail,
		msgCh:      make(chan piProbeMsg, 64),
	}
	cmd.Stderr = stderrTail

	if err := cmd.Start(); err != nil {
		return nil, nil, fmt.Errorf("start %s: %w", command, err)
	}
	p.pgid = cmd.Process.Pid
	tuneChildOOMScore(cmd.Process.Pid, 500)

	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
		for sc.Scan() {
			line := strings.TrimSpace(sc.Text())
			if line == "" {
				continue
			}
			var msg piProbeMsg
			if err := json.Unmarshal([]byte(line), &msg); err != nil {
				_, _ = stdoutTail.Write(append([]byte(line), '\n'))
				continue
			}
			p.msgCh <- msg
		}
		close(p.msgCh)
	}()

	go func() {
		waitErr := cmd.Wait()
		p.waitErr = waitErr
		close(p.done)
	}()

	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			_ = p.stdin.Close()
			select {
			case <-p.done:
				return
			case <-time.After(1 * time.Second):
			}
			killProcessGroup(p.pgid, p.done)
			<-p.done
		})
	}
	return p, cleanup, nil
}

func (p *piProbeProc) call(ctx context.Context, id, cmdType string, fields map[string]any) (json.RawMessage, error) {
	rec := map[string]any{"id": id, "type": cmdType}
	for k, v := range fields {
		rec[k] = v
	}
	b, err := json.Marshal(rec)
	if err != nil {
		return nil, err
	}
	if _, err := p.stdin.Write(append(b, '\n')); err != nil {
		select {
		case <-p.done:
			return nil, exitError("pi probe", p.waitErr,
				p.stderr.String(), p.stdoutTail.String())
		default:
			return nil, err
		}
	}
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case msg, ok := <-p.msgCh:
			if !ok {
				select {
				case <-p.done:
					return nil, exitError("pi probe", p.waitErr,
						p.stderr.String(), p.stdoutTail.String())
				case <-time.After(3 * time.Second):
					return nil, errors.New("pi probe exited")
				}
			}
			if msg.Type != "response" || msg.ID != id {
				continue
			}
			if !msg.Success {
				errMsg := strings.TrimSpace(msg.Error)
				if errMsg == "" {
					errMsg = "command failed"
				}
				if isAuthErrorText(errMsg) {
					return nil, fmt.Errorf("%w: %s", ErrAuthRequired, errMsg)
				}
				return nil, fmt.Errorf("pi %s failed: %s", msg.Command, errMsg)
			}
			return msg.Data, nil
		}
	}
}

// piThinkingLevels is the fixed ThinkingLevel enum accepted by pi's
// set_thinking_level RPC (pi-agent-core types.d.ts).
var piThinkingLevels = []string{"off", "minimal", "low", "medium", "high", "xhigh"}

// probePi discovers models exposed by `pi --mode rpc` via get_available_models
// and get_available_thinking_levels. Option IDs use the "provider/modelId"
// composite form accepted by pi's --model flag and set_model RPC.
func (d *ModelDiscoverer) probePi(ctx context.Context) (ModelListResult, error) {
	if _, err := exec.LookPath(d.piCmd); err != nil {
		return ModelListResult{}, fmt.Errorf("%s not found: %w", d.piCmd, err)
	}
	tmpDir, err := os.MkdirTemp("", "ac-pi-probe-*")
	if err != nil {
		return ModelListResult{}, err
	}
	defer os.RemoveAll(tmpDir)

	p, cleanup, err := startPiProbeProc(d.piCmd, d.piArgs, tmpDir)
	if err != nil {
		return ModelListResult{}, err
	}
	defer cleanup()

	var defaultModel, defaultThinking string
	stateRaw, err := p.call(ctx, "probe-state", "get_state", nil)
	if err == nil {
		var st struct {
			Model struct {
				ID       string `json:"id"`
				Provider string `json:"provider"`
			} `json:"model"`
			ThinkingLevel string `json:"thinkingLevel"`
		}
		if json.Unmarshal(stateRaw, &st) == nil {
			defaultModel = piModelKey(st.Model.Provider, st.Model.ID)
			defaultThinking = strings.TrimSpace(st.ThinkingLevel)
		}
	}

	rawModels, err := p.call(ctx, "probe-models", "get_available_models", nil)
	if err != nil {
		return ModelListResult{}, fmt.Errorf("pi get_available_models: %w", err)
	}
	var parsed struct {
		Models []struct {
			ID        string `json:"id"`
			Name      string `json:"name"`
			Provider  string `json:"provider"`
			Type      string `json:"type"`
			Reasoning bool   `json:"reasoning"`
		} `json:"models"`
	}
	if err := json.Unmarshal(rawModels, &parsed); err != nil {
		return ModelListResult{}, fmt.Errorf("parse pi models: %w", err)
	}

	seen := make(map[string]struct{})
	reasoning := make(map[string]bool)
	var models []ModelOption
	for _, m := range parsed.Models {
		if t := strings.TrimSpace(m.Type); t != "" && t != "chat" {
			continue
		}
		id := piModelKey(m.Provider, m.ID)
		if id == "" || id == "/" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		reasoning[id] = m.Reasoning
		name := strings.TrimSpace(m.Name)
		if name == "" {
			name = id
		}
		models = append(models, ModelOption{
			ID:        id,
			Name:      name,
			IsDefault: defaultModel != "" && id == defaultModel,
		})
	}
	if len(models) == 0 {
		return ModelListResult{}, errors.New("pi returned no models")
	}

	// pi <= 0.74.x has no command to list per-model thinking levels
	// (get_available_thinking_levels does not exist and hangs), and
	// set_thinking_level accepts the fixed ThinkingLevel enum for any
	// model. Offer the full enum on reasoning-capable models; pi clamps
	// unsupported levels per provider at request time.
	var defaultEfforts []string
	var defaultEffort string
	for i := range models {
		if !reasoning[models[i].ID] {
			continue
		}
		models[i].Efforts = append([]string(nil), piThinkingLevels...)
		if models[i].ID == defaultModel {
			defaultEfforts = append([]string(nil), models[i].Efforts...)
			for _, l := range models[i].Efforts {
				if l == defaultThinking {
					defaultEffort = l
					break
				}
			}
		}
	}

	if defaultModel == "" {
		for _, m := range models {
			if m.IsDefault {
				defaultModel = m.ID
				break
			}
		}
	}
	if defaultModel == "" && len(models) > 0 {
		defaultModel = models[0].ID
	}
	return ModelListResult{
		Runtime:        "pi",
		Models:         models,
		DefaultModel:   defaultModel,
		DefaultEfforts: defaultEfforts,
		DefaultEffort:  defaultEffort,
	}, nil
}
