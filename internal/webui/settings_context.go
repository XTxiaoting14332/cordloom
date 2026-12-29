package webui

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"cordloom/internal/node"
)

const (
	sessionContextBudgetCharsKey  = "session_context_budget_chars"
	sessionRebuildHistoryCharsKey = "session_rebuild_history_chars"
	sessionRebuildHistoryMsgsKey  = "session_rebuild_history_msgs"
	sessionSummaryEnabledKey      = "session_summary_enabled"
	sessionSummaryTriggerCharsKey = "session_summary_trigger_chars"
	sessionSummaryMaxCharsKey     = "session_summary_max_chars"
	sessionSummaryProviderKey     = "session_summary_provider"
	sessionSummaryModelKey        = "session_summary_model"
	sessionSummarySourceKey       = "session_summary_source"
	sessionSummaryNodeKey         = "session_summary_node"
	sessionSummaryRuntimeKey      = "session_summary_runtime"
)

type contextIntSettingRule struct {
	min int
	max int
}

var contextIntSettingRules = map[string]contextIntSettingRule{
	sessionContextBudgetCharsKey:  {min: 0, max: 10_000_000},
	sessionRebuildHistoryCharsKey: {min: 1, max: 1_000_000},
	sessionRebuildHistoryMsgsKey:  {min: 1, max: 10_000},
	sessionSummaryTriggerCharsKey: {min: 1, max: 1_000_000},
	sessionSummaryMaxCharsKey:     {min: 1, max: 32_000},
}

func normalizeContextIntSetting(key, raw string) (string, error) {
	rule, ok := contextIntSettingRules[key]
	if !ok {
		return "", fmt.Errorf("unknown context integer setting %q", key)
	}
	n, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || n < rule.min || n > rule.max {
		return "", fmt.Errorf("%s must be an integer in [%d, %d]", key, rule.min, rule.max)
	}
	return strconv.Itoa(n), nil
}

func normalizeSummaryProvider(raw string) (string, error) {
	switch raw {
	case "", "openai", "anthropic", "gemini":
		return raw, nil
	default:
		return "", fmt.Errorf("%s must be empty or one of openai, anthropic, gemini", sessionSummaryProviderKey)
	}
}

func normalizeSummaryModel(raw string) (string, error) {
	model := strings.TrimSpace(raw)
	if utf8.RuneCountInString(model) > 256 {
		return "", fmt.Errorf("%s must be at most 256 characters", sessionSummaryModelKey)
	}
	for _, r := range model {
		if unicode.IsControl(r) {
			return "", fmt.Errorf("%s must not contain control characters", sessionSummaryModelKey)
		}
	}
	return model, nil
}

func normalizeSummarySource(raw string) (string, error) {
	switch src := strings.ToLower(strings.TrimSpace(raw)); src {
	case "", "api":
		return "api", nil
	case "runtime":
		return "runtime", nil
	default:
		return "", fmt.Errorf("%s must be api or runtime", sessionSummarySourceKey)
	}
}

// normalizeSummaryNode validates session_summary_node: "thread" binds
// summarization to the thread's node, "local" (the Hub node ID) to the
// Hub itself, anything else must be a node ID known to the node manager
// (online or remembered offline). Empty collapses to the "thread" default.
func (s *Server) normalizeSummaryNode(raw string) (string, error) {
	sel := strings.TrimSpace(raw)
	if sel == "" || strings.EqualFold(sel, "thread") {
		return "thread", nil
	}
	if sel == node.LocalNodeID {
		return node.LocalNodeID, nil
	}
	if s.nodeMgr != nil {
		for _, n := range s.nodeMgr.ListNodes() {
			if n.ID == sel {
				return sel, nil
			}
		}
	}
	return "", fmt.Errorf("%s must be thread, local, or a known worker node id", sessionSummaryNodeKey)
}

// normalizeSummaryRuntime restricts session_summary_runtime to installed
// CLI runtimes via the shared node.CLIBinaryForRuntime whitelist; mock and
// API-provider runtimes are rejected. Empty clears the selection.
func normalizeSummaryRuntime(raw string) (string, error) {
	rt := strings.ToLower(strings.TrimSpace(raw))
	if rt != "" && node.CLIBinaryForRuntime(rt) == "" {
		return "", fmt.Errorf("%s must be empty or a supported CLI runtime", sessionSummaryRuntimeKey)
	}
	return rt, nil
}

func contextSettingTouched(body map[string]string) bool {
	for k := range body {
		switch k {
		case sessionSummaryEnabledKey,
			sessionSummaryProviderKey,
			sessionSummaryModelKey,
			sessionSummaryTriggerCharsKey,
			sessionSummaryMaxCharsKey,
			sessionSummarySourceKey,
			sessionSummaryNodeKey,
			sessionSummaryRuntimeKey:
			return true
		}
	}
	return false
}

func summaryBoolEnabled(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "true", "on", "yes":
		return true
	default:
		return false
	}
}

func validateEffectiveSummarySettings(current, validated map[string]string) error {
	effective := func(key string) string {
		if v, ok := validated[key]; ok {
			return v
		}
		return current[key]
	}
	if !summaryBoolEnabled(effective(sessionSummaryEnabledKey)) {
		return nil
	}

	source, err := normalizeSummarySource(effective(sessionSummarySourceKey))
	if err != nil {
		return err
	}
	if source == "runtime" {
		rt, err := normalizeSummaryRuntime(effective(sessionSummaryRuntimeKey))
		if err != nil {
			return err
		}
		if rt == "" {
			return fmt.Errorf("%s is required when %s=%s", sessionSummaryRuntimeKey, sessionSummaryEnabledKey, "runtime")
		}
		return nil
	}

	provider, err := normalizeSummaryProvider(effective(sessionSummaryProviderKey))
	if err != nil {
		return err
	}
	if provider == "" {
		return fmt.Errorf("%s is required when %s is enabled", sessionSummaryProviderKey, sessionSummaryEnabledKey)
	}
	return nil
}
