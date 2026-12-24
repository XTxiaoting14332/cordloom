package webui

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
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

func contextSettingTouched(body map[string]string) bool {
	for k := range body {
		switch k {
		case sessionSummaryEnabledKey,
			sessionSummaryProviderKey,
			sessionSummaryModelKey,
			sessionSummaryTriggerCharsKey,
			sessionSummaryMaxCharsKey:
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
	enabledValue, enabledSet := validated[sessionSummaryEnabledKey]
	if !enabledSet {
		enabledValue = current[sessionSummaryEnabledKey]
	}
	if !summaryBoolEnabled(enabledValue) {
		return nil
	}

	providerValue, providerSet := validated[sessionSummaryProviderKey]
	if !providerSet {
		providerValue = current[sessionSummaryProviderKey]
	}
	provider, err := normalizeSummaryProvider(providerValue)
	if err != nil {
		return err
	}
	if provider == "" {
		return fmt.Errorf("%s is required when %s is enabled", sessionSummaryProviderKey, sessionSummaryEnabledKey)
	}
	return nil
}
