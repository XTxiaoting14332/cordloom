package scheduler

import (
	"context"
	"strconv"
	"strings"
	"time"

	"cordloom/internal/prompt"
	"cordloom/internal/store"
)

const (
	// sessionSummaryScanMaxMsgs bounds how many candidate messages one
	// rebuild turn reads for summarization, oldest first.
	sessionSummaryScanMaxMsgs = 200
	// sessionSummaryCallTimeout bounds each Summarize invocation
	// independently of the turn deadline so a slow summary never stalls
	// the rebuild it feeds.
	sessionSummaryCallTimeout = 20 * time.Second
)

// sessionSummaryProviders is the closed set of runtime providers allowed
// to serve session_summary_provider.
var sessionSummaryProviders = map[string]bool{
	"openai":    true,
	"anthropic": true,
	"gemini":    true,
}

// historySummarizer is the optional local capability a runtime exposes for
// condensing session history. CLI and remote-backed runtimes may implement
// it; the scheduler degrades silently when the selected provider does not.
type historySummarizer interface {
	Summarize(ctx context.Context, model, input string, maxRunes int) (string, error)
}

type sessionSummaryConfig struct {
	enabled  bool
	provider string
	model    string
	trigger  int
	maxChars int
}

func (s *Scheduler) sessionSummaryConfig(ctx context.Context) sessionSummaryConfig {
	cfg := sessionSummaryConfig{
		trigger:  prompt.DefaultSessionSummaryTriggerChars,
		maxChars: prompt.DefaultSessionSummaryMaxChars,
	}
	if v, ok := s.store.GetSetting(ctx, "session_summary_enabled"); ok {
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "1", "true", "on", "yes":
			cfg.enabled = true
		}
	}
	if !cfg.enabled {
		return cfg
	}
	provider := ""
	if v, ok := s.store.GetSetting(ctx, "session_summary_provider"); ok {
		provider = strings.ToLower(strings.TrimSpace(v))
	}
	if !sessionSummaryProviders[provider] {
		cfg.enabled = false
		return cfg
	}
	cfg.provider = provider
	if v, ok := s.store.GetSetting(ctx, "session_summary_model"); ok {
		cfg.model = strings.TrimSpace(v)
	}
	if v, ok := s.store.GetSetting(ctx, "session_summary_trigger_chars"); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
			cfg.trigger = n
		}
	}
	if v, ok := s.store.GetSetting(ctx, "session_summary_max_chars"); ok {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
			cfg.maxChars = n
		}
	}
	return cfg
}

// refreshSessionSummary maintains the persisted (agent, thread) summary
// during a rebuild turn and returns the summary text to inject ("" when
// none). It only folds read messages that have exited the raw rebuild
// window: the scan starts at the persisted coverage cursor, stops at the
// first still-in-window or still-unread message, and the coverage cursor
// advances only across messages actually fed to a successful Summarize
// call. Summarize failures never advance the cursor and never block the
// rebuild; the previous summary remains injectable.
func (s *Scheduler) refreshSessionSummary(ctx context.Context, th store.Thread, sess store.Session, agentNames map[string]string, keptIDs []int64, cfg sessionSummaryConfig) string {
	if sess.AgentID == "" {
		return ""
	}
	stored, err := s.store.GetSessionSummary(ctx, sess.AgentID, th.ID)
	storedOK := err == nil
	if err != nil && err != store.ErrNotFound {
		s.logger.Warn("session summary read failed; skipping summary this rebuild",
			"component", "scheduler", "thread_id", th.ID, "agent_id", sess.AgentID, "err", err)
		return ""
	}
	// Epoch guard: rows written before the latest !reset are stale even if
	// a late Summarize result re-inserted them after the cleanup delete.
	if storedOK && stored.Epoch != th.ResetSeq {
		storedOK = false
		stored = store.SessionSummary{}
	}
	prevText := ""
	covered := int64(0)
	if storedOK {
		prevText = stored.Text
		covered = stored.CoveredUpto
	}

	// Read boundary: only messages this agent already saw (id <=
	// LastSeenMsgID) may be summarized; anything newer is still pending
	// delivery and must keep its raw fidelity.
	readFloor := sess.LastSeenMsgID
	base := covered
	if th.ResetSeq > base {
		base = th.ResetSeq
	}
	if readFloor < base {
		return prevText
	}

	kept := make(map[int64]struct{}, len(keptIDs))
	for _, id := range keptIDs {
		if id > base {
			kept[id] = struct{}{}
		}
	}

	// Bounded oldest-first scan. scanRuneCap keeps the accumulated
	// payload proportional to the trigger so the summarize input stays
	// bounded even under floods of tiny messages.
	scanRuneCap := cfg.trigger * 2
	if scanRuneCap < 8000 {
		scanRuneCap = 8000
	}
	// inputMaxRunes comfortably fits prev summary (<= maxChars) + the
	// accumulated lines + instruction overhead.
	inputMaxRunes := scanRuneCap + cfg.maxChars + 4096

	msgs, err := s.store.ListSpeechMessagesRange(ctx, th.ID, base, readFloor, sessionSummaryScanMaxMsgs+1)
	if err != nil {
		s.logger.Warn("session summary history read failed; skipping summary this rebuild",
			"component", "scheduler", "thread_id", th.ID, "agent_id", sess.AgentID, "err", err)
		return prevText
	}
	scanTruncated := len(msgs) > sessionSummaryScanMaxMsgs
	if scanTruncated {
		msgs = msgs[:sessionSummaryScanMaxMsgs]
	}

	var lines []string
	totalRunes := 0
	lastID := base
	for _, m := range msgs {
		if _, ok := kept[m.ID]; ok {
			// First still-in-window message: everything below it exited
			// the raw window; everything above waits for the next slide.
			break
		}
		lastID = m.ID
		if line, ok := prompt.FormatSummaryEntry(m, agentNames); ok {
			totalRunes += len([]rune(line)) + 2
			lines = append(lines, line)
		}
		if totalRunes >= cfg.trigger || totalRunes >= scanRuneCap {
			break
		}
	}
	if totalRunes == 0 {
		if lastID > base {
			// Only contentless messages scanned: advance coverage without
			// touching the summary text so they are not rescanned forever.
			_ = s.store.PutSessionSummary(ctx, store.SessionSummary{
				AgentID:     sess.AgentID,
				ThreadID:    th.ID,
				Text:        prevText,
				CoveredUpto: lastID,
				Epoch:       th.ResetSeq,
			})
		}
		return prevText
	}
	// Summarize only at the trigger threshold — or when the bounded scan
	// truncated a larger backlog, where waiting for the threshold could
	// stall coverage indefinitely.
	if totalRunes < cfg.trigger && !scanTruncated {
		return prevText
	}

	sumRT, ok := s.runtimes[cfg.provider]
	if !ok {
		return prevText
	}
	summarizer, ok := sumRT.(historySummarizer)
	if !ok {
		return prevText
	}

	input := prompt.BuildSummaryInput(prevText, lines, inputMaxRunes)
	sctx, cancel := context.WithTimeout(ctx, sessionSummaryCallTimeout)
	out, serr := summarizer.Summarize(sctx, cfg.model, input, cfg.maxChars)
	cancel()
	if serr != nil {
		s.logger.Warn("session summary call failed; keeping previous summary",
			"component", "scheduler", "thread_id", th.ID, "agent_id", sess.AgentID,
			"provider", cfg.provider, "err", serr)
		return prevText
	}
	text := strings.TrimSpace(prompt.BoundRunes(out, cfg.maxChars))
	if text == "" {
		return prevText
	}
	if err := s.store.PutSessionSummary(ctx, store.SessionSummary{
		AgentID:     sess.AgentID,
		ThreadID:    th.ID,
		Text:        text,
		CoveredUpto: lastID,
		Epoch:       th.ResetSeq,
	}); err != nil {
		s.logger.Warn("session summary persist failed",
			"component", "scheduler", "thread_id", th.ID, "agent_id", sess.AgentID, "err", err)
		return prevText
	}
	return text
}
