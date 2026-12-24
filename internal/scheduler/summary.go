package scheduler

import (
	"context"
	"strconv"
	"strings"
	"time"

	"cordloom/internal/prompt"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

const (
	// sessionSummaryScanMaxMsgs bounds how many candidate messages one
	// store page returns during the oldest-first summarization scan.
	sessionSummaryScanMaxMsgs = 200
	// sessionSummaryScanMinMsgs is the floor for the per-turn scanned
	// message budget; it scales up with the configured trigger so a large
	// trigger is never unreachable within one scan.
	sessionSummaryScanMinMsgs = 2000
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

// summarizeInputBudgeter is optionally implemented by summarizers that
// expose the rune budget of a single Summarize input, so the scheduler can
// batch history to fit instead of relying on the runtime to truncate.
type summarizeInputBudgeter interface {
	SummarizeInputBudget() int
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
// window: a bounded paginated scan starts at the persisted coverage
// cursor, stops at the first still-in-window or still-unread message, and
// the coverage cursor advances only across messages whose formatted lines
// were fully included in a successful Summarize input — history beyond
// the runtime input budget keeps accumulating on later rebuilds instead
// of being silently truncated. Summarize failures never advance the
// cursor and never block the rebuild; the previous summary remains
// injectable.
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

	// Resolve the summarizer up front: its input budget decides how much
	// exited history a single paid call can carry.
	sumRT, ok := s.runtimes[cfg.provider]
	if !ok {
		return prevText
	}
	summarizer, ok := sumRT.(historySummarizer)
	if !ok {
		return prevText
	}
	inputBudget := runtime.SummarizeMaxInputRunes
	if b, ok := summarizer.(summarizeInputBudgeter); ok {
		if n := b.SummarizeInputBudget(); n > 0 {
			inputBudget = n
		}
	}

	// Bounded paginated scan, oldest first. scanRuneCap keeps the
	// accumulated payload proportional to the trigger while still reaching
	// a full runtime-budget batch; scanMsgCap bounds the number of store
	// rows one turn may read (it scales with the trigger so tiny messages
	// cannot make a configured threshold unreachable).
	lineBudget := inputBudget - cfg.maxChars - 4096
	if lineBudget < 2000 {
		lineBudget = 2000
	}
	scanRuneCap := cfg.trigger
	if scanRuneCap < 8000 {
		scanRuneCap = 8000
	}
	if scanRuneCap < lineBudget {
		scanRuneCap = lineBudget
	}
	scanMsgCap := cfg.trigger
	if scanMsgCap < sessionSummaryScanMinMsgs {
		scanMsgCap = sessionSummaryScanMinMsgs
	}

	type summaryCand struct {
		id   int64
		line string // "" for contentless messages
	}
	var cands []summaryCand
	var lines []string
	var lineCand []int // cands index owning each entry in lines
	totalRunes := 0
	after := base
	scanned := 0
	stop := false
	for !stop {
		page, err := s.store.ListSpeechMessagesRange(ctx, th.ID, after, readFloor, sessionSummaryScanMaxMsgs)
		if err != nil {
			s.logger.Warn("session summary history read failed; skipping summary this rebuild",
				"component", "scheduler", "thread_id", th.ID, "agent_id", sess.AgentID, "err", err)
			return prevText
		}
		if len(page) == 0 {
			break
		}
		for _, m := range page {
			if _, ok := kept[m.ID]; ok {
				// First still-in-window message: everything below it
				// exited the raw window; everything above waits.
				stop = true
				break
			}
			after = m.ID
			scanned++
			if line, ok := prompt.FormatSummaryEntry(m, agentNames); ok {
				cands = append(cands, summaryCand{id: m.ID, line: line})
				lines = append(lines, line)
				lineCand = append(lineCand, len(cands)-1)
				totalRunes += len([]rune(line)) + 2
			} else {
				cands = append(cands, summaryCand{id: m.ID})
			}
			if totalRunes >= scanRuneCap || scanned >= scanMsgCap {
				stop = true
				break
			}
		}
		if len(page) < sessionSummaryScanMaxMsgs {
			break
		}
	}

	if totalRunes == 0 {
		if after > base {
			// Only contentless messages scanned: advance coverage without
			// touching the summary text so they are not rescanned forever.
			_ = s.store.PutSessionSummary(ctx, store.SessionSummary{
				AgentID:     sess.AgentID,
				ThreadID:    th.ID,
				Text:        prevText,
				CoveredUpto: after,
				Epoch:       th.ResetSeq,
			})
		}
		return prevText
	}
	// Summarize only at the trigger threshold. Scanning more pages or
	// messages never substitutes for the threshold — a paid call requires
	// the accumulated exited content to reach it.
	if totalRunes < cfg.trigger {
		return prevText
	}

	// One paid call per rebuild: take the largest contiguous prefix of the
	// scanned lines that fits the runtime input budget (header, previous
	// summary and separators included) and advance coverage only across
	// messages whose lines were fully included. Remaining backlog keeps
	// accumulating from CoveredUpto on later rebuilds.
	input, included := prompt.BuildSummaryInputPlanned(prevText, lines, inputBudget)
	if included == 0 {
		return prevText
	}
	coveredID := after
	if included < len(lines) {
		coveredID = cands[lineCand[included-1]].id
	}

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
		CoveredUpto: coveredID,
		Epoch:       th.ResetSeq,
	}); err != nil {
		s.logger.Warn("session summary persist failed",
			"component", "scheduler", "thread_id", th.ID, "agent_id", sess.AgentID, "err", err)
		return prevText
	}
	return text
}
