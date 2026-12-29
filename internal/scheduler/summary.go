package scheduler

import (
	"context"
	"strconv"
	"strings"
	"time"

	"cordloom/internal/node"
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
	// sessionSummaryCallConcurrency caps scheduler-wide in-flight summary
	// calls. It is an independent mechanism: summary work never queues on
	// or waits for the main agent execution slots, and a saturated pool
	// skips the rebuild's summary instead of blocking the turn.
	sessionSummaryCallConcurrency = 3

	// sessionSummarySourceAPI routes summarization through a configured
	// API runtime provider (session_summary_provider) — the historical
	// behavior and the default when session_summary_source is unset.
	sessionSummarySourceAPI = "api"
	// sessionSummarySourceRuntime routes summarization through a
	// node.SummaryExecutor on an execution node, using one of the
	// installed CLI runtimes advertised in NodeInfo.SummaryRuntimes.
	sessionSummarySourceRuntime = "runtime"
	// sessionSummaryNodeThread binds runtime-mode summarization to the
	// thread's own execution node (the default).
	sessionSummaryNodeThread = "thread"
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
	enabled bool
	// source selects the summarization backend: sessionSummarySourceAPI
	// (default) uses provider; sessionSummarySourceRuntime uses a
	// node.SummaryExecutor with rtID on the node selected by nodeSel.
	source   string
	provider string
	nodeSel  string // "thread" (default) | "local" | worker node ID
	rtID     string // runtime mode only: CLI runtime ID
	model    string
	trigger  int
	maxChars int
}

func (s *Scheduler) sessionSummaryConfig(ctx context.Context) sessionSummaryConfig {
	cfg := sessionSummaryConfig{
		source:   sessionSummarySourceAPI,
		nodeSel:  sessionSummaryNodeThread,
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
	if v, ok := s.store.GetSetting(ctx, "session_summary_source"); ok {
		switch src := strings.ToLower(strings.TrimSpace(v)); src {
		case "":
			// Missing/empty keeps the api default.
		case sessionSummarySourceAPI, sessionSummarySourceRuntime:
			cfg.source = src
		default:
			cfg.enabled = false
			return cfg
		}
	}
	if cfg.source == sessionSummarySourceRuntime {
		if v, ok := s.store.GetSetting(ctx, "session_summary_node"); ok {
			if n := strings.TrimSpace(v); n != "" {
				cfg.nodeSel = n
			}
		}
		rt := ""
		if v, ok := s.store.GetSetting(ctx, "session_summary_runtime"); ok {
			rt = strings.ToLower(strings.TrimSpace(v))
		}
		// Only installed CLI runtimes may serve node-side summarization;
		// mock and API providers are excluded by the shared whitelist.
		if node.CLIBinaryForRuntime(rt) == "" {
			cfg.enabled = false
			return cfg
		}
		cfg.rtID = rt
	} else {
		provider := ""
		if v, ok := s.store.GetSetting(ctx, "session_summary_provider"); ok {
			provider = strings.ToLower(strings.TrimSpace(v))
		}
		if !sessionSummaryProviders[provider] {
			cfg.enabled = false
			return cfg
		}
		cfg.provider = provider
	}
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
	summarize, inputBudget, ok := s.sessionSummaryCaller(ctx, th, cfg)
	if !ok {
		return prevText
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

	// Independent summary concurrency: the call runs under its own
	// bounded pool and never waits on the main agent execution slot. A
	// saturated pool skips this rebuild's summary — the cursor stays put
	// and the rebuild proceeds with the previous summary.
	select {
	case s.summarySem <- struct{}{}:
	default:
		s.logger.Debug("session summary skipped; summary concurrency saturated",
			"component", "scheduler", "thread_id", th.ID, "agent_id", sess.AgentID)
		return prevText
	}
	sctx, cancel := context.WithTimeout(ctx, sessionSummaryCallTimeout)
	out, serr := summarize(sctx, cfg.model, input, cfg.maxChars)
	<-s.summarySem
	cancel()
	if serr != nil {
		s.logger.Warn("session summary call failed; keeping previous summary",
			"component", "scheduler", "thread_id", th.ID, "agent_id", sess.AgentID,
			"source", cfg.source, "provider", cfg.provider, "node", cfg.nodeSel, "runtime", cfg.rtID, "err", serr)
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

// sessionSummaryCaller resolves the summarization backend selected by
// cfg.source and returns the call closure plus the input rune budget that
// bounds one Summarize payload. ok=false means "no summary this rebuild":
// the caller keeps the previous summary and never advances the cursor.
// Runtime mode never falls back to another node, runtime, or the paid
// API path — an unavailable target simply skips the summary.
func (s *Scheduler) sessionSummaryCaller(ctx context.Context, th store.Thread, cfg sessionSummaryConfig) (func(context.Context, string, string, int) (string, error), int, bool) {
	if cfg.source == sessionSummarySourceRuntime {
		return s.runtimeSummaryCaller(ctx, th, cfg)
	}
	sumRT, ok := s.runtimes[cfg.provider]
	if !ok {
		return nil, 0, false
	}
	summarizer, ok := sumRT.(historySummarizer)
	if !ok {
		return nil, 0, false
	}
	inputBudget := runtime.SummarizeMaxInputRunes
	if b, ok := summarizer.(summarizeInputBudgeter); ok {
		if n := b.SummarizeInputBudget(); n > 0 {
			inputBudget = n
		}
	}
	return summarizer.Summarize, inputBudget, true
}

// runtimeSummaryCaller resolves a node.SummaryExecutor for runtime-mode
// summarization. The target node follows session_summary_node: "thread"
// (default) uses the thread's bound node, "local" the Hub node, anything
// else an explicit worker ID. Paused, update-held, offline, or
// capability-less targets degrade to ok=false — never rerouted.
func (s *Scheduler) runtimeSummaryCaller(_ context.Context, th store.Thread, cfg sessionSummaryConfig) (func(context.Context, string, string, int) (string, error), int, bool) {
	nodeID := node.NormalizeNodeID(cfg.nodeSel)
	if strings.EqualFold(cfg.nodeSel, sessionSummaryNodeThread) {
		nodeID = node.NormalizeNodeID(th.NodeID)
	}
	// Honor coordinated-upgrade pauses and worker-reported update states:
	// a held node skips this rebuild's summary and retries on a later one.
	if reason, held := s.nodeSchedulingHeld(nodeID); held {
		s.logger.Debug("session summary skipped; node scheduling held",
			"component", "scheduler", "thread_id", th.ID, "node_id", nodeID, "reason", reason)
		return nil, 0, false
	}
	exec, err := s.nodeExecutorFor(nodeID)
	if err != nil {
		s.logger.Warn("session summary node unavailable; keeping previous summary",
			"component", "scheduler", "thread_id", th.ID, "node_id", nodeID, "err", err)
		return nil, 0, false
	}
	se, ok := exec.(node.SummaryExecutor)
	if !ok {
		return nil, 0, false
	}
	// The advertised SummaryRuntimes budget is the authoritative input
	// bound; old workers omitting the runtime ID are unsupported.
	budget := exec.Info().SummaryRuntimes[cfg.rtID]
	if budget <= 0 {
		return nil, 0, false
	}
	if budget > runtime.SummarizeMaxInputRunes {
		budget = runtime.SummarizeMaxInputRunes
	}
	rtID := cfg.rtID
	return func(callCtx context.Context, model, input string, maxRunes int) (string, error) {
		return se.Summarize(callCtx, rtID, model, input, maxRunes)
	}, budget, true
}
