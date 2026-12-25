package scheduler

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"cordloom/internal/logging"
	"cordloom/internal/node"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// PushMessenger is an optional extension of Messenger for bounded,
// cancellable push progress and terminal notifications (implemented by
// *discord.Client.SendPushMessage).
type PushMessenger interface {
	SendPushMessage(ctx context.Context, thread store.Thread, text string) error
}

const (
	// defaultPushExecTimeout bounds a single git push invocation. It is
	// independent of the agent turn timeout while still responding immediately
	// to !stop, reset, and shutdown cancellations.
	defaultPushExecTimeout = 120 * time.Second
	// defaultPushVerifyTimeout bounds each read-only remote ls-remote check.
	defaultPushVerifyTimeout = 15 * time.Second
	// defaultPushReconcileBudget bounds the total wall time spent on detached
	// read-only remote verification/reconciliation after a push finishes or
	// becomes uncertain.
	defaultPushReconcileBudget = 20 * time.Second
	// defaultPushReconcileMaxAttempts caps read-only ls-remote attempts when
	// reconciling an uncertain push outcome (cancel, timeout, disconnect).
	defaultPushReconcileMaxAttempts = 2
	// defaultPushReconcileBackoff waits between bounded read-only reconcile
	// attempts after transient query errors.
	defaultPushReconcileBackoff = 500 * time.Millisecond
	// defaultPushNotifyTimeout bounds each push progress or terminal
	// notification (aligned with discord.Client.SendPushMessage's 15s budget).
	defaultPushNotifyTimeout = 15 * time.Second
	// defaultPushPersistTimeout bounds MarkThreadGitPushHead persistence in a
	// detached short-timeout context after remote confirmation.
	defaultPushPersistTimeout = 5 * time.Second
)

const (
	// gitReportSummaryMaxRunes keeps the whole Git report to a single Discord
	// message (below the 1950-rune chunking threshold used by SendSystemMessage).
	gitReportSummaryMaxRunes            = 1800
	gitReportSummaryMaxCommits          = 5
	gitReportSummaryMaxCommitLineRunes  = 120
	gitReportSummaryMaxCommitBlockRunes = 760
	gitReportSummaryMaxStatLines        = 8
	gitReportSummaryMaxStatBlockRunes   = 520
	gitReportSummaryMaxStatLineRunes    = 120
	gitReportSummaryMaxStatSummaries    = 3
)

type pushPolicy struct {
	execTimeout          time.Duration
	verifyTimeout        time.Duration
	reconcileBudget      time.Duration
	reconcileMaxAttempts int
	reconcileBackoff     time.Duration
	notifyTimeout        time.Duration
	persistTimeout       time.Duration
}

func defaultPushPolicy() pushPolicy {
	return pushPolicy{
		execTimeout:          defaultPushExecTimeout,
		verifyTimeout:        defaultPushVerifyTimeout,
		reconcileBudget:      defaultPushReconcileBudget,
		reconcileMaxAttempts: defaultPushReconcileMaxAttempts,
		reconcileBackoff:     defaultPushReconcileBackoff,
		notifyTimeout:        defaultPushNotifyTimeout,
		persistTimeout:       defaultPushPersistTimeout,
	}
}

func (s *Scheduler) effectivePushPolicy() pushPolicy {
	if s == nil || s.pushOpts == nil {
		return defaultPushPolicy()
	}
	p := *s.pushOpts
	if p.execTimeout <= 0 {
		p.execTimeout = defaultPushExecTimeout
	}
	if p.verifyTimeout <= 0 {
		p.verifyTimeout = defaultPushVerifyTimeout
	}
	if p.reconcileBudget <= 0 {
		p.reconcileBudget = defaultPushReconcileBudget
	}
	if p.reconcileMaxAttempts <= 0 {
		p.reconcileMaxAttempts = defaultPushReconcileMaxAttempts
	}
	if p.reconcileBackoff < 0 {
		p.reconcileBackoff = 0
	}
	if p.notifyTimeout <= 0 {
		p.notifyTimeout = defaultPushNotifyTimeout
	}
	if p.persistTimeout <= 0 {
		p.persistTimeout = defaultPushPersistTimeout
	}
	return p
}

type activePush struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func (s *Scheduler) registerPushCancelLocked(threadID string, cancel context.CancelFunc) (uint64, *activePush) {
	s.pushSeq++
	id := s.pushSeq
	ap := &activePush{
		cancel: cancel,
		done:   make(chan struct{}),
	}
	tc := s.getOrCreateThreadLocked(threadID)
	if tc.activePushes == nil {
		tc.activePushes = make(map[uint64]*activePush)
	}
	tc.activePushes[id] = ap
	return id, ap
}

func (s *Scheduler) unregisterPushCancel(threadID string, id uint64) {
	s.mu.Lock()
	var done chan struct{}
	if tc := s.threads[threadID]; tc != nil && tc.activePushes != nil {
		if ap := tc.activePushes[id]; ap != nil {
			done = ap.done
			delete(tc.activePushes, id)
		}
	}
	s.mu.Unlock()
	if done != nil {
		close(done)
	}
}

func (s *Scheduler) setPushApprovalWait(threadID string, waiting bool) {
	s.mu.Lock()
	tc := s.getOrCreateThreadLocked(threadID)
	if waiting {
		tc.pushApprovalWaits++
		tc.waitingApproval = true
		if tc.waitReason == "" {
			tc.waitReason = "等待推送审批"
		}
	} else {
		if tc.pushApprovalWaits > 0 {
			tc.pushApprovalWaits--
		}
		if tc.pushApprovalWaits == 0 && !s.hasActiveDagApprovalWaitLocked(threadID) {
			tc.waitingApproval = false
			if tc.waitReason == "等待推送审批" {
				tc.waitReason = ""
			}
		}
	}
	s.mu.Unlock()
}

func (s *Scheduler) hasActiveDagApprovalWaitLocked(threadID string) bool {
	if e := s.dagEngines[threadID]; e != nil && len(e.approvalWaits) > 0 {
		return true
	}
	return false
}

// startBackgroundGitReportPush launches handleGitReportPush for DAG
// auto-completion with a registered cancellable context tracked by s.wg,
// StopThread (!stop), ResetThread, ThreadProtection, InFlightCounts, and Shutdown.
func (s *Scheduler) startBackgroundGitReportPush(th store.Thread, ch store.Channel, runID, summary string) bool {
	pushCtx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		cancel()
		return false
	}
	pushID, _ := s.registerPushCancelLocked(th.ID, cancel)
	s.wg.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.wg.Done()
		defer func() {
			cancel()
			s.unregisterPushCancel(th.ID, pushID)
		}()
		s.handleGitReportPushWithCtx(pushCtx, th, ch, runID, summary, true)
	}()
	return true
}

func (s *Scheduler) queryRemoteBranch(ctx context.Context, nodeID string, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
	if s.nodeExecOverride != nil {
		exec, err := s.nodeExecOverride(nodeID)
		if err != nil {
			return workspace.RemoteBranchStatus{}, err
		}
		return exec.QueryRemoteBranch(ctx, req)
	}
	if nm := s.getNodeMgr(); nm != nil {
		exec, err := nm.Get(nodeID)
		if err != nil {
			return workspace.RemoteBranchStatus{}, err
		}
		return exec.QueryRemoteBranch(ctx, req)
	}
	return workspace.QueryRemoteBranch(ctx, req)
}

func (s *Scheduler) pushBranchChecked(ctx context.Context, nodeID string, req workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
	if s.nodeExecOverride != nil {
		exec, err := s.nodeExecOverride(nodeID)
		if err != nil {
			return workspace.PushBranchResult{}, err
		}
		return exec.PushBranchChecked(ctx, req)
	}
	if nm := s.getNodeMgr(); nm != nil {
		exec, err := nm.Get(nodeID)
		if err != nil {
			return workspace.PushBranchResult{}, err
		}
		return exec.PushBranchChecked(ctx, req)
	}
	return workspace.PushBranchChecked(ctx, req)
}

var (
	urlUserInfoRe = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.-]*://)[^/\s@]+@`)
	ghTokenRe     = regexp.MustCompile(`\b(?:ghp|gho|ghu|ghs|ghr|github_pat)_[A-Za-z0-9_]{12,}`)
)

func sanitizePushText(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	s = urlUserInfoRe.ReplaceAllString(s, "${1}***@")
	s = ghTokenRe.ReplaceAllString(s, "***")
	s = logging.Redact(s)
	const maxLen = 600
	runes := []rune(s)
	if len(runes) > maxLen {
		s = string(runes[:maxLen]) + "…"
	}
	return s
}

func sanitizePushDetail(err error) string {
	if err == nil {
		return ""
	}
	return sanitizePushText(err.Error())
}

func durationToTimeoutSec(d time.Duration, fallbackSec int) int {
	if d <= 0 {
		return fallbackSec
	}
	sec := int((d + time.Second - 1) / time.Second)
	if sec < 1 {
		sec = 1
	}
	if sec > workspace.MaxPushTimeoutSec {
		sec = workspace.MaxPushTimeoutSec
	}
	return sec
}

func isValidFullCommitSHA(s string) bool {
	if len(s) != 40 && len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func shortCommitSHA(sha string) string {
	sha = strings.TrimSpace(sha)
	if len(sha) > 12 {
		return sha[:12]
	}
	return sha
}

func formatApprovalStatus(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "cancelled":
		return "已取消"
	case "timeout":
		return "已超时"
	case "rejected", "denied":
		return "已拒绝"
	case "approved":
		return "已批准"
	default:
		if trimmed := sanitizePushText(status); trimmed != "" {
			return trimmed
		}
		return "未批准"
	}
}

func (s *Scheduler) logPushWarn(th store.Thread, headSHA, phase string, err error) {
	if s.logger == nil || err == nil {
		return
	}
	s.logger.Warn("git push step warning",
		"component", "scheduler",
		"thread_id", th.ID,
		"node_id", th.NodeID,
		"branch", th.BranchName,
		"head_sha", shortCommitSHA(headSHA),
		"phase", phase,
		"err", sanitizePushDetail(err))
}

func (s *Scheduler) logPushError(th store.Thread, headSHA, phase string, err error) {
	if s.logger == nil || err == nil {
		return
	}
	s.logger.Error("git push step failed",
		"component", "scheduler",
		"thread_id", th.ID,
		"node_id", th.NodeID,
		"branch", th.BranchName,
		"head_sha", shortCommitSHA(headSHA),
		"phase", phase,
		"err", sanitizePushDetail(err))
}

// sendPushNotice sends a push progress or terminal notification via the
// optional PushMessenger interface when available, falling back to the legacy
// Messenger.SendSystemMessage. It strictly bounds the wait to notifyTimeout so
// a slow or stuck messenger cannot hang the thread or alter the Git outcome.
func (s *Scheduler) sendPushNotice(ctx context.Context, th store.Thread, headSHA, phase, text string) error {
	m := s.getMessenger()
	if m == nil {
		return nil
	}
	policy := s.effectivePushPolicy()
	baseCtx := ctx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	nctx, cancel := context.WithTimeout(baseCtx, policy.notifyTimeout)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		if pm, ok := m.(PushMessenger); ok {
			done <- pm.SendPushMessage(nctx, th, text)
			return
		}
		done <- m.SendSystemMessage(nctx, th, text)
	}()

	var err error
	select {
	case err = <-done:
	case <-nctx.Done():
		err = nctx.Err()
	}
	if err != nil {
		s.logPushWarn(th, headSHA, "notify_"+phase, err)
	}
	return err
}

func (s *Scheduler) sendPushNoticeDetached(th store.Thread, headSHA, phase, text string) error {
	return s.sendPushNotice(context.Background(), th, headSHA, phase, text)
}

type remoteVerifyState int

const (
	remoteVerifyUnknown remoteVerifyState = iota
	remoteVerifyMatched
	remoteVerifyMismatch
	remoteVerifyAbsent
)

type remoteVerifyOutcome struct {
	state     remoteVerifyState
	remoteSHA string
	err       error
}

// reconcileRemoteBranch queries the actual remote push target in a detached
// short-timeout context. It performs bounded read-only retries only when the
// query itself fails with an error (never retrying git push).
func (s *Scheduler) reconcileRemoteBranch(th store.Thread, expectedSHA string, policy pushPolicy, maxAttempts int) remoteVerifyOutcome {
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	budgetCtx, cancelBudget := context.WithTimeout(context.Background(), policy.reconcileBudget)
	defer cancelBudget()

	expectedRef := "refs/heads/" + th.BranchName
	var lastErr error

	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := budgetCtx.Err(); err != nil {
			if lastErr == nil {
				lastErr = err
			}
			break
		}
		remaining := policy.verifyTimeout
		if dl, ok := budgetCtx.Deadline(); ok {
			if rem := time.Until(dl); rem < remaining {
				remaining = rem
			}
		}
		if remaining <= 0 {
			if lastErr == nil {
				lastErr = context.DeadlineExceeded
			}
			break
		}

		qctx, cancelQ := context.WithTimeout(budgetCtx, remaining)
		status, err := s.queryRemoteBranch(qctx, th.NodeID, workspace.RemoteBranchRequest{
			WorkspacePath: th.WorkspacePath,
			BranchName:    th.BranchName,
			TimeoutSec:    durationToTimeoutSec(remaining, workspace.DefaultRemoteQueryTimeoutSec),
		})
		cancelQ()

		if err != nil {
			lastErr = err
			s.logPushWarn(th, expectedSHA, fmt.Sprintf("reconcile_attempt_%d", attempt+1), err)
			if attempt+1 < maxAttempts && policy.reconcileBackoff > 0 {
				timer := time.NewTimer(policy.reconcileBackoff)
				select {
				case <-timer.C:
				case <-budgetCtx.Done():
					timer.Stop()
					return remoteVerifyOutcome{state: remoteVerifyUnknown, err: lastErr}
				}
			}
			continue
		}

		if status.TargetRef != "" && status.TargetRef != expectedRef {
			lastErr = fmt.Errorf("远端返回引用不匹配（实际 %s，预期 %s）", status.TargetRef, expectedRef)
			s.logPushWarn(th, expectedSHA, "reconcile_ref_mismatch", lastErr)
			return remoteVerifyOutcome{state: remoteVerifyUnknown, err: lastErr}
		}
		if !status.Exists {
			return remoteVerifyOutcome{state: remoteVerifyAbsent}
		}
		remoteSHA := strings.ToLower(strings.TrimSpace(status.SHA))
		if !isValidFullCommitSHA(remoteSHA) {
			lastErr = fmt.Errorf("远端返回无效提交哈希")
			s.logPushWarn(th, expectedSHA, "reconcile_invalid_sha", lastErr)
			return remoteVerifyOutcome{state: remoteVerifyUnknown, err: lastErr}
		}
		if remoteSHA == expectedSHA {
			return remoteVerifyOutcome{state: remoteVerifyMatched, remoteSHA: remoteSHA}
		}
		return remoteVerifyOutcome{state: remoteVerifyMismatch, remoteSHA: remoteSHA}
	}

	if lastErr == nil {
		lastErr = context.DeadlineExceeded
	}
	return remoteVerifyOutcome{state: remoteVerifyUnknown, err: lastErr}
}

func (s *Scheduler) markPushHead(th store.Thread, headSHA string, policy pushPolicy) error {
	if s.store == nil || headSHA == "" {
		return nil
	}
	pctx, cancel := context.WithTimeout(context.Background(), policy.persistTimeout)
	defer cancel()
	if err := s.store.MarkThreadGitPushHead(pctx, th.ID, headSHA); err != nil {
		s.logPushError(th, headSHA, "persist_dedup", err)
		return err
	}
	return nil
}

func (s *Scheduler) buildPushConfirmedMessage(th store.Thread, ch store.Channel, headSHA string, pushRes workspace.PushBranchResult, pushErr error, persistErr error) string {
	var msg string
	if pushErr != nil {
		msg = fmt.Sprintf("分支 `%s` 推送过程出现异常（%s），但经远端只读核实确认已到达目标提交 `%s`。",
			th.BranchName, sanitizePushDetail(pushErr), shortCommitSHA(headSHA))
	} else {
		msg = fmt.Sprintf("分支 `%s` 已推送至远端并核实（提交 `%s`）。", th.BranchName, shortCommitSHA(headSHA))
	}
	if cmp := workspace.GitHubCompareURL(ch.RepoURL, th.BaseRef, th.BranchName); cmp != "" {
		msg += fmt.Sprintf("\n🔗 GitHub Compare：%s", cmp)
	}
	if pushErr == nil && !pushRes.TrackingConfigured {
		msg += "\n提示：远端已确认，但本地上游跟踪配置未更新。"
	}
	if persistErr != nil {
		msg += fmt.Sprintf("\n⚠️ 注意：远端推送已确认，但本地去重记录写入失败（%s）。", sanitizePushDetail(persistErr))
	}
	return msg
}

func (s *Scheduler) buildUncertainPushMessage(th store.Thread, headSHA string, cause string, verify remoteVerifyOutcome) string {
	switch verify.state {
	case remoteVerifyMismatch:
		return fmt.Sprintf("分支 `%s` 推送未确认（目标提交 `%s`）：%s；当前远端实际指向 `%s`（非目标提交）。未写入推送去重记录，也不会自动重推。",
			th.BranchName, shortCommitSHA(headSHA), cause, shortCommitSHA(verify.remoteSHA))
	case remoteVerifyAbsent:
		return fmt.Sprintf("分支 `%s` 推送未确认（目标提交 `%s`）：%s；当前远端暂未看到该分支（若先前请求仍在远端处理中，请稍后复核）。未写入推送去重记录，也不会自动重推。",
			th.BranchName, shortCommitSHA(headSHA), cause)
	default:
		return fmt.Sprintf("分支 `%s` 推送结果未确认（提交 `%s`）：%s；远端核实未能确认（%s）。未写入推送去重记录，也不会自动重推，请人工核实远端状态。",
			th.BranchName, shortCommitSHA(headSHA), cause, sanitizePushDetail(verify.err))
	}
}

func isDefinitePrePushRejection(err error) bool {
	return errors.Is(err, workspace.ErrPushCommitMismatch) ||
		errors.Is(err, workspace.ErrLocalSnapshotPushDisabled) ||
		errors.Is(err, workspace.ErrInvalidPushBranch) ||
		errors.Is(err, node.ErrPushTransportUnsupported)
}

func countDiffCommits(commits string) int {
	n := 0
	for _, line := range strings.Split(commits, "\n") {
		if strings.TrimSpace(line) != "" {
			n++
		}
	}
	return n
}

func gitReportRuneCount(s string) int {
	return utf8.RuneCountInString(s)
}

func truncateGitReportText(s string, max int, suffix string) string {
	if max <= 0 {
		return ""
	}
	if gitReportRuneCount(s) <= max {
		return s
	}
	suffixRunes := []rune(suffix)
	if len(suffixRunes) >= max {
		return string(suffixRunes[:max])
	}
	keep := max - len(suffixRunes)
	runes := []rune(s)
	if keep > len(runes) {
		keep = len(runes)
	}
	if keep <= 0 {
		return suffix
	}
	return string(runes[:keep]) + suffix
}

func nonEmptyGitReportLines(s string) []string {
	var lines []string
	for _, line := range strings.Split(s, "\n") {
		if strings.TrimSpace(line) != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

func formatGitReportCommits(commits string) string {
	lines := nonEmptyGitReportLines(commits)
	compact := len(lines) > gitReportSummaryMaxCommits
	if !compact {
		for _, line := range lines {
			if gitReportRuneCount(line) > gitReportSummaryMaxCommitLineRunes {
				compact = true
				break
			}
		}
	}
	if !compact && gitReportRuneCount(commits) <= gitReportSummaryMaxCommitBlockRunes {
		return commits
	}

	shown := make([]string, 0, gitReportSummaryMaxCommits)
	omitted := 0
	truncated := false
	for i, line := range lines {
		if i >= gitReportSummaryMaxCommits {
			omitted++
			continue
		}
		if gitReportRuneCount(line) > gitReportSummaryMaxCommitLineRunes {
			shown = append(shown, truncateGitReportText(line, gitReportSummaryMaxCommitLineRunes, "…"))
			truncated = true
		} else {
			shown = append(shown, line)
		}
	}

	var b strings.Builder
	b.WriteString(strings.Join(shown, "\n"))
	if omitted > 0 {
		fmt.Fprintf(&b, "\n另有 %d 条提交已省略", omitted)
	}
	if truncated {
		b.WriteString("\n部分提交内容已截断")
	}
	out := b.String()
	if gitReportRuneCount(out) > gitReportSummaryMaxCommitBlockRunes {
		out = truncateGitReportText(out, gitReportSummaryMaxCommitBlockRunes, "\n…（提交记录已截断）")
	}
	return out
}

func isGitStatSummaryLine(line string) bool {
	t := strings.TrimSpace(line)
	if t == "" || strings.Contains(t, "|") {
		return false
	}
	return strings.Contains(t, " file changed") ||
		strings.Contains(t, " files changed") ||
		strings.Contains(t, " insertion") ||
		strings.Contains(t, " deletion")
}

func formatGitReportStat(stat string) string {
	lines := nonEmptyGitReportLines(stat)
	if len(lines) <= gitReportSummaryMaxStatLines && gitReportRuneCount(stat) <= gitReportSummaryMaxStatBlockRunes {
		return stat
	}

	var summaries []string
	omittedDetails := 0
	for _, line := range lines {
		if isGitStatSummaryLine(line) {
			summaries = append(summaries, line)
		} else {
			omittedDetails++
		}
	}
	if len(summaries) == 0 {
		return truncateGitReportText(
			fmt.Sprintf("变更统计过长，已省略 %d 行明细", len(lines)),
			gitReportSummaryMaxStatBlockRunes,
			"…",
		)
	}

	hiddenSummaries := 0
	if len(summaries) > gitReportSummaryMaxStatSummaries {
		hiddenSummaries = len(summaries) - gitReportSummaryMaxStatSummaries
		summaries = summaries[len(summaries)-gitReportSummaryMaxStatSummaries:]
	}

	var b strings.Builder
	if omittedDetails > 0 {
		fmt.Fprintf(&b, "另有 %d 行变更明细已省略\n", omittedDetails)
	}
	if hiddenSummaries > 0 {
		fmt.Fprintf(&b, "另有 %d 行变更汇总已省略\n", hiddenSummaries)
	}
	for i, line := range summaries {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(truncateGitReportText(strings.TrimSpace(line), gitReportSummaryMaxStatLineRunes, "…"))
	}
	out := b.String()
	if gitReportRuneCount(out) > gitReportSummaryMaxStatBlockRunes {
		out = truncateGitReportText(out, gitReportSummaryMaxStatBlockRunes, "\n…（变更统计已截断）")
	}
	return out
}

func withoutGitReportPartPrefix(parts []string, prefix string) []string {
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if !strings.HasPrefix(part, prefix) {
			out = append(out, part)
		}
	}
	return out
}

func boundedGitReportSummary(parts []string) string {
	if len(parts) == 0 {
		return ""
	}
	tryJoin := func(ps []string) (string, bool) {
		if len(ps) == 0 {
			return "", false
		}
		msg := strings.Join(ps, "\n")
		if gitReportRuneCount(msg) <= gitReportSummaryMaxRunes {
			return msg, true
		}
		return "", false
	}
	if msg, ok := tryJoin(parts); ok {
		return msg
	}

	noDiff := withoutGitReportPartPrefix(parts, "```diff\n")
	if msg, ok := tryJoin(noDiff); ok {
		return msg
	}
	noCommits := withoutGitReportPartPrefix(noDiff, "**提交记录**")
	if msg, ok := tryJoin(noCommits); ok {
		return msg
	}
	noStat := withoutGitReportPartPrefix(noCommits, "**变更统计**")
	if msg, ok := tryJoin(noStat); ok {
		return msg
	}
	var linkParts []string
	for _, part := range noStat {
		if strings.HasPrefix(part, "🔎 WebUI") {
			linkParts = append(linkParts, part)
		}
	}
	if msg, ok := tryJoin(linkParts); ok {
		return msg
	}
	if len(linkParts) > 0 {
		return truncateGitReportText(strings.Join(linkParts, "\n"), gitReportSummaryMaxRunes, "…")
	}
	return truncateGitReportText(strings.Join(noDiff, "\n"), gitReportSummaryMaxRunes, "\n…（Git 汇报过长已截断）")
}

// narrowDiffToUnpushedBaseline re-scopes the collected diff to content not yet
// pushed: the store's latest recorded push head and the upstream SHA are the
// candidate baselines, and when they differ the narrower (fewest unpushed
// commits) resolvable range wins. Threads that were never pushed — or whose
// candidate SHAs no longer resolve — keep the original baseRef diff.
func (s *Scheduler) narrowDiffToUnpushedBaseline(ctx context.Context, th store.Thread, diff workspace.DiffSummary) workspace.DiffSummary {
	var candidates []string
	seen := make(map[string]bool)
	add := func(raw string) {
		sha := strings.ToLower(strings.TrimSpace(raw))
		if isValidFullCommitSHA(sha) && !seen[sha] {
			seen[sha] = true
			candidates = append(candidates, sha)
		}
	}
	if s.store != nil {
		if head, err := s.store.LatestThreadGitPushHead(ctx, th.ID); err != nil {
			s.logPushWarn(th, "", "latest_push_head", err)
		} else {
			add(head)
		}
	}
	add(diff.UpstreamSHA)
	if len(candidates) == 0 {
		return diff
	}
	best := workspace.DiffSummary{}
	bestCommits := -1
	for _, base := range candidates {
		d, err := s.collectDiff(ctx, th.NodeID, th.WorkspacePath, base, 256*1024)
		if err != nil || strings.TrimSpace(d.BaseSHA) == "" {
			continue
		}
		if n := countDiffCommits(d.Commits); bestCommits < 0 || n < bestCommits {
			best, bestCommits = d, n
		}
	}
	if bestCommits < 0 {
		return diff
	}
	return best
}

func isUncertainPushError(err error, pushCancelled, execTimedOut bool) bool {
	if pushCancelled || execTimedOut {
		return true
	}
	if errors.Is(err, workspace.ErrPushOutcomeUnknown) ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var inFlight *node.InFlightDisconnectError
	return errors.As(err, &inFlight)
}

func (s *Scheduler) handleGitReportPush(ctx context.Context, th store.Thread, ch store.Channel, runID, reportText string) {
	s.handleGitReportPushWithCtx(ctx, th, ch, runID, reportText, false)
}

func (s *Scheduler) handleGitReportPushWithCtx(ctx context.Context, th store.Thread, ch store.Channel, runID, reportText string, registered bool) {
	if th.WorkspaceType != "worktree" || th.BranchName == "" || strings.TrimSpace(th.NodeID) == "" {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	diff, diffErr := s.collectDiff(ctx, th.NodeID, th.WorkspacePath, th.BaseRef, 256*1024)
	if diffErr != nil {
		s.logPushWarn(th, "", "collect_diff", diffErr)
	} else {
		diff = s.narrowDiffToUnpushedBaseline(ctx, th, diff)
	}
	headSHA := strings.ToLower(strings.TrimSpace(diff.HeadSHA))
	alreadyReported := false
	if headSHA != "" {
		if reported, err := s.store.HasThreadGitReportHead(ctx, th.ID, headSHA); err == nil {
			alreadyReported = reported
		} else {
			s.logPushWarn(th, headSHA, "report_dedup_check", err)
		}
	}

	var summaryParts []string
	if !alreadyReported {
		if diffErr == nil {
			if diff.Commits != "" && !agentTextCoversCommits(reportText, diff.Commits) {
				summaryParts = append(summaryParts, "**提交记录**：\n```\n"+formatGitReportCommits(diff.Commits)+"\n```")
			}
			if diff.Stat != "" {
				summaryParts = append(summaryParts, "**变更统计**：\n```\n"+formatGitReportStat(diff.Stat)+"\n```")
			}
			// Inline diff block only for small, clean changes (<= 35 lines & <= 1400 bytes)
			if !diff.Truncated && diff.LineCount > 0 && diff.LineCount <= 35 && len(diff.Patch) <= 1400 {
				summaryParts = append(summaryParts, "```diff\n"+strings.TrimSpace(diff.Patch)+"\n```")
			}
		}
		hasDiffContent := diffErr == nil && (strings.TrimSpace(diff.Commits) != "" || strings.TrimSpace(diff.Stat) != "" || diff.Dirty)
		if baseURL := s.getWebUIURL(); baseURL != "" && (hasDiffContent || diffErr != nil) {
			summaryParts = append(summaryParts, fmt.Sprintf("🔎 WebUI Diff 审阅：%s/#diff/%s", baseURL, th.ID))
		}
	}
	summaryHandled := len(summaryParts) == 0
	if len(summaryParts) > 0 {
		if m := s.getMessenger(); m != nil {
			err := m.SendSystemMessage(ctx, th, boundedGitReportSummary(summaryParts))
			if err != nil {
				s.logPushWarn(th, headSHA, "send_diff_summary", err)
			}
			summaryHandled = err == nil
		}
	}
	if headSHA != "" && !alreadyReported && summaryHandled {
		if err := s.store.MarkThreadGitReportHead(ctx, th.ID, headSHA); err != nil {
			s.logPushWarn(th, headSHA, "mark_report_head", err)
		}
	}

	if diffErr != nil {
		return
	}
	if diff.LocalSnapshot {
		return
	}
	if diff.Dirty {
		_ = s.sendPushNotice(ctx, th, headSHA, "dirty_workspace",
			fmt.Sprintf("提醒：工作区仍有未提交改动，已跳过推送：\n```\n%s\n```", diff.DirtyStatus))
		return
	}
	if strings.TrimSpace(ch.RepoURL) == "" {
		return
	}
	if strings.TrimSpace(diff.Commits) == "" {
		return
	}
	if !isValidFullCommitSHA(headSHA) {
		s.logPushWarn(th, headSHA, "invalid_head_sha", fmt.Errorf("expected full commit SHA, got %q", headSHA))
		_ = s.sendPushNotice(ctx, th, headSHA, "invalid_head_sha",
			fmt.Sprintf("已跳过分支 `%s` 推送：无法获取有效的目标提交哈希。", th.BranchName))
		return
	}
	if upstreamSHA := strings.ToLower(strings.TrimSpace(diff.UpstreamSHA)); upstreamSHA != "" && upstreamSHA == headSHA {
		return
	}
	if pushed, err := s.store.HasThreadGitPushHead(ctx, th.ID, headSHA); err != nil {
		s.logPushError(th, headSHA, "dedup_check", err)
		_ = s.sendPushNotice(ctx, th, headSHA, "dedup_error",
			fmt.Sprintf("已跳过分支 `%s` 推送：无法校验提交去重状态（%s）。", th.BranchName, sanitizePushDetail(err)))
		return
	} else if pushed {
		return
	}

	// Register a cancellable push context so !stop / reset / shutdown cancel
	// approval waits, progress notices, and the git push uniformly across
	// normal turns and DAG background auto-close. Background DAG pushes are
	// pre-registered before goroutine launch to avoid double counting or a
	// registration race window.
	pushCtx := ctx
	if !registered {
		var cancelPush context.CancelFunc
		pushCtx, cancelPush = context.WithCancel(ctx)
		s.mu.Lock()
		pushID, _ := s.registerPushCancelLocked(th.ID, cancelPush)
		s.mu.Unlock()
		defer func() {
			cancelPush()
			s.unregisterPushCancel(th.ID, pushID)
		}()
	}

	if pushCtx.Err() != nil {
		_ = s.sendPushNoticeDetached(th, headSHA, "cancelled_before_push",
			fmt.Sprintf("已取消推送分支 `%s`（目标提交 `%s`），尚未执行远端推送。", th.BranchName, shortCommitSHA(headSHA)))
		return
	}

	// Required automated verification must pass on the current workspace
	// version before any push — auto or approved — goes through.
	if s.workflow != nil {
		if passed, detail := s.workflow.RequiredGate(pushCtx, th, ch); !passed {
			if pushCtx.Err() != nil {
				_ = s.sendPushNoticeDetached(th, headSHA, "cancelled_before_push",
					fmt.Sprintf("已取消推送分支 `%s`（目标提交 `%s`），尚未执行远端推送。", th.BranchName, shortCommitSHA(headSHA)))
				return
			}
			_ = s.sendPushNotice(pushCtx, th, headSHA, "gate_blocked",
				fmt.Sprintf("已跳过分支 `%s` 推送：%s。验证完成后可由人类决定是否推送。", th.BranchName, sanitizePushText(detail)))
			return
		}
	}

	shouldPush := ch.AutoPushBranch
	waitedForApproval := false
	if !shouldPush && s.coord != nil {
		waitedForApproval = true
		timeout := time.Duration(s.store.GetSettingInt(pushCtx, "approval_timeout_min", 5)) * time.Minute
		desc := fmt.Sprintf("推送分支 `%s` 至远端仓库（目标提交 `%s`）", th.BranchName, shortCommitSHA(headSHA))
		// A new push request supersedes any outstanding retry button from an
		// earlier timed-out attempt as soon as approval is requested — long
		// before the (possibly denied or timed-out) approval resolves.
		s.clearPushRetry(th.ID)
		s.setPushApprovalWait(th.ID, true)
		ok, status, reqErr := s.coord.Request(pushCtx, runID, th.ID, desc, timeout)
		s.setPushApprovalWait(th.ID, false)
		if reqErr != nil {
			s.logPushWarn(th, headSHA, "approval_request", reqErr)
		}
		if !ok {
			statusText := formatApprovalStatus(status)
			if status == "" && pushCtx.Err() != nil {
				statusText = "已取消"
			}
			if status == "timeout" {
				s.sendPushTimeoutNotice(th, headSHA, runID,
					fmt.Sprintf("分支 `%s` 推送审批超时（目标提交 `%s`），未执行远端推送。可点击下方「重试推送」按钮重新发起推送。", th.BranchName, shortCommitSHA(headSHA)))
			} else {
				_ = s.sendPushNoticeDetached(th, headSHA, "approval_not_granted",
					fmt.Sprintf("分支 `%s` 未推送（目标提交 `%s`，审批状态：%s）。", th.BranchName, shortCommitSHA(headSHA), statusText))
			}
			return
		}
		shouldPush = true
	}
	if !shouldPush {
		return
	}

	if pushCtx.Err() != nil {
		_ = s.sendPushNoticeDetached(th, headSHA, "cancelled_before_push",
			fmt.Sprintf("已取消推送分支 `%s`（目标提交 `%s`），尚未执行远端推送。", th.BranchName, shortCommitSHA(headSHA)))
		return
	}

	// After manual approval wait, re-check dedup and required verification
	// so only a still-verified, non-duplicate approved target SHA proceeds.
	if waitedForApproval {
		if pushed, err := s.store.HasThreadGitPushHead(pushCtx, th.ID, headSHA); err != nil {
			if pushCtx.Err() != nil {
				_ = s.sendPushNoticeDetached(th, headSHA, "cancelled_before_push",
					fmt.Sprintf("已取消推送分支 `%s`（目标提交 `%s`），尚未执行远端推送。", th.BranchName, shortCommitSHA(headSHA)))
				return
			}
			s.logPushError(th, headSHA, "dedup_recheck", err)
			_ = s.sendPushNoticeDetached(th, headSHA, "dedup_error",
				fmt.Sprintf("已跳过分支 `%s` 推送：审批后无法校验提交去重状态（%s）。", th.BranchName, sanitizePushDetail(err)))
			return
		} else if pushed {
			return
		}
		if s.workflow != nil {
			if passed, detail := s.workflow.RequiredGate(pushCtx, th, ch); !passed {
				if pushCtx.Err() != nil {
					_ = s.sendPushNoticeDetached(th, headSHA, "cancelled_before_push",
						fmt.Sprintf("已取消推送分支 `%s`（目标提交 `%s`），尚未执行远端推送。", th.BranchName, shortCommitSHA(headSHA)))
					return
				}
				_ = s.sendPushNoticeDetached(th, headSHA, "gate_blocked_after_approval",
					fmt.Sprintf("已跳过分支 `%s` 推送（目标提交 `%s`）：审批后验证门禁未通过（%s）。", th.BranchName, shortCommitSHA(headSHA), sanitizePushText(detail)))
				return
			}
		}
	}

	if pushCtx.Err() != nil {
		_ = s.sendPushNoticeDetached(th, headSHA, "cancelled_before_push",
			fmt.Sprintf("已取消推送分支 `%s`（目标提交 `%s`），尚未执行远端推送。", th.BranchName, shortCommitSHA(headSHA)))
		return
	}

	// A new push reaching execution supersedes any outstanding retry button
	// from an earlier timed-out attempt: drop its record and remove the
	// button before announcing progress.
	s.clearPushRetry(th.ID)

	// Promptly notify that pushing is in progress. A non-cancellation
	// notification failure must never abort or alter the Git push.
	if err := s.sendPushNotice(pushCtx, th, headSHA, "progress",
		fmt.Sprintf("正在推送分支 `%s`（目标提交 `%s`）至远端…", th.BranchName, shortCommitSHA(headSHA))); err != nil && pushCtx.Err() != nil {
		_ = s.sendPushNoticeDetached(th, headSHA, "cancelled_before_push",
			fmt.Sprintf("已取消推送分支 `%s`（目标提交 `%s`），尚未执行远端推送。", th.BranchName, shortCommitSHA(headSHA)))
		return
	}

	if pushCtx.Err() != nil {
		_ = s.sendPushNoticeDetached(th, headSHA, "cancelled_before_push",
			fmt.Sprintf("已取消推送分支 `%s`（目标提交 `%s`），尚未执行远端推送。", th.BranchName, shortCommitSHA(headSHA)))
		return
	}

	policy := s.effectivePushPolicy()
	execCtx, cancelExec := context.WithTimeout(pushCtx, policy.execTimeout)
	pushRes, pushErr := s.pushBranchChecked(execCtx, th.NodeID, workspace.PushBranchRequest{
		WorkspacePath: th.WorkspacePath,
		BranchName:    th.BranchName,
		ExpectedSHA:   headSHA,
		TimeoutSec:    durationToTimeoutSec(policy.execTimeout, workspace.DefaultPushTimeoutSec),
	})
	execTimedOut := errors.Is(execCtx.Err(), context.DeadlineExceeded) && pushCtx.Err() == nil
	pushCancelled := pushCtx.Err() != nil
	cancelExec()

	// Case 1: Push reported success — confirm the actual remote target SHA in
	// a detached short-timeout context before recording dedup or reporting done.
	if pushErr == nil {
		if reportedSHA := strings.ToLower(strings.TrimSpace(pushRes.PushedSHA)); reportedSHA != "" && reportedSHA != headSHA {
			s.logPushError(th, headSHA, "pushed_sha_mismatch", fmt.Errorf("reported %s != expected %s", reportedSHA, headSHA))
			_ = s.sendPushNoticeDetached(th, headSHA, "unconfirmed_mismatch",
				fmt.Sprintf("分支 `%s` 推送结果未确认：返回提交 `%s` 与预期 `%s` 不一致。未写入推送去重记录，也不会自动重推。",
					th.BranchName, shortCommitSHA(reportedSHA), shortCommitSHA(headSHA)))
			return
		}
		verify := s.reconcileRemoteBranch(th, headSHA, policy, policy.reconcileMaxAttempts)
		if verify.state == remoteVerifyMatched {
			persistErr := s.markPushHead(th, headSHA, policy)
			s.clearPushRetry(th.ID)
			msg := s.buildPushConfirmedMessage(th, ch, headSHA, pushRes, nil, persistErr)
			_ = s.sendPushNoticeDetached(th, headSHA, "confirmed", msg)
			return
		}
		var msg string
		switch verify.state {
		case remoteVerifyMismatch:
			msg = fmt.Sprintf("分支 `%s` 的推送命令已返回成功，但远端实际提交为 `%s`（预期 `%s`）。未写入推送去重记录，也不会自动重推，请人工核实远端状态。",
				th.BranchName, shortCommitSHA(verify.remoteSHA), shortCommitSHA(headSHA))
		case remoteVerifyAbsent:
			msg = fmt.Sprintf("分支 `%s` 的推送命令已返回成功，但远端暂未查询到该分支（预期提交 `%s`）。未写入推送去重记录，也不会自动重推，请人工核实远端状态。",
				th.BranchName, shortCommitSHA(headSHA))
		default:
			msg = fmt.Sprintf("分支 `%s` 的推送命令已返回成功，但远端核实未能确认目标提交 `%s`（%s）。未写入推送去重记录，也不会自动重推，请人工核实远端状态。",
				th.BranchName, shortCommitSHA(headSHA), sanitizePushDetail(verify.err))
		}
		_ = s.sendPushNoticeDetached(th, headSHA, "post_push_unconfirmed", msg)
		return
	}

	s.logPushWarn(th, headSHA, "push_checked", pushErr)

	// Case 2: Definite pre-push rejection (git push was never executed).
	if isDefinitePrePushRejection(pushErr) {
		var msg string
		switch {
		case errors.Is(pushErr, workspace.ErrPushCommitMismatch):
			msg = fmt.Sprintf("已拒绝推送分支 `%s`：本地分支与已批准目标提交 `%s` 不一致（%s），未执行远端推送。",
				th.BranchName, shortCommitSHA(headSHA), sanitizePushDetail(pushErr))
		case errors.Is(pushErr, workspace.ErrLocalSnapshotPushDisabled):
			msg = fmt.Sprintf("已跳过推送分支 `%s`：受管本地快照工作区禁止推送至远端。", th.BranchName)
		case errors.Is(pushErr, workspace.ErrInvalidPushBranch):
			msg = fmt.Sprintf("已拒绝推送分支 `%s`：分支名不合法（%s）。", th.BranchName, sanitizePushDetail(pushErr))
		case errors.Is(pushErr, node.ErrPushTransportUnsupported):
			msg = fmt.Sprintf("已拒绝推送分支 `%s`：当前执行节点不支持安全推送，请升级工作节点后重试。", th.BranchName)
		}
		_ = s.sendPushNoticeDetached(th, headSHA, "pre_push_rejected", msg)
		return
	}

	// Case 3: Uncertain push outcome (cancel, timeout, disconnect, abnormal
	// termination). Never auto-retry; perform bounded read-only reconciliation.
	if isUncertainPushError(pushErr, pushCancelled, execTimedOut) {
		cause := fmt.Sprintf("推送过程被中断（%s）", sanitizePushDetail(pushErr))
		if pushCancelled {
			cause = "推送过程被取消"
		} else if execTimedOut {
			cause = fmt.Sprintf("推送执行超时（%s）", policy.execTimeout.Round(time.Millisecond))
		}
		verify := s.reconcileRemoteBranch(th, headSHA, policy, policy.reconcileMaxAttempts)
		if verify.state == remoteVerifyMatched {
			persistErr := s.markPushHead(th, headSHA, policy)
			s.clearPushRetry(th.ID)
			msg := s.buildPushConfirmedMessage(th, ch, headSHA, pushRes, errors.New(cause), persistErr)
			_ = s.sendPushNoticeDetached(th, headSHA, "reconciled_confirmed", msg)
			return
		}
		if execTimedOut {
			// Push execution timed out and the remote could not confirm the
			// target: offer a manual retry button instead of a dead-end notice.
			s.sendPushTimeoutNotice(th, headSHA, runID,
				s.buildUncertainPushMessage(th, headSHA, cause, verify)+"可点击下方「重试推送」按钮重新发起推送。")
			return
		}
		msg := s.buildUncertainPushMessage(th, headSHA, cause, verify)
		_ = s.sendPushNoticeDetached(th, headSHA, "reconciled_unconfirmed", msg)
		return
	}

	// Case 4: Pre-push origin push URL resolution failure (never invoked push).
	if errors.Is(pushErr, workspace.ErrRemoteQueryFailed) {
		_ = s.sendPushNoticeDetached(th, headSHA, "origin_target_error",
			fmt.Sprintf("推送分支 `%s` 失败（目标提交 `%s`）：%s。未写入推送去重记录，也不会自动重推。",
				th.BranchName, shortCommitSHA(headSHA), sanitizePushDetail(pushErr)))
		return
	}

	// Case 5: Non-zero git push error (e.g. explicit rejection, hook decline,
	// auth failure, or transport exit error). Verify actual remote state once
	// in a detached short-timeout context in case the commit actually landed.
	verify := s.reconcileRemoteBranch(th, headSHA, policy, 1)
	if verify.state == remoteVerifyMatched {
		persistErr := s.markPushHead(th, headSHA, policy)
		s.clearPushRetry(th.ID)
		msg := s.buildPushConfirmedMessage(th, ch, headSHA, pushRes, pushErr, persistErr)
		_ = s.sendPushNoticeDetached(th, headSHA, "error_but_remote_confirmed", msg)
		return
	}
	var msg string
	if verify.state == remoteVerifyUnknown && verify.err != nil {
		msg = fmt.Sprintf("推送分支 `%s` 失败（目标提交 `%s`）：%s；且远端核实未完成（%s）。未写入推送去重记录，也不会自动重推。",
			th.BranchName, shortCommitSHA(headSHA), sanitizePushDetail(pushErr), sanitizePushDetail(verify.err))
	} else {
		msg = fmt.Sprintf("推送分支 `%s` 失败（目标提交 `%s`）：%s。未写入推送去重记录，也不会自动重推。",
			th.BranchName, shortCommitSHA(headSHA), sanitizePushDetail(pushErr))
	}
	_ = s.sendPushNoticeDetached(th, headSHA, "failed", msg)
}
