package scheduler

import (
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"cordloom/internal/dag"
	"cordloom/internal/logging"
	"cordloom/internal/store"
)

const (
	dagProgressGraphIDMaxRunes = 24
	dagProgressTaskIDMaxRunes  = 24
	dagProgressAgentMaxRunes   = 20
	dagProgressGoalMaxRunes    = 36
	dagProgressToolMaxRunes    = 20
	dagProgressPhaseMaxRunes   = 20
)

var (
	dagMentionRe    = regexp.MustCompile(`(?i)@(everyone|here)`)
	dagBasicAuthRe  = regexp.MustCompile(`(://)[^/\s:@]+:[^/\s@]+@`)
	dagPEMBlockRe   = regexp.MustCompile(`-----BEGIN [A-Z0-9 ]+-----`)
	dagExtraCredRe  = regexp.MustCompile(`(?i)\b(cookie|set-cookie|session[-_]?id|private[-_]?key|access[-_]?key)\s*[:=]\s*["']?[^\s"',;&]{4,}`)
	dagToolDelimSet = " \t\r\n{[(:=\"'?;|&$,<>`"
)

// dagTaskActivity captures the latest sanitized runtime activity of a DAG task
// for Discord progress board rendering. Maps passed to renderDagProgress are
// keyed by task ID.
type dagTaskActivity struct {
	Kind      string
	Label     string
	AgentName string
	UpdatedAt time.Time
}

type dagCountBucket uint8

const (
	dagBucketDone dagCountBucket = iota
	dagBucketRunning
	dagBucketReview
	dagBucketApproval
	dagBucketRework
	dagBucketQueued
	dagBucketWaiting
	dagBucketFailed
	dagBucketSkipped
	dagBucketCancelled
	dagBucketUnknown
)

type dagTaskView struct {
	index            int
	id               string
	agent            string
	goal             string
	icon             string
	label            string
	elapsed          string
	stalled          string
	priority         int
	bucket           dagCountBucket
	integrationIssue bool
	toolFailed       bool
}

type dagProgressCounts struct {
	total            int
	done             int
	running          int
	review           int
	approval         int
	rework           int
	queued           int
	waiting          int
	failed           int
	skipped          int
	cancelled        int
	unknown          int
	integrationIssue int
}

func (c *dagProgressCounts) add(v dagTaskView) {
	c.total++
	switch v.bucket {
	case dagBucketDone:
		c.done++
	case dagBucketRunning:
		c.running++
	case dagBucketReview:
		c.review++
	case dagBucketApproval:
		c.approval++
	case dagBucketRework:
		c.rework++
	case dagBucketQueued:
		c.queued++
	case dagBucketWaiting:
		c.waiting++
	case dagBucketFailed:
		c.failed++
	case dagBucketSkipped:
		c.skipped++
	case dagBucketCancelled:
		c.cancelled++
	case dagBucketUnknown:
		c.unknown++
	}
	if v.integrationIssue {
		c.integrationIssue++
	}
}

// renderDagProgress renders a bounded, Discord-safe DAG progress board within
// progressMaxRunes. When the board exceeds the limit, anomalous and active
// tasks are kept first and the number of omitted tasks is appended.
func renderDagProgress(g store.TaskGraph, tasks []store.DagTask, activity map[string]dagTaskActivity, phase string, now time.Time) string {
	statusByID := make(map[string]string, len(tasks))
	for _, t := range tasks {
		statusByID[t.ID] = strings.ToLower(strings.TrimSpace(t.Status))
	}

	views := make([]dagTaskView, 0, len(tasks))
	var counts dagProgressCounts
	for i, t := range tasks {
		var act dagTaskActivity
		if activity != nil {
			act = activity[t.ID]
		}
		v := buildDagTaskView(i, t, act, statusByID, now)
		counts.add(v)
		views = append(views, v)
	}

	sort.SliceStable(views, func(i, j int) bool {
		if views[i].priority != views[j].priority {
			return views[i].priority < views[j].priority
		}
		return views[i].index < views[j].index
	})

	header := buildDagProgressHeader(g, counts, phase, now)
	if len(views) == 0 {
		return clampRunes(header+"\n（暂无任务）", progressMaxRunes)
	}

	var b strings.Builder
	b.WriteString(header)
	usedRunes := len([]rune(header))

	shown := 0
	maxFooterRunes := len([]rune(dagOmittedFooter(len(views))))
	for i, v := range views {
		line := "\n" + formatDagTaskLine(v)
		lineRunes := len([]rune(line))
		footerReserve := 0
		if i+1 < len(views) {
			footerReserve = maxFooterRunes
		}
		if usedRunes+lineRunes+footerReserve > progressMaxRunes {
			break
		}
		b.WriteString(line)
		usedRunes += lineRunes
		shown++
	}

	if omitted := len(views) - shown; omitted > 0 {
		b.WriteString(dagOmittedFooter(omitted))
	}
	return clampRunes(b.String(), progressMaxRunes)
}

func buildDagProgressHeader(g store.TaskGraph, counts dagProgressCounts, phase string, now time.Time) string {
	var top []string
	graphID := sanitizeDagText(g.ID, dagProgressGraphIDMaxRunes)
	if graphID != "" {
		top = append(top, "📋 任务图进度 `"+graphID+"`")
	} else {
		top = append(top, "📋 任务图进度")
	}
	top = append(top, resolveDagPhaseLabel(g.Status, phase))
	top = append(top, fmt.Sprintf("%d/%d", counts.done, counts.total))
	if elapsed := formatGraphElapsed(g, now); elapsed != "" {
		top = append(top, "耗时 "+elapsed)
	}

	var stats []string
	addStat := func(name string, n int) {
		if n > 0 {
			stats = append(stats, fmt.Sprintf("%s %d", name, n))
		}
	}
	addStat("未知", counts.unknown)
	addStat("审批", counts.approval)
	addStat("失败", counts.failed)
	addStat("审查", counts.review)
	addStat("返工", counts.rework)
	addStat("运行", counts.running)
	addStat("排队", counts.queued)
	addStat("等待", counts.waiting)
	addStat("取消", counts.cancelled)
	addStat("跳过", counts.skipped)
	addStat("完成", counts.done)
	addStat("集成异常", counts.integrationIssue)

	if len(stats) == 0 {
		return strings.Join(top, " · ")
	}
	return strings.Join(top, " · ") + "\n" + strings.Join(stats, " · ")
}

func buildDagTaskView(index int, t store.DagTask, act dagTaskActivity, statusByID map[string]string, now time.Time) dagTaskView {
	status := strings.ToLower(strings.TrimSpace(t.Status))
	actKind := strings.ToLower(strings.TrimSpace(act.Kind))
	isRework := t.RetryCount > 0 || actKind == "rework"

	agent := strings.TrimSpace(act.AgentName)
	if agent == "" {
		agent = strings.TrimSpace(t.AgentName)
	}
	if agent == "" {
		agent = strings.TrimSpace(t.AgentID)
	}
	agent = sanitizeDagText(agent, dagProgressAgentMaxRunes)
	if agent == "" {
		agent = "未分配"
	}

	id := sanitizeDagText(t.ID, dagProgressTaskIDMaxRunes)
	if id == "" {
		id = "?"
	}

	v := dagTaskView{
		index:   index,
		id:      id,
		agent:   agent,
		goal:    sanitizeDagText(t.Goal, dagProgressGoalMaxRunes),
		elapsed: formatTaskElapsed(t, now),
	}

	reworkTag := ""
	if t.RetryCount > 0 {
		reworkTag = fmt.Sprintf("返工#%d", t.RetryCount)
	} else if actKind == "rework" {
		reworkTag = "返工"
	}

	isApprovalAct := actKind == "waiting" || actKind == "approval" || actKind == "waiting_approval"

	switch dag.Status(status) {
	case dag.StatusOutcomeUnknown:
		v.icon, v.label = "❓", "未知结果"
		v.priority = 10
		v.bucket = dagBucketUnknown
	case dag.StatusAwaitingHuman:
		v.icon, v.label = "⏸️", "待审批"
		v.priority = 20
		v.bucket = dagBucketApproval
	case dag.StatusFailed:
		v.icon, v.label = "❌", "失败"
		if reworkTag != "" {
			v.label += "（" + reworkTag + "）"
		}
		v.priority = 30
		v.bucket = dagBucketFailed
	case dag.StatusInterrupted:
		v.icon, v.label = "⚠️", "已中断"
		v.priority = 30
		v.bucket = dagBucketFailed
	case dag.StatusCancelled:
		v.icon, v.label = "🚫", "已取消"
		v.priority = 90
		v.bucket = dagBucketCancelled
	case dag.StatusSkipped:
		v.icon, v.label = "⏭️", "已跳过"
		v.priority = 92
		v.bucket = dagBucketSkipped
	case dag.StatusSucceeded:
		v.icon, v.label = "✅", "完成"
		v.priority = 100
		v.bucket = dagBucketDone
		if reworkTag != "" {
			v.label += "（" + reworkTag + "）"
		}
		if issueIcon, issueLabel, isIssue := describeIntegrationStatus(t.IntegrationStatus); issueLabel != "" {
			if isIssue {
				v.icon, v.label = issueIcon, issueLabel
				v.priority = 32
				v.integrationIssue = true
			} else {
				v.label += "·" + issueLabel
			}
		}
	case dag.StatusInReview:
		v.bucket = dagBucketReview
		v.priority = 40
		switch {
		case isApprovalAct:
			v.icon, v.label = "⏸️", "审查待审批"
			v.priority = 20
			v.bucket = dagBucketApproval
		case actKind == "tool":
			icon, label, failed := formatToolActivity(act.Label, "审查·")
			v.icon, v.label, v.toolFailed = icon, label, failed
			if failed {
				v.priority = 31
			}
		default:
			v.icon, v.label = "🔍", "审查中"
		}
		if reworkTag != "" {
			v.label += "（" + reworkTag + "）"
		}
		v.stalled = checkDagStall(act.UpdatedAt, now, isApprovalAct)
	case dag.StatusRunning:
		if isApprovalAct {
			v.icon, v.label = "⏸️", "待审批"
			v.priority = 20
			v.bucket = dagBucketApproval
			break
		}
		if isRework {
			v.bucket = dagBucketRework
			v.priority = 45
		} else {
			v.bucket = dagBucketRunning
			v.priority = 55
		}
		prefix := ""
		if reworkTag != "" {
			prefix = reworkTag + "·"
		}
		switch actKind {
		case "tool":
			icon, label, failed := formatToolActivity(act.Label, prefix)
			v.icon, v.label, v.toolFailed = icon, label, failed
			if failed {
				v.priority = 31
			} else if !isRework {
				v.priority = 50
			}
		case "plan":
			v.icon, v.label = "📋", prefix+"制定计划"
		case "text":
			v.icon, v.label = "✍️", prefix+"输出中"
		case "review":
			v.icon, v.label = "🔍", prefix+"审查中"
		case "integrating", "integration":
			v.icon, v.label = "🔀", prefix+"集成中"
		case "verifying", "verify":
			v.icon, v.label = "🧪", prefix+"验证中"
		case "rework":
			v.icon, v.label = "🔁", reworkTag+"运行中"
		default:
			if isRework {
				v.icon, v.label = "🔁", reworkTag+"运行中"
			} else {
				v.icon, v.label = "▶️", "运行中"
			}
		}
		v.stalled = checkDagStall(act.UpdatedAt, now, false)
	case dag.StatusAssigned, dag.StatusReady:
		if isApprovalAct {
			v.icon, v.label = "⏸️", "待审批"
			v.priority = 20
			v.bucket = dagBucketApproval
		} else if isRework {
			v.icon, v.label = "🔁", reworkTag+"排队"
			v.priority = 60
			v.bucket = dagBucketRework
		} else {
			v.icon, v.label = "🕒", "排队"
			v.priority = 70
			v.bucket = dagBucketQueued
		}
	case dag.StatusPending:
		if isApprovalAct {
			v.icon, v.label = "⏸️", "待审批"
			v.priority = 20
			v.bucket = dagBucketApproval
		} else if isRework {
			v.icon, v.label = "🔁", reworkTag+"等待"
			v.priority = 60
			v.bucket = dagBucketRework
		} else {
			v.icon = "⏳"
			v.priority = 80
			v.bucket = dagBucketWaiting
			if unmet := countUnmetDeps(t.Deps, statusByID); unmet > 0 {
				v.label = fmt.Sprintf("依赖等待(%d)", unmet)
			} else {
				v.label = "依赖等待"
			}
		}
	default:
		if isApprovalAct {
			v.icon, v.label = "⏸️", "待审批"
			v.priority = 20
			v.bucket = dagBucketApproval
		} else {
			v.icon, v.label = "⚠️", "未知状态"
			v.priority = 35
			v.bucket = dagBucketUnknown
		}
	}

	if v.stalled != "" && v.priority > 35 {
		v.priority = 35
	}
	return v
}

func formatDagTaskLine(v dagTaskView) string {
	parts := []string{
		fmt.Sprintf("- %s [%s] %s", v.icon, v.id, v.label),
		v.agent,
	}
	if v.goal != "" {
		parts = append(parts, v.goal)
	}
	if v.elapsed != "" {
		parts = append(parts, v.elapsed)
	}
	if v.stalled != "" {
		parts = append(parts, v.stalled)
	}
	return strings.Join(parts, " · ")
}

func formatToolActivity(rawLabel, prefix string) (icon, label string, failed bool) {
	base, status := splitToolStatus(rawLabel)
	name := sanitizeDagToolName(base)
	switch status {
	case "failed", "error", "cancelled", "canceled":
		icon = "⚠️"
		label = prefix + "工具失败"
		failed = true
	default:
		icon = "🔧"
		label = prefix + "工具"
	}
	if name != "" {
		label += " `" + name + "`"
	}
	return icon, label, failed
}

func describeIntegrationStatus(status string) (icon, label string, isIssue bool) {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "integrated":
		return "✅", "已集成", false
	case "not_integrated":
		return "⚠️", "未集成", false
	case "conflict":
		return "⚠️", "集成冲突", true
	case "verify_failed":
		return "⚠️", "验证失败", true
	case "failed":
		return "⚠️", "集成失败", true
	case "blocked_parent":
		return "⚠️", "父区阻塞", true
	case "manual_required":
		return "⚠️", "待人工集成", true
	case "unsupported":
		return "⚠️", "不支持集成", true
	default:
		return "", "", false
	}
}

func resolveDagPhaseLabel(graphStatus, phase string) string {
	p := strings.ToLower(strings.TrimSpace(phase))
	switch p {
	case "":
		switch strings.ToLower(strings.TrimSpace(graphStatus)) {
		case "done":
			return "已完成"
		case "failed":
			return "已失败"
		case "cancelled", "canceled":
			return "已取消"
		default:
			return "执行中"
		}
	case "planning", "dispatching", "preparing":
		return "派发中"
	case "running", "executing", "active":
		return "执行中"
	case "review", "reviewing", "in_review":
		return "审查中"
	case "rework", "reworking":
		return "返工中"
	case "waiting", "approval", "waiting_approval", "awaiting_human":
		return "等待审批"
	case "paused":
		return "已暂停"
	case "integrating", "integration", "merging":
		return "集成中"
	case "verifying", "verify", "integration_verify", "integration_verifying", "testing":
		return "集成验证中"
	case "integration_failed", "verify_failed", "conflict":
		return "集成验证失败"
	case "done", "completed", "succeeded":
		return "已完成"
	case "failed":
		return "已失败"
	case "cancelled", "canceled":
		return "已取消"
	case "outcome_unknown", "unknown":
		return "结果未知"
	default:
		return sanitizeDagText(phase, dagProgressPhaseMaxRunes)
	}
}

func countUnmetDeps(depsJSON string, statusByID map[string]string) int {
	raw := strings.TrimSpace(depsJSON)
	if raw == "" || raw == "[]" {
		return 0
	}
	var deps []string
	if err := json.Unmarshal([]byte(raw), &deps); err != nil {
		return 0
	}
	unmet := 0
	for _, dep := range deps {
		if statusByID[strings.TrimSpace(dep)] != string(dag.StatusSucceeded) {
			unmet++
		}
	}
	return unmet
}

func checkDagStall(updatedAt, now time.Time, waitingApproval bool) string {
	if waitingApproval || updatedAt.IsZero() || now.IsZero() {
		return ""
	}
	idle := now.Sub(updatedAt)
	if idle < progressStallThreshold {
		return ""
	}
	return "静默" + formatDagDuration(idle)
}

func formatGraphElapsed(g store.TaskGraph, now time.Time) string {
	if g.CreatedAt <= 0 {
		return ""
	}
	start := time.Unix(g.CreatedAt, 0)
	end := now
	switch strings.ToLower(strings.TrimSpace(g.Status)) {
	case "done", "failed", "cancelled", "canceled":
		if g.UpdatedAt >= g.CreatedAt {
			end = time.Unix(g.UpdatedAt, 0)
		}
	}
	if end.IsZero() {
		return ""
	}
	return formatDagDuration(end.Sub(start))
}

func formatTaskElapsed(t store.DagTask, now time.Time) string {
	if t.StartedAt <= 0 {
		return ""
	}
	start := time.Unix(t.StartedAt, 0)
	var end time.Time
	if t.FinishedAt >= t.StartedAt && t.FinishedAt > 0 {
		end = time.Unix(t.FinishedAt, 0)
	} else {
		end = now
	}
	if end.IsZero() {
		return ""
	}
	return formatDagDuration(end.Sub(start))
}

func formatDagDuration(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	totalSec := int64(d.Round(time.Second) / time.Second)
	if totalSec < 0 {
		totalSec = 0
	}
	if totalSec < 60 {
		return fmt.Sprintf("%ds", totalSec)
	}
	if totalSec < 3600 {
		m := totalSec / 60
		s := totalSec % 60
		if s == 0 {
			return fmt.Sprintf("%dm", m)
		}
		return fmt.Sprintf("%dm%02ds", m, s)
	}
	h := totalSec / 3600
	m := (totalSec % 3600) / 60
	return fmt.Sprintf("%dh%02dm", h, m)
}

func sanitizeDagToolName(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	// Inspect the first whitespace-delimited token before cutting on ':' so
	// URLs like https://example.com?token=abc are rejected instead of turning
	// into "https".
	first := s
	if idx := strings.IndexAny(first, " \t\r\n"); idx >= 0 {
		first = first[:idx]
	}
	if strings.Contains(first, "://") {
		return ""
	}
	// Drop everything starting at the first argument/control delimiter so raw
	// tool arguments, JSON blobs, flags, URLs, and multiline payloads never
	// enter the Discord progress board.
	if idx := strings.IndexAny(first, dagToolDelimSet); idx >= 0 {
		s = first[:idx]
	} else {
		s = first
	}
	s = strings.TrimSpace(s)
	if s == "" || strings.HasPrefix(s, "@") || strings.HasPrefix(s, "-") || strings.Contains(s, "://") {
		return ""
	}
	// Strip file path prefixes if a raw path slipped through as the token.
	if strings.ContainsAny(s, `/\`) {
		return ""
	}
	s = sanitizeDagText(s, dagProgressToolMaxRunes)
	if s == "" || s == "***" || strings.Contains(s, "***") {
		return ""
	}
	return s
}

func sanitizeDagText(raw string, maxRunes int) string {
	if raw == "" {
		return ""
	}
	s := logging.Redact(raw)
	s = dagPEMBlockRe.ReplaceAllString(s, "***")
	s = dagBasicAuthRe.ReplaceAllString(s, "${1}***@")
	s = dagExtraCredRe.ReplaceAllString(s, "${1}=***")

	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		switch {
		case r == '\r' || r == '\n' || r == '\t':
			b.WriteByte(' ')
		case r < 0x20 || r == 0x7f:
			// drop ASCII control characters
		case r == '`':
			b.WriteByte('\'')
		default:
			b.WriteRune(r)
		}
	}
	s = strings.Join(strings.Fields(b.String()), " ")
	s = strings.ReplaceAll(s, "](", "] (")
	s = neutralizeDiscordMentions(s)
	return clampRunes(s, maxRunes)
}

func neutralizeDiscordMentions(s string) string {
	s = dagMentionRe.ReplaceAllString(s, "@\u200b$1")
	s = strings.ReplaceAll(s, "<@", "<\u200b@")
	s = strings.ReplaceAll(s, "<#", "<\u200b#")
	return s
}

func dagOmittedFooter(omitted int) string {
	return fmt.Sprintf("\n… 另有 %d 个任务未显示", omitted)
}

func clampRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	r := []rune(s)
	if len(r) <= maxRunes {
		return s
	}
	if maxRunes == 1 {
		return "…"
	}
	return string(r[:maxRunes-1]) + "…"
}
