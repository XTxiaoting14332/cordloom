package scheduler

import (
	"context"
	"fmt"
	"path"
	"strings"
	"time"
	"unicode/utf8"

	"cordloom/internal/logging"
	"cordloom/internal/node"
	"cordloom/internal/store"
)

const (
	// dagReviewDiffMaxBytes bounds the inline unified diff injected into a
	// DAG per-card review prompt so reviewers stay focused without flooding
	// the context window (and well under RunCommand's 64 KiB tail buffer).
	dagReviewDiffMaxBytes = 24 * 1024
	// dagReviewMaxFileList bounds how many changed file lines are listed in
	// each section (source vs omitted artifacts).
	dagReviewMaxFileList = 60
	// dagReviewMaxVerifyRuns bounds how many matching workflow verification
	// results are summarized in a review prompt.
	dagReviewMaxVerifyRuns = 10
	// dagReviewVerifyTailRunes bounds output tail shown for a failed verify run.
	dagReviewVerifyTailRunes = 300
	// dagReviewVerifyNoticeReportRunes bounds the summary report from background
	// per-card verification included in prompts and combined task results.
	dagReviewVerifyNoticeReportRunes = 800
	// dagReviewContextTimeout bounds the git/workflow lookups performed when
	// building review context so a slow node never stalls the review turn.
	dagReviewContextTimeout = 15 * time.Second
	// dagReviewMaxNumstatWarn flags when RunCommand's 64 KiB tail buffer may
	// have trimmed the start of a huge numstat output.
	dagReviewMaxNumstatWarn = 60 * 1024
)

type numstatEntry struct {
	Added   string
	Deleted string
	Path    string
}

func (n numstatEntry) isBinary() bool {
	return n.Added == "-" && n.Deleted == "-"
}

type reviewDiffContext struct {
	Isolated      bool
	BaseSHA       string
	ResultSHA     string
	WriteDepNotes []string
	SourceFiles   []numstatEntry
	ArtifactFiles []numstatEntry
	NumstatCut    bool
	Patch         string
	PatchCut      bool
	PatchFailed   bool
	IncludeArt    bool
	Warn          string
	DiffCmd       string
}

// dagReviewVerifyNotice describes the isolated background verification tasks
// launched alongside a per-card review turn for the same ResultSHA.
type dagReviewVerifyNotice struct {
	Tasks     []store.VerifyTask
	ResultSHA string
	Version   string
	Snapshot  func() (state string, report string)
}

func enabledVerifyTasks(tasks []store.VerifyTask) []store.VerifyTask {
	var out []store.VerifyTask
	for _, t := range tasks {
		if t.Enabled {
			out = append(out, t)
		}
	}
	return out
}

func isVerifyInfraFailure(report string) bool {
	if !strings.Contains(report, "必需验证未通过：") {
		return true
	}
	for _, marker := range []string{"(记录失败)", "(状态记录失败)", "(结果记录失败)"} {
		if strings.Contains(report, marker) {
			return true
		}
	}
	return false
}

// buildTaskReviewPrompt assembles a verifiable, card-scoped prompt for DAG
// per-task review: goal, isolated commit baseline, source-only diff (omitting
// large build artifacts unless requested by the goal), head+tail bounded
// executor report, and exact-version verification results when present.
func (e *dagEngine) buildTaskReviewPrompt(
	ctx context.Context,
	th store.Thread,
	t store.DagTask,
	writeResult, wsPath, taskNode string,
	reservedTurns, budget int,
) string {
	return e.buildTaskReviewPromptWithVerify(ctx, th, t, writeResult, wsPath, taskNode, reservedTurns, budget, nil)
}

func (e *dagEngine) buildTaskReviewPromptWithVerify(
	ctx context.Context,
	th store.Thread,
	t store.DagTask,
	writeResult, wsPath, taskNode string,
	reservedTurns, budget int,
	verifyNotice *dagReviewVerifyNotice,
) string {
	var b strings.Builder
	fmt.Fprintf(&b, "你正在对任务板卡片「%s」进行单卡审查（第 %d/%d 次提交）。\n\n",
		t.ID, t.RetryCount+1, t.MaxRetries+1)
	fmt.Fprintf(&b, "原始任务目标：\n%s\n\n", strings.TrimSpace(t.Goal))

	rcCtx, cancel := context.WithTimeout(ctx, dagReviewContextTimeout)
	defer cancel()
	sctx := context.Background()

	exec, execErr := e.sched.nodeExecutorFor(taskNode)
	var diffCtx *reviewDiffContext
	if execErr == nil {
		diffCtx = e.collectTaskReviewDiff(rcCtx, sctx, exec, t, wsPath)
	}
	renderReviewDiffSection(&b, t, diffCtx)

	if trimmed := strings.TrimSpace(writeResult); trimmed != "" {
		fmt.Fprintf(&b, "执行者（%s）汇报：\n%s\n\n", t.AgentName, boundHeadAndTail(trimmed, dagTaskMemoryRunes))
	}

	hasBGVerify := verifyNotice != nil && len(verifyNotice.Tasks) > 0
	if hasBGVerify {
		renderBackgroundVerifySection(&b, sctx, e.sched.store, th.ID, verifyNotice)
	} else if execErr == nil && strings.TrimSpace(wsPath) != "" && e.sched.store != nil {
		renderMatchingVerifyRuns(&b, rcCtx, sctx, e.sched.store, exec, th.ID, wsPath)
	}

	if diffCtx == nil || !diffCtx.Isolated {
		if cs := strings.TrimSpace(t.ChangeSummary); cs != "" {
			fmt.Fprintf(&b, "工作区变更摘要（参考）：\n%s\n\n", boundRunes(cs, dagTaskMemoryRunes))
		}
	}

	if budget > 0 {
		fmt.Fprintf(&b, "[系统: 本线程已用 %d/%d 步]\n", reservedTurns, budget)
	}
	b.WriteString("审查要求：\n")
	b.WriteString("- 必须基于本卡全部实际改动核对实现是否正确、边界是否完整、是否无明显遗漏；不得仅凭执行者摘要判定通过。\n")
	if hasBGVerify {
		b.WriteString("- 后台自动验证正在或已针对当前提交版本执行；若存在匹配当前版本的自动验证证据，请直接复用，不要无理由重复运行相同检查，但仍须保留对本卡全部实际 Diff 的完整审查责任。\n")
	}
	b.WriteString("- 若上面 Diff 被截断或省略了构建产物，请按需使用提供的 git diff 命令补看具体文件。\n")
	b.WriteString("- 若通过审查，直接输出简短审查结论；若需要返工修改，请在回复首行写 TASK_FAILED: <具体返工意见>。")
	return b.String()
}

func (e *dagEngine) collectTaskReviewDiff(
	ctx context.Context,
	sctx context.Context,
	exec node.Executor,
	t store.DagTask,
	wsPath string,
) *reviewDiffContext {
	resultSHA := strings.TrimSpace(t.ResultSHA)
	if resultSHA == "" || !isValidGitSHA(resultSHA) {
		return &reviewDiffContext{
			Warn: "未记录独立的任务提交 SHA（可能是共享工作区或非 Git 工作区），无法自动生成严格隔离的单卡 Diff。",
		}
	}
	if strings.TrimSpace(wsPath) == "" {
		return &reviewDiffContext{
			ResultSHA: resultSHA,
			Warn:      "当前没有可用的审查工作区路径，无法自动提取本卡 Diff。",
		}
	}

	graph, tasks, err := e.sched.store.GetTaskGraphWithTasks(sctx, e.graphID)
	if err != nil {
		return &reviewDiffContext{
			ResultSHA: resultSHA,
			Warn:      "无法读取任务图信息以确定本卡写入依赖基线，已跳过自动 Diff。",
		}
	}
	graphBase := strings.TrimSpace(graph.BaseSHA)
	if graphBase == "" {
		graphBase = strings.TrimSpace(e.ensureBaseSHA())
	}

	writeDeps := collectReachableWriteDeps(t, tasks, graphBase)
	depNotes := make([]string, 0, len(writeDeps))
	for _, d := range writeDeps {
		depNotes = append(depNotes, fmt.Sprintf("%s (%s)", d.ID, shortSHA(d.ResultSHA)))
	}

	diffBase, isolated, warn := resolveReviewDiffBase(ctx, exec, wsPath, graphBase, resultSHA, writeDeps)
	rc := &reviewDiffContext{
		Isolated:      isolated,
		BaseSHA:       diffBase,
		ResultSHA:     resultSHA,
		WriteDepNotes: depNotes,
		IncludeArt:    goalMentionsBuildArtifacts(t.Goal),
		Warn:          warn,
	}
	if !isolated {
		return rc
	}
	rc.DiffCmd = fmt.Sprintf("git diff %s..%s", shortSHA(diffBase), shortSHA(resultSHA))
	if diffBase == resultSHA {
		return rc
	}

	numstatCmd := fmt.Sprintf("git -c core.quotepath=false diff --numstat --no-renames %s %s --", diffBase, resultSHA)
	nsRes, nsErr := exec.RunCommand(ctx, wsPath, numstatCmd, 10)
	if nsErr != nil || nsRes.TimedOut || nsRes.ExitCode != 0 {
		rc.Isolated = false
		rc.Warn = "自动获取本卡变更文件列表失败，请直接在当前工作区核对提交基线。"
		return rc
	}
	if len(nsRes.OutputTail) >= dagReviewMaxNumstatWarn {
		rc.NumstatCut = true
	}

	entries := parseNumstat(nsRes.OutputTail)
	for _, ent := range entries {
		if !rc.IncludeArt && isBuildArtifactPath(ent.Path) {
			rc.ArtifactFiles = append(rc.ArtifactFiles, ent)
		} else {
			rc.SourceFiles = append(rc.SourceFiles, ent)
		}
	}

	if len(rc.SourceFiles) == 0 {
		return rc
	}
	hasTextSource := false
	for _, f := range rc.SourceFiles {
		if !f.isBinary() {
			hasTextSource = true
			break
		}
	}
	if !hasTextSource {
		return rc
	}

	diffArgs := buildReviewDiffCommand(diffBase, resultSHA, rc.SourceFiles, rc.ArtifactFiles, rc.IncludeArt)
	boundedCmd := fmt.Sprintf("%s | head -c %d", diffArgs, dagReviewDiffMaxBytes+1)
	dRes, dErr := exec.RunCommand(ctx, wsPath, boundedCmd, 10)
	if dErr != nil || dRes.TimedOut || dRes.ExitCode != 0 {
		rc.PatchFailed = true
		rc.Warn = "自动获取本卡源码 Diff 失败，请使用上方 git diff 命令按需查看。"
		return rc
	}
	rc.Patch, rc.PatchCut = truncatePatchBytes(dRes.OutputTail, dagReviewDiffMaxBytes)
	return rc
}

func renderReviewDiffSection(b *strings.Builder, t store.DagTask, rc *reviewDiffContext) {
	b.WriteString("提交基线与本卡变更：\n")
	if rc == nil {
		b.WriteString("- 无法获取节点执行器，未能自动收集本卡 Diff。\n\n")
		return
	}
	if rc.ResultSHA != "" {
		if rc.Isolated && rc.BaseSHA != "" {
			fmt.Fprintf(b, "- 本卡对比范围：`%s..%s`（已隔离至本卡变更，不包含其他任务卡）\n",
				shortSHA(rc.BaseSHA), shortSHA(rc.ResultSHA))
		} else {
			fmt.Fprintf(b, "- 本卡提交：`%s`\n", shortSHA(rc.ResultSHA))
		}
	}
	if len(rc.WriteDepNotes) > 0 {
		fmt.Fprintf(b, "- 已排除的前置写入任务：%s\n", strings.Join(rc.WriteDepNotes, "、"))
	}
	if rc.Warn != "" {
		fmt.Fprintf(b, "- 注意：%s\n", rc.Warn)
	}
	if !rc.Isolated {
		if rc.BaseSHA != "" && rc.ResultSHA != "" {
			fmt.Fprintf(b, "- 建议按需执行：`git log --first-parent --stat %s..%s`\n", shortSHA(rc.BaseSHA), shortSHA(rc.ResultSHA))
		}
		b.WriteString("\n")
		return
	}

	if rc.BaseSHA == rc.ResultSHA || (len(rc.SourceFiles) == 0 && len(rc.ArtifactFiles) == 0 && !rc.NumstatCut) {
		b.WriteString("- 本卡相对基线无代码变更。\n\n")
		return
	}

	if rc.NumstatCut {
		b.WriteString("- 提示：变更文件列表超过 60 KiB，前部文件可能被截断；请使用 `git diff --stat` 核对完整清单。\n")
	}

	if len(rc.SourceFiles) > 0 {
		b.WriteString("- 实际变更源码/配置文件：\n")
		writeNumstatList(b, rc.SourceFiles, dagReviewMaxFileList)
	} else {
		b.WriteString("- 实际变更源码/配置文件：（无，仅包含已省略的构建产物）\n")
	}

	if len(rc.ArtifactFiles) > 0 {
		b.WriteString("- 已省略的大型构建产物（默认不展开，任务目标未要求审查产物本身；如需核对请按需查看）：\n")
		writeNumstatList(b, rc.ArtifactFiles, dagReviewMaxFileList)
	}

	b.WriteString("\n")
	if len(rc.SourceFiles) == 0 {
		fmt.Fprintf(b, "如需核对已省略产物，请执行：`%s -- <文件路径>`。\n\n", rc.DiffCmd)
		return
	}
	if strings.TrimSpace(rc.Patch) == "" {
		if rc.PatchFailed {
			fmt.Fprintf(b, "源码 Diff 获取失败，请按上方 git diff 命令核对（`%s`）。\n\n", rc.DiffCmd)
		} else if rc.PatchCut {
			fmt.Fprintf(b, "源码 Diff 已截断（单行或总大小超过 %d KiB 上限，未展开片段）。请按需执行：`%s -- <文件路径>`。\n\n",
				dagReviewDiffMaxBytes/1024, rc.DiffCmd)
		} else {
			fmt.Fprintf(b, "（非产物变更均为二进制或无文本差异，如需确认请执行：`%s --stat`）\n\n", rc.DiffCmd)
		}
		return
	}

	label := "本卡源码 Diff"
	if rc.IncludeArt && len(rc.ArtifactFiles) == 0 {
		label = "本卡 Diff（任务目标涉及构建产物，未默认过滤）"
	}
	if rc.PatchCut {
		fmt.Fprintf(b, "%s（已截断，仅展示前 %d KiB 内完整行；其余内容请按需执行 `%s -- <文件路径>`）：\n```diff\n%s```\n\n",
			label, dagReviewDiffMaxBytes/1024, rc.DiffCmd, ensureTrailingNewline(rc.Patch))
	} else {
		fmt.Fprintf(b, "%s：\n```diff\n%s```\n\n", label, ensureTrailingNewline(rc.Patch))
	}
}

// renderBackgroundVerifySection renders the current round's background
// verification status solely from the live snapshot returned by the running
// verification goroutine. Historical workflow_runs rows cannot be trusted here
// because they are not keyed to this round and their config hash cannot be
// verified from this package, so attributing them by (version, trigger, name)
// would misreport stale or different-command outcomes.
func renderBackgroundVerifySection(
	b *strings.Builder,
	_ context.Context,
	_ *store.Store,
	_ string,
	notice *dagReviewVerifyNotice,
) {
	if notice == nil {
		return
	}
	state, report := "running", ""
	if notice.Snapshot != nil {
		state, report = notice.Snapshot()
	}
	stateLabel := state
	switch state {
	case "running":
		stateLabel = "后台执行中（与本轮审查并行，无需等待其完成或重复执行相同命令）"
	case "passed":
		stateLabel = "已通过（可直接复用匹配当前版本的验证证据，无需重复执行相同命令）"
	case "optional_failed":
		stateLabel = "必需项已通过，部分可选检查未通过（不单独阻断审查）"
	case "failed":
		stateLabel = "未通过（将在汇合阶段阻断通过并触发返工或失败；仍请完成全部 Diff 审查）"
	case "cancelled":
		stateLabel = "已取消"
	case "":
		stateLabel = "待确认（未能获取本轮验证快照状态，请勿将历史记录归为当前检查结果）"
	default:
		stateLabel = fmt.Sprintf("待确认（%s）", boundRunes(logging.Redact(strings.TrimSpace(state)), 64))
	}

	parsed := parseBackgroundVerifyReport(report)

	fmt.Fprintf(b, "后台自动验证任务（独立隔离工作区，固定提交 `%s`", shortSHA(notice.ResultSHA))
	if strings.TrimSpace(notice.Version) != "" {
		fmt.Fprintf(b, " / 版本 `%s`", shortVersion(strings.TrimSpace(notice.Version)))
	}
	b.WriteString("）：\n")
	fmt.Fprintf(b, "- 当前状态：%s\n", stateLabel)
	for _, vt := range notice.Tasks {
		kind := "必需"
		if !vt.Required {
			kind = "可选"
		}
		taskStatus := resolveBackgroundVerifyTaskStatus(state, parsed, vt)
		name := boundRunes(logging.Redact(strings.TrimSpace(vt.Name)), 64)
		cmd := boundRunes(logging.Redact(strings.TrimSpace(vt.Command)), 160)
		fmt.Fprintf(b, "- %s（%s，状态：%s）：`%s`\n", name, kind, taskStatus, cmd)
	}
	if trimmed := strings.TrimSpace(report); trimmed != "" {
		fmt.Fprintf(b, "后台验证摘要：\n%s\n", boundRunes(logging.Redact(trimmed), dagReviewVerifyNoticeReportRunes))
	}
	b.WriteByte('\n')
}

type bgVerifyReportParse struct {
	statuses    map[string]string
	invalidated bool
	unverified  bool
}

func parseBackgroundVerifyReport(report string) bgVerifyReportParse {
	parsed := bgVerifyReportParse{
		statuses: make(map[string]string),
	}
	for _, rawLine := range strings.Split(report, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		if strings.Contains(line, "结果已作废") {
			parsed.invalidated = true
			continue
		}
		if strings.Contains(line, "无法复核工作区版本") {
			parsed.unverified = true
			continue
		}
		if !strings.HasPrefix(line, "- ") {
			continue
		}
		body := strings.TrimPrefix(line, "- ")
		if idx := strings.LastIndex(body, "："); idx > 0 {
			name := strings.TrimSpace(body[:idx])
			rawStatus := strings.TrimSpace(body[idx+len("："):])
			if name != "" {
				if mapped, ok := mapVerifyReportStatus(rawStatus); ok {
					parsed.statuses[name] = mapped
					continue
				}
			}
		}
		for _, recFail := range []struct {
			suffix string
			label  string
		}{
			{"(状态记录失败)", "状态记录失败"},
			{"(结果记录失败)", "结果记录失败"},
			{"(记录失败)", "记录失败"},
		} {
			if strings.HasSuffix(body, recFail.suffix) {
				name := strings.TrimSpace(strings.TrimSuffix(body, recFail.suffix))
				if name != "" {
					parsed.statuses[name] = recFail.label
				}
				break
			}
		}
	}
	return parsed
}

func mapVerifyReportStatus(raw string) (string, bool) {
	switch raw {
	case "复用已验证结果":
		return "已通过（复用已验证结果）", true
	case "success":
		return "已通过", true
	case "failed":
		return "失败", true
	case "timeout":
		return "超时", true
	case "cancelled":
		return "已取消", true
	case "interrupted":
		return "已中断", true
	case "error":
		return "错误", true
	default:
		return "", false
	}
}

func resolveBackgroundVerifyTaskStatus(state string, parsed bgVerifyReportParse, vt store.VerifyTask) string {
	switch state {
	case "running":
		return "后台执行中"
	case "cancelled":
		key := normalizeVerifyTaskReportName(vt.Name)
		if s, ok := parsed.statuses[key]; ok {
			if (parsed.invalidated || parsed.unverified) && strings.HasPrefix(s, "已通过") {
				return "待确认"
			}
			return s
		}
		return "已取消"
	case "passed", "optional_failed", "failed":
		key := normalizeVerifyTaskReportName(vt.Name)
		if s, ok := parsed.statuses[key]; ok {
			if parsed.invalidated && strings.HasPrefix(s, "已通过") {
				return "已作废"
			}
			if parsed.unverified && strings.HasPrefix(s, "已通过") {
				return "待确认"
			}
			return s
		}
		return "待确认"
	default:
		return "待确认"
	}
}

// normalizeVerifyTaskReportName mirrors workflow's report line name
// sanitization so snapshot lookup matches sanitized/truncated names without
// depending on unexported workflow helpers.
func normalizeVerifyTaskReportName(raw string) string {
	s := store.SanitizeWorkflowOutput(raw, 4096)
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\t", " ")
	s = strings.Join(strings.Fields(s), " ")
	if utf8.RuneCountInString(s) > 80 {
		r := []rune(s)
		s = string(r[:79]) + "…"
	}
	return s
}

func renderMatchingVerifyRuns(
	b *strings.Builder,
	ctx context.Context,
	sctx context.Context,
	st *store.Store,
	exec node.Executor,
	threadID, wsPath string,
) {
	ver, err := exec.WorkspaceVersion(ctx, wsPath)
	if err != nil || strings.TrimSpace(ver) == "" {
		return
	}
	ver = strings.TrimSpace(ver)
	runs, err := st.WorkflowRunsForVersion(sctx, threadID, ver)
	if err != nil {
		return
	}
	if len(runs) == 0 {
		fmt.Fprintf(b, "已有自动验证结果：无匹配当前提交内容版本（`%s`）的自动验证记录。\n\n", shortVersion(ver))
		return
	}

	// WorkflowRunsForVersion returns newest-first; keep latest record per task.
	seen := make(map[string]bool)
	selected := make([]store.WorkflowRun, 0, min(len(runs), dagReviewMaxVerifyRuns))
	for _, r := range runs {
		if seen[r.TaskName] {
			continue
		}
		seen[r.TaskName] = true
		selected = append(selected, r)
		if len(selected) >= dagReviewMaxVerifyRuns {
			break
		}
	}

	fmt.Fprintf(b, "已有自动验证结果（严格匹配当前提交内容版本 `%s`）：\n", shortVersion(ver))
	for _, r := range selected {
		dur := fmt.Sprintf("%.1fs", float64(r.DurationMs)/1000.0)
		fmt.Fprintf(b, "- %s: %s（耗时 %s，退出码 %d）\n", r.TaskName, r.Status, dur, r.ExitCode)
		if r.Status != "success" && strings.TrimSpace(r.OutputTail) != "" {
			tail := strings.TrimSpace(r.OutputTail)
			fmt.Fprintf(b, "  输出尾部：%s\n", boundRunes(tail, dagReviewVerifyTailRunes))
		}
	}
	b.WriteString("\n")
}

// collectReachableWriteDeps returns succeeded write-access dependencies in
// task t's transitive closure whose ResultSHA differs from graphBase (empty
// no-op deps produce no merge commit in PrepareTaskWorktree).
func collectReachableWriteDeps(t store.DagTask, tasks []store.DagTask, graphBase string) []store.DagTask {
	byID := make(map[string]store.DagTask, len(tasks))
	for _, dt := range tasks {
		byID[dt.ID] = dt
	}
	reach := make(map[string]bool)
	stack := make([]string, 0, 8)
	if deps, err := store.DagTaskDeps(t); err == nil {
		stack = append(stack, deps...)
	}
	for len(stack) > 0 {
		id := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if reach[id] {
			continue
		}
		reach[id] = true
		if dt, ok := byID[id]; ok {
			if deps, err := store.DagTaskDeps(dt); err == nil {
				stack = append(stack, deps...)
			}
		}
	}
	var out []store.DagTask
	for _, dt := range tasks {
		if !reach[dt.ID] || dt.Access != "write" || dt.Status != "succeeded" {
			continue
		}
		sha := strings.TrimSpace(dt.ResultSHA)
		if !isValidGitSHA(sha) {
			continue
		}
		if graphBase != "" && sha == graphBase {
			continue
		}
		out = append(out, dt)
	}
	return out
}

// resolveReviewDiffBase determines the exact commit immediately preceding
// this card's own commits so the review diff never attributes a write
// dependency's changes to this card.
func resolveReviewDiffBase(
	ctx context.Context,
	exec node.Executor,
	wsPath, graphBase, resultSHA string,
	writeDeps []store.DagTask,
) (diffBase string, isolated bool, warn string) {
	if !isValidGitSHA(resultSHA) {
		return "", false, "任务提交 SHA 无效，无法确定对比基线。"
	}
	if len(writeDeps) == 0 {
		if !isValidGitSHA(graphBase) {
			return "", false, "任务图基线 SHA 缺失，无法自动生成严格隔离的单卡 Diff。"
		}
		res, err := exec.RunCommand(ctx, wsPath, fmt.Sprintf("git merge-base --is-ancestor %s %s", graphBase, resultSHA), 10)
		if err != nil || res.TimedOut || res.ExitCode != 0 {
			return graphBase, false, "无法验证任务图基线是否为本卡提交的祖先，已跳过自动展开 Diff 以避免误指变更。"
		}
		return graphBase, true, ""
	}

	depSHAs := make(map[string]bool, len(writeDeps))
	for _, d := range writeDeps {
		depSHAs[strings.TrimSpace(d.ResultSHA)] = true
	}

	rangeSpec := resultSHA
	args := fmt.Sprintf("git rev-list --first-parent --parents -n 128 %s", rangeSpec)
	if isValidGitSHA(graphBase) {
		rangeSpec = graphBase + ".." + resultSHA
		args = fmt.Sprintf("git rev-list --first-parent --parents %s", rangeSpec)
	}
	res, err := exec.RunCommand(ctx, wsPath, args, 10)
	if err != nil || res.TimedOut || res.ExitCode != 0 {
		return graphBase, false, "未能读取前置写入任务的合并历史，为避免误指其他任务变更，已跳过自动展开 Diff。"
	}
	for _, line := range strings.Split(res.OutputTail, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		commit := fields[0]
		for _, parent := range fields[2:] {
			if depSHAs[parent] {
				return commit, true, ""
			}
		}
	}
	return graphBase, false, "未能从提交历史中精确剥离前置写入任务的合并提交；为避免误指其他任务变更，此处不直接展开图基线 Diff。"
}

func buildReviewDiffCommand(baseSHA, resultSHA string, sourceFiles, artifactFiles []numstatEntry, includeArtifacts bool) string {
	base := fmt.Sprintf("git -c core.quotepath=false diff --no-ext-diff --unified=3 %s %s --", baseSHA, resultSHA)
	if includeArtifacts || len(artifactFiles) == 0 {
		return base
	}
	var b strings.Builder
	b.WriteString(base)
	switch {
	case len(sourceFiles) <= 40:
		for _, f := range sourceFiles {
			b.WriteByte(' ')
			b.WriteString(shellQuote(":(literal)" + f.Path))
		}
	case len(artifactFiles) <= 40:
		b.WriteString(" .")
		for _, f := range artifactFiles {
			b.WriteByte(' ')
			b.WriteString(shellQuote(":(literal,exclude)" + f.Path))
		}
	default:
		b.WriteString(" .")
		for _, pat := range defaultArtifactExcludeGlobs {
			b.WriteByte(' ')
			b.WriteString(shellQuote(pat))
		}
	}
	return b.String()
}

var defaultArtifactExcludeGlobs = []string{
	":(exclude)*.min.js",
	":(exclude)*.min.css",
	":(exclude)*.js.map",
	":(exclude)*.css.map",
	":(exclude)*.map",
	":(exclude)static/assets/**",
	":(exclude)**/static/assets/**",
	":(exclude)public/assets/**",
	":(exclude)**/public/assets/**",
	":(exclude)dist/**",
	":(exclude)**/dist/**",
	":(exclude).next/**",
	":(exclude)**/.next/**",
	":(exclude).nuxt/**",
	":(exclude)**/.nuxt/**",
	":(exclude)storybook-static/**",
	":(exclude)**/storybook-static/**",
	":(exclude)node_modules/**",
	":(exclude)**/node_modules/**",
	":(exclude)out/**",
	":(exclude)build/**",
	":(exclude)coverage/**",
	":(exclude)web/out/**",
	":(exclude)web/build/**",
	":(exclude)web/coverage/**",
	":(exclude)frontend/out/**",
	":(exclude)frontend/build/**",
	":(exclude)frontend/coverage/**",
	":(exclude)client/out/**",
	":(exclude)client/build/**",
	":(exclude)client/coverage/**",
	":(exclude)app/out/**",
	":(exclude)app/build/**",
	":(exclude)app/coverage/**",
}

func parseNumstat(raw string) []numstatEntry {
	var out []numstatEntry
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, "\t", 3)
		if len(parts) != 3 || parts[2] == "" {
			continue
		}
		out = append(out, numstatEntry{
			Added:   parts[0],
			Deleted: parts[1],
			Path:    parts[2],
		})
	}
	return out
}

func writeNumstatList(b *strings.Builder, files []numstatEntry, maxItems int) {
	limit := min(len(files), maxItems)
	for i := 0; i < limit; i++ {
		f := files[i]
		if f.isBinary() {
			fmt.Fprintf(b, "  - %s (二进制)\n", f.Path)
		} else {
			fmt.Fprintf(b, "  - %s (+%s/-%s)\n", f.Path, f.Added, f.Deleted)
		}
	}
	if len(files) > limit {
		fmt.Fprintf(b, "  - ... 其余 %d 个文件未逐一列出\n", len(files)-limit)
	}
}

func isBuildArtifactPath(p string) bool {
	norm := strings.ToLower(strings.TrimPrefix(path.Clean(strings.ReplaceAll(p, "\\", "/")), "./"))
	for _, suffix := range []string{".min.js", ".min.css", ".js.map", ".css.map", ".map"} {
		if strings.HasSuffix(norm, suffix) {
			return true
		}
	}
	if strings.Contains(norm, "/static/assets/") || strings.HasPrefix(norm, "static/assets/") ||
		strings.Contains(norm, "/public/assets/") || strings.HasPrefix(norm, "public/assets/") {
		return true
	}
	segs := strings.Split(norm, "/")
	for i, seg := range segs {
		switch seg {
		case "dist", ".next", ".nuxt", "storybook-static", "node_modules":
			return true
		case "out", "build", "coverage":
			// Only treat root-level or web/build style output dirs as artifacts
			// so source packages like internal/build/... stay reviewable.
			if i == 0 || (i == 1 && (segs[0] == "web" || segs[0] == "frontend" || segs[0] == "client" || segs[0] == "app")) {
				return true
			}
		}
	}
	return false
}

func goalMentionsBuildArtifacts(goal string) bool {
	lower := strings.ToLower(goal)
	for _, kw := range []string{
		"构建产物", "打包产物", "压缩产物", "静态产物", "静态资源",
		"static/assets", "webui/static", "public/assets", "dist/",
		"bundle", "sourcemap", "source map", "minified", ".min.js", ".min.css",
		"build artifact",
	} {
		if strings.Contains(lower, kw) {
			return true
		}
	}
	return false
}

// boundHeadAndTail preserves both the opening context and the final conclusion
// of an executor report when it exceeds maxRunes.
func boundHeadAndTail(s string, maxRunes int) string {
	r := []rune(s)
	if len(r) <= maxRunes || maxRunes <= 0 {
		return s
	}
	if maxRunes < 80 {
		return string(r[:maxRunes])
	}
	headLen := maxRunes * 35 / 100
	tailLen := maxRunes - headLen
	omitted := len(r) - maxRunes
	marker := fmt.Sprintf("\n\n...[中间已省略 %d 字符；已保留开头背景与末尾结论]...\n\n", omitted)
	markerRunes := []rune(marker)
	if len(markerRunes) >= maxRunes/2 {
		return string(r[:headLen]) + "\n...\n" + string(r[len(r)-tailLen:])
	}
	avail := maxRunes - len(markerRunes)
	headLen = avail * 35 / 100
	tailLen = avail - headLen
	return string(r[:headLen]) + marker + string(r[len(r)-tailLen:])
}

func truncatePatchBytes(raw string, maxBytes int) (string, bool) {
	if len(raw) <= maxBytes {
		return sanitizeUTF8(raw), false
	}
	cut := raw[:maxBytes]
	if idx := strings.LastIndex(cut, "\n"); idx >= 0 {
		cut = cut[:idx+1]
	} else {
		// Drop an oversized single line instead of emitting a broken fragment.
		cut = ""
	}
	return sanitizeUTF8(cut), true
}

func sanitizeUTF8(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	return strings.ToValidUTF8(s, "")
}

func ensureTrailingNewline(s string) string {
	if s == "" || strings.HasSuffix(s, "\n") {
		return s
	}
	return s + "\n"
}

func isValidGitSHA(s string) bool {
	if len(s) < 7 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return true
}

func shortSHA(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 12 {
		return s[:12]
	}
	return s
}

func shortVersion(v string) string {
	if strings.HasPrefix(v, "tree:") && len(v) > 17 {
		return v[:17]
	}
	return v
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "'\"'\"'") + "'"
}
