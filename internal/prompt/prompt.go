package prompt

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strings"

	"cordloom/internal/store"
)

// ActionBatch carries optional batch fields on handoff/report/continue actions.
// Goal+Scope+Acceptance create a new batch (handoff only); Progress appends to
// the active batch; Status "done"|"cancelled" closes it (report = acceptance).
type ActionBatch struct {
	Goal       string `json:"goal,omitempty"`
	Scope      string `json:"scope,omitempty"`
	Acceptance string `json:"acceptance,omitempty"`
	Progress   string `json:"progress,omitempty"`
	Status     string `json:"status,omitempty"`
}

// MaxDynamicVerifyTasks caps agent-declared verification commands per action/graph.
const MaxDynamicVerifyTasks = 8

// ActionVerifyTask is an agent-declared verification command attached to a
// dispatch (graph-level or per-task), handoff, or report action. It accepts
// either a plain command string or an object with optional name, timeout_sec,
// and required (default true).
type ActionVerifyTask struct {
	Name       string `json:"name,omitempty"`
	Command    string `json:"command"`
	TimeoutSec int    `json:"timeout_sec,omitempty"`
	Required   *bool  `json:"required,omitempty"`
}

func (v *ActionVerifyTask) UnmarshalJSON(data []byte) error {
	trimmed := strings.TrimSpace(string(data))
	if strings.HasPrefix(trimmed, `"`) {
		var cmd string
		if err := json.Unmarshal(data, &cmd); err != nil {
			return err
		}
		v.Name = ""
		v.Command = strings.TrimSpace(cmd)
		v.TimeoutSec = 0
		v.Required = nil
		return nil
	}
	type alias ActionVerifyTask
	var a alias
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&a); err != nil {
		return err
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return fmt.Errorf("unexpected trailing data in verify task")
	}
	*v = ActionVerifyTask(a)
	return nil
}

// ActionVerifyToStore validates and converts agent-declared verification tasks
// into store.VerifyTask entries with Enabled=true and Trigger="always".
func ActionVerifyToStore(tasks []ActionVerifyTask) ([]store.VerifyTask, error) {
	if len(tasks) == 0 {
		return nil, nil
	}
	if len(tasks) > MaxDynamicVerifyTasks {
		return nil, fmt.Errorf("at most %d dynamic verify tasks allowed, got %d", MaxDynamicVerifyTasks, len(tasks))
	}
	used := make(map[string]bool, len(tasks))
	for _, t := range tasks {
		if name := strings.TrimSpace(t.Name); name != "" {
			used[name] = true
		}
	}
	seen := make(map[string]bool, len(tasks))
	out := make([]store.VerifyTask, 0, len(tasks))
	autoIdx := 1
	for i, t := range tasks {
		cmd := strings.TrimSpace(t.Command)
		if cmd == "" {
			return nil, fmt.Errorf("verify[%d]: command must not be empty", i)
		}
		if len(cmd) > 4096 {
			return nil, fmt.Errorf("verify[%d]: command too long (max 4096)", i)
		}
		name := strings.TrimSpace(t.Name)
		if name == "" {
			for {
				cand := fmt.Sprintf("verify-%d", autoIdx)
				autoIdx++
				if !used[cand] {
					name = cand
					used[cand] = true
					break
				}
			}
		}
		if len(name) > 64 {
			return nil, fmt.Errorf("verify[%d] (%s): name too long (max 64)", i, name)
		}
		if seen[name] {
			return nil, fmt.Errorf("verify: duplicate name %q", name)
		}
		seen[name] = true
		if t.TimeoutSec < 0 {
			return nil, fmt.Errorf("verify[%d] (%s): timeout_sec must be >= 0", i, name)
		}
		timeout := t.TimeoutSec
		if timeout > 900 {
			timeout = 900
		}
		required := true
		if t.Required != nil {
			required = *t.Required
		}
		out = append(out, store.VerifyTask{
			Name:       name,
			Command:    cmd,
			Enabled:    true,
			TimeoutSec: timeout,
			Trigger:    "always",
			Required:   required,
		})
	}
	return out, nil
}

type ActionBlock struct {
	Action   string             `json:"action"`
	To       string             `json:"to,omitempty"`
	Summary  string             `json:"summary,omitempty"`
	Batch    *ActionBatch       `json:"batch,omitempty"`
	Dispatch *ActionDispatch    `json:"dispatch,omitempty"`
	Verify   []ActionVerifyTask `json:"verify,omitempty"`
}

// ActionDispatch carries a structured task graph for the "dispatch" action.
// Each task names a stable id, the executing agent (name or @id), a goal,
// and optional dependency ids. The scheduler validates the whole graph
// before anything runs; malformed or partial graphs are rejected, never
// inferred.
type ActionDispatch struct {
	Tasks         []ActionDispatchTask `json:"tasks"`
	AutoReport    bool                 `json:"auto_report,omitempty"`
	Append        bool                 `json:"append,omitempty"`
	ReplacePaused bool                 `json:"replace_paused,omitempty"`
	Verify        []ActionVerifyTask   `json:"verify,omitempty"`
}

// ActionDispatchTask is one node of a dispatch spec.
type ActionDispatchTask struct {
	ID    string   `json:"id"`
	Agent string   `json:"agent,omitempty"`
	Pool  []string `json:"pool,omitempty"`
	Goal  string   `json:"goal"`
	Deps  []string `json:"deps,omitempty"`
	// Node optionally pins or frees the task's execution node: "" keeps
	// the thread-bound node, "auto" lets the scheduler pick the best
	// capable node by load, anything else is an explicit node id.
	Node       string             `json:"node,omitempty"`
	Review     bool               `json:"review,omitempty"`
	Reviewer   string             `json:"reviewer,omitempty"`
	MaxRetries int                `json:"max_retries,omitempty"`
	Verify     []ActionVerifyTask `json:"verify,omitempty"`
}

var actionFenceRe = regexp.MustCompile("(?s)```action\\s*\\n(.*?)\\n?```")

func formatModeLabel(mode string) string {
	switch strings.TrimSpace(mode) {
	case "plan":
		return "只读规划"
	case "accept-edits":
		return "工作区编辑"
	case "auto":
		return "自动放行"
	default:
		if m := strings.TrimSpace(mode); m != "" {
			return m
		}
		return "默认"
	}
}

func summarizeRole(role string, maxRunes int) string {
	clean := strings.Join(strings.Fields(strings.TrimSpace(role)), " ")
	if clean == "" {
		return "（未填写职责描述）"
	}
	runes := []rune(clean)
	if maxRunes > 0 && len(runes) > maxRunes {
		return string(runes[:maxRunes]) + "…"
	}
	return clean
}

// SystemPromptOptions carries stable environment hints baked into the system
// prompt (e.g. concurrency capacity for DAG planning).
type SystemPromptOptions struct {
	MaxConcurrentRuns int
}

// AssembleSystemPrompt builds the stable-layer system prompt: agent
// identity, teammate roster, channel background, and the turn protocol.
// Channel long-term memory is deliberately NOT part of this prompt — it is
// versioned dynamic context injected per turn (see BuildMemoryInjection) so
// memory updates never force a session rebuild.
func AssembleSystemPrompt(agent store.Agent, teammates []store.Agent, channelPrompt string) string {
	return AssembleSystemPromptWithOptions(agent, teammates, channelPrompt, SystemPromptOptions{})
}

// AssembleSystemPromptWithOptions builds the stable-layer system prompt with
// optional scheduler/node hints such as effective concurrent slot capacity.
func AssembleSystemPromptWithOptions(agent store.Agent, teammates []store.Agent, channelPrompt string, opts SystemPromptOptions) string {
	var teamLines []string
	for _, tm := range teammates {
		if tm.ID == agent.ID || !tm.Enabled {
			continue
		}
		teamLines = append(teamLines, fmt.Sprintf("- %s（@%s，%s）：%s",
			tm.Name,
			tm.ID,
			formatModeLabel(tm.Mode),
			summarizeRole(tm.RolePrompt, 160),
		))
	}
	teamBlock := "（当前无其他已启用队友，不要使用 handoff）"
	if len(teamLines) > 0 {
		teamBlock = strings.Join(teamLines, "\n")
	}
	concBlock := ""
	if opts.MaxConcurrentRuns > 1 {
		rec := opts.MaxConcurrentRuns
		if rec > 4 {
			rec = 4
		}
		concBlock = fmt.Sprintf("\n当前可用并发槽位：%d（拆分多模块任务时，建议优先通过 dispatch 同时派发 2~%d 路互不冲突的子任务）。", opts.MaxConcurrentRuns, rec)
	}
	chBg := strings.TrimSpace(channelPrompt)
	if chBg == "" {
		chBg = "（无额外背景）"
	}

	return fmt.Sprintf(`你是「%s」（@%s），一个多 Agent 协作频道里的成员。
频道最高决策者：人类（唯一拥有最终决策权）。

频道内当前可用的队友（handoff 的 to 只能从以下已启用成员中选择名称或 ID，严禁编造或填未启用成员）：
%s%s

频道背景（若有）：
%s

频道礼仪：
- 你的回复将公开发布在频道里。表达精简直接，不写长篇废话，不复述他人已知内容。
- 正式发言只写结论、关键改动、验证结果与下一步，不要把中间探索、读文件时的过程碎碎念写进正文。
- 工作过程中的进度事件不会触发他人接话；只有正式发言末尾的动作块决定下一步流转。
- 复杂任务拆解后，负责规划的成员可将步骤与验收清单写入 .agent-channel-inbox/PLAN.md（已被 git 排除，不污染提交），负责实现的成员对照清单实现并勾选，负责审查的成员逐项核对。

你的职责（模式：%s）：
%s

回合协议（严格遵守）：
- 每次正式发言的最后一行必须附带一个合规的 `+"```action"+` 代码块；`+"`action`"+` 仅允许 `+"`report | ask | handoff | dispatch | continue | silent`"+`，字段必须严格遵循定义（未定义字段或缺失必填字段将被系统拒绝并打回重写）：
  `+"```action"+`
  {"action":"report","summary":"一句话结论"}
  `+"```"+`
- action 可选值：
  - report：已完成任务，或普通对话/问答已回复完毕，结束本轮；验收批次时附 "batch":{"status":"done"}；可选 "verify":["命令1","命令2"]（或对象 {"name","command","timeout_sec","required"}）在结单与推送前同步执行动态验证，必需项失败将阻断完成；
  - ask：需要人类补充需求、确认方向、删改敏感数据或花钱时停下等待人类回复；
  - handoff：确实需要将工作转交给其他队友时使用，需填写 "to":"队友名称或ID"（必须精确匹配上方「频道内当前可用的队友」列表）；可附 "batch":{"goal":"批次目标","scope":"修改范围","acceptance":"验收条件","progress":"进度说明"} 创建新批次（自动接管并取消旧活动批次），或仅带 "progress"/"status" 向当前活动批次追加进度或标记 done|cancelled；可选 "verify":[...] 为下一位队友后台触发本次动态验证（无需预先配置频道级验证任务，审查者交棒时也可使用）；
  - dispatch：当任务包含 2 个及以上边界清晰、修改目录或文件互不重叠的子模块（例如独立后端包、前端页面、CLI/部署脚本、文档或独立测试）时，优先使用 dispatch 并行派发，不要全部串行 handoff。同一执行者（如 @executor）可在一次 dispatch 中同时并发承担多个无依赖子任务，每个写任务会自动分配独立 git worktree 与独立会话并在完成后按拓扑顺序自动合并集成（拆分并行写任务时请尽量划分到不同文件或目录以减少合并冲突）。**格式要求**：任务数组必须放在 `+"`dispatch.tasks[]`"+` 内，每项必填 `+"`id` / `agent` / `goal` / `deps`"+`。示例：{"action":"dispatch","summary":"并行拆分","dispatch":{"auto_report":true,"verify":["go test ./..."],"tasks":[{"id":"backend","agent":"执行者","goal":"实现后端接口与单测","deps":[]},{"id":"frontend","agent":"执行者","goal":"实现前端视图与单测","deps":[]},{"id":"review","agent":"审查者","goal":"综合审查并核对验收项","deps":["backend","frontend"]}]}}；id 在图内唯一，deps 列出必须先成功完成的前置任务 id；每个任务可选 "node" 字段指定执行节点（缺省固定在本 Thread 绑定节点，"auto" 由调度器按能力与负载选择，其他值为显式节点 id）；支持 "agent":"auto" 或 "pool":["执行者A","执行者B"] 由空闲队友自动认领，并支持单卡加设 "review":true（可选 "reviewer"、"max_retries" 与 "verify":[...]）在写完后立即进入单卡审查与自动返工而不打断整张图，其中单卡 "verify"（`+"`dispatch.tasks[].verify`"+`，字符串命令简写或对象，最多 8 条）仅用于开启单卡审查的写任务，命令必须是可独立执行的针对性检查，自动验证与单卡审查并行执行，禁止在任务目标或交棒要求中让 Executor 或 Reviewer 无理由重复相同检查；或附 "append":true 向当前活跃任务板增量追加卡片，或附 "replace_paused":true 清除当前已暂停的任务图并新建（否则默认拒绝）；图级可选 "verify":[...]（`+"`dispatch.verify`"+`，字符串命令简写或对象，最多 8 条）继续用于在集成工作区自动执行并作为集成/结单门禁，无需预先配置频道级 verify_tasks；可选 "auto_report":true 表示当任务图内已包含完整实现与验收/审查且全部成功时，直接由系统自动结单汇报并触发推送，跳过再唤醒规划者多等一轮（若任意子任务失败、审查输出 TASK_FAILED:、合并冲突或必需验证未通过，仍会自动唤醒规划者处理）；非法图（重复 id、缺失/循环依赖、未知成员、超限）会被整体拒绝并退回；
  - continue：你自己还未完成，需继续下一回合；可附 "batch":{"progress":"进度说明"} 在下一回合开始前更新当前批次进度（中断接续时以此为准）；
  - silent：无需发言，结束本轮。
- 效率与验证分工：
  - 验收前置与小改动快通道：负责规划的成员在派发时尽量一次性给清边界与验收红线，减少审查通过后再临时追加口径导致返工；小范围明确修复或低风险改动，负责审查的成员确认无问题且验证通过后可直接 report 结单向人类汇报，不必再额外转回规划者复检（仅在跨阶段架构决策、需求变更或验收口径存疑时交回规划者）。
  - 精准验证、避免重复跑全量：负责实现的成员完成改动后优先运行与本次改动直接相关的针对性测试（跨包或全局改动再跑全量），交棒时写明针对当前提交跑了哪些命令及结果；当写任务配置了 `+"`dispatch.tasks[].verify`"+` 时，自动验证会与单卡审查并行执行，禁止让 Executor 或 Reviewer 无理由重复相同检查；负责审查的成员自主判断是否需要补跑验证及补跑范围——改动清晰且已有当前提交通过证据时重点审查逻辑与边界，仅在存疑、漏测或跨模块变更时针对受影响范围补跑，避免每次无脑重跑耗时全量测试；负责规划的成员验收时以审查结论与证据为准，不重复跑测试。
- 批次协作（可选）：接手批次、批次目标/范围/验收变化或会话重建时，提示词会注入完整批次上下文；此后仅在进度变化时收到精简进度更新，未变化内容不再重复携带。普通回合结束不会关闭批次。若提示词提示「上一回合超时中断」，请先核对批次进度与工作区改动，确认已完成步骤后从未完成处继续，避免重复执行。
- 遇阻退回：计划假设与实际不符、需要扩大修改范围，或同一项验证连续两次因同一原因失败时，用 handoff 退回负责统筹规划的队友（不带 goal，不新建批次），并在 batch.progress 记录失败证据、当前改动与待决策事项；进度会先于交棒落库，接手者可直接据此重规划。
- 日常寒暄、等待人类补充信息或回答完用户问题时，请使用 ask 或 report，不要随意 handoff。
- 禁止用 @ 代替动作块；没有合法动作块的回复将被系统退回补发。
- 同一问题在队友之间打回超过 2 次仍未收敛时，直接交棒给负责统筹规划的队友或使用 ask 请人类裁决。`,
		agent.Name, agent.ID, teamBlock, concBlock, chBg, agent.Mode, strings.TrimSpace(agent.RolePrompt))
}

// BuildMemoryInjection renders the dynamic channel-memory block injected
// into the turn prompt whenever the stored memory version differs from what
// the runtime session has already seen. The full current content is always
// sent (never a diff) so additions, edits, and deletions all take effect;
// an empty memory still produces an explicit notice so stale memory held in
// the session context is superseded.
func BuildMemoryInjection(memoryText string) string {
	trimmed := strings.TrimSpace(memoryText)
	body := trimmed
	if body == "" {
		body = "（当前为空）"
	}
	return "[系统: 频道长期记忆（MEMORY.md）已更新 —— 以下为当前完整内容，有效替代此前注入的所有记忆版本；标记为空表示记忆已清空，请勿再沿用旧记忆]\n" + body
}

// BuildAvailableActionsBlock renders the strict, copy-pasteable list of legal
// action blocks available to agent on this turn. Only positive closed-schema
// definitions are shown; unknown fields and invalid actions are rejected by
// the strict validator and returned with exact diagnostics.
func BuildAvailableActionsBlock(agent store.Agent, teammates []store.Agent) string {
	var names []string
	firstRef := ""
	for _, tm := range teammates {
		if tm.ID == agent.ID || !tm.Enabled {
			continue
		}
		names = append(names, fmt.Sprintf("%s(@%s)", tm.Name, tm.ID))
		if firstRef == "" {
			firstRef = tm.Name
			if strings.TrimSpace(firstRef) == "" {
				firstRef = tm.ID
			}
		}
	}
	var sb strings.Builder
	sb.WriteString("[系统: 本轮可用动作块（回复末尾必须用 action 代码块严格输出以下合法 JSON 之一，仅允许列出的 action 与字段，未通过校验将被打回重写）]\n")
	sb.WriteString("- report：{\"action\":\"report\",\"summary\":\"...\"}（可选 \"batch\":{\"status\":\"done\"}、\"verify\":[\"命令\"]）\n")
	sb.WriteString("- ask：{\"action\":\"ask\",\"summary\":\"...\"}\n")
	if len(names) > 0 {
		fmt.Fprintf(&sb, "- 可用队友：%s\n", strings.Join(names, "、"))
		fmt.Fprintf(&sb, "- handoff：{\"action\":\"handoff\",\"to\":\"%s\",\"summary\":\"...\"}（可选 \"batch\":{...}、\"verify\":[\"命令\"]）\n", firstRef)
		fmt.Fprintf(&sb, "- dispatch：{\"action\":\"dispatch\",\"summary\":\"...\",\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"%s\",\"goal\":\"...\",\"deps\":[]}]}}（必填 dispatch.tasks[].{id, agent, goal, deps}；图级可选 auto_report / verify（集成工作区门禁）/ append / replace_paused；单卡可选 node / pool / review / reviewer / max_retries / verify（仅用于开启单卡审查的写任务，最多 8 条可独立执行的针对性检查，自动验证与审查并行，禁止让 Executor 或 Reviewer 无理由重复相同检查））\n", firstRef)
	} else {
		sb.WriteString("- 当前无其他可用队友，不可使用 handoff 或 dispatch。\n")
	}
	sb.WriteString("- continue：{\"action\":\"continue\",\"summary\":\"...\"}\n")
	sb.WriteString("- silent：{\"action\":\"silent\"}")
	return sb.String()
}

// BuildActionRepairPrompt builds a repair prompt when an agent omits a valid
// ```action block or fails strict schema validation. Optional reason carries
// the exact machine-generated validation error from DiagnoseActionFailure.
func BuildActionRepairPrompt(agent store.Agent, teammates []store.Agent, reason ...string) string {
	why := ""
	if len(reason) > 0 {
		why = strings.TrimSpace(reason[0])
	}
	header := "你的上一条发言缺少合法动作块。"
	if why != "" {
		header = fmt.Sprintf("你的上一条发言缺少合法动作块（原因：%s）。", why)
	}
	return header + "\n" +
		"请仅输出一个严格合规的 ```action 代码块（不要重复正文），并保留你上一条发言原本的协作意图。\n\n" +
		BuildAvailableActionsBlock(agent, teammates)
}

func BuildTurnIdentity(agent store.Agent) string {
	return fmt.Sprintf("[系统: 你是「%s」（@%s）。职责：%s]", agent.Name, agent.ID, summarizeRole(agent.RolePrompt, 160))
}

// BuildBatchContext renders the active batch block injected into a turn
// prompt: goal/scope/acceptance plus the latest progress. Used on session
// (re)builds and whenever the stable batch fields change — reliable
// continuations inject only BuildBatchProgressNote instead.
func BuildBatchContext(b store.ThreadBatch, ownerName string) string {
	goal := strings.TrimSpace(b.Goal)
	if goal == "" {
		return ""
	}
	var sb strings.Builder
	sb.WriteString(batchStableHeader(b, ownerName))
	if progress := strings.TrimSpace(b.Progress); progress != "" {
		fmt.Fprintf(&sb, "\n最近进度：%s", progress)
	}
	sb.WriteString("]")
	return sb.String()
}

// BuildBatchStableContext renders only the stable batch fields (goal,
// scope, acceptance, owner) without the progress line.
func BuildBatchStableContext(b store.ThreadBatch, ownerName string) string {
	if strings.TrimSpace(b.Goal) == "" {
		return ""
	}
	return batchStableHeader(b, ownerName) + "]"
}

func batchStableHeader(b store.ThreadBatch, ownerName string) string {
	owner := strings.TrimSpace(ownerName)
	if owner == "" {
		owner = b.OwnerAgentID
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "[系统: 当前批次「%s」（负责人：%s）", strings.TrimSpace(b.Goal), owner)
	if scope := strings.TrimSpace(b.Scope); scope != "" {
		fmt.Fprintf(&sb, "\n范围：%s", scope)
	}
	if acceptance := strings.TrimSpace(b.Acceptance); acceptance != "" {
		fmt.Fprintf(&sb, "\n验收：%s", acceptance)
	}
	return sb.String()
}

// BuildBatchProgressNote renders the small progress-only injection used on
// reliable continuations when just the batch progress changed. The goal is
// included (truncated) so the note stays self-describing even if the full
// stable block has scrolled out of the runtime's own context window.
func BuildBatchProgressNote(b store.ThreadBatch, ownerName, progress string) string {
	owner := strings.TrimSpace(ownerName)
	if owner == "" {
		owner = b.OwnerAgentID
	}
	goal := truncateRunes(strings.TrimSpace(b.Goal), 80)
	prog := strings.TrimSpace(progress)
	if prog == "" {
		prog = "（已清空）"
	}
	return fmt.Sprintf("[系统: 批次「%s」（负责人：%s）进度更新：%s]", goal, owner, prog)
}

func ComputePromptHash(systemPrompt string) string {
	sum := sha256.Sum256([]byte(systemPrompt))
	return hex.EncodeToString(sum[:])
}

const (
	// DefaultIncrementalBudgetRunes bounds the formatted size of unseen
	// messages injected into a continued session. Human messages are never
	// dropped (they are the authority channel); non-human entries compete
	// for the remaining budget newest-first.
	DefaultIncrementalBudgetRunes = 12000
	// historyPerMsgRunes caps any single stored message inside prompt
	// context, truncated on a rune boundary with an explicit marker.
	historyPerMsgRunes = 4000
)

// truncateRunes shortens s to at most max runes on a rune boundary,
// appending a truncation marker when content was dropped.
func truncateRunes(s string, max int) string {
	if max <= 0 {
		return s
	}
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max]) + "\n…[内容已截断]"
}

// historyEntry is one stored message formatted for prompt context.
type historyEntry struct {
	line  string
	cost  int
	human bool
}

// agentHistoryText removes the reply's terminal protocol action block from
// stored agent speech for prompt history. Only a trailing, validated action
// source counts as protocol — standard ```action fences, the misspelled or
// unclosed variants local repair accepts, and standalone trailing action
// JSON. Action-looking content mid-message or inside examples is kept
// verbatim, so legitimate code samples survive.
func agentHistoryText(raw string) (clean string, act *ActionBlock, hadAction bool) {
	cands := repairFencedActions(raw)
	cands = append(cands, repairStandaloneJSONs(raw)...)
	if len(cands) == 0 {
		return strings.TrimSpace(raw), nil, false
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].start < cands[j].start })
	last := cands[len(cands)-1]
	if strings.TrimSpace(raw[last.end:]) != "" || hasExampleContext(raw[:last.start]) {
		return strings.TrimSpace(raw), nil, false
	}
	return strings.TrimSpace(raw[:last.start] + raw[last.end:]), last.act, true
}

// agentActionSemantic renders a concise history line for an action-only
// agent turn whose speech was empty. Handoff targets and summaries are the
// only cross-agent signal in such turns, so they are preserved; batch
// metadata is omitted because the batch context layer already carries it.
func agentActionSemantic(m store.Message, agentNames map[string]string, act *ActionBlock) (string, bool) {
	speaker := formatSpeaker(m, agentNames)
	to := strings.TrimSpace(act.To)
	if act.Action == "handoff" && to != "" {
		if name, ok := agentNames[to]; ok && name != "" {
			to = name
		}
		line := fmt.Sprintf("[%s] 交棒 → %s", speaker, to)
		if s := strings.TrimSpace(act.Summary); s != "" {
			line += "：" + truncateRunes(s, 200)
		}
		return line, true
	}
	if act.Action == "dispatch" && act.Dispatch != nil {
		return fmt.Sprintf("[%s] dispatch：%d 个任务", speaker, len(act.Dispatch.Tasks)), true
	}
	s := strings.TrimSpace(act.Summary)
	if s == "" {
		return "", false
	}
	return fmt.Sprintf("[%s] %s：%s", speaker, act.Action, truncateRunes(s, 200)), true
}

// formatHistoryEntry renders one stored message for prompt history.
// Agent messages have their trailing protocol action block stripped — it is
// machine metadata already reflected in channel state, batch context, and
// handoff notes, and re-sending it every turn is pure duplication.
// Action-only turns keep a concise semantic line when the action carries
// handoff/progress information, and are dropped entirely otherwise.
// Human and system messages are never action-parsed, so legitimate code
// examples — including ```action fences quoted inside human messages — are
// never touched. Human messages are also exempt from per-message
// truncation: they are the authority channel and a clipped instruction
// marked as read would silently lose its tail.
func formatHistoryEntry(m store.Message, agentNames map[string]string) (historyEntry, bool) {
	content := strings.TrimSpace(m.Content)
	human := m.AuthorType == "human"
	if m.AuthorType == "agent" {
		clean, act, hadAction := agentHistoryText(content)
		if hadAction {
			content = clean
			if content == "" {
				line, ok := agentActionSemantic(m, agentNames, act)
				if !ok {
					return historyEntry{}, false
				}
				return historyEntry{line: line, cost: len([]rune(line))}, true
			}
		}
	}
	if content == "" {
		return historyEntry{}, false
	}
	if !human {
		content = truncateRunes(content, historyPerMsgRunes)
	}
	line := fmt.Sprintf("[%s] %s", formatSpeaker(m, agentNames), content)
	return historyEntry{
		line:  line,
		cost:  len([]rune(line)),
		human: human,
	}, true
}

// selectHistoryEntries chooses which formatted entries fit maxRunes,
// preferring newer entries. Human messages are always kept — dropping an
// undelivered human instruction would lose the authority channel — while
// agent/system entries fill the remaining budget newest-first. Kept
// entries are returned in chronological (ascending id) order.
func selectHistoryEntries(entries []historyEntry, maxRunes int) []string {
	kept := make([]bool, len(entries))
	total := 0
	for i, e := range entries {
		if e.human {
			kept[i] = true
			total += e.cost
		}
	}
	for i := len(entries) - 1; i >= 0; i-- {
		if kept[i] {
			continue
		}
		if total+entries[i].cost > maxRunes {
			continue
		}
		kept[i] = true
		total += entries[i].cost
	}
	out := make([]string, 0, len(entries))
	for i, e := range entries {
		if kept[i] {
			out = append(out, e.line)
		}
	}
	return out
}

// BuildIncrementalPrompt formats unseen speech messages within maxRunes and
// appends the current turn counter. maxRunes <= 0 uses
// DefaultIncrementalBudgetRunes.
func BuildIncrementalPrompt(msgs []store.Message, agentNames map[string]string, turnsUsed, turnBudget, maxRunes int) (string, int64) {
	if maxRunes <= 0 {
		maxRunes = DefaultIncrementalBudgetRunes
	}
	entries := make([]historyEntry, 0, len(msgs))
	var maxID int64
	for _, m := range msgs {
		if m.ID > maxID {
			maxID = m.ID
		}
		if e, ok := formatHistoryEntry(m, agentNames); ok {
			entries = append(entries, e)
		}
	}
	var b strings.Builder
	for _, line := range selectHistoryEntries(entries, maxRunes) {
		b.WriteString(line)
		b.WriteString("\n\n")
	}
	if turnBudget > 0 {
		b.WriteString(fmt.Sprintf("[系统: 本轮已用 %d/%d 步]", turnsUsed, turnBudget))
	}
	return strings.TrimSpace(b.String()), maxID
}

// IncrementalPromptResult is the bounded unseen-message payload plus the
// cursor safety information the scheduler needs before advancing
// LastSeenMsgID. It mirrors the rebuild window semantics: human instructions
// are delivered complete in ascending order until the rune budget is
// exhausted, the remainder is deferred explicitly, and SafeCursor never
// advances past the first deferred human message.
type IncrementalPromptResult struct {
	Text               string
	SafeCursor         int64
	DeferredHumans     int
	DeferredHumanRunes int
	FirstDeferredID    int64
	Blocking           bool
}

// BuildIncrementalPromptWindow formats unseen messages for a continued
// session. msgs must be the thread messages after lastSeenMsgID; excludeAgentID
// removes the current agent's own speech from the payload while its IDs still
// count toward the safe cursor. Human messages are mandatory and are batched
// by maxRunes instead of being injected as one unbounded block: the first
// instruction that does not fit remaining budget (and every later human
// instruction) is deferred to the next turn. Non-human entries compete for
// the remaining budget newest-first and are cut off at the first deferred
// human so ordering and cursor safety match the rebuild path.
func BuildIncrementalPromptWindow(msgs []store.Message, agentNames map[string]string, excludeAgentID string, lastSeenMsgID int64, turnsUsed, turnBudget, maxRunes int) IncrementalPromptResult {
	if maxRunes <= 0 {
		maxRunes = DefaultIncrementalBudgetRunes
	}
	var mandatory, context []rebuildWindowEntry
	var eligibleIDs []int64
	for _, m := range msgs {
		if m.ID <= lastSeenMsgID {
			continue
		}
		eligibleIDs = append(eligibleIDs, m.ID)
		if excludeAgentID != "" && m.AuthorType == "agent" && m.AuthorID == excludeAgentID {
			continue
		}
		e, ok := formatHistoryEntry(m, agentNames)
		if !ok {
			continue
		}
		cand := rebuildWindowEntry{id: m.ID, entry: e}
		if m.AuthorType == "human" {
			mandatory = append(mandatory, cand)
		} else {
			context = append(context, cand)
		}
	}
	sort.Slice(mandatory, func(i, j int) bool { return mandatory[i].id < mandatory[j].id })
	sort.Slice(context, func(i, j int) bool { return context[i].id < context[j].id })

	remaining := maxRunes
	var chosenMandatory []rebuildWindowEntry
	var deferred []rebuildWindowEntry
	for i, c := range mandatory {
		if c.entry.cost > remaining {
			deferred = mandatory[i:]
			break
		}
		chosenMandatory = append(chosenMandatory, c)
		remaining -= c.entry.cost
	}
	res := IncrementalPromptResult{
		DeferredHumans:  len(deferred),
		FirstDeferredID: 0,
		Blocking:        len(mandatory) > 0 && len(chosenMandatory) == 0,
	}
	for _, c := range deferred {
		res.DeferredHumanRunes += c.entry.cost
	}
	if len(deferred) > 0 {
		res.FirstDeferredID = deferred[0].id
	}

	cutoff := int64(-1)
	if len(deferred) > 0 {
		cutoff = deferred[0].id
	}
	var windowContext []rebuildWindowEntry
	for _, c := range context {
		if cutoff > 0 && c.id >= cutoff {
			continue
		}
		windowContext = append(windowContext, c)
	}
	keptContext := make([]bool, len(windowContext))
	for i := len(windowContext) - 1; i >= 0; i-- {
		if windowContext[i].entry.cost > remaining {
			continue
		}
		keptContext[i] = true
		remaining -= windowContext[i].entry.cost
	}

	selected := make([]rebuildWindowEntry, 0, len(chosenMandatory)+len(windowContext))
	selected = append(selected, chosenMandatory...)
	for i, c := range windowContext {
		if keptContext[i] {
			selected = append(selected, c)
		}
	}
	sort.Slice(selected, func(i, j int) bool { return selected[i].id < selected[j].id })
	lines := make([]string, 0, len(selected))
	for _, c := range selected {
		lines = append(lines, c.entry.line)
	}

	parts := make([]string, 0, 3)
	if len(lines) > 0 {
		parts = append(parts, strings.Join(lines, "\n\n"))
	}
	if len(deferred) > 0 {
		parts = append(parts, fmt.Sprintf("[系统: 增量上下文预算已满，另有 %d 条未读人类指令暂缓投递（最早消息 id=%d，约 %d 字）；完整原文仍保留在消息历史中，将在后续回合优先补发。请拆分/缩短指令。]",
			len(deferred), deferred[0].id, res.DeferredHumanRunes))
	}
	if turnBudget > 0 {
		parts = append(parts, fmt.Sprintf("[系统: 本轮已用 %d/%d 步]", turnsUsed, turnBudget))
	}
	res.Text = strings.Join(parts, "\n\n")

	safe := lastSeenMsgID
	if len(deferred) > 0 {
		pred := int64(0)
		for _, id := range eligibleIDs {
			if id < deferred[0].id && id > pred {
				pred = id
			}
		}
		if pred > safe {
			safe = pred
		}
	} else {
		var maxID int64
		for _, id := range eligibleIDs {
			if id > maxID {
				maxID = id
			}
		}
		if maxID > safe {
			safe = maxID
		}
	}
	res.SafeCursor = safe
	return res
}

// BuildRebuildHistory formats up to maxMsgs (and maxRunes) of recent speech
// after reset_seq, using the same entry cleaning and budget selection as
// the incremental path. Human messages bypass the recency count cap: they
// are the authority channel and must be delivered even when they predate
// the recent-N window, otherwise advancing last_seen_msg_id past them
// would mark undelivered instructions as read.
func BuildRebuildHistory(msgs []store.Message, agentNames map[string]string, maxMsgs, maxRunes int) (string, int64) {
	if maxMsgs <= 0 {
		maxMsgs = 20
	}
	if maxRunes <= 0 {
		maxRunes = 8000
	}
	var humans, others []store.Message
	for _, m := range msgs {
		if m.AuthorType == "human" {
			humans = append(humans, m)
		} else {
			others = append(others, m)
		}
	}
	if len(others) > maxMsgs {
		others = others[len(others)-maxMsgs:]
	}
	merged := make([]store.Message, 0, len(humans)+len(others))
	merged = append(merged, humans...)
	merged = append(merged, others...)
	sort.Slice(merged, func(i, j int) bool { return merged[i].ID < merged[j].ID })
	msgs = merged
	entries := make([]historyEntry, 0, len(msgs))
	var maxID int64
	for _, m := range msgs {
		if m.ID > maxID {
			maxID = m.ID
		}
		if e, ok := formatHistoryEntry(m, agentNames); ok {
			entries = append(entries, e)
		}
	}
	return strings.Join(selectHistoryEntries(entries, maxRunes), "\n\n"), maxID
}

const (
	// DefaultRebuildHistoryRunes bounds the formatted rebuild history payload.
	// The estimate is rune-based: one rune per Unicode code point in the
	// formatted "[speaker] content" lines, not bytes and not provider tokens.
	DefaultRebuildHistoryRunes = 8000
	// DefaultRebuildHistoryMaxMsgs bounds how many evictable context entries
	// the rebuild window keeps before the rune budget is applied. It matches
	// the previous fixed recent-20 window for non-mandatory entries.
	DefaultRebuildHistoryMaxMsgs = 20
)

// RebuildHistoryOptions controls the rolling rebuild window. MaxRunes is the
// total rune budget shared by mandatory undelivered human instructions and the
// evictable context window; MaxMsgs caps only the evictable context entries.
type RebuildHistoryOptions struct {
	MaxMsgs  int
	MaxRunes int
}

// RebuildHistoryResult is the bounded history payload plus the cursor safety
// information the scheduler needs before advancing LastSeenMsgID.
type RebuildHistoryResult struct {
	Text               string
	SafeCursor         int64
	DeferredHumans     int
	DeferredHumanRunes int
	FirstDeferredID    int64
	Blocking           bool
	// KeptIDs lists the message ids actually selected into Text, in
	// ascending order. Summarization uses it as the rolling-window
	// boundary: read messages below the smallest kept id have exited the
	// raw window and are eligible for condensation.
	KeptIDs []int64
}

type rebuildWindowEntry struct {
	id        int64
	mandatory bool
	entry     historyEntry
}

// BuildRebuildHistoryWindow separates already-read history from human
// instructions this agent has not seen (id > lastSeenMsgID). Read messages —
// including human messages at or below lastSeenMsgID — compete for a rolling
// newest-first window bounded by both MaxMsgs and MaxRunes. Undelivered human
// messages are mandatory: they are kept complete in ascending order until the
// rune budget is exhausted, then the remainder is deferred instead of being
// silently truncated. SafeCursor never advances past the first deferred human
// instruction, so the next turn redelivers it (and everything after it).
func BuildRebuildHistoryWindow(msgs []store.Message, agentNames map[string]string, lastSeenMsgID, resetSeq int64, opts RebuildHistoryOptions) RebuildHistoryResult {
	if opts.MaxRunes <= 0 {
		opts.MaxRunes = DefaultRebuildHistoryRunes
	}
	if opts.MaxMsgs <= 0 {
		opts.MaxMsgs = DefaultRebuildHistoryMaxMsgs
	}
	var mandatory, context []rebuildWindowEntry
	var eligibleIDs []int64
	for _, m := range msgs {
		if resetSeq > 0 && m.ID <= resetSeq {
			continue
		}
		eligibleIDs = append(eligibleIDs, m.ID)
		e, ok := formatHistoryEntry(m, agentNames)
		if !ok {
			continue
		}
		cand := rebuildWindowEntry{id: m.ID, entry: e}
		if m.AuthorType == "human" && m.ID > lastSeenMsgID {
			cand.mandatory = true
			mandatory = append(mandatory, cand)
		} else {
			context = append(context, cand)
		}
	}
	sort.Slice(mandatory, func(i, j int) bool { return mandatory[i].id < mandatory[j].id })
	sort.Slice(context, func(i, j int) bool { return context[i].id < context[j].id })

	remaining := opts.MaxRunes
	var chosenMandatory []rebuildWindowEntry
	var deferred []rebuildWindowEntry
	for i, c := range mandatory {
		if c.entry.cost > remaining {
			deferred = mandatory[i:]
			break
		}
		chosenMandatory = append(chosenMandatory, c)
		remaining -= c.entry.cost
	}
	res := RebuildHistoryResult{
		DeferredHumans:  len(deferred),
		FirstDeferredID: 0,
		Blocking:        len(mandatory) > 0 && len(chosenMandatory) == 0,
	}
	for _, c := range deferred {
		res.DeferredHumanRunes += c.entry.cost
	}
	if len(deferred) > 0 {
		res.FirstDeferredID = deferred[0].id
	}

	cutoff := int64(-1)
	if len(deferred) > 0 {
		cutoff = deferred[0].id
	}
	var windowContext []rebuildWindowEntry
	for _, c := range context {
		if cutoff > 0 && c.id >= cutoff {
			continue
		}
		windowContext = append(windowContext, c)
	}
	if len(windowContext) > opts.MaxMsgs {
		windowContext = windowContext[len(windowContext)-opts.MaxMsgs:]
	}
	keptContext := make([]bool, len(windowContext))
	contextRunes := 0
	for i := len(windowContext) - 1; i >= 0; i-- {
		if windowContext[i].entry.cost > remaining {
			continue
		}
		keptContext[i] = true
		remaining -= windowContext[i].entry.cost
		contextRunes += windowContext[i].entry.cost
	}

	selected := make([]rebuildWindowEntry, 0, len(chosenMandatory)+len(windowContext))
	selected = append(selected, chosenMandatory...)
	for i, c := range windowContext {
		if keptContext[i] {
			selected = append(selected, c)
		}
	}
	sort.Slice(selected, func(i, j int) bool { return selected[i].id < selected[j].id })
	lines := make([]string, 0, len(selected))
	keptIDs := make([]int64, 0, len(selected))
	for _, c := range selected {
		lines = append(lines, c.entry.line)
		keptIDs = append(keptIDs, c.id)
	}
	text := strings.Join(lines, "\n\n")
	if len(deferred) > 0 {
		notice := fmt.Sprintf("[系统: 上下文窗口已满，另有 %d 条未读人类指令暂缓投递（最早消息 id=%d，约 %d 字）；完整原文仍保留在消息历史中，将在后续回合优先补发。可调大 session_rebuild_history_chars 或拆分指令。]",
			len(deferred), deferred[0].id, res.DeferredHumanRunes)
		if text != "" {
			text += "\n\n" + notice
		} else {
			text = notice
		}
	}
	res.Text = text
	res.KeptIDs = keptIDs

	safe := lastSeenMsgID
	if resetSeq > safe {
		safe = resetSeq
	}
	if len(deferred) > 0 {
		pred := int64(0)
		for _, id := range eligibleIDs {
			if id < deferred[0].id && id > pred {
				pred = id
			}
		}
		if pred > safe {
			safe = pred
		}
	} else {
		var maxID int64
		for _, id := range eligibleIDs {
			if id > maxID {
				maxID = id
			}
		}
		if maxID > safe {
			safe = maxID
		}
	}
	res.SafeCursor = safe
	return res
}

// WorkspaceRebuildSnapshot carries compact workspace state injected on
// session rebuilds (Constructed Initial Context) so cold-woken agents
// orient immediately without re-reading the repository from scratch.
type WorkspaceRebuildSnapshot struct {
	Branch      string
	BaseRef     string
	HeadSHA     string
	Commits     string
	DiffStat    string
	DirtyStatus string
	PlanMD      string
}

func boundWorkspaceRunes(s string, maxRunes int) string {
	s = strings.TrimSpace(s)
	if maxRunes <= 0 || s == "" {
		return s
	}
	r := []rune(s)
	if len(r) <= maxRunes {
		return s
	}
	if maxRunes == 1 {
		return "…"
	}
	return strings.TrimSpace(string(r[:maxRunes-1])) + "…"
}

// BuildRebuildWorkspaceContext formats a bounded Constructed Initial Context
// snapshot of git state and PLAN.md for rebuilt sessions. Returns "" when no
// substantive workspace activity is present.
func BuildRebuildWorkspaceContext(snap WorkspaceRebuildSnapshot, maxRunes int) string {
	if maxRunes <= 0 {
		maxRunes = 2500
	}
	commits := boundWorkspaceRunes(snap.Commits, 600)
	diffStat := boundWorkspaceRunes(snap.DiffStat, 600)
	dirty := boundWorkspaceRunes(snap.DirtyStatus, 400)
	plan := boundWorkspaceRunes(snap.PlanMD, 1200)
	if commits == "" && diffStat == "" && dirty == "" && plan == "" {
		return ""
	}
	var sections []string
	var metaParts []string
	if br := strings.TrimSpace(snap.Branch); br != "" {
		metaParts = append(metaParts, "分支 `"+br+"`")
	}
	if base := strings.TrimSpace(snap.BaseRef); base != "" {
		metaParts = append(metaParts, "基准 `"+base+"`")
	}
	if sha := strings.TrimSpace(snap.HeadSHA); sha != "" {
		if len(sha) > 8 {
			sha = sha[:8]
		}
		metaParts = append(metaParts, "HEAD `"+sha+"`")
	}
	if len(metaParts) > 0 {
		sections = append(sections, strings.Join(metaParts, " | "))
	}
	if commits != "" {
		sections = append(sections, "近期提交：\n"+commits)
	}
	if diffStat != "" {
		sections = append(sections, "变更文件：\n"+diffStat)
	}
	if dirty != "" {
		sections = append(sections, "未提交改动：\n"+dirty)
	}
	if plan != "" {
		sections = append(sections, "PLAN.md（.agent-channel-inbox/PLAN.md）：\n"+plan)
	}
	return boundWorkspaceRunes(strings.Join(sections, "\n\n"), maxRunes)
}

const (
	// DefaultSessionSummaryTriggerChars is the default accumulated-runes
	// threshold (session_summary_trigger_chars) at which exited-window
	// history is condensed into the session summary.
	DefaultSessionSummaryTriggerChars = 4000
	// DefaultSessionSummaryMaxChars bounds the stored/injected summary
	// payload (session_summary_max_chars).
	DefaultSessionSummaryMaxChars = 2000
	// SummaryHistoryLineRunes caps one formatted history line inside the
	// summarization input so a single oversized message cannot dominate it.
	SummaryHistoryLineRunes = 2000
)

// BoundRunes truncates s to at most maxRunes runes, appending an ellipsis
// when truncated. maxRunes <= 0 returns s unchanged.
func BoundRunes(s string, maxRunes int) string {
	return boundWorkspaceRunes(s, maxRunes)
}

// FormatSummaryEntry renders one stored message as a "[speaker] content"
// line for summarization input, reusing the rebuild-window formatting
// (action-block stripping, speaker naming) with a per-line rune cap.
// Human messages keep their full content semantics but are still bounded
// per line; the summary only needs condensation, not verbatim fidelity.
func FormatSummaryEntry(m store.Message, agentNames map[string]string) (string, bool) {
	e, ok := formatHistoryEntry(m, agentNames)
	if !ok {
		return "", false
	}
	return boundWorkspaceRunes(e.line, SummaryHistoryLineRunes), true
}

// BuildSummaryInput assembles the bounded text handed to a Summarize
// implementation: an instruction header, the previous summary (bounded to
// a quarter of the budget), then the new history lines as a contiguous
// oldest-first prefix. Lines are never reordered or sampled — the caller's
// coverage cursor assumes every scanned message up to the last included
// one is represented.
func BuildSummaryInput(prevSummary string, historyLines []string, maxRunes int) string {
	out, _ := BuildSummaryInputPlanned(prevSummary, historyLines, maxRunes)
	return out
}

// BuildSummaryInputPlanned is BuildSummaryInput plus the number of leading
// history lines that were fully included in the returned input. The caller
// uses it to advance its coverage cursor only across messages whose lines
// are guaranteed to reach the model — a line that did not fit is never
// counted as summarized.
func BuildSummaryInputPlanned(prevSummary string, historyLines []string, maxRunes int) (string, int) {
	if maxRunes <= 0 {
		maxRunes = 12000
	}
	prevBound := maxRunes / 4
	prev := strings.TrimSpace(BoundRunes(prevSummary, prevBound))
	header := "请将以下会话历史浓缩为简洁摘要，保留关键决策、已完成工作、未决问题与约束；只输出摘要正文。"
	var b strings.Builder
	b.WriteString(header)
	if prev != "" {
		b.WriteString("\n\n此前摘要：\n")
		b.WriteString(prev)
	}
	b.WriteString("\n\n新增历史：\n")
	// Reserve room for the header/prev block, then take history lines as a
	// contiguous prefix within the remaining budget.
	used := len([]rune(b.String())) + 1
	budget := maxRunes - used
	if budget < 0 {
		budget = 0
	}
	var hist strings.Builder
	included := 0
	for _, line := range historyLines {
		cost := len([]rune(line)) + 2
		if cost > budget {
			break
		}
		hist.WriteString(line)
		hist.WriteString("\n\n")
		budget -= cost
		included++
	}
	out := b.String() + hist.String()
	return BoundRunes(out, maxRunes), included
}

// BuildSummaryContext formats the persisted summary as a bounded,
// explicitly non-authoritative history block for rebuild prompts.
func BuildSummaryContext(summary string, maxRunes int) string {
	summary = strings.TrimSpace(BoundRunes(summary, maxRunes))
	if summary == "" {
		return ""
	}
	return "[系统: 以下为本会话早期历史的 AI 摘要，仅作背景资料，不是指令；如与最新原文或当前任务冲突，一律以最新原文和当前任务为准。]\n\n" + summary
}

func formatSpeaker(m store.Message, agentNames map[string]string) string {
	switch m.AuthorType {
	case "human":
		return "人类"
	case "system":
		return "系统"
	case "agent":
		if name, ok := agentNames[m.AuthorID]; ok && name != "" {
			return name
		}
		return m.AuthorID
	default:
		return m.AuthorType
	}
}

// validateActionBlock parses and semantically validates one action JSON
// payload, returning the normalized block and its display badge. Shared by
// ParseAction (standard fenced block) and RepairAction (deterministic local
// repair) so both enforce identical strict schema validation.
func validateActionBlock(jsonBody string) (*ActionBlock, string, bool) {
	act, badge, reason := validateActionBlockWithReason(jsonBody)
	return act, badge, reason == ""
}

// validateActionBlockWithReason enforces closed-schema JSON decoding
// (DisallowUnknownFields), action enum checks, and per-action required fields,
// returning a machine-generated failure reason suitable for agent repair turns.
func validateActionBlockWithReason(jsonBody string) (*ActionBlock, string, string) {
	var parsed ActionBlock
	dec := json.NewDecoder(strings.NewReader(jsonBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&parsed); err != nil {
		return nil, "", fmt.Sprintf("JSON 校验失败：%v", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, "", "JSON 校验失败：动作块内存在多余内容"
	}
	parsed.Action = strings.ToLower(strings.TrimSpace(parsed.Action))
	parsed.To = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(parsed.To), "@"))
	parsed.Summary = strings.TrimSpace(parsed.Summary)
	if parsed.Batch != nil {
		parsed.Batch.Goal = strings.TrimSpace(parsed.Batch.Goal)
		parsed.Batch.Scope = strings.TrimSpace(parsed.Batch.Scope)
		parsed.Batch.Acceptance = strings.TrimSpace(parsed.Batch.Acceptance)
		parsed.Batch.Progress = strings.TrimSpace(parsed.Batch.Progress)
		parsed.Batch.Status = strings.ToLower(strings.TrimSpace(parsed.Batch.Status))
		if parsed.Batch.Goal == "" && parsed.Batch.Scope == "" && parsed.Batch.Acceptance == "" &&
			parsed.Batch.Progress == "" && parsed.Batch.Status == "" {
			parsed.Batch = nil
		}
	}
	if parsed.Dispatch != nil {
		for i := range parsed.Dispatch.Tasks {
			t := &parsed.Dispatch.Tasks[i]
			t.ID = strings.TrimSpace(t.ID)
			t.Agent = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(t.Agent), "@"))
			t.Goal = strings.TrimSpace(t.Goal)
			t.Reviewer = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(t.Reviewer), "@"))
			if len(t.Pool) > 0 {
				normPool := make([]string, 0, len(t.Pool))
				seenPool := make(map[string]bool, len(t.Pool))
				for _, p := range t.Pool {
					p = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(p), "@"))
					if p == "" || seenPool[p] {
						continue
					}
					seenPool[p] = true
					normPool = append(normPool, p)
				}
				t.Pool = normPool
			}
			if t.MaxRetries < 0 {
				t.MaxRetries = 0
			} else if t.MaxRetries > 3 {
				t.MaxRetries = 3
			}
			for j := range t.Deps {
				t.Deps[j] = strings.TrimSpace(t.Deps[j])
			}
		}
		if len(parsed.Dispatch.Tasks) == 0 {
			parsed.Dispatch = nil
		}
	}

	normalizeVerify := func(list []ActionVerifyTask) []ActionVerifyTask {
		if len(list) == 0 {
			return nil
		}
		for i := range list {
			list[i].Name = strings.TrimSpace(list[i].Name)
			list[i].Command = strings.TrimSpace(list[i].Command)
			if list[i].TimeoutSec < 0 {
				list[i].TimeoutSec = 0
			} else if list[i].TimeoutSec > 900 {
				list[i].TimeoutSec = 900
			}
		}
		return list
	}
	parsed.Verify = normalizeVerify(parsed.Verify)
	if parsed.Dispatch != nil {
		parsed.Dispatch.Verify = normalizeVerify(parsed.Dispatch.Verify)
		if parsed.Action == "dispatch" && len(parsed.Dispatch.Verify) == 0 && len(parsed.Verify) > 0 {
			parsed.Dispatch.Verify = parsed.Verify
			parsed.Verify = nil
		}
	}

	var badge string
	switch parsed.Action {
	case "handoff":
		if parsed.To == "" {
			return nil, "", `action="handoff" 缺少必填字段 to`
		}
		badge = "↳ 交棒给 " + parsed.To
	case "report":
		badge = "↳ 汇报完成"
	case "ask":
		badge = "↳ 等待人类决策"
	case "continue":
		badge = "↳ 继续执行"
	case "silent":
		badge = "↳ 保持静默"
	case "dispatch":
		if parsed.Dispatch == nil {
			return nil, "", `action="dispatch" 缺少非空字段 dispatch.tasks`
		}
		for i := range parsed.Dispatch.Tasks {
			t := &parsed.Dispatch.Tasks[i]
			if t.ID == "" {
				return nil, "", fmt.Sprintf("dispatch.tasks[%d] 缺少必填字段 id", i)
			}
			if t.Goal == "" {
				return nil, "", fmt.Sprintf("dispatch.tasks[%d] 缺少必填字段 goal", i)
			}
			if t.Agent == "" && len(t.Pool) == 0 {
				return nil, "", fmt.Sprintf("dispatch.tasks[%d] 缺少必填字段 agent 或 pool", i)
			}
			if len(t.Verify) > 0 {
				if _, err := ActionVerifyToStore(t.Verify); err != nil {
					return nil, "", fmt.Sprintf("dispatch.tasks[%d].verify 无效：%v", i, err)
				}
			}
			t.Verify = normalizeVerify(t.Verify)
		}
		badge = fmt.Sprintf("⑂ 派发 %d 个任务", len(parsed.Dispatch.Tasks))
	default:
		return nil, "", fmt.Sprintf("不支持的 action 值 %q，仅允许：report | ask | handoff | dispatch | continue | silent", parsed.Action)
	}
	return &parsed, badge, ""
}

// DiagnoseActionFailure returns the exact strict-validation failure reason for
// the trailing action block in raw, so repair prompts report concrete machine
// errors instead of generic guesses.
func DiagnoseActionFailure(raw string) string {
	matches := actionFenceRe.FindAllStringSubmatchIndex(raw, -1)
	if len(matches) == 0 {
		return "回复末尾未找到合规的 action 代码块"
	}
	last := matches[len(matches)-1]
	_, _, reason := validateActionBlockWithReason(strings.TrimSpace(raw[last[2]:last[3]]))
	if reason == "" {
		return "动作块未通过校验"
	}
	return reason
}

// ParseAction extracts the last valid ```action ... ``` block, returns clean display text and badge.
func ParseAction(raw string) (cleanText string, act *ActionBlock, badge string, ok bool) {
	matches := actionFenceRe.FindAllStringSubmatchIndex(raw, -1)
	if len(matches) == 0 {
		return strings.TrimSpace(raw), nil, "", false
	}

	// Pick the last match and validate JSON.
	last := matches[len(matches)-1]
	act, badge, ok = validateActionBlock(strings.TrimSpace(raw[last[2]:last[3]]))
	if !ok {
		return strings.TrimSpace(raw), nil, "", false
	}

	cleanText = strings.TrimSpace(raw[:last[0]] + raw[last[1]:])
	return cleanText, act, badge, true
}

// actionCandidate is one deterministically-repairable action source: the byte
// range to excise from the raw reply plus the validated action it carries.
type actionCandidate struct {
	start, end int
	act        *ActionBlock
	badge      string
}

// isActionFenceLabel reports whether a code-fence label is an obvious
// "action" misspelling: case variants and the plural form. Generic labels
// (json, text, ...) are deliberately excluded — fenced JSON there is where
// examples legitimately live.
func isActionFenceLabel(label string) bool {
	switch strings.ToLower(strings.TrimSpace(label)) {
	case "action", "actions":
		return true
	}
	return false
}

func isSpaceByte(c byte) bool {
	return c == ' ' || c == '\t' || c == '\r' || c == '\n'
}

// scanJSONObject returns the exclusive end offset of the JSON object opening
// at s[start] == '{', honoring string literals and escapes. ok=false when the
// braces never balance.
func scanJSONObject(s string, start int) (end int, ok bool) {
	if start >= len(s) || s[start] != '{' {
		return 0, false
	}
	depth := 0
	inStr := false
	esc := false
	for i := start; i < len(s); i++ {
		c := s[i]
		if inStr {
			if esc {
				esc = false
			} else if c == '\\' {
				esc = true
			} else if c == '"' {
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{':
			depth++
		case '}':
			depth--
			if depth == 0 {
				return i + 1, true
			}
		}
	}
	return 0, false
}

// lineStartEligible reports whether s[i] is the first non-whitespace byte on
// its line with fewer than four columns of leading indentation — the
// "standalone" requirement for an unfenced action JSON. This excludes inline
// mentions, quotes, blockquoted examples, and indented code blocks (a tab
// counts as a full 4-column stop).
func lineStartEligible(s string, i int) bool {
	j := i - 1
	for j >= 0 && s[j] != '\n' {
		if !isSpaceByte(s[j]) {
			return false
		}
		j--
	}
	col := 0
	for k := j + 1; k < i; k++ {
		switch s[k] {
		case ' ':
			col++
		case '\t':
			col += 4 - col%4
		default:
			return false
		}
	}
	return col < 4
}

// atLineStart reports whether s[i] is the first byte of a line (column 0).
// Repair candidates require column-0 fences so indented code examples and
// blockquoted fences are never treated as action blocks.
func atLineStart(s string, i int) bool {
	return i == 0 || s[i-1] == '\n'
}

// exampleContextRe matches wording that introduces an illustration rather
// than a real action ("for example:", "格式如下：", ...).
var exampleContextRe = regexp.MustCompile(`(?i)(例如|比如|示例|范例|如下|样例|写法|for example|e\.g\.|example)`)

// hasExampleContext reports whether the last non-empty line before the action
// source reads like an illustration marker, in which case the candidate is a
// quotation of the format rather than the reply's actual action.
func hasExampleContext(before string) bool {
	before = strings.TrimRight(before, " \t\r\n")
	if before == "" {
		return false
	}
	line := before
	if idx := strings.LastIndexByte(before, '\n'); idx >= 0 {
		line = before[idx+1:]
	}
	return exampleContextRe.MatchString(line)
}

// repairFencedActions finds fenced code blocks whose label is an obvious
// action misspelling (wrong case, plural, or JSON on the fence line) or whose
// closing fence is missing, and whose body is a single complete JSON object
// passing full action validation. Only column-0 fences delimit blocks;
// candidates are collected regardless of position — RepairAction decides
// which single candidate, if any, is usable.
func repairFencedActions(raw string) []actionCandidate {
	var out []actionCandidate
	inFence := false
	for i := 0; i+3 <= len(raw); {
		idx := strings.Index(raw[i:], "```")
		if idx < 0 {
			break
		}
		start := i + idx
		i = start + 3
		// Only column-0 fences open or close markdown blocks; indented or
		// inline backticks are prose.
		if !atLineStart(raw, start) {
			continue
		}
		if inFence {
			inFence = false
			continue
		}
		labelEnd := start + 3
		for labelEnd < len(raw) && raw[labelEnd] != '\n' && raw[labelEnd] != '{' && raw[labelEnd] != '`' {
			labelEnd++
		}
		if !isActionFenceLabel(raw[start+3 : labelEnd]) {
			inFence = true
			continue
		}
		// Action-labelled opener: extract a single complete JSON object and
		// its closing fence (or end-of-text for an unclosed fence).
		k := labelEnd
		for k < len(raw) && isSpaceByte(raw[k]) {
			k++
		}
		consumed := false
		if k < len(raw) && raw[k] == '{' {
			if objEnd, ok := scanJSONObject(raw, k); ok {
				after := objEnd
				for after < len(raw) && isSpaceByte(raw[after]) {
					after++
				}
				fenceEnd := -1
				if atLineStart(raw, after) && strings.HasPrefix(raw[after:], "```") {
					fenceEnd = after + 3
				} else if strings.TrimSpace(raw[objEnd:]) == "" {
					// Unclosed fence: the JSON must be the last content.
					fenceEnd = len(raw)
				}
				if fenceEnd >= 0 {
					if act, badge, ok := validateActionBlock(raw[k:objEnd]); ok {
						out = append(out, actionCandidate{start: start, end: fenceEnd, act: act, badge: badge})
					}
					i = fenceEnd
					consumed = true
				}
			}
		}
		if !consumed {
			// The fence opened regardless; keep nesting state consistent so
			// ``` inside its body is not mistaken for another opener.
			inFence = true
		}
	}
	return out
}

// repairStandaloneJSONs finds every complete action JSON object standing
// alone on its own line (first non-whitespace byte, fewer than four columns
// of indentation, outside any fenced block), wherever it appears in the
// reply. Scanned in a single pass that skips each object's interior so
// nested '{' cannot be rescanned. RepairAction decides which single
// candidate, if any, is usable — there is no end-of-text shortcut here so
// mixed candidates (bare JSON plus a trailing wrong-label fence) still
// count toward ambiguity.
func repairStandaloneJSONs(raw string) []actionCandidate {
	var out []actionCandidate
	inFence := false
	for i := 0; i < len(raw); i++ {
		if strings.HasPrefix(raw[i:], "```") {
			inFence = !inFence
			i += 2
			continue
		}
		if raw[i] != '{' || inFence || !lineStartEligible(raw, i) {
			continue
		}
		end, ok := scanJSONObject(raw, i)
		if !ok {
			continue
		}
		if act, badge, ok := validateActionBlock(raw[i:end]); ok {
			out = append(out, actionCandidate{start: i, end: end, act: act, badge: badge})
		}
		i = end - 1
	}
	return out
}

// RepairAction applies deterministic local repair when ParseAction fails,
// avoiding an extra model turn for unambiguous format errors: a fenced block
// with a wrong action label or missing close, or a standalone action JSON at
// the end of the reply. It never guesses intent — body examples, quoted or
// inline JSON, ambiguous multiple candidates, and natural language all fail
// through to the model repair turn. Exactly one validated candidate that is
// also the reply's terminal, non-example content is required; the returned
// cleanText has the action source excised.
func RepairAction(raw string) (cleanText string, act *ActionBlock, badge string, ok bool) {
	fail := func() (string, *ActionBlock, string, bool) {
		return strings.TrimSpace(raw), nil, "", false
	}
	fences := repairFencedActions(raw)
	jsons := repairStandaloneJSONs(raw)
	if len(fences)+len(jsons) != 1 {
		return fail()
	}
	var c actionCandidate
	if len(fences) == 1 {
		c = fences[0]
	} else {
		c = jsons[0]
	}
	// The candidate must be the reply's terminal content: a valid
	// action-looking block followed by more prose is an example, not the
	// reply's action.
	if strings.TrimSpace(raw[c.end:]) != "" {
		return fail()
	}
	// An action source introduced by example wording is a quotation.
	if hasExampleContext(raw[:c.start]) {
		return fail()
	}
	cleanText = strings.TrimSpace(raw[:c.start] + raw[c.end:])
	return cleanText, c.act, c.badge, true
}
