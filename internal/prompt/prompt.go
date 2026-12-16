package prompt

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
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

type ActionBlock struct {
	Action  string       `json:"action"`
	To      string       `json:"to,omitempty"`
	Summary string       `json:"summary,omitempty"`
	Batch   *ActionBatch `json:"batch,omitempty"`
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

// AssembleSystemPrompt builds the 5-layer system prompt from §8 with optional project MEMORY.md.
func AssembleSystemPrompt(agent store.Agent, teammates []store.Agent, channelPrompt, memoryText string) string {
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
	chBg := strings.TrimSpace(channelPrompt)
	if chBg == "" {
		chBg = "（无额外背景）"
	}
	memBlock := ""
	if trimmedMem := strings.TrimSpace(memoryText); trimmedMem != "" {
		memBlock = "\n\n项目长期记忆（跨会话沉淀，务必遵守）：\n" + trimmedMem
	}

	return fmt.Sprintf(`你是「%s」（@%s），一个多 Agent 协作频道里的成员。
频道最高决策者：人类（唯一拥有最终决策权）。

频道内当前可用的队友（handoff 的 to 只能从以下已启用成员中选择名称或 ID，严禁编造或填未启用成员）：
%s

频道背景（若有）：
%s%s

频道礼仪：
- 你的回复将公开发布在频道里。表达精简直接，不写长篇废话，不复述他人已知内容。
- 工作过程中的进度事件不会触发他人接话；只有正式发言末尾的动作块决定下一步流转。
- 复杂任务拆解后，负责规划的成员可将步骤与验收清单写入 .agent-channel-inbox/PLAN.md（已被 git 排除，不污染提交），负责实现的成员对照清单实现并勾选，负责审查的成员逐项核对。

你的职责（模式：%s）：
%s

回合协议（严格遵守）：
- 每次正式发言的最后一行必须附带一个动作块：
  `+"```action"+`
  {"action":"report","summary":"一句话结论"}
  `+"```"+`
- action 可选值：
  - report：已完成任务，或普通对话/问答已回复完毕，结束本轮；验收批次时附 "batch":{"status":"done"}；
  - ask：需要人类补充需求、确认方向、删改敏感数据或花钱时停下等待人类回复；
  - handoff：确实需要将工作转交给其他队友时使用，需填写 "to":"队友名称或ID"（必须精确匹配上方「频道内当前可用的队友」列表）；可附 "batch":{"goal":"批次目标","scope":"修改范围","acceptance":"验收条件","progress":"进度说明"} 创建新批次（自动接管并取消旧活动批次），或仅带 "progress"/"status" 向当前活动批次追加进度或标记 done|cancelled；
  - continue：你自己还未完成，需继续下一回合；可附 "batch":{"progress":"进度说明"} 在下一回合开始前更新当前批次进度（中断接续时以此为准）；
  - silent：无需发言，结束本轮。
- 批次协作（可选）：接手者每轮都会在提示词中看到当前批次的目标、范围、验收条件与最近进度；普通回合结束不会关闭批次。若提示词提示「上一回合超时中断」，请先核对批次进度与工作区改动，确认已完成步骤后从未完成处继续，避免重复执行。
- 遇阻退回：计划假设与实际不符、需要扩大修改范围，或同一项验证连续两次因同一原因失败时，用 handoff 退回负责统筹规划的队友（不带 goal，不新建批次），并在 batch.progress 记录失败证据、当前改动与待决策事项；进度会先于交棒落库，接手者可直接据此重规划。
- 日常寒暄、等待人类补充信息或回答完用户问题时，请使用 ask 或 report，不要随意 handoff。
- 禁止用 @ 代替动作块；没有合法动作块的回复将被系统退回补发。
- 同一问题在队友之间打回超过 2 次仍未收敛时，直接交棒给负责统筹规划的队友或使用 ask 请人类裁决。`,
		agent.Name, agent.ID, teamBlock, chBg, memBlock, agent.Mode, strings.TrimSpace(agent.RolePrompt))
}

// BuildActionRepairPrompt builds a repair prompt when an agent omits a valid ```action block,
// listing only currently enabled teammates and avoiding hardcoded example names.
func BuildActionRepairPrompt(agent store.Agent, teammates []store.Agent) string {
	var names []string
	for _, tm := range teammates {
		if tm.ID == agent.ID || !tm.Enabled {
			continue
		}
		names = append(names, fmt.Sprintf("%s(@%s)", tm.Name, tm.ID))
	}
	handoffHint := "当前无其他可用队友，请勿使用 handoff。"
	if len(names) > 0 {
		handoffHint = fmt.Sprintf("仅当确实需要转交队友时才使用 handoff，且 to 必须是以下可用队友之一：%s。", strings.Join(names, "、"))
	}
	return fmt.Sprintf("你的上一条发言缺少合法动作块，请仅输出一个合规的 ```action 代码块（不要重复正文）。\n"+
		"- 如果需要等人类回复或补充需求，用 ask；如果已回复完毕，用 report；\n"+
		"- %s\n"+
		"示例：\n```action\n{\"action\":\"ask\",\"summary\":\"等待人类进一步说明\"}\n```", handoffHint)
}

func BuildTurnIdentity(agent store.Agent) string {
	return fmt.Sprintf("[系统: 你是「%s」（@%s）。职责：%s]", agent.Name, agent.ID, summarizeRole(agent.RolePrompt, 160))
}

// BuildBatchContext renders the active batch block injected into every turn
// prompt so the owning agent sees goal/scope/acceptance/latest progress even
// after a daemon restart or session rebuild.
func BuildBatchContext(b store.ThreadBatch, ownerName string) string {
	goal := strings.TrimSpace(b.Goal)
	if goal == "" {
		return ""
	}
	owner := strings.TrimSpace(ownerName)
	if owner == "" {
		owner = b.OwnerAgentID
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "[系统: 当前批次「%s」（负责人：%s）", goal, owner)
	if scope := strings.TrimSpace(b.Scope); scope != "" {
		fmt.Fprintf(&sb, "\n范围：%s", scope)
	}
	if acceptance := strings.TrimSpace(b.Acceptance); acceptance != "" {
		fmt.Fprintf(&sb, "\n验收：%s", acceptance)
	}
	if progress := strings.TrimSpace(b.Progress); progress != "" {
		fmt.Fprintf(&sb, "\n最近进度：%s", progress)
	}
	sb.WriteString("]")
	return sb.String()
}

func ComputePromptHash(systemPrompt string) string {
	sum := sha256.Sum256([]byte(systemPrompt))
	return hex.EncodeToString(sum[:])
}

// BuildIncrementalPrompt formats unseen speech messages and appends current turn counter.
func BuildIncrementalPrompt(msgs []store.Message, agentNames map[string]string, turnsUsed, turnBudget int) (string, int64) {
	var b strings.Builder
	var maxID int64
	for _, m := range msgs {
		if m.ID > maxID {
			maxID = m.ID
		}
		speaker := formatSpeaker(m, agentNames)
		b.WriteString(fmt.Sprintf("[%s] %s\n\n", speaker, strings.TrimSpace(m.Content)))
	}
	if turnBudget > 0 {
		b.WriteString(fmt.Sprintf("[系统: 本轮已用 %d/%d 步]", turnsUsed, turnBudget))
	}
	return strings.TrimSpace(b.String()), maxID
}

// BuildRebuildHistory formats up to maxMsgs (and maxRunes) of recent speech after reset_seq.
func BuildRebuildHistory(msgs []store.Message, agentNames map[string]string, maxMsgs, maxRunes int) (string, int64) {
	if maxMsgs <= 0 {
		maxMsgs = 20
	}
	if maxRunes <= 0 {
		maxRunes = 8000
	}
	if len(msgs) > maxMsgs {
		msgs = msgs[len(msgs)-maxMsgs:]
	}
	var lines []string
	var maxID int64
	totalRunes := 0
	// Keep newest messages within rune budget
	for i := len(msgs) - 1; i >= 0; i-- {
		m := msgs[i]
		if m.ID > maxID {
			maxID = m.ID
		}
		line := fmt.Sprintf("[%s] %s", formatSpeaker(m, agentNames), strings.TrimSpace(m.Content))
		rLen := len([]rune(line))
		if totalRunes > 0 && totalRunes+rLen > maxRunes {
			break
		}
		totalRunes += rLen
		lines = append([]string{line}, lines...)
	}
	return strings.Join(lines, "\n\n"), maxID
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
// repair) so both enforce identical action semantics.
func validateActionBlock(jsonBody string) (*ActionBlock, string, bool) {
	var parsed ActionBlock
	if err := json.Unmarshal([]byte(jsonBody), &parsed); err != nil {
		return nil, "", false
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

	var badge string
	switch parsed.Action {
	case "handoff":
		if parsed.To == "" {
			return nil, "", false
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
	default:
		return nil, "", false
	}
	return &parsed, badge, true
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
