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

type ActionBlock struct {
	Action  string `json:"action"`
	To      string `json:"to,omitempty"`
	Summary string `json:"summary,omitempty"`
}

var actionFenceRe = regexp.MustCompile("(?s)```action\\s*\\n(.*?)\\n?```")

// AssembleSystemPrompt builds the 5-layer system prompt from §8 with optional project MEMORY.md.
func AssembleSystemPrompt(agent store.Agent, teammates []store.Agent, channelPrompt, memoryText string) string {
	var teamNames []string
	for _, tm := range teammates {
		if tm.ID == agent.ID || !tm.Enabled {
			continue
		}
		teamNames = append(teamNames, tm.Name)
	}
	teamStr := ""
	if len(teamNames) > 0 {
		teamStr = "、" + strings.Join(teamNames, "、")
	}
	chBg := strings.TrimSpace(channelPrompt)
	if chBg == "" {
		chBg = "（无额外背景）"
	}
	memBlock := ""
	if trimmedMem := strings.TrimSpace(memoryText); trimmedMem != "" {
		memBlock = "\n\n项目长期记忆（跨会话沉淀，务必遵守）：\n" + trimmedMem
	}

	return fmt.Sprintf(`你是「%s」，一个多 Agent 协作频道里的成员。
频道成员：人类（唯一拥有最终决策权）%s。

频道背景（若有）：
%s%s

频道礼仪：
- 你的回复将公开发布在频道里。表达精简直接，不写长篇废话，不复述他人已知内容。
- 工作过程中的进度事件不会触发他人接话；只有正式发言末尾的动作块决定下一步流转。
- 复杂任务拆解后，规划者可将步骤与验收清单写入 .agent-channel-inbox/PLAN.md（已被 git 排除，不污染提交），执行者对照清单实现并勾选，审查者逐项核对。

你的职责（模式：%s）：
%s

回合协议（严格遵守）：
- 每次正式发言的最后一行必须附带一个动作块：
  `+"```action"+`
  {"action":"handoff","to":"队友名","summary":"一句话结论"}
  `+"```"+`
- action 可选值：
  - handoff：交棒给 to 指定的队友；
  - report：向人类汇报最终成果并结束本轮；
  - ask：遇到需要人类决定方向、删改敏感数据或花钱的问题时停下等待；
  - continue：你自己还未完成，需继续下一回合；
  - silent：无需发言，结束本轮。
- 禁止用 @ 代替动作块；没有合法动作块的回复将被系统退回补发。
- 同一问题在执行者与审查者之间打回超过 2 次仍未收敛时，直接 handoff 规划者或 ask 人类裁决。`,
		agent.Name, teamStr, chBg, memBlock, agent.Mode, strings.TrimSpace(agent.RolePrompt))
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

// ParseAction extracts the last valid ```action ... ``` block, returns clean display text and badge.
func ParseAction(raw string) (cleanText string, act *ActionBlock, badge string, ok bool) {
	matches := actionFenceRe.FindAllStringSubmatchIndex(raw, -1)
	if len(matches) == 0 {
		return strings.TrimSpace(raw), nil, "", false
	}

	// Pick the last match and validate JSON.
	last := matches[len(matches)-1]
	jsonBody := strings.TrimSpace(raw[last[2]:last[3]])
	var parsed ActionBlock
	if err := json.Unmarshal([]byte(jsonBody), &parsed); err != nil {
		return strings.TrimSpace(raw), nil, "", false
	}
	parsed.Action = strings.ToLower(strings.TrimSpace(parsed.Action))
	parsed.To = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(parsed.To), "@"))
	parsed.Summary = strings.TrimSpace(parsed.Summary)

	switch parsed.Action {
	case "handoff":
		if parsed.To == "" {
			return strings.TrimSpace(raw), nil, "", false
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
		return strings.TrimSpace(raw), nil, "", false
	}

	cleanText = strings.TrimSpace(raw[:last[0]] + raw[last[1]:])
	return cleanText, &parsed, badge, true
}
