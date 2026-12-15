package prompt

import (
	"strings"
	"testing"

	"cordloom/internal/store"
)

func TestParseAction(t *testing.T) {
	raw := "已完成代码修改并跑通单测。\n\n```action\n{\"action\":\"handoff\",\"to\":\" @审查者 \",\"summary\":\"请评审\"}\n```\n谢谢！"
	clean, act, badge, ok := ParseAction(raw)
	if !ok {
		t.Fatalf("expected valid action")
	}
	if act.Action != "handoff" || act.To != "审查者" {
		t.Fatalf("unexpected parsed action: %+v", act)
	}
	if strings.Contains(clean, "```action") {
		t.Fatalf("expected action block stripped, got %q", clean)
	}
	if badge != "↳ 交棒给 审查者" {
		t.Fatalf("unexpected badge: %q", badge)
	}

	// Missing block
	if _, _, _, ok := ParseAction("just plain text"); ok {
		t.Fatalf("expected missing action block to fail")
	}

	// Invalid action type
	if _, _, _, ok := ParseAction("```action\n{\"action\":\"unknown\"}\n```"); ok {
		t.Fatalf("expected unknown action to fail")
	}
}

func TestAssembleAndHash(t *testing.T) {
	p := store.Agent{ID: "planner", Name: "规划者", Mode: "plan", RolePrompt: "拆解任务", Enabled: true}
	e := store.Agent{ID: "executor", Name: "执行者", Mode: "accept-edits", RolePrompt: "编写代码并运行测试", Enabled: true}
	disabled := store.Agent{ID: "old", Name: "已停用角色", Mode: "plan", RolePrompt: "不应出现", Enabled: false}
	sys := AssembleSystemPrompt(p, []store.Agent{p, e, disabled}, "Go 1.23 服务", "- 跑单测需加 -race")
	if !strings.Contains(sys, "执行者（@executor，工作区编辑）：编写代码并运行测试") ||
		strings.Contains(sys, "已停用角色") ||
		!strings.Contains(sys, "打回超过 2 次") ||
		!strings.Contains(sys, "Go 1.23 服务") ||
		!strings.Contains(sys, "- 跑单测需加 -race") ||
		!strings.Contains(sys, "PLAN.md") {
		t.Fatalf("unexpected system prompt: %s", sys)
	}
	h1 := ComputePromptHash(sys)
	h2 := ComputePromptHash(AssembleSystemPrompt(p, []store.Agent{p, e}, "Go 1.24 服务", "- 跑单测需加 -race"))
	h3 := ComputePromptHash(AssembleSystemPrompt(p, []store.Agent{p, e}, "Go 1.23 服务", "- 跑单测需加 -race\n- 禁止改 db"))
	if h1 == h2 || h1 == h3 {
		t.Fatalf("expected hash to change when channel prompt or memory changes")
	}

	// Repair prompt must list only enabled teammates and never hardcode "规划者".
	common := store.Agent{ID: "nw-common", Name: "nw-Common", Mode: "plan", Enabled: true}
	nwPlan := store.Agent{ID: "nw-planner", Name: "nw-planner", Mode: "plan", Enabled: true}
	repair := BuildActionRepairPrompt(common, []store.Agent{common, nwPlan, disabled})
	if !strings.Contains(repair, "nw-planner(@nw-planner)") || strings.Contains(repair, "规划者") || strings.Contains(repair, "已停用角色") {
		t.Fatalf("unexpected repair prompt: %s", repair)
	}
}
