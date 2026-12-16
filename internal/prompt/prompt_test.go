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

func TestParseActionBatch(t *testing.T) {
	raw := "批次已下发。\n\n```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"做批次\",\"batch\":{\"goal\":\"实现X\",\"scope\":\"internal/store\",\"acceptance\":\"go test\",\"progress\":\"已拆解\",\"status\":\" DONE \"}}\n```"
	_, act, _, ok := ParseAction(raw)
	if !ok || act == nil || act.Batch == nil {
		t.Fatalf("expected batch parsed: %+v ok=%v", act, ok)
	}
	b := act.Batch
	if b.Goal != "实现X" || b.Scope != "internal/store" || b.Acceptance != "go test" ||
		b.Progress != "已拆解" || b.Status != "done" {
		t.Fatalf("batch fields not normalized: %+v", b)
	}

	// Empty batch object collapses to nil.
	_, act2, _, ok2 := ParseAction("```action\n{\"action\":\"report\",\"batch\":{}}\n```")
	if !ok2 || act2 == nil || act2.Batch != nil {
		t.Fatalf("expected empty batch to collapse: %+v ok=%v", act2, ok2)
	}

	// Old action blocks without batch still parse.
	_, act3, _, ok3 := ParseAction("```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```")
	if !ok3 || act3 == nil || act3.Batch != nil {
		t.Fatalf("legacy action block broke: %+v ok=%v", act3, ok3)
	}
}

func TestBuildBatchContext(t *testing.T) {
	b := store.ThreadBatch{
		ID:           "batch-1",
		ThreadID:     "th-1",
		Goal:         "实现批次持久化",
		Scope:        "internal/store",
		Acceptance:   "go test ./internal/store",
		OwnerAgentID: "executor",
		Progress:     "步骤1完成",
	}
	got := BuildBatchContext(b, "执行者")
	for _, want := range []string{"当前批次「实现批次持久化」", "负责人：执行者", "范围：internal/store", "验收：go test ./internal/store", "最近进度：步骤1完成"} {
		if !strings.Contains(got, want) {
			t.Fatalf("batch context missing %q: %s", want, got)
		}
	}

	// Empty optional fields are omitted; empty goal yields no block.
	minimal := BuildBatchContext(store.ThreadBatch{Goal: "仅目标"}, "")
	if strings.Contains(minimal, "范围") || strings.Contains(minimal, "最近进度") || !strings.Contains(minimal, "负责人：") {
		t.Fatalf("unexpected minimal batch context: %s", minimal)
	}
	if BuildBatchContext(store.ThreadBatch{}, "x") != "" {
		t.Fatal("expected empty goal to produce no batch context")
	}
}
