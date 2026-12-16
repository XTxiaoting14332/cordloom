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

func TestRepairActionPositive(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string // expected action
		to   string
	}{
		{
			name: "trailing standalone action JSON",
			raw:  "已完成实现，测试通过。\n\n{\"action\":\"report\",\"summary\":\"done\"}",
			want: "report",
		},
		{
			name: "trailing JSON with batch handoff",
			raw:  "批次下发。\n{\"action\":\"handoff\",\"to\":\"执行者\",\"summary\":\"做批次\",\"batch\":{\"goal\":\"实现X\",\"scope\":\"internal/\",\"acceptance\":\"go test\"}}",
			want: "handoff",
			to:   "执行者",
		},
		{
			name: "wrong case fence label",
			raw:  "完成。\n```Action\n{\"action\":\"report\",\"summary\":\"ok\"}\n```",
			want: "report",
		},
		{
			name: "plural fence label",
			raw:  "完成。\n```actions\n{\"action\":\"silent\"}\n```",
			want: "silent",
		},
		{
			name: "fence label with leading space",
			raw:  "完成。\n``` action\n{\"action\":\"ask\",\"summary\":\"等确认\"}\n```",
			want: "ask",
		},
		{
			name: "JSON on fence line",
			raw:  "完成。\n```action {\"action\":\"report\",\"summary\":\"ok\"}\n```",
			want: "report",
		},
		{
			name: "unclosed action fence",
			raw:  "完成。\n```action\n{\"action\":\"report\",\"summary\":\"ok\"}",
			want: "report",
		},
		{
			name: "reply is only the JSON",
			raw:  "{\"action\":\"continue\",\"summary\":\"下一步\"}",
			want: "continue",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clean, act, _, ok := RepairAction(tc.raw)
			if !ok || act == nil {
				t.Fatalf("expected repair to succeed for %q", tc.name)
			}
			if act.Action != tc.want {
				t.Fatalf("action = %q, want %q", act.Action, tc.want)
			}
			if tc.to != "" && act.To != tc.to {
				t.Fatalf("to = %q, want %q", act.To, tc.to)
			}
			if strings.Contains(clean, "```") || strings.Contains(clean, "{\"action\"") {
				t.Fatalf("action source not excised from clean text: %q", clean)
			}
		})
	}
}

func TestRepairActionBatchFieldsPreserved(t *testing.T) {
	raw := "交棒。\n{\"action\":\"handoff\",\"to\":\"审查者\",\"summary\":\"请审\",\"batch\":{\"progress\":\"步骤1完成\"}}"
	clean, act, _, ok := RepairAction(raw)
	if !ok || act == nil || act.Batch == nil {
		t.Fatalf("expected batch preserved: %+v ok=%v", act, ok)
	}
	if act.To != "审查者" || act.Batch.Progress != "步骤1完成" {
		t.Fatalf("batch/handoff fields lost: %+v", act)
	}
	if !strings.Contains(clean, "交棒") {
		t.Fatalf("body text lost: %q", clean)
	}
}

func TestRepairActionNegative(t *testing.T) {
	cases := []struct {
		name string
		raw  string
	}{
		{"plain text no action", "我觉得应该 report 一下"},
		{"natural language intent", "任务完成了，准备汇报给大家"},
		{"json fence is an example", "例如：\n```json\n{\"action\":\"report\",\"summary\":\"示例\"}\n```\n以上只是格式说明。"},
		{"inline backtick quoted", "动作写法是 `{\"action\":\"report\"}` 这样的。"},
		{"blockquoted example", "> {\"action\":\"report\",\"summary\":\"引用\"}"},
		{"inline trailing JSON not standalone", "结果已出 {\"action\":\"report\",\"summary\":\"ok\"}"},
		{"JSON not at end", "{\"action\":\"report\",\"summary\":\"ok\"}\n还有后续说明。"},
		{"unknown action type", "{\"action\":\"exec\",\"summary\":\"x\"}"},
		{"handoff missing to", "{\"action\":\"handoff\",\"summary\":\"x\"}"},
		{"malformed JSON trailing", "{\"action\":\"report\",\"summary\":"},
		{"two wrong-label fences ambiguous", "```Action\n{\"action\":\"report\"}\n```\n中间\n```Action\n{\"action\":\"ask\"}\n```"},
		{"wrong-label fence plus trailing JSON ambiguous", "```Action\n{\"action\":\"report\"}\n```\n{\"action\":\"ask\",\"summary\":\"x\"}"},
		{"two trailing action JSONs ambiguous", "{\"action\":\"report\",\"summary\":\"a\"}\n{\"action\":\"handoff\",\"to\":\"x\",\"summary\":\"b\"}"},
		{"bare JSON then wrong-label fence ambiguous", "{\"action\":\"report\",\"summary\":\"a\"}\n```Action\n{\"action\":\"handoff\",\"to\":\"x\",\"summary\":\"b\"}\n```"},
		{"bare JSON then unclosed wrong-label fence ambiguous", "{\"action\":\"report\",\"summary\":\"a\"}\n```Action\n{\"action\":\"handoff\",\"to\":\"x\",\"summary\":\"b\"}"},
		{"tab-indented trailing JSON is code block", "\t{\"action\":\"report\",\"summary\":\"a\"}"},
		{"tab-indented fence is code example", "\t```Action\n{\"action\":\"report\",\"summary\":\"a\"}\n\t```"},
		{"trailing action JSON followed by other JSON", "{\"action\":\"report\",\"summary\":\"a\"}\n{\"unrelated\":1}"},
		{"wrong-label fence mid-body with trailing prose", "```Action\n{\"action\":\"report\",\"summary\":\"a\"}\n```\n以上是动作块的说明文字，实际由系统处理。"},
		{"inline closing fence not standalone", "完成。\n```action {\"action\":\"report\",\"summary\":\"ok\"} ```"},
		{"indented fence is code example", "    ```Action\n{\"action\":\"report\",\"summary\":\"a\"}\n    ```"},
		{"blockquote fence example", "> ```Action\n{\"action\":\"report\",\"summary\":\"a\"}\n> ```"},
		{"nested fence example", "```markdown\n```Action\n{\"action\":\"report\",\"summary\":\"a\"}\n```\n```"},
		{"example marker before fence", "例如，动作块写法如下：\n```Action\n{\"action\":\"report\",\"summary\":\"a\"}\n```"},
		{"example marker before trailing JSON", "例如：\n{\"action\":\"report\",\"summary\":\"a\"}"},
		{"truncated JSON object", "{\"action\":\"report\",\"summary\":\"ok\""},
		{"json fence example at end", "格式如下：\n```json\n{\"action\":\"report\",\"summary\":\"示例\"}\n```"},
		{"unclosed json fence example at end", "格式如下：\n```json\n{\"action\":\"report\",\"summary\":\"示例\"}"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, _, ok := RepairAction(tc.raw); ok {
				t.Fatalf("expected repair to fail for %q", tc.name)
			}
		})
	}
}

func TestRepairActionStandardStillPreferred(t *testing.T) {
	// A valid standard block plus a stray trailing JSON must NOT be repaired:
	// callers run ParseAction first, and RepairAction is only a fallback.
	// RepairAction itself may still find the trailing JSON, so this test
	// documents that the scheduler ordering (ParseAction -> RepairAction)
	// keeps standard semantics authoritative.
	raw := "```action\n{\"action\":\"report\",\"summary\":\"ok\"}\n```\n{\"action\":\"ask\",\"summary\":\"x\"}"
	if _, _, _, ok := ParseAction(raw); !ok {
		t.Fatal("standard parse should succeed")
	}
}
