package prompt

import (
	"encoding/json"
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
	sys := AssembleSystemPrompt(p, []store.Agent{p, e, disabled}, "Go 1.23 服务")
	if !strings.Contains(sys, "执行者（@executor，工作区编辑）：编写代码并运行测试") ||
		strings.Contains(sys, "已停用角色") ||
		!strings.Contains(sys, "打回超过 2 次") ||
		!strings.Contains(sys, "Go 1.23 服务") ||
		!strings.Contains(sys, "PLAN.md") {
		t.Fatalf("unexpected system prompt: %s", sys)
	}
	h1 := ComputePromptHash(sys)
	h2 := ComputePromptHash(AssembleSystemPrompt(p, []store.Agent{p, e}, "Go 1.24 服务"))
	if h1 == h2 {
		t.Fatalf("expected hash to change when channel prompt changes")
	}
	if strings.Contains(sys, "项目长期记忆") || strings.Contains(sys, "MEMORY.md") {
		t.Fatalf("system prompt must not embed channel memory: %s", sys)
	}

	// Repair prompt must list only enabled teammates and never hardcode "规划者".
	common := store.Agent{ID: "nw-common", Name: "nw-Common", Mode: "plan", Enabled: true}
	nwPlan := store.Agent{ID: "nw-planner", Name: "nw-planner", Mode: "plan", Enabled: true}
	repair := BuildActionRepairPrompt(common, []store.Agent{common, nwPlan, disabled})
	if !strings.Contains(repair, "nw-planner(@nw-planner)") || strings.Contains(repair, "规划者") || strings.Contains(repair, "已停用角色") {
		t.Fatalf("unexpected repair prompt: %s", repair)
	}

	// Parallel dispatch guidance, fast-track review, and targeted verification.
	for _, want := range []string{
		"优先使用 dispatch 并行派发",
		"同一执行者（如 @executor）可在一次 dispatch 中同时并发承担多个无依赖子任务",
		`"deps":["backend","frontend"]`,
		"可直接 report 结单",
		"自主判断是否需要补跑验证及补跑范围",
	} {
		if !strings.Contains(sys, want) {
			t.Fatalf("expected system prompt to contain %q", want)
		}
	}
}

func TestAssembleSystemPromptWithOptionsConcurrency(t *testing.T) {
	p := store.Agent{ID: "planner", Name: "规划者", Mode: "plan", RolePrompt: "拆解任务", Enabled: true}
	e := store.Agent{ID: "executor", Name: "执行者", Mode: "accept-edits", RolePrompt: "编写代码", Enabled: true}

	sys1 := AssembleSystemPromptWithOptions(p, []store.Agent{p, e}, "Go 服务", SystemPromptOptions{MaxConcurrentRuns: 1})
	if strings.Contains(sys1, "当前可用并发槽位") {
		t.Fatalf("expected no concurrency hint when MaxConcurrentRuns<=1: %s", sys1)
	}

	sys5 := AssembleSystemPromptWithOptions(p, []store.Agent{p, e}, "Go 服务", SystemPromptOptions{MaxConcurrentRuns: 5})
	if !strings.Contains(sys5, "当前可用并发槽位：5") || !strings.Contains(sys5, "2~4 路") {
		t.Fatalf("expected concurrency hint capped at 2~4 for 5 slots, got: %s", sys5)
	}

	if ComputePromptHash(sys1) == ComputePromptHash(sys5) {
		t.Fatalf("expected prompt hash to reflect MaxConcurrentRuns change")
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

func TestParseActionDispatch(t *testing.T) {
	raw := "已拆解为并行任务。\n\n```action\n{\"action\":\"dispatch\",\"summary\":\"三路并行\",\"dispatch\":{\"tasks\":[{\"id\":\"分析\",\"agent\":\" @规划者 \",\"goal\":\"分析影响面\",\"deps\":[]},{\"id\":\"实现\",\"agent\":\"执行者\",\"goal\":\"实现方案\",\"deps\":[\"分析\",\" 分析 \"]}]}}\n```"
	_, act, badge, ok := ParseAction(raw)
	if !ok || act == nil || act.Dispatch == nil {
		t.Fatalf("expected dispatch parsed: %+v ok=%v", act, ok)
	}
	if len(act.Dispatch.Tasks) != 2 {
		t.Fatalf("tasks = %d", len(act.Dispatch.Tasks))
	}
	t0 := act.Dispatch.Tasks[0]
	if t0.ID != "分析" || t0.Agent != "规划者" || t0.Goal != "分析影响面" {
		t.Fatalf("task0 not normalized: %+v", t0)
	}
	deps := act.Dispatch.Tasks[1].Deps
	if len(deps) != 2 || deps[0] != "分析" || deps[1] != "分析" {
		t.Fatalf("deps not trimmed: %v", deps)
	}
	if badge != "⑂ 派发 2 个任务" {
		t.Fatalf("badge = %q", badge)
	}

	// dispatch without tasks collapses to nil -> invalid action.
	if _, _, _, ok := ParseAction("```action\n{\"action\":\"dispatch\",\"dispatch\":{\"tasks\":[]}}\n```"); ok {
		t.Fatalf("empty dispatch should be rejected")
	}
	// dispatch action without dispatch payload rejected.
	if _, _, _, ok := ParseAction("```action\n{\"action\":\"dispatch\"}\n```"); ok {
		t.Fatalf("missing dispatch payload should be rejected")
	}
	// Action-only dispatch turn still yields a semantic history line.
	line, keep := agentActionSemantic(store.Message{AuthorType: "agent", AuthorID: "planner"}, map[string]string{"planner": "规划者"}, act)
	if !keep || line != "[规划者] dispatch：2 个任务" {
		t.Fatalf("semantic = %q keep=%v", line, keep)
	}
	if act.Dispatch.AutoReport {
		t.Fatal("auto_report should default to false")
	}

	autoRaw := "```action\n{\"action\":\"dispatch\",\"summary\":\"并行直出\",\"dispatch\":{\"auto_report\":true,\"tasks\":[{\"id\":\"t1\",\"agent\":\"执行者\",\"goal\":\"实现并测试\",\"deps\":[]}]}}\n```"
	_, autoAct, _, autoOK := ParseAction(autoRaw)
	if !autoOK || autoAct == nil || autoAct.Dispatch == nil || !autoAct.Dispatch.AutoReport {
		t.Fatalf("expected dispatch auto_report=true, got %+v ok=%v", autoAct, autoOK)
	}

	poolRaw := "```action\n{\"action\":\"dispatch\",\"summary\":\"认领流水线\",\"dispatch\":{\"append\":true,\"tasks\":[{\"id\":\"t2\",\"pool\":[\"@执行A\",\"执行B\",\"@执行A\"],\"goal\":\"实现卡片\",\"review\":true,\"reviewer\":\"@审查者\",\"max_retries\":9}]}}\n```"
	_, poolAct, _, poolOK := ParseAction(poolRaw)
	if !poolOK || poolAct == nil || poolAct.Dispatch == nil || !poolAct.Dispatch.Append {
		t.Fatalf("expected append=true parsed, got %+v ok=%v", poolAct, poolOK)
	}
	pt := poolAct.Dispatch.Tasks[0]
	if len(pt.Pool) != 2 || pt.Pool[0] != "执行A" || pt.Pool[1] != "执行B" || !pt.Review || pt.Reviewer != "审查者" || pt.MaxRetries != 3 {
		t.Fatalf("unexpected pool task normalization: %+v", pt)
	}
}

func TestParseActionVerifyTasks(t *testing.T) {
	// String shorthand and object form inside dispatch.
	raw := "```action\n{\"action\":\"dispatch\",\"dispatch\":{\"verify\":[\" go test ./... \",{\"name\":\"lint\",\"command\":\"go vet ./...\",\"timeout_sec\":1200,\"required\":false}],\"tasks\":[{\"id\":\"t1\",\"agent\":\"执行者\",\"goal\":\"do\",\"deps\":[]}]}}\n```"
	_, act, _, ok := ParseAction(raw)
	if !ok || act == nil || act.Dispatch == nil || len(act.Dispatch.Verify) != 2 {
		t.Fatalf("expected 2 dispatch verify tasks, got %+v ok=%v", act, ok)
	}
	if act.Dispatch.Verify[0].Command != "go test ./..." || act.Dispatch.Verify[1].TimeoutSec != 900 {
		t.Fatalf("unexpected verify normalization: %+v", act.Dispatch.Verify)
	}
	stTasks, err := ActionVerifyToStore(act.Dispatch.Verify)
	if err != nil {
		t.Fatalf("ActionVerifyToStore: %v", err)
	}
	if len(stTasks) != 2 || stTasks[0].Name != "verify-1" || !stTasks[0].Required || !stTasks[0].Enabled || stTasks[0].Trigger != "always" {
		t.Fatalf("unexpected store task[0]: %+v", stTasks[0])
	}
	if stTasks[1].Name != "lint" || stTasks[1].Required || stTasks[1].TimeoutSec != 900 {
		t.Fatalf("unexpected store task[1]: %+v", stTasks[1])
	}

	// Top-level verify falls back into dispatch.verify.
	fallbackRaw := "```action\n{\"action\":\"dispatch\",\"verify\":[\"make test\"],\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"执行者\",\"goal\":\"do\",\"deps\":[]}]}}\n```"
	_, fbAct, _, fbOK := ParseAction(fallbackRaw)
	if !fbOK || fbAct.Dispatch == nil || len(fbAct.Dispatch.Verify) != 1 || len(fbAct.Verify) != 0 {
		t.Fatalf("expected top-level verify moved into dispatch, got %+v ok=%v", fbAct, fbOK)
	}

	// handoff / report verify preserved.
	handoffRaw := "```action\n{\"action\":\"handoff\",\"to\":\"执行者\",\"verify\":[\"echo ok\"]}\n```"
	_, hoAct, _, hoOK := ParseAction(handoffRaw)
	if !hoOK || len(hoAct.Verify) != 1 || hoAct.Verify[0].Command != "echo ok" {
		t.Fatalf("expected handoff verify, got %+v ok=%v", hoAct, hoOK)
	}
	reportRaw := "```action\n{\"action\":\"report\",\"summary\":\"done\",\"verify\":[{\"name\":\"smoke\",\"command\":\"echo hi\"}]}\n```"
	_, rpAct, _, rpOK := ParseAction(reportRaw)
	if !rpOK || len(rpAct.Verify) != 1 || rpAct.Verify[0].Name != "smoke" {
		t.Fatalf("expected report verify, got %+v ok=%v", rpAct, rpOK)
	}

	// Validation errors in ActionVerifyToStore.
	if _, err := ActionVerifyToStore([]ActionVerifyTask{{Command: "   "}}); err == nil {
		t.Fatal("expected error for empty command")
	}
	if _, err := ActionVerifyToStore([]ActionVerifyTask{{Name: "dup", Command: "a"}, {Name: "dup", Command: "b"}}); err == nil {
		t.Fatal("expected error for duplicate names")
	}
	if _, err := ActionVerifyToStore([]ActionVerifyTask{{Command: "a", TimeoutSec: -1}}); err == nil {
		t.Fatal("expected error for negative timeout")
	}
	tooMany := make([]ActionVerifyTask, MaxDynamicVerifyTasks+1)
	for i := range tooMany {
		tooMany[i] = ActionVerifyTask{Command: "echo ok"}
	}
	if _, err := ActionVerifyToStore(tooMany); err == nil {
		t.Fatal("expected error for > MaxDynamicVerifyTasks")
	}

	// Auto-name avoids colliding with explicit verify-1.
	collision, err := ActionVerifyToStore([]ActionVerifyTask{
		{Name: "verify-1", Command: "echo one"},
		{Command: "echo two"},
	})
	if err != nil {
		t.Fatalf("unexpected collision error: %v", err)
	}
	if collision[0].Name != "verify-1" || collision[1].Name != "verify-2" {
		t.Fatalf("expected auto-name to avoid collision, got %+v", collision)
	}
}

func TestParseActionDispatchTaskVerify(t *testing.T) {
	// String shorthand + object form inside dispatch.tasks[].verify alongside graph-level dispatch.verify.
	raw := "```action\n{\"action\":\"dispatch\",\"dispatch\":{\"verify\":[\"go test ./...\"],\"tasks\":[{\"id\":\"t1\",\"agent\":\"执行者\",\"goal\":\"实现\",\"deps\":[],\"review\":true,\"reviewer\":\"审查者\",\"verify\":[\" go test ./internal/prompt/... \",{\"name\":\"vet\",\"command\":\"go vet ./internal/prompt/...\",\"timeout_sec\":1200,\"required\":false}]}]}}\n```"
	_, act, _, ok := ParseAction(raw)
	if !ok || act == nil || act.Dispatch == nil || len(act.Dispatch.Tasks) != 1 {
		t.Fatalf("expected valid dispatch task verify, got %+v ok=%v", act, ok)
	}
	if len(act.Dispatch.Verify) != 1 || act.Dispatch.Verify[0].Command != "go test ./..." {
		t.Fatalf("unexpected graph-level dispatch.verify: %+v", act.Dispatch.Verify)
	}
	tv := act.Dispatch.Tasks[0].Verify
	if len(tv) != 2 || tv[0].Command != "go test ./internal/prompt/..." || tv[1].Name != "vet" || tv[1].TimeoutSec != 900 || tv[1].Required == nil || *tv[1].Required {
		t.Fatalf("unexpected task verify normalization: %+v", tv)
	}
	stTasks, err := ActionVerifyToStore(tv)
	if err != nil {
		t.Fatalf("ActionVerifyToStore(task.Verify): %v", err)
	}
	if len(stTasks) != 2 || stTasks[0].Name != "verify-1" || !stTasks[0].Required || !stTasks[0].Enabled || stTasks[0].Trigger != "always" {
		t.Fatalf("unexpected store task[0]: %+v", stTasks[0])
	}
	if stTasks[1].Name != "vet" || stTasks[1].Required || stTasks[1].TimeoutSec != 900 {
		t.Fatalf("unexpected store task[1]: %+v", stTasks[1])
	}

	// Exactly MaxDynamicVerifyTasks (8) items accepted, and auto-name avoids collision.
	exactRaw := "```action\n{\"action\":\"dispatch\",\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"执行者\",\"goal\":\"实现\",\"deps\":[],\"review\":true,\"verify\":[{\"name\":\"verify-1\",\"command\":\"echo 1\"},\"echo 2\",\"echo 3\",\"echo 4\",\"echo 5\",\"echo 6\",\"echo 7\",\"echo 8\"]}]}}\n```"
	_, exactAct, _, exactOK := ParseAction(exactRaw)
	if !exactOK || len(exactAct.Dispatch.Tasks[0].Verify) != MaxDynamicVerifyTasks {
		t.Fatalf("expected %d task verify entries accepted, got %+v ok=%v", MaxDynamicVerifyTasks, exactAct, exactOK)
	}
	exactStore, err := ActionVerifyToStore(exactAct.Dispatch.Tasks[0].Verify)
	if err != nil {
		t.Fatalf("expected exact max task verify valid, got %v", err)
	}
	if exactStore[0].Name != "verify-1" || exactStore[1].Name != "verify-2" {
		t.Fatalf("unexpected auto-names: %+v", exactStore[:2])
	}

	// Top-level verify still falls back only to dispatch.verify and never leaks into tasks[].verify.
	fbRaw := "```action\n{\"action\":\"dispatch\",\"verify\":[\"make test\"],\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"执行者\",\"goal\":\"do\",\"deps\":[]}]}}\n```"
	_, fbAct, _, fbOK := ParseAction(fbRaw)
	if !fbOK || len(fbAct.Dispatch.Verify) != 1 || len(fbAct.Verify) != 0 || len(fbAct.Dispatch.Tasks[0].Verify) != 0 {
		t.Fatalf("unexpected top-level verify fallback behavior: %+v ok=%v", fbAct, fbOK)
	}

	// Empty verify array collapses to nil and legacy dispatch omits verify on marshal.
	emptyRaw := "```action\n{\"action\":\"dispatch\",\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"执行者\",\"goal\":\"do\",\"deps\":[],\"verify\":[]}]}}\n```"
	_, emptyAct, _, emptyOK := ParseAction(emptyRaw)
	if !emptyOK || emptyAct.Dispatch.Tasks[0].Verify != nil {
		t.Fatalf("expected empty task verify to collapse to nil, got %+v ok=%v", emptyAct, emptyOK)
	}
	legacyRaw := "```action\n{\"action\":\"dispatch\",\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"执行者\",\"goal\":\"do\",\"deps\":[]}]}}\n```"
	_, legacyAct, _, legacyOK := ParseAction(legacyRaw)
	if !legacyOK || legacyAct.Dispatch.Tasks[0].Verify != nil {
		t.Fatalf("legacy dispatch broke: %+v ok=%v", legacyAct, legacyOK)
	}
	marshaled, err := json.Marshal(legacyAct.Dispatch.Tasks[0])
	if err != nil {
		t.Fatalf("marshal legacy task: %v", err)
	}
	if strings.Contains(string(marshaled), "verify") {
		t.Fatalf("expected verify omitted when empty, got %s", marshaled)
	}

	// Invalid task verify inputs must be rejected by ParseAction and RepairAction with exact diagnostics.
	longCmd := strings.Repeat("a", 4097)
	longName := strings.Repeat("n", 65)
	invalidCases := []struct {
		name       string
		body       string
		wantReason string
	}{
		{
			name:       "empty command string",
			body:       `{"action":"dispatch","dispatch":{"tasks":[{"id":"t1","agent":"执行者","goal":"g","deps":[],"review":true,"verify":["   "]}]}}`,
			wantReason: "command must not be empty",
		},
		{
			name:       "null verify element",
			body:       `{"action":"dispatch","dispatch":{"tasks":[{"id":"t1","agent":"执行者","goal":"g","deps":[],"review":true,"verify":[null]}]}}`,
			wantReason: "command must not be empty",
		},
		{
			name:       "command too long",
			body:       `{"action":"dispatch","dispatch":{"tasks":[{"id":"t1","agent":"执行者","goal":"g","deps":[],"review":true,"verify":["` + longCmd + `"]}]}}`,
			wantReason: "command too long",
		},
		{
			name:       "name too long",
			body:       `{"action":"dispatch","dispatch":{"tasks":[{"id":"t1","agent":"执行者","goal":"g","deps":[],"review":true,"verify":[{"name":"` + longName + `","command":"echo ok"}]}]}}`,
			wantReason: "name too long",
		},
		{
			name:       "duplicate names",
			body:       `{"action":"dispatch","dispatch":{"tasks":[{"id":"t1","agent":"执行者","goal":"g","deps":[],"review":true,"verify":[{"name":"dup","command":"echo 1"},{"name":"dup","command":"echo 2"}]}]}}`,
			wantReason: `duplicate name "dup"`,
		},
		{
			name:       "negative timeout_sec",
			body:       `{"action":"dispatch","dispatch":{"tasks":[{"id":"t1","agent":"执行者","goal":"g","deps":[],"review":true,"verify":[{"command":"echo 1","timeout_sec":-1}]}]}}`,
			wantReason: "timeout_sec must be >= 0",
		},
		{
			name:       "more than 8 verify tasks",
			body:       `{"action":"dispatch","dispatch":{"tasks":[{"id":"t1","agent":"执行者","goal":"g","deps":[],"review":true,"verify":["1","2","3","4","5","6","7","8","9"]}]}}`,
			wantReason: "at most 8 dynamic verify tasks allowed",
		},
		{
			name:       "unknown field inside verify object",
			body:       `{"action":"dispatch","dispatch":{"tasks":[{"id":"t1","agent":"执行者","goal":"g","deps":[],"review":true,"verify":[{"command":"echo 1","extra":true}]}]}}`,
			wantReason: `unknown field "extra"`,
		},
		{
			name:       "unknown field on task alongside verify",
			body:       `{"action":"dispatch","dispatch":{"tasks":[{"id":"t1","agent":"执行者","goal":"g","deps":[],"review":true,"verify":["echo 1"],"extra":true}]}}`,
			wantReason: `unknown field "extra"`,
		},
		{
			name:       "wrong verify item type",
			body:       `{"action":"dispatch","dispatch":{"tasks":[{"id":"t1","agent":"执行者","goal":"g","deps":[],"review":true,"verify":[123]}]}}`,
			wantReason: "JSON 校验失败",
		},
		{
			name:       "verify must be array",
			body:       `{"action":"dispatch","dispatch":{"tasks":[{"id":"t1","agent":"执行者","goal":"g","deps":[],"review":true,"verify":"echo 1"}]}}`,
			wantReason: "JSON 校验失败",
		},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			fenced := "说明。\n```action\n" + tc.body + "\n```"
			if _, _, _, ok := ParseAction(fenced); ok {
				t.Fatalf("ParseAction must reject %q", tc.name)
			}
			if _, _, _, ok := RepairAction(fenced); ok {
				t.Fatalf("RepairAction must reject %q", tc.name)
			}
			reason := DiagnoseActionFailure(fenced)
			if !strings.Contains(reason, tc.wantReason) {
				t.Fatalf("DiagnoseActionFailure(%q) = %q, want substring %q", tc.name, reason, tc.wantReason)
			}
			if _, _, _, ok := RepairAction("说明。\n" + tc.body); ok {
				t.Fatalf("RepairAction standalone must reject %q", tc.name)
			}
		})
	}

	// Deterministic local repair preserves valid dispatch.tasks[].verify.
	repairCases := []struct {
		name string
		raw  string
	}{
		{
			name: "wrong case fence",
			raw:  "完成。\n```Action\n{\"action\":\"dispatch\",\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"执行者\",\"goal\":\"g\",\"deps\":[],\"review\":true,\"verify\":[\"go test ./internal/prompt/...\"]}]}}\n```",
		},
		{
			name: "unclosed fence",
			raw:  "完成。\n```action\n{\"action\":\"dispatch\",\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"执行者\",\"goal\":\"g\",\"deps\":[],\"review\":true,\"verify\":[\"go test ./internal/prompt/...\"]}]}}",
		},
		{
			name: "trailing standalone json",
			raw:  "完成。\n{\"action\":\"dispatch\",\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"执行者\",\"goal\":\"g\",\"deps\":[],\"review\":true,\"verify\":[\"go test ./internal/prompt/...\"]}]}}",
		},
	}
	for _, tc := range repairCases {
		t.Run("repair "+tc.name, func(t *testing.T) {
			_, act, _, ok := RepairAction(tc.raw)
			if !ok || act == nil || act.Dispatch == nil || len(act.Dispatch.Tasks) != 1 || len(act.Dispatch.Tasks[0].Verify) != 1 {
				t.Fatalf("expected repair to preserve task verify for %q, got %+v ok=%v", tc.name, act, ok)
			}
			if act.Dispatch.Tasks[0].Verify[0].Command != "go test ./internal/prompt/..." {
				t.Fatalf("unexpected repaired command: %+v", act.Dispatch.Tasks[0].Verify[0])
			}
		})
	}
}

func TestDispatchTaskVerifyPromptGuidance(t *testing.T) {
	self := store.Agent{ID: "nw-planner", Name: "nw-planner", Mode: "plan", Enabled: true}
	exec := store.Agent{ID: "nw-executor", Name: "nw-executor", Mode: "accept-edits", Enabled: true}
	sys := AssembleSystemPrompt(self, []store.Agent{self, exec}, "测试项目")
	block := BuildAvailableActionsBlock(self, []store.Agent{self, exec})
	repair := BuildActionRepairPrompt(self, []store.Agent{self, exec}, "dispatch.tasks[0].verify 无效：verify[0]: command must not be empty")

	for _, want := range []string{
		"dispatch.tasks[].verify",
		"仅用于开启单卡审查的写任务",
		"可独立执行的针对性检查",
		"自动验证与单卡审查并行",
		"禁止",
		"Executor 或 Reviewer 无理由重复相同检查",
		"dispatch.verify",
		"集成工作区",
		"门禁",
	} {
		if !strings.Contains(sys, want) {
			t.Fatalf("system prompt missing %q:\n%s", want, sys)
		}
	}
	for _, want := range []string{
		"仅用于开启单卡审查的写任务",
		"可独立执行的针对性检查",
		"自动验证与审查并行",
		"Executor 或 Reviewer 无理由重复相同检查",
		"集成工作区门禁",
	} {
		if !strings.Contains(block, want) {
			t.Fatalf("available actions block missing %q:\n%s", want, block)
		}
		if !strings.Contains(repair, want) {
			t.Fatalf("repair prompt missing %q:\n%s", want, repair)
		}
	}
	if !strings.Contains(repair, "dispatch.tasks[0].verify 无效") {
		t.Fatalf("repair prompt missing exact reason:\n%s", repair)
	}
}

func TestRejectsNonStandardDagActionBlock(t *testing.T) {
	cases := []struct {
		name       string
		raw        string
		wantReason string
	}{
		{
			name:       "action dag with top-level tasks and alias fields",
			raw:        "收到。\n```action\n{\"action\":\"dag\",\"summary\":\"并行\",\"tasks\":[{\"id\":\"seam-fix\",\"to\":\"nw-executor\",\"depends_on\":[],\"task\":\"修复接缝\"}]}\n```",
			wantReason: `unknown field "tasks"`,
		},
		{
			name:       "action dag alone reports unsupported enum",
			raw:        "收到。\n```action\n{\"action\":\"dag\",\"summary\":\"并行\"}\n```",
			wantReason: `不支持的 action 值 "dag"`,
		},
		{
			name:       "action dispatch with unknown field foo",
			raw:        "收到。\n```action\n{\"action\":\"dispatch\",\"foo\":1,\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"nw-executor\",\"goal\":\"修复\",\"deps\":[]}]}}\n```",
			wantReason: `unknown field "foo"`,
		},
		{
			name:       "action dispatch missing required goal",
			raw:        "收到。\n```action\n{\"action\":\"dispatch\",\"dispatch\":{\"tasks\":[{\"id\":\"t1\",\"agent\":\"nw-executor\",\"deps\":[]}]}}\n```",
			wantReason: "缺少必填字段 goal",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, _, ok := ParseAction(tc.raw); ok {
				t.Fatalf("ParseAction must reject non-standard block %q", tc.name)
			}
			if _, _, _, ok := RepairAction(tc.raw); ok {
				t.Fatalf("RepairAction must reject non-standard block %q", tc.name)
			}
			reason := DiagnoseActionFailure(tc.raw)
			if !strings.Contains(reason, tc.wantReason) {
				t.Fatalf("DiagnoseActionFailure(%q) = %q, want substring %q", tc.name, reason, tc.wantReason)
			}
		})
	}
	if reason := DiagnoseActionFailure("只有正文没有代码块"); !strings.Contains(reason, "未找到") {
		t.Fatalf("expected missing block diagnostic, got %q", reason)
	}
}

func TestBuildAvailableActionsBlockAndRepairPrompt(t *testing.T) {
	self := store.Agent{ID: "nw-planner", Name: "nw-planner", Mode: "plan", Enabled: true}
	exec := store.Agent{ID: "nw-executor", Name: "nw-executor", Mode: "accept-edits", Enabled: true}
	disabled := store.Agent{ID: "old", Name: "已停用角色", Mode: "plan", Enabled: false}

	sys := AssembleSystemPrompt(self, []store.Agent{self, exec, disabled}, "测试项目")
	block := BuildAvailableActionsBlock(self, []store.Agent{self, exec, disabled})
	repair := BuildActionRepairPrompt(self, []store.Agent{self, exec, disabled}, `不支持的 action 值 "foo"`)

	for _, want := range []string{
		"report", "ask", "handoff", "dispatch", "continue", "silent",
		`{"action":"dispatch"`,
		`"dispatch":{"tasks":[`,
		"nw-executor(@nw-executor)",
	} {
		if !strings.Contains(block, want) {
			t.Fatalf("available actions block missing %q:\n%s", want, block)
		}
	}
	if !strings.Contains(repair, `不支持的 action 值 "foo"`) || !strings.Contains(repair, "缺少合法动作块") || !strings.Contains(repair, `{"action":"dispatch"`) {
		t.Fatalf("repair prompt missing exact diagnostic or schema:\n%s", repair)
	}
	for label, text := range map[string]string{"system": sys, "block": block, "repair": repair} {
		if strings.Contains(text, `"dag"`) || strings.Contains(text, "depends_on") {
			t.Fatalf("%s prompt must not contain guessed blacklist hints:\n%s", label, text)
		}
	}
	if strings.Contains(block, "已停用角色") || strings.Contains(block, "规划者") ||
		strings.Contains(repair, "已停用角色") || strings.Contains(repair, "规划者") {
		t.Fatalf("prompts leaked disabled or hardcoded role")
	}

	solo := BuildAvailableActionsBlock(self, []store.Agent{self, disabled})
	if strings.Contains(solo, `{"action":"handoff"`) || strings.Contains(solo, `{"action":"dispatch"`) {
		t.Fatalf("solo available actions block must omit handoff/dispatch templates:\n%s", solo)
	}
	if !strings.Contains(solo, "不可使用 handoff 或 dispatch") {
		t.Fatalf("solo available actions block missing restriction note:\n%s", solo)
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
