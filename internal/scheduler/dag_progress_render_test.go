package scheduler

import (
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"cordloom/internal/store"
)

func TestRenderDagProgressAllStatusesAndHeader(t *testing.T) {
	base := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	now := base.Add(4*time.Minute + 12*time.Second)

	g := store.TaskGraph{
		ID:        "dag-all-states",
		Status:    "active",
		CreatedAt: base.Unix(),
	}

	tasks := []store.DagTask{
		{ID: "t-wait", Goal: "等待前置完成", AgentName: "甲", Status: "pending", Deps: `["t-ok","t-run"]`},
		{ID: "t-queue", Goal: "已就绪等待槽位", AgentName: "乙", Status: "ready"},
		{ID: "t-assign", Goal: "节点已认领", AgentName: "丙", Status: "assigned"},
		{ID: "t-run", Goal: "执行核心逻辑", AgentName: "丁", Status: "running", StartedAt: now.Add(-30 * time.Second).Unix()},
		{ID: "t-tool", Goal: "运行测试套件", AgentName: "戊", Status: "running", StartedAt: now.Add(-45 * time.Second).Unix()},
		{ID: "t-appr", Goal: "等待发布审批", AgentName: "己", Status: "awaiting_human", StartedAt: now.Add(-90 * time.Second).Unix()},
		{ID: "t-rev", Goal: "检查鉴权修改", AgentName: "原执行者", Status: "in_review", StartedAt: now.Add(-20 * time.Second).Unix()},
		{ID: "t-rework", Goal: "按审查意见返工", AgentName: "辛", Status: "pending", RetryCount: 1},
		{ID: "t-fail", Goal: "编译失败的任务", AgentName: "壬", Status: "failed", StartedAt: base.Unix(), FinishedAt: base.Add(15 * time.Second).Unix()},
		{ID: "t-skip", Goal: "因依赖失败跳过", AgentName: "癸", Status: "skipped"},
		{ID: "t-cancel", Goal: "人工取消的任务", AgentName: "子", Status: "cancelled"},
		{ID: "t-unk", Goal: "节点失联结果未知", AgentName: "丑", Status: "outcome_unknown"},
		{ID: "t-ok", Goal: "初始化完成", AgentName: "寅", Status: "succeeded", IntegrationStatus: "integrated", StartedAt: base.Unix(), FinishedAt: base.Add(10 * time.Second).Unix()},
	}

	activity := map[string]dagTaskActivity{
		"t-tool": {Kind: "tool", Label: "go_test (running)", AgentName: "工具代理", UpdatedAt: now.Add(-5 * time.Second)},
		"t-rev":  {Kind: "review", AgentName: "实际审查员", UpdatedAt: now.Add(-2 * time.Second)},
	}

	out := renderDagProgress(g, tasks, activity, "verifying", now)

	if n := utf8.RuneCountInString(out); n > progressMaxRunes {
		t.Fatalf("output exceeded progressMaxRunes: got %d > %d\n%s", n, progressMaxRunes, out)
	}

	mustContain := []string{
		"dag-all-states",
		"集成验证中",
		"1/13",
		"耗时 4m12s",
		// Counts must partition all 13 tasks without double counting:
		"未知 1",
		"审批 1",
		"失败 1",
		"审查 1",
		"返工 1",
		"运行 2",
		"排队 2",
		"等待 1",
		"取消 1",
		"跳过 1",
		"完成 1",
		// Per-task IDs, actual executors, goals, statuses:
		"[t-wait] 依赖等待(1)",
		"[t-queue] 排队",
		"[t-assign] 排队",
		"[t-run] 运行中",
		"[t-tool] 工具 `go_test`",
		"工具代理",
		"[t-appr] 待审批",
		"[t-rev] 审查中",
		"实际审查员",
		"[t-rework] 返工#1等待",
		"[t-fail] 失败",
		"[t-skip] 已跳过",
		"[t-cancel] 已取消",
		"[t-unk] 未知结果",
		"[t-ok] 完成·已集成",
		"等待前置完成",
	}
	for _, want := range mustContain {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in output:\n%s", want, out)
		}
	}
	// Activity AgentName overrides task AgentName when present.
	if strings.Contains(out, "原执行者") {
		t.Errorf("expected activity.AgentName to override task.AgentName:\n%s", out)
	}
}

func TestRenderDagProgressEmptyTasks(t *testing.T) {
	base := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	g := store.TaskGraph{ID: "dag-empty", Status: "active", CreatedAt: base.Unix()}
	out := renderDagProgress(g, nil, nil, "integrating", base.Add(8*time.Second))
	for _, want := range []string{"dag-empty", "集成中", "0/0", "耗时 8s", "暂无任务"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in empty output:\n%s", want, out)
		}
	}
}

func TestRenderDagProgressTerminalGraphElapsed(t *testing.T) {
	base := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	g := store.TaskGraph{
		ID:        "dag-done",
		Status:    "done",
		CreatedAt: base.Unix(),
		UpdatedAt: base.Add(95 * time.Second).Unix(),
	}
	tasks := []store.DagTask{
		{ID: "t1", Goal: "完成任务", AgentName: "甲", Status: "succeeded", StartedAt: base.Unix(), FinishedAt: base.Add(95 * time.Second).Unix()},
	}
	out := renderDagProgress(g, tasks, nil, "", base.Add(10*time.Minute))
	if !strings.Contains(out, "已完成") || !strings.Contains(out, "耗时 1m35s") {
		t.Fatalf("expected terminal elapsed 1m35s and 已完成, got:\n%s", out)
	}
}

func TestRenderDagProgressSanitizesSecretsArgsBodyAndMentions(t *testing.T) {
	base := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	now := base.Add(30 * time.Second)

	g := store.TaskGraph{
		ID:        "dag-@everyone",
		Status:    "active",
		Summary:   "SUMMARY_BODY_MUST_NOT_APPEAR",
		CreatedAt: base.Unix(),
	}

	tasks := []store.DagTask{
		{
			ID:             "t-tool",
			Goal:           "修复 @everyone @here <@123456> <@&789012> <#555555> token=sk-supersecretvalue123456 [链接](https://evil.example)",
			AgentName:      "agent-<@!999>",
			Status:         "running",
			Result:         "TASK_RESULT_BODY_SECRET",
			Error:          "ERROR_STACK_SECRET api_key=sk-errsecret1234567890",
			ReviewFeedback: "REVIEW_FEEDBACK_BODY_SECRET",
			ChangeSummary:  "CHANGE_SUMMARY_BODY_SECRET",
			StartedAt:      base.Unix(),
		},
		{
			ID:        "t-text",
			Goal:      "Bearer abcdefghijklmnop1234567890 https://user:pw999@db.local/app `code`",
			AgentName: "worker",
			Status:    "running",
			StartedAt: base.Unix(),
		},
		{
			ID:        "t-fail",
			Goal:      "处理密码 password=mysecretpass",
			AgentName: "worker2",
			Status:    "failed",
			Error:     "RAW_FAIL_ERROR_BODY sk-failsecret9876543210",
		},
		{
			ID:        "t-plan",
			Goal:      "规划任务",
			AgentName: "planner",
			Status:    "running",
		},
		{
			ID:        "t-notice",
			Goal:      "注意日志",
			AgentName: "watcher",
			Status:    "running",
		},
	}

	activity := map[string]dagTaskActivity{
		"t-tool": {
			Kind:  "tool",
			Label: `run_command {"CommandLine":"curl -H 'Authorization: Bearer tok_1234567890abcdef' https://discord.com/api/webhooks/1/abc"} (failed)`,
		},
		"t-text":   {Kind: "text", Label: "ASSISTANT_REPLY_BODY_MUST_NOT_APPEAR"},
		"t-plan":   {Kind: "plan", Label: "PLAN_BODY_MUST_NOT_APPEAR"},
		"t-notice": {Kind: "notice", Label: "NOTICE_BODY_MUST_NOT_APPEAR"},
	}

	out := renderDagProgress(g, tasks, activity, "verify api_key=sk-phase1234567890abc", now)

	forbidden := []string{
		"SUMMARY_BODY_MUST_NOT_APPEAR",
		"TASK_RESULT_BODY_SECRET",
		"ERROR_STACK_SECRET",
		"REVIEW_FEEDBACK_BODY_SECRET",
		"CHANGE_SUMMARY_BODY_SECRET",
		"RAW_FAIL_ERROR_BODY",
		"ASSISTANT_REPLY_BODY_MUST_NOT_APPEAR",
		"PLAN_BODY_MUST_NOT_APPEAR",
		"NOTICE_BODY_MUST_NOT_APPEAR",
		"CommandLine",
		"curl",
		"tok_1234567890abcdef",
		"discord.com/api/webhooks/1/abc",
		"sk-supersecretvalue123456",
		"sk-errsecret1234567890",
		"sk-failsecret9876543210",
		"sk-phase1234567890abc",
		"abcdefghijklmnop1234567890",
		"pw999",
		"mysecretpass",
		"@everyone",
		"@here",
		"<@123456>",
		"<@&789012>",
		"<@!999>",
		"<#555555>",
		"](https://evil.example)",
	}
	for _, bad := range forbidden {
		if strings.Contains(out, bad) {
			t.Errorf("output leaked forbidden substring %q:\n%s", bad, out)
		}
	}

	// Tool name itself (without args) and failure indicator should remain visible.
	if !strings.Contains(out, "工具失败 `run_command`") {
		t.Errorf("expected sanitized tool name with failure indicator, got:\n%s", out)
	}
	if !strings.Contains(out, "输出中") {
		t.Errorf("expected safe text activity indicator, got:\n%s", out)
	}
}

func TestRenderDagProgressToolLabelEdgeCases(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"read_file", "read_file"},
		{"bash(echo secret)", "bash"},
		{"exec --token=secret", "exec"},
		{"mcp__gh__create {\"title\":\"hi\"}", "mcp__gh__create"},
		{"/etc/passwd", ""},
		{"sk-1234567890abcdef123456", ""},
		{"@everyone", ""},
		{"{\"raw\":\"json\"}", ""},
		{"https://example.com?token=abc", ""},
	}
	for _, tc := range cases {
		if got := sanitizeDagToolName(tc.in); got != tc.want {
			t.Errorf("sanitizeDagToolName(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestRenderDagProgress32CardsLongChineseAndOmission(t *testing.T) {
	base := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	now := base.Add(12*time.Minute + 34*time.Second)
	g := store.TaskGraph{ID: "dag-32-cards", Status: "active", CreatedAt: base.Unix()}

	longGoal := strings.Repeat("实现分布式调度器进度看板并优化中文长文本截断策略", 6)
	tasks := make([]store.DagTask, 0, 32)
	activity := make(map[string]dagTaskActivity)

	// Place low-priority succeeded and pending tasks BEFORE anomalies/active
	// tasks to prove prioritization does not rely on input order.
	for i := 1; i <= 16; i++ {
		tasks = append(tasks, store.DagTask{
			ID:         fmt.Sprintf("done-%02d", i),
			Goal:       longGoal,
			AgentName:  "完成执行者很长的名字测试超过上限",
			Status:     "succeeded",
			StartedAt:  base.Unix(),
			FinishedAt: base.Add(time.Duration(i*5) * time.Second).Unix(),
		})
	}
	for i := 1; i <= 8; i++ {
		tasks = append(tasks, store.DagTask{
			ID:        fmt.Sprintf("wait-%02d", i),
			Goal:      longGoal,
			AgentName: "等待执行者",
			Status:    "pending",
			Deps:      `["run-01"]`,
		})
	}
	tasks = append(tasks,
		store.DagTask{ID: "skip-01", Goal: longGoal, AgentName: "跳过", Status: "skipped"},
		store.DagTask{ID: "cancel-01", Goal: longGoal, AgentName: "取消", Status: "cancelled"},
		store.DagTask{ID: "int-err", Goal: longGoal, AgentName: "集成", Status: "succeeded", IntegrationStatus: "conflict"},
		store.DagTask{ID: "run-01", Goal: longGoal, AgentName: "运行", Status: "running", StartedAt: now.Add(-3 * time.Minute).Unix()},
		store.DagTask{ID: "rev-01", Goal: longGoal, AgentName: "审查", Status: "in_review", StartedAt: now.Add(-20 * time.Second).Unix()},
		store.DagTask{ID: "fail-01", Goal: longGoal, AgentName: "失败", Status: "failed"},
		store.DagTask{ID: "appr-01", Goal: longGoal, AgentName: "审批", Status: "running", StartedAt: now.Add(-60 * time.Second).Unix()},
		store.DagTask{ID: "unk-01", Goal: longGoal, AgentName: "未知", Status: "outcome_unknown"},
	)
	activity["run-01"] = dagTaskActivity{Kind: "tool", Label: "go_test", UpdatedAt: now.Add(-3 * time.Minute)}
	activity["appr-01"] = dagTaskActivity{Kind: "waiting", UpdatedAt: now.Add(-10 * time.Second)}

	if len(tasks) != store.MaxTotalBoardTasks {
		t.Fatalf("expected %d tasks, got %d", store.MaxTotalBoardTasks, len(tasks))
	}

	out := renderDagProgress(g, tasks, activity, "integrating", now)

	runeCount := utf8.RuneCountInString(out)
	if runeCount > progressMaxRunes {
		t.Fatalf("32-card output exceeded progressMaxRunes: %d > %d\n%s", runeCount, progressMaxRunes, out)
	}
	if !utf8.ValidString(out) {
		t.Fatalf("output contains invalid UTF-8")
	}

	// Anomalous and active tasks MUST survive truncation.
	for _, want := range []string{
		"17/32",
		"集成中",
		"集成异常 1",
		"unk-01",
		"appr-01",
		"fail-01",
		"int-err",
		"rev-01",
		"run-01",
		"静默3m",
		"另有 ",
		" 个任务未显示",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in 32-card output:\n%s", want, out)
		}
	}

	// Verify priority ordering of surviving critical rows.
	order := []string{"unk-01", "appr-01", "fail-01", "int-err", "run-01", "rev-01"}
	prev := -1
	for _, id := range order {
		pos := strings.Index(out, "["+id+"]")
		if pos < 0 {
			t.Fatalf("expected %s to appear in output:\n%s", id, out)
		}
		if pos <= prev {
			t.Errorf("expected %s (pos %d) to appear after previous item (pos %d):\n%s", id, pos, prev, out)
		}
		prev = pos
	}

	// Omission count must match actual unrendered tasks.
	renderedRows := 0
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, "- ") {
			renderedRows++
		}
	}
	omitted := len(tasks) - renderedRows
	if omitted <= 0 {
		t.Fatalf("expected some tasks to be omitted for 32 long Chinese cards, rendered %d", renderedRows)
	}
	wantFooter := fmt.Sprintf("… 另有 %d 个任务未显示", omitted)
	if !strings.HasSuffix(out, wantFooter) {
		t.Errorf("expected footer %q, got tail:\n%s", wantFooter, out[max(0, len(out)-80):])
	}
}

func TestRenderDagProgressPriorityAndCountsWithReworkAndApproval(t *testing.T) {
	base := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	now := base.Add(time.Minute)
	g := store.TaskGraph{ID: "dag-prio", Status: "active", CreatedAt: base.Unix()}

	tasks := []store.DagTask{
		{ID: "done", Goal: "完成", AgentName: "a", Status: "succeeded"},
		{ID: "skip", Goal: "跳过", AgentName: "a", Status: "skipped"},
		{ID: "cancel", Goal: "取消", AgentName: "a", Status: "cancelled"},
		{ID: "wait", Goal: "等待", AgentName: "a", Status: "pending"},
		{ID: "queue", Goal: "排队", AgentName: "a", Status: "ready"},
		{ID: "rework-wait", Goal: "返工等待", AgentName: "a", Status: "pending", RetryCount: 2},
		{ID: "run", Goal: "普通运行", AgentName: "a", Status: "running"},
		{ID: "tool", Goal: "工具运行", AgentName: "a", Status: "running"},
		{ID: "rework-run", Goal: "返工运行", AgentName: "a", Status: "running", RetryCount: 1},
		{ID: "review", Goal: "审查", AgentName: "a", Status: "in_review"},
		{ID: "tool-fail", Goal: "工具异常", AgentName: "a", Status: "running"},
		{ID: "failed", Goal: "失败", AgentName: "a", Status: "failed", RetryCount: 1},
		{ID: "approval", Goal: "待审", AgentName: "a", Status: "in_review"},
		{ID: "unknown", Goal: "未知", AgentName: "a", Status: "outcome_unknown"},
	}

	activity := map[string]dagTaskActivity{
		"tool":      {Kind: "tool", Label: "grep"},
		"tool-fail": {Kind: "tool", Label: "go_test (failed)"},
		"approval":  {Kind: "approval"},
	}

	out := renderDagProgress(g, tasks, activity, "", now)

	// Header counts:
	// done=1, skip=1, cancel=1, wait=1, queue=1, rework=2 (rework-wait, rework-run),
	// run=3 (run, tool, tool-fail), review=1 (review), failed=1 (failed w/ RetryCount still counts failed),
	// approval=1 (approval overrides in_review), unknown=1. Total = 14.
	for _, want := range []string{
		"1/14",
		"未知 1",
		"审批 1",
		"失败 1",
		"审查 1",
		"返工 2",
		"运行 3",
		"排队 1",
		"等待 1",
		"取消 1",
		"跳过 1",
		"完成 1",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("missing count %q in output:\n%s", want, out)
		}
	}

	expectedOrder := []string{
		"unknown",
		"approval",
		"failed",
		"tool-fail",
		"review",
		"rework-run",
		"tool",
		"run",
		"rework-wait",
		"queue",
		"wait",
		"cancel",
		"skip",
		"done",
	}
	prev := -1
	for _, id := range expectedOrder {
		pos := strings.Index(out, "["+id+"]")
		if pos < 0 {
			t.Fatalf("missing task [%s] in output:\n%s", id, out)
		}
		if pos <= prev {
			t.Errorf("task [%s] at %d should appear after previous task at %d:\n%s", id, pos, prev, out)
		}
		prev = pos
	}
}
