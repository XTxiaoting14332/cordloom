package discord

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestFormatDiscordMarkdown_CompactTable(t *testing.T) {
	input := `结果如下：

| 优先级 | 模块 | 状态 |
|---|---|---|
| 高 | ` + "`discord`" + ` | **完成** |
| 中 | **store** | 待办 |`

	got := FormatDiscordMarkdown(input)
	expected := "结果如下：\n\n```text\n优先级 | 模块    | 状态\n-------+---------+-----\n高     | discord | 完成\n中     | store   | 待办\n```"
	if got != expected {
		t.Fatalf("compact table mismatch:\ngot:\n%s\n\nwant:\n%s", got, expected)
	}
}

func TestFormatDiscordMarkdown_TableWithQuotedPipe(t *testing.T) {
	input := `| 表达式 | 说明 |
|---|---|
| ` + "`a | b`" + ` | 或运算 |
| foo\|bar | 转义竖线 |`

	got := FormatDiscordMarkdown(input)
	if !strings.Contains(got, "```text") {
		t.Fatalf("expected compact code block table, got:\n%s", got)
	}
	if !strings.Contains(got, "a | b") || !strings.Contains(got, "foo|bar") {
		t.Fatalf("expected pipe inside backticks and escaped pipe preserved, got:\n%s", got)
	}
}

func TestFormatDiscordMarkdown_WideTableToStructuredList(t *testing.T) {
	input := `| 优先级 | 优化点与依据 | 验收标准 |
|---|---|---|
| 高 | **切换 Thread 可能显示旧内容**。` + "`WorkbenchView.tsx`" + ` 的异步请求返回后直接更新状态，没有判断当前 Thread。 | 模拟 A 请求慢、B 请求快，切到 B 后，A 的返回不能覆盖 B 的消息与日志。 |
| 中 | **设置保存可能部分生效**。 | 先完整校验，再通过事务批量保存，混合合法与非法值时全部保持原值。 |`

	got := FormatDiscordMarkdown(input)
	if strings.Contains(got, "```text") {
		t.Fatalf("expected wide table to render as structured list, not code block:\n%s", got)
	}
	if !strings.Contains(got, "- **优先级**：高\n  - **优化点与依据**：**切换 Thread 可能显示旧内容**。") {
		t.Fatalf("unexpected structured list output:\n%s", got)
	}
	if !strings.Contains(got, "  - **验收标准**：先完整校验") {
		t.Fatalf("expected second row formatted cleanly:\n%s", got)
	}
}

func TestFormatDiscordMarkdown_LinksAndImages(t *testing.T) {
	ws := "/home/user/workspace/agents-channel"
	input := strings.Join([]string{
		"查看 [main.go](file:///home/user/workspace/agents-channel/cmd/agent-channel/main.go#L174-L182)",
		"查看 [实施计划](file:///home/user/.gemini/brain/123/implementation_plan.md)",
		"查看 [server.go](file:///home/user/workspace/agents-channel/internal/webui/server.go#L10)",
		"外部链接 [Discord Docs](https://discord.com/developers/docs)",
		"相对路径 [规格书](docs/spec.md#L12)",
		"内部协议 [会话](conversation://abc-123)",
		"图片 ![架构图](https://example.com/arch.png)",
		"行内代码不改 `[main.go](file:///tmp/a.go)`",
	}, "\n")

	got := FormatDiscordMarkdownWithWorkspace(input, ws)

	checks := []string{
		"查看 `cmd/agent-channel/main.go:174-182`",
		"查看 实施计划（`implementation_plan.md`）",
		"查看 `internal/webui/server.go:10`",
		"外部链接 [Discord Docs](https://discord.com/developers/docs)",
		"相对路径 规格书（`docs/spec.md#L12`）",
		"内部协议 会话",
		"图片 [图片: 架构图](https://example.com/arch.png)",
		"行内代码不改 `[main.go](file:///tmp/a.go)`",
	}
	for _, want := range checks {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in:\n%s", want, got)
		}
	}
}

func TestFormatDiscordMarkdown_UnsupportedConstructsAndCodeProtection(t *testing.T) {
	input := `一级标题
===

二级标题
---

#### 四级标题
##### 五级标题

---

- [ ] 未完成任务
- [x] 已完成任务

这里有个脚注[^1] 和换行<br/>文本。

[^1]: 脚注说明内容

~~~go
// 代码块内部不应被改动
// #### 不是标题
// ---
// [a](file:///tmp/a.go)
| a | b |
|---|---|
| 1 | 2 |
~~~`

	got := FormatDiscordMarkdown(input)

	wants := []string{
		"# 一级标题",
		"## 二级标题",
		"**四级标题**",
		"**五级标题**",
		discordDividerLine,
		"- ☐ 未完成任务",
		"- ☑ 已完成任务",
		"这里有个脚注[1] 和换行\n文本。",
		"-# [1] 脚注说明内容",
		"```go\n// 代码块内部不应被改动",
		"| a | b |\n|---|---|\n| 1 | 2 |\n```",
	}
	for _, want := range wants {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q in:\n%s", want, got)
		}
	}
	if strings.Contains(got, "~~~") {
		t.Fatalf("expected ~~~ fence normalized to ``` in:\n%s", got)
	}
}

func TestSplitDiscordMessage_PreservesCodeFences(t *testing.T) {
	var b strings.Builder
	b.WriteString("前言\n```go\n")
	for i := 0; i < 15; i++ {
		b.WriteString("fmt.Println(\"hello world line\")\n")
	}
	b.WriteString("```\n结尾")

	chunks, attach := SplitDiscordMessage(b.String(), 180)
	if attach {
		t.Fatalf("expected <= 3 chunks, got %d", len(chunks))
	}
	if len(chunks) < 2 {
		t.Fatalf("expected split into >= 2 chunks, got %d", len(chunks))
	}
	for idx, c := range chunks {
		if utf8.RuneCountInString(c) > 180 {
			t.Fatalf("chunk %d exceeded limit: %d runes\n%s", idx, utf8.RuneCountInString(c), c)
		}
		// Every chunk must have balanced ``` fence pairs
		if cnt := strings.Count(c, "```"); cnt%2 != 0 {
			t.Fatalf("chunk %d has unbalanced code fence (%d):\n%s", idx, cnt, c)
		}
	}
	if !strings.Contains(chunks[1], "```go\n") {
		t.Fatalf("expected reopened ```go fence in chunk 1, got:\n%s", chunks[1])
	}
}

func TestTruncateDiscordMarkdown_ClosesOpenFence(t *testing.T) {
	input := "说明\n```python\n" + strings.Repeat("print('hello world')\n", 30) + "```"
	got := TruncateDiscordMarkdown(input, 120)
	if utf8.RuneCountInString(got) > 120 {
		t.Fatalf("exceeded max 120 runes: %d\n%s", utf8.RuneCountInString(got), got)
	}
	if cnt := strings.Count(got, "```"); cnt%2 != 0 {
		t.Fatalf("expected balanced code fence after truncation, got:\n%s", got)
	}
	if !strings.HasSuffix(got, "\n```") {
		t.Fatalf("expected closing fence at end, got:\n%s", got)
	}
}
