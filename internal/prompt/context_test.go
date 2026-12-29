package prompt

import (
	"strings"
	"testing"

	"cordloom/internal/store"
)

func TestBuildMemoryInjection(t *testing.T) {
	got := BuildMemoryInjection("- 规则A\n- 规则B")
	for _, want := range []string{"频道长期记忆", "已更新", "规则A", "规则B", "替代此前注入"} {
		if !strings.Contains(got, want) {
			t.Fatalf("memory injection missing %q: %s", want, got)
		}
	}
	// Deletion must be signalled explicitly — an empty memory still injects
	// a cleared notice so stale memory in the session is superseded.
	empty := BuildMemoryInjection("")
	if !strings.Contains(empty, "已清空") || !strings.Contains(empty, "（当前为空）") {
		t.Fatalf("expected cleared-memory notice, got: %s", empty)
	}
}

func TestBuildBatchStableAndProgress(t *testing.T) {
	b := store.ThreadBatch{
		ID: "b1", Goal: "实现X", Scope: "internal/", Acceptance: "go test",
		OwnerAgentID: "executor", Progress: "步骤2完成",
	}
	stable := BuildBatchStableContext(b, "执行者")
	for _, want := range []string{"当前批次「实现X」", "范围：internal/", "验收：go test"} {
		if !strings.Contains(stable, want) {
			t.Fatalf("stable batch context missing %q: %s", want, stable)
		}
	}
	if strings.Contains(stable, "进度") {
		t.Fatalf("stable context must not carry progress: %s", stable)
	}
	full := BuildBatchContext(b, "执行者")
	if !strings.Contains(full, "最近进度：步骤2完成") {
		t.Fatalf("full batch context lost progress: %s", full)
	}
	note := BuildBatchProgressNote(b, "执行者", "步骤3完成")
	for _, want := range []string{"批次「实现X」", "负责人：执行者", "步骤3完成"} {
		if !strings.Contains(note, want) {
			t.Fatalf("progress note missing %q: %s", want, note)
		}
	}
	if strings.Contains(note, "范围：") || strings.Contains(note, "验收：") {
		t.Fatalf("progress note must stay compact: %s", note)
	}
	if BuildBatchStableContext(store.ThreadBatch{}, "x") != "" {
		t.Fatal("empty goal must yield no stable context")
	}
}

func TestHistoryEntryStripsAgentAction(t *testing.T) {
	names := map[string]string{"exec": "执行者"}
	raw := "代码已写完，测试通过。\n\n```action\n{\"action\":\"handoff\",\"to\":\"审查者\",\"summary\":\"请审查\"}\n```"
	e, ok := formatHistoryEntry(store.Message{AuthorType: "agent", AuthorID: "exec", Content: raw}, names)
	if !ok {
		t.Fatal("agent speech with action should be kept")
	}
	if strings.Contains(e.line, "```action") || strings.Contains(e.line, "\"action\"") {
		t.Fatalf("action block leaked into history: %s", e.line)
	}
	if !strings.Contains(e.line, "代码已写完") || !strings.Contains(e.line, "[执行者]") {
		t.Fatalf("speech content lost: %s", e.line)
	}

	// Action-only (silent) turns carry no speech and are dropped.
	if _, ok := formatHistoryEntry(store.Message{
		AuthorType: "agent", AuthorID: "exec",
		Content: "```action\n{\"action\":\"silent\"}\n```",
	}, names); ok {
		t.Fatal("silent action-only turn must be dropped from history")
	}

	// Human messages are never parsed: a quoted ```action example is
	// legitimate content and must survive verbatim.
	human := "示例写法：```action\n{\"action\":\"report\"}\n``` 注意格式"
	he, ok := formatHistoryEntry(store.Message{AuthorType: "human", Content: human}, names)
	if !ok || !strings.Contains(he.line, "```action") {
		t.Fatalf("human action example must be preserved: %+v ok=%v", he, ok)
	}
}

func TestHistoryEntryTruncatesRunes(t *testing.T) {
	// Multi-byte content must truncate on a rune boundary, never mid-rune.
	// Agent/system machine output is capped per message.
	long := strings.Repeat("汉", historyPerMsgRunes+100)
	e, ok := formatHistoryEntry(store.Message{AuthorType: "agent", AuthorID: "exec", Content: long}, nil)
	if !ok {
		t.Fatal("expected entry")
	}
	if !strings.Contains(e.line, "已截断") {
		t.Fatal("expected truncation marker")
	}
	if strings.ContainsRune(e.line, '\uFFFD') {
		t.Fatal("truncation produced invalid UTF-8")
	}

	// Human instructions are the authority channel: never truncated, so a
	// long instruction is delivered complete rather than marked read with
	// its tail silently dropped.
	he, ok := formatHistoryEntry(store.Message{AuthorType: "human", Content: long}, nil)
	if !ok {
		t.Fatal("expected human entry")
	}
	if strings.Contains(he.line, "已截断") || len([]rune(he.line)) < historyPerMsgRunes+50 {
		t.Fatalf("human message must not be truncated, got %d runes", len([]rune(he.line)))
	}
}

func TestHistoryEntryActionOnlySemantic(t *testing.T) {
	names := map[string]string{"exec": "执行者", "rev": "审查者"}

	// Action-only handoff: the summary/to are the only cross-agent signal
	// and must survive as a concise semantic line.
	e, ok := formatHistoryEntry(store.Message{
		AuthorType: "agent", AuthorID: "exec",
		Content: "```action\n{\"action\":\"handoff\",\"to\":\"rev\",\"summary\":\"实现完成请审查\",\"batch\":{\"goal\":\"G\",\"progress\":\"p\"}}\n```",
	}, names)
	if !ok {
		t.Fatal("action-only handoff must be preserved semantically")
	}
	for _, want := range []string{"交棒", "审查者", "实现完成请审查"} {
		if !strings.Contains(e.line, want) {
			t.Fatalf("semantic line missing %q: %s", want, e.line)
		}
	}
	// Batch metadata is carried by the batch context layer — not repeated.
	if strings.Contains(e.line, "\"batch\"") || strings.Contains(e.line, "goal") {
		t.Fatalf("batch metadata must not be duplicated: %s", e.line)
	}

	// Action-only continue/report with a summary keeps the summary.
	e2, ok := formatHistoryEntry(store.Message{
		AuthorType: "agent", AuthorID: "exec",
		Content: "{\"action\":\"continue\",\"summary\":\"等待CI结果\"}",
	}, names)
	if !ok || !strings.Contains(e2.line, "等待CI结果") {
		t.Fatalf("bare-JSON action summary lost: %+v ok=%v", e2, ok)
	}

	// Silent / summary-less actions still drop entirely.
	if _, ok := formatHistoryEntry(store.Message{
		AuthorType: "agent", AuthorID: "exec",
		Content: "```action\n{\"action\":\"silent\"}\n```",
	}, names); ok {
		t.Fatal("summary-less silent turn must be dropped")
	}
}

func TestHistoryEntryActionFormats(t *testing.T) {
	names := map[string]string{"exec": "执行者"}

	// Mid-message ```action fences are code examples, not protocol: kept.
	mid := "用法说明：回复末尾附加 ```action 块，例如 {\"action\":\"report\"}。\n\n正文完成。"
	e, ok := formatHistoryEntry(store.Message{AuthorType: "agent", AuthorID: "exec", Content: mid}, names)
	if !ok || !strings.Contains(e.line, "```action") {
		t.Fatalf("mid-message action example must be preserved: %+v", e)
	}

	// Trailing bare-JSON action (local repair format) is stripped.
	bare := "实现完毕。\n{\"action\":\"report\",\"summary\":\"done\"}"
	e2, ok := formatHistoryEntry(store.Message{AuthorType: "agent", AuthorID: "exec", Content: bare}, names)
	if !ok || strings.Contains(e2.line, "\"action\"") || !strings.Contains(e2.line, "实现完毕") {
		t.Fatalf("trailing bare-JSON action not stripped: %+v", e2)
	}

	// Misspelled fence label is still protocol and gets stripped.
	miss := "完成。\n\n```Action\n{\"action\":\"report\",\"summary\":\"done\"}\n```"
	e3, ok := formatHistoryEntry(store.Message{AuthorType: "agent", AuthorID: "exec", Content: miss}, names)
	if !ok || strings.Contains(e3.line, "```") || !strings.Contains(e3.line, "完成") {
		t.Fatalf("misspelled action fence not stripped: %+v", e3)
	}
}

func TestBuildRebuildHistoryHumanBypassWindow(t *testing.T) {
	names := map[string]string{"exec": "执行者"}
	var msgs []store.Message
	// One old human instruction followed by enough agent chatter to push it
	// outside any maxMsgs window.
	msgs = append(msgs, store.Message{ID: 1, AuthorType: "human", Content: "远古但重要的指令：永远不要动 db/schema.sql"})
	for i := 2; i <= 30; i++ {
		msgs = append(msgs, store.Message{
			ID: int64(i), AuthorType: "agent", AuthorID: "exec",
			Content: "进度更新 " + strings.Repeat("x", 30),
		})
	}
	out, _ := BuildRebuildHistory(msgs, names, 20, 8000)
	if !strings.Contains(out, "永远不要动 db/schema.sql") {
		t.Fatalf("human instruction outside recency window must still be delivered:\n%s", out)
	}
}

func TestSelectHistoryEntriesHumanPriority(t *testing.T) {
	// Budget smaller than all entries: humans survive, newest non-humans fill.
	entries := []historyEntry{
		{line: "[人类] old-human", cost: 20, human: true},
		{line: "[执行者] old-agent", cost: 20},
		{line: "[人类] new-human", cost: 20, human: true},
		{line: "[执行者] new-agent", cost: 20},
	}
	lines := selectHistoryEntries(entries, 65)
	joined := strings.Join(lines, "|")
	if !strings.Contains(joined, "old-human") || !strings.Contains(joined, "new-human") {
		t.Fatalf("human messages must never be dropped: %v", lines)
	}
	if !strings.Contains(joined, "new-agent") {
		t.Fatalf("newest non-human should fit remaining budget: %v", lines)
	}
	if strings.Contains(joined, "old-agent") {
		t.Fatalf("oldest non-human should be dropped first: %v", lines)
	}
}

func TestBuildIncrementalPromptBudget(t *testing.T) {
	names := map[string]string{"exec": "执行者"}
	var msgs []store.Message
	for i := 0; i < 30; i++ {
		kind := "agent"
		author := "exec"
		if i%5 == 0 {
			kind = "human"
			author = ""
		}
		msgs = append(msgs, store.Message{
			ID: int64(i + 1), AuthorType: kind, AuthorID: author,
			Content: "消息" + strings.Repeat("内容", 50),
		})
	}
	out, maxID := BuildIncrementalPrompt(msgs, names, 3, 12, 500)
	if maxID != 30 {
		t.Fatalf("maxID must cover all unseen messages, got %d", maxID)
	}
	if len([]rune(out)) > 500+200 { // budget + human overflow allowance + counter
		t.Fatalf("incremental prompt exceeded budget: %d runes", len([]rune(out)))
	}
	// Human messages (every 5th) must all be present.
	for i := 0; i < 30; i += 5 {
		if !strings.Contains(out, "[人类]") {
			t.Fatal("missing human marker")
		}
		break
	}
	if strings.Count(out, "[人类]") != 6 {
		t.Fatalf("expected all 6 human messages kept, got %d", strings.Count(out, "[人类]"))
	}
}

func TestBuildRebuildHistoryStripsActions(t *testing.T) {
	names := map[string]string{"exec": "执行者"}
	msgs := []store.Message{
		{ID: 1, AuthorType: "human", Content: "开始任务"},
		{ID: 2, AuthorType: "agent", AuthorID: "exec", Content: "处理中。\n\n```action\n{\"action\":\"continue\",\"summary\":\"wip\"}\n```"},
		{ID: 3, AuthorType: "agent", AuthorID: "exec", Content: "```action\n{\"action\":\"silent\"}\n```"},
	}
	out, maxID := BuildRebuildHistory(msgs, names, 20, 8000)
	if maxID != 3 {
		t.Fatalf("maxID = %d", maxID)
	}
	if strings.Contains(out, "```action") || strings.Contains(out, "silent") {
		t.Fatalf("action metadata leaked into rebuild history: %s", out)
	}
	if !strings.Contains(out, "开始任务") || !strings.Contains(out, "处理中") {
		t.Fatalf("speech content lost: %s", out)
	}
}

func TestBuildRebuildHistoryWindowReadHumansRoll(t *testing.T) {
	names := map[string]string{"exec": "执行者"}
	msgs := []store.Message{
		{ID: 1, AuthorType: "human", Content: "READ-HUMAN-OLD 已读旧指令"},
		{ID: 2, AuthorType: "agent", AuthorID: "exec", Content: "旧进度"},
		{ID: 3, AuthorType: "human", Content: "READ-HUMAN-NEW 已读新指令"},
		{ID: 4, AuthorType: "agent", AuthorID: "exec", Content: "新进度"},
		{ID: 5, AuthorType: "human", Content: "UNDELIVERED-KEEP 未读指令"},
	}
	// lastSeen=4: ids <=4 are read history (evictable), id5 is undelivered.
	res := BuildRebuildHistoryWindow(msgs, names, 4, 0, RebuildHistoryOptions{MaxMsgs: 2, MaxRunes: 200})
	if res.Blocking {
		t.Fatal("unexpected blocking result")
	}
	if !strings.Contains(res.Text, "UNDELIVERED-KEEP") {
		t.Fatalf("undelivered human missing:\n%s", res.Text)
	}
	if !strings.Contains(res.Text, "READ-HUMAN-NEW") {
		t.Fatalf("newest read context should be kept:\n%s", res.Text)
	}
	if strings.Contains(res.Text, "READ-HUMAN-OLD") {
		t.Fatalf("oldest read history should roll out:\n%s", res.Text)
	}
	if res.SafeCursor != 5 {
		t.Fatalf("safe cursor = %d, want 5", res.SafeCursor)
	}
}

func TestBuildRebuildHistoryWindowDefersOverflowHuman(t *testing.T) {
	names := map[string]string{"exec": "执行者"}
	msgs := []store.Message{
		{ID: 1, AuthorType: "human", Content: "UNDELIVERED-H1 第一条未读指令"},
		{ID: 2, AuthorType: "agent", AuthorID: "exec", Content: "中间进度"},
		{ID: 3, AuthorType: "human", Content: "UNDELIVERED-H2 第二条未读指令"},
	}
	// Budget fits H1 plus a little context but not H2.
	res := BuildRebuildHistoryWindow(msgs, names, 0, 0, RebuildHistoryOptions{MaxMsgs: 10, MaxRunes: 45})
	if res.Blocking {
		t.Fatal("partial delivery should not block")
	}
	if !strings.Contains(res.Text, "UNDELIVERED-H1") || strings.Contains(res.Text, "UNDELIVERED-H2") {
		t.Fatalf("unexpected deferred split:\n%s", res.Text)
	}
	if res.DeferredHumans != 1 || res.FirstDeferredID != 3 {
		t.Fatalf("deferred=%d first=%d", res.DeferredHumans, res.FirstDeferredID)
	}
	if !strings.Contains(res.Text, "暂缓投递") || !strings.Contains(res.Text, "session_rebuild_history_chars") {
		t.Fatalf("missing explicit overflow notice:\n%s", res.Text)
	}
	if res.SafeCursor >= 3 {
		t.Fatalf("cursor must not pass deferred human, got %d", res.SafeCursor)
	}

	// Next turn: H1 is now read, H2 becomes the mandatory undelivered human.
	res2 := BuildRebuildHistoryWindow(msgs, names, res.SafeCursor, 0, RebuildHistoryOptions{MaxMsgs: 10, MaxRunes: 45})
	if !strings.Contains(res2.Text, "UNDELIVERED-H2") {
		t.Fatalf("deferred human not delivered next turn:\n%s", res2.Text)
	}
	if res2.SafeCursor != 3 {
		t.Fatalf("second safe cursor = %d, want 3", res2.SafeCursor)
	}
}

func TestBuildRebuildHistoryWindowBlockingSingleHuman(t *testing.T) {
	msgs := []store.Message{{ID: 7, AuthorType: "human", Content: strings.Repeat("长", 100)}}
	res := BuildRebuildHistoryWindow(msgs, nil, 0, 0, RebuildHistoryOptions{MaxMsgs: 10, MaxRunes: 20})
	if !res.Blocking || res.DeferredHumans != 1 || res.SafeCursor != 0 {
		t.Fatalf("expected blocking with cursor held: %+v", res)
	}
}

func TestBuildRebuildWorkspaceContext(t *testing.T) {
	if got := BuildRebuildWorkspaceContext(WorkspaceRebuildSnapshot{Branch: "feat/x"}, 2500); got != "" {
		t.Fatalf("expected empty snapshot when no activity present, got %q", got)
	}

	out := BuildRebuildWorkspaceContext(WorkspaceRebuildSnapshot{
		Branch:      "agent-thread-th-1",
		BaseRef:     "main",
		HeadSHA:     "abcdef1234567890",
		Commits:     "abcdef1 feat: step one",
		DiffStat:    " internal/a.go | 10 +++++++---\n 1 file changed",
		DirtyStatus: " M internal/b.go",
		PlanMD:      "- [x] step 1\n- [ ] step 2",
	}, 2500)
	for _, want := range []string{"agent-thread-th-1", "main", "abcdef12", "feat: step one", "internal/a.go", "internal/b.go", "PLAN.md", "[ ] step 2"} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in workspace snapshot:\n%s", want, out)
		}
	}

	capped := BuildRebuildWorkspaceContext(WorkspaceRebuildSnapshot{
		PlanMD: strings.Repeat("计划条目-", 200),
	}, 120)
	if len([]rune(capped)) > 120 {
		t.Fatalf("expected <= 120 runes, got %d", len([]rune(capped)))
	}
}
