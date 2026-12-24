package prompt

import (
	"strings"
	"testing"

	"cordloom/internal/store"
)

func TestBuildIncrementalPromptWindowBatchesHumans(t *testing.T) {
	names := map[string]string{"exec": "执行者"}
	msgs := []store.Message{
		{ID: 1, AuthorType: "human", Content: "OLD-READ 已读旧指令"},
		{ID: 2, AuthorType: "agent", AuthorID: "exec", Content: "OLD-AGENT 已读旧进度"},
		{ID: 3, AuthorType: "human", Content: "INC-H1 第一条未读指令"},
		{ID: 4, AuthorType: "agent", AuthorID: "x", Content: "c"},
		{ID: 5, AuthorType: "human", Content: "INC-H2 第二条未读指令"},
		{ID: 6, AuthorType: "human", Content: "INC-H3 第三条未读指令"},
	}

	res := BuildIncrementalPromptWindow(msgs, names, "exec", 2, 1, 12, 25)
	if res.Blocking {
		t.Fatalf("unexpected blocking result: %+v", res)
	}
	if !strings.Contains(res.Text, "INC-H1") || !strings.Contains(res.Text, "[x] c") {
		t.Fatalf("first batch missing delivered entries:\n%s", res.Text)
	}
	if strings.Contains(res.Text, "INC-H2") || strings.Contains(res.Text, "INC-H3") || strings.Contains(res.Text, "OLD-READ") || strings.Contains(res.Text, "OLD-AGENT") {
		t.Fatalf("first batch leaked deferred or read entries:\n%s", res.Text)
	}
	if res.DeferredHumans != 2 || res.FirstDeferredID != 5 {
		t.Fatalf("unexpected deferred humans: %+v", res)
	}
	if res.SafeCursor != 4 {
		t.Fatalf("safe cursor = %d, want 4", res.SafeCursor)
	}

	// The next turn starts at the safe cursor: earlier delivered messages are
	// read history and are not injected again; only the next human batch fits.
	res2 := BuildIncrementalPromptWindow(msgs, names, "exec", res.SafeCursor, 2, 12, 25)
	if !strings.Contains(res2.Text, "INC-H2") || strings.Contains(res2.Text, "INC-H1") || strings.Contains(res2.Text, "[x] c") {
		t.Fatalf("second batch re-injected read context:\n%s", res2.Text)
	}
	if strings.Contains(res2.Text, "INC-H3") {
		t.Fatalf("second batch leaked still-deferred human:\n%s", res2.Text)
	}
	if res2.DeferredHumans != 1 || res2.FirstDeferredID != 6 || res2.SafeCursor != 5 {
		t.Fatalf("unexpected second batch cursor state: %+v", res2)
	}

	res3 := BuildIncrementalPromptWindow(msgs, names, "exec", res2.SafeCursor, 3, 12, 25)
	if !strings.Contains(res3.Text, "INC-H3") || res3.DeferredHumans != 0 || res3.SafeCursor != 6 {
		t.Fatalf("final batch did not drain backlog: %+v\n%s", res3, res3.Text)
	}
	if strings.Contains(res3.Text, "INC-H1") || strings.Contains(res3.Text, "INC-H2") {
		t.Fatalf("final batch re-injected earlier humans:\n%s", res3.Text)
	}
}

func TestBuildIncrementalPromptWindowBlockingSingleHuman(t *testing.T) {
	msgs := []store.Message{{ID: 7, AuthorType: "human", Content: strings.Repeat("长", 100)}}
	res := BuildIncrementalPromptWindow(msgs, nil, "", 0, 1, 12, 20)
	if !res.Blocking || res.DeferredHumans != 1 || res.SafeCursor != 0 {
		t.Fatalf("expected blocking with cursor held: %+v", res)
	}
}

func TestBuildIncrementalPromptWindowExcludesOwnAgentButKeepsCursor(t *testing.T) {
	names := map[string]string{"exec": "执行者", "other": "审查者"}
	msgs := []store.Message{
		{ID: 8, AuthorType: "agent", AuthorID: "exec", Content: "SELF-SPEECH 不应注入"},
		{ID: 9, AuthorType: "agent", AuthorID: "other", Content: "OTHER-SPEECH 应注入"},
		{ID: 10, AuthorType: "human", Content: "INC-HUMAN 应注入"},
	}
	res := BuildIncrementalPromptWindow(msgs, names, "exec", 7, 1, 12, 200)
	if strings.Contains(res.Text, "SELF-SPEECH") || !strings.Contains(res.Text, "OTHER-SPEECH") || !strings.Contains(res.Text, "INC-HUMAN") {
		t.Fatalf("unexpected incremental payload:\n%s", res.Text)
	}
	if res.SafeCursor != 10 {
		t.Fatalf("safe cursor = %d, want 10 (own agent ids still count)", res.SafeCursor)
	}
}
