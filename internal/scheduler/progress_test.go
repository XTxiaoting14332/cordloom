package scheduler

import (
	"strings"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

func testTurnProgress(kind, event, runLogURL string) *turnProgress {
	th := store.Thread{ID: "th-progress"}
	s := New(nil, nil, nil, nil, "")
	s.threads[th.ID] = &threadCtrl{}
	now := time.Now()
	return &turnProgress{
		sched:        s,
		thread:       th,
		agent:        store.Agent{ID: "agent-1", Name: "Agent"},
		lastKind:     kind,
		lastEvent:    event,
		start:        now,
		lastActivity: now,
		running:      true,
		runLogURL:    runLogURL,
	}
}

func TestCompactProgressLabel(t *testing.T) {
	got := compactProgressLabel("  git status\n  echo `hi`  ", 72)
	if got != "git status echo 'hi'" {
		t.Fatalf("compactProgressLabel() = %q", got)
	}
	long := strings.Repeat("界", 80)
	got = compactProgressLabel(long, 72)
	if r := []rune(got); len(r) != 72 || !strings.HasSuffix(got, "…") {
		t.Fatalf("compactProgressLabel() truncated to %d runes: %q", len(r), got)
	}
}

func TestTurnProgressStatusLineCompactToolFailure(t *testing.T) {
	p := testTurnProgress("tool", "git status\n echo hi (failed)", "https://ui.example/#runs/th-progress/run-1")
	line := p.statusLine()
	first, rest, found := strings.Cut(line, "\n")
	if !found || rest != "[查看运行日志 ↗](https://ui.example/#runs/th-progress/run-1)" {
		t.Fatalf("statusLine() should have one status line plus log link, got %q", line)
	}
	if !strings.HasPrefix(first, "⚠️ 工具执行失败 `git status echo hi`") {
		t.Fatalf("statusLine() first line = %q", first)
	}
}

func TestTurnProgressStatusLineWaitingAndNoLink(t *testing.T) {
	p := testTurnProgress("waiting", "", "")
	line := p.statusLine()
	if !strings.HasPrefix(line, "⏸️ 等待人类审批") {
		t.Fatalf("statusLine() = %q", line)
	}
	if strings.Contains(line, "查看运行日志") || strings.Contains(line, "\n") {
		t.Fatalf("statusLine() should omit log link when WebUI URL is empty, got %q", line)
	}
}

func TestTurnProgressStatusLineTextOutput(t *testing.T) {
	p := testTurnProgress("", "", "")
	p.onEvent(runtime.Event{Kind: "text", Text: "hello"})
	if !strings.HasPrefix(p.statusLine(), "✍️ 正在输出") {
		t.Fatalf("statusLine() = %q", p.statusLine())
	}
}
