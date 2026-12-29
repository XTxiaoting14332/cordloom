package scheduler

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

func testLogger(buf *bytes.Buffer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func countLogMsgs(buf *bytes.Buffer, substr string) int {
	return strings.Count(buf.String(), substr)
}

type failWriteCloser struct {
	closed bool
}

func (f *failWriteCloser) Write([]byte) (int, error) { return 0, errors.New("disk full") }
func (f *failWriteCloser) Close() error {
	f.closed = true
	return nil
}

func TestRunLogWriterContentAndRedaction(t *testing.T) {
	dir := t.TempDir()
	th := store.Thread{ID: "th-1"}
	agent := store.Agent{ID: "executor", Name: "执行者", Runtime: "mock"}
	started := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

	w := newRunLogWriter(dir, "run-test-1", th, agent, 42, false, started, testLogger(&bytes.Buffer{}))
	defer w.close()
	if w.f == nil {
		t.Fatal("expected log file to be created")
	}

	w.event(runtime.Event{Kind: "text", Text: "Hello "})
	w.event(runtime.Event{Kind: "text", Text: "world key=sk-abc123def456ghi789"})
	w.event(runtime.Event{Kind: "tool", Text: "git status"})
	w.finish("done", "", 1234)
	w.close()

	data, err := os.ReadFile(filepath.Join(dir, "run-test-1.log"))
	if err != nil {
		t.Fatal(err)
	}
	content := string(data)
	for _, want := range []string{
		"run_id: run-test-1",
		"thread_id: th-1",
		"agent: 执行者 (executor)",
		"runtime: mock",
		"is_repair: false",
		"trigger_msg_id: 42",
		"started_at: 2026-12-14T12:00:00Z",
		"---",
	} {
		if !strings.Contains(content, want) {
			t.Fatalf("run log missing %q:\n%s", want, content)
		}
	}
	// Text events stay a continuous raw stream; secrets are redacted.
	if !strings.Contains(content, "Hello world key=***") {
		t.Fatalf("expected continuous redacted text stream, got:\n%s", content)
	}
	if strings.Contains(content, "sk-abc123def456ghi789") {
		t.Fatal("secret survived into run log")
	}
	// Non-text events get a single marker line; final result appears once.
	if !strings.Contains(content, "[tool] git status\n") {
		t.Fatalf("expected tool marker line, got:\n%s", content)
	}
	if n := strings.Count(content, "=== finished: status=done duration_ms=1234 ==="); n != 1 {
		t.Fatalf("expected exactly one finish line, got %d in:\n%s", n, content)
	}
}

func TestRunLogWriterOpenFailureWarnsOnce(t *testing.T) {
	dir := t.TempDir()
	// Pre-create a directory where the log file should be so OpenFile fails.
	if err := os.Mkdir(filepath.Join(dir, "run-bad.log"), 0o755); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w := newRunLogWriter(dir, "run-bad", store.Thread{ID: "th-1"}, store.Agent{ID: "executor"}, 1, false, time.Now(), testLogger(&buf))
	defer w.close()
	if w.f != nil {
		t.Fatal("expected nil writer after open failure")
	}
	w.event(runtime.Event{Kind: "text", Text: "x"})
	w.event(runtime.Event{Kind: "tool", Text: "y"})
	w.finish("failed", "boom", 5)
	w.close()
	if n := countLogMsgs(&buf, "run log file open failed"); n != 1 {
		t.Fatalf("expected exactly one open-failure warning, got %d: %s", n, buf.String())
	}
	if n := countLogMsgs(&buf, "run log file write failed"); n != 0 {
		t.Fatalf("unexpected write-failure warnings: %s", buf.String())
	}
}

func TestRunLogWriterWriteFailureWarnsOnce(t *testing.T) {
	var buf bytes.Buffer
	fw := &failWriteCloser{}
	w := &runLogWriter{
		f:           fw,
		path:        "/tmp/run-x.log",
		logger:      testLogger(&buf),
		fields:      []any{"component", "scheduler", "run_id", "run-x"},
		atLineStart: true,
	}
	w.event(runtime.Event{Kind: "text", Text: "first"})
	w.event(runtime.Event{Kind: "tool", Text: "second"})
	w.finish("failed", "err", 9)
	w.close()
	if !fw.closed {
		t.Fatal("expected close to be called on the writer")
	}
	if n := countLogMsgs(&buf, "run log file write failed"); n != 1 {
		t.Fatalf("expected exactly one write-failure warning, got %d: %s", n, buf.String())
	}
	if n := countLogMsgs(&buf, "run log file close failed"); n != 0 {
		t.Fatalf("unexpected close-failure warning: %s", buf.String())
	}
}

func TestRunLogWriterDoesNotOverwriteExistingFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "run-existing.log")
	const original = "original run log content\n"
	if err := os.WriteFile(path, []byte(original), 0o640); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w := newRunLogWriter(dir, "run-existing", store.Thread{ID: "th-1"}, store.Agent{ID: "executor"}, 1, false, time.Now(), testLogger(&buf))
	defer w.close()
	if w.f != nil || w.path != "" {
		t.Fatalf("expected writer disabled on existing file, got f=%v path=%q", w.f, w.path)
	}
	w.event(runtime.Event{Kind: "text", Text: "should not overwrite"})
	w.finish("done", "", 10)
	w.close()

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != original {
		t.Fatalf("existing log file was modified: got %q want %q", string(data), original)
	}
	if n := countLogMsgs(&buf, "run log file open failed"); n != 1 {
		t.Fatalf("expected exactly one open-failure warning, got %d: %s", n, buf.String())
	}
}
