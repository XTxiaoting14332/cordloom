package scheduler

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"cordloom/internal/logging"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// runLogWriter writes a human-readable per-run log file. The reply body is
// kept as a continuous raw stream (no per-token timestamps); structural
// events get a single marker line, and the file ends with one final result
// line. Recognizable credentials are redacted from all written content.
type runLogWriter struct {
	f           io.WriteCloser
	path        string
	logger      *slog.Logger
	fields      []any
	failed      bool
	atLineStart bool
}

var runIDSeq atomic.Uint64

func nextRunID() string {
	return fmt.Sprintf("run-%d-%d", time.Now().UnixNano(), runIDSeq.Add(1))
}

func newRunLogWriter(logDir, runID string, th store.Thread, agent store.Agent, triggerMsgID int64, isRepair bool, startedAt time.Time, logger *slog.Logger) *runLogWriter {
	if logger == nil {
		logger = slog.Default()
	}
	w := &runLogWriter{
		logger:      logger,
		atLineStart: true,
		fields: []any{
			"component", "scheduler",
			"thread_id", th.ID,
			"run_id", runID,
			"agent_id", agent.ID,
			"runtime", agent.Runtime,
			"is_repair", isRepair,
		},
	}
	if logDir == "" {
		return w
	}
	if err := os.MkdirAll(logDir, 0o755); err != nil {
		logger.Warn("run log dir create failed", append(append([]any{}, w.fields...), "dir", logDir, "err", err)...)
		return w
	}
	path := filepath.Join(logDir, runID+".log")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o640)
	if err != nil {
		logger.Warn("run log file open failed", append(append([]any{}, w.fields...), "path", path, "err", err)...)
		return w
	}
	w.f = f
	w.path = path
	w.writeRaw(fmt.Sprintf(
		"run_id: %s\nthread_id: %s\nagent: %s (%s)\nruntime: %s\nis_repair: %t\ntrigger_msg_id: %d\nstarted_at: %s\n---\n",
		runID, th.ID, agent.Name, agent.ID, agent.Runtime, isRepair, triggerMsgID, startedAt.Format(time.RFC3339),
	))
	return w
}

// event records one runtime event. Text events are written raw so the reply
// reads as continuous prose; other kinds get a marker line.
func (w *runLogWriter) event(ev runtime.Event) {
	if w.f == nil || w.failed {
		return
	}
	text := logging.Redact(ev.Text)
	if ev.Kind == "text" {
		w.writeRaw(text)
		return
	}
	w.marker("["+ev.Kind+"]", text)
}

// finish appends the single final result line for the run.
func (w *runLogWriter) finish(status, errMsg string, durMs int64) {
	if w.f == nil || w.failed {
		return
	}
	var b strings.Builder
	b.WriteString("=== finished: status=")
	b.WriteString(status)
	b.WriteString(" duration_ms=")
	b.WriteString(strconv.FormatInt(durMs, 10))
	if errMsg != "" {
		b.WriteString(" error=")
		b.WriteString(strconv.Quote(logging.Redact(errMsg)))
	}
	b.WriteString(" ===\n")
	w.writeRaw(b.String())
}

func (w *runLogWriter) marker(kind, text string) {
	if !w.atLineStart {
		w.writeRaw("\n")
	}
	if text == "" {
		w.writeRaw(kind + "\n")
	} else {
		w.writeRaw(kind + " " + text + "\n")
	}
}

func (w *runLogWriter) writeRaw(s string) {
	if s == "" || w.f == nil || w.failed {
		return
	}
	if _, err := w.f.Write([]byte(s)); err != nil {
		w.failed = true
		w.logger.Warn("run log file write failed",
			append(append([]any{}, w.fields...), "path", w.path, "err", err)...)
		return
	}
	w.atLineStart = strings.HasSuffix(s, "\n")
}

func (w *runLogWriter) close() {
	if w == nil || w.f == nil {
		return
	}
	if err := w.f.Close(); err != nil {
		w.failed = true
		w.logger.Warn("run log file close failed",
			append(append([]any{}, w.fields...), "path", w.path, "err", err)...)
	}
	w.f = nil
}
