package runtime

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
)

// procStderrTailBytes bounds the rolling stderr tail kept for every
// long-lived CLI/ACP subprocess. The tail survives process crashes so the
// newest error output is still reachable after cmd.Wait returns.
const procStderrTailBytes = 16 * 1024

// tailBuffer is a thread-safe io.Writer that retains only the most recent
// max bytes written. Assigning it to cmd.Stderr lets exec drain the pipe on
// its own goroutine — cmd.Wait() returns only after the copy finishes, so
// reads after Wait (or after done closes) never race the writer and a dead
// resident process still exposes its latest stderr tail.
type tailBuffer struct {
	mu  sync.Mutex
	buf []byte
	max int
}

func newTailBuffer(max int) *tailBuffer {
	if max <= 0 {
		max = procStderrTailBytes
	}
	return &tailBuffer{max: max}
}

func (b *tailBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.max <= 0 {
		b.max = procStderrTailBytes
	}
	b.buf = append(b.buf, p...)
	if len(b.buf) > b.max {
		b.buf = append([]byte(nil), b.buf[len(b.buf)-b.max:]...)
	}
	return len(p), nil
}

func (b *tailBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return string(b.buf)
}

// joinErrorDetails trims and drops empty detail strings, then joins the
// rest with "; ". Callers must run every captured stderr/JSON tail through
// it so error messages never contain empty groups like "()" or dangling
// separators like ": ".
func joinErrorDetails(details ...string) string {
	parts := make([]string, 0, len(details))
	for _, d := range details {
		if d = strings.TrimSpace(d); d != "" {
			parts = append(parts, truncateRunes(d, 2000))
		}
	}
	return strings.Join(parts, "; ")
}

// detailSuffix renders " (<joined details>)" or "" when every detail is
// empty, so fmt.Errorf("...%w%s", err, detailSuffix(...)) never emits "()".
func detailSuffix(details ...string) string {
	if d := joinErrorDetails(details...); d != "" {
		return " (" + d + ")"
	}
	return ""
}

// exitError formats a subprocess exit as "<what> exited[: <waitErr>]
// [(details)]", attaching stderr/JSON tails without empty parentheses.
func exitError(what string, waitErr error, details ...string) error {
	msg := what + " exited"
	if waitErr != nil {
		msg += ": " + waitErr.Error()
	}
	return errors.New(msg + detailSuffix(details...))
}

// nonJSONLinesTail returns the trailing non-JSON lines of captured stdout —
// the fallback detail when a CLI crashes before emitting its structured
// error record. Lines are bounded by tailBuffer and each detail join is
// rune-capped by joinErrorDetails.
func nonJSONLinesTail(stdout []byte) string {
	tb := newTailBuffer(procStderrTailBytes)
	sc := bufio.NewScanner(bytes.NewReader(stdout))
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var v any
		if err := json.Unmarshal([]byte(line), &v); err != nil {
			_, _ = tb.Write(append([]byte(line), '\n'))
		}
	}
	return strings.TrimSpace(tb.String())
}

// lastStdoutLine returns the last non-empty trimmed line of captured
// stdout, truncated for embedding in error details.
func lastStdoutLine(stdout []byte) string {
	var last string
	sc := bufio.NewScanner(bytes.NewReader(stdout))
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		if line := strings.TrimSpace(sc.Text()); line != "" {
			last = line
		}
	}
	return truncateRunes(last, 500)
}

// procExitAuthError classifies a combined exit detail: when the detail text
// matches the auth-error heuristics it returns an ErrAuthRequired-wrapped
// error carrying msg (or the detail itself when msg is empty).
func procExitAuthError(detail, msg string) error {
	if msg == "" {
		msg = detail
	}
	return fmt.Errorf("%w: %s", ErrAuthRequired, msg)
}
