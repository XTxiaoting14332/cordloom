// Package logging builds the daemon slog logger and provides credential redaction
// for log output and per-run log files.
package logging

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	ansiReset  = "\x1b[0m"
	ansiGray   = "\x1b[90m"
	ansiRed    = "\x1b[31m"
	ansiGreen  = "\x1b[32m"
	ansiYellow = "\x1b[33m"
	ansiCyan   = "\x1b[36m"
	ansiBold   = "\x1b[1m"

	prettyMsgWidth = 26
)

// Options configures daemon logger construction.
type Options struct {
	Format string // "text" (default, logrus-style), "json", or "logfmt"
	Level  string // "debug" | "info" (default) | "warn" | "error"
	Color  string // "auto" (default) | "always" | "never"
}

// NewLogger returns a slog.Logger writing to w using auto color detection.
// format must be "text", "json", or "logfmt"; level must be debug|info|warn|error.
// All output passes through credential redaction.
func NewLogger(w io.Writer, format, level string) (*slog.Logger, error) {
	return NewLoggerWithOptions(w, Options{
		Format: format,
		Level:  level,
		Color:  "auto",
	})
}

// NewLoggerWithOptions returns a slog.Logger configured by opts.
// All output passes through credential redaction.
func NewLoggerWithOptions(w io.Writer, opts Options) (*slog.Logger, error) {
	lvl, err := ParseLevel(opts.Level)
	if err != nil {
		return nil, err
	}
	format := strings.ToLower(strings.TrimSpace(opts.Format))
	if format == "" {
		format = "text"
	}
	colorMode := strings.ToLower(strings.TrimSpace(opts.Color))
	if colorMode == "" {
		colorMode = "auto"
	}
	useColor, err := resolveColor(w, colorMode)
	if err != nil {
		return nil, err
	}

	hOpts := &slog.HandlerOptions{Level: lvl}
	var h slog.Handler
	switch format {
	case "text":
		h = newPrettyHandler(w, lvl, useColor)
	case "logfmt":
		h = slog.NewTextHandler(w, hOpts)
	case "json":
		h = slog.NewJSONHandler(w, hOpts)
	default:
		return nil, errInvalid("log.format", format, "text|json|logfmt")
	}
	return slog.New(redactHandler{next: h}), nil
}

// ParseLevel maps a level name to a slog.Level.
func ParseLevel(s string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, errInvalid("log.level", s, "debug|info|warn|error")
	}
}

func resolveColor(w io.Writer, mode string) (bool, error) {
	switch mode {
	case "", "auto":
		if os.Getenv("NO_COLOR") != "" || strings.EqualFold(os.Getenv("TERM"), "dumb") {
			return false, nil
		}
		if os.Getenv("FORCE_COLOR") != "" || os.Getenv("CLICOLOR_FORCE") != "" {
			return true, nil
		}
		return isTerminal(w), nil
	case "always":
		return true, nil
	case "never":
		return false, nil
	default:
		return false, errInvalid("log.color", mode, "auto|always|never")
	}
}

func isTerminal(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return (fi.Mode() & os.ModeCharDevice) != 0
}

type invalidConfigError struct {
	field, got, want string
}

func (e *invalidConfigError) Error() string {
	return "invalid " + e.field + " " + strconv.Quote(e.got) + ": expected one of " + e.want
}

func errInvalid(field, got, want string) error {
	return &invalidConfigError{field: field, got: got, want: want}
}

type prettyHandler struct {
	mu     *sync.Mutex
	w      io.Writer
	level  slog.Level
	color  bool
	attrs  []slog.Attr
	groups []string
}

func newPrettyHandler(w io.Writer, level slog.Level, color bool) *prettyHandler {
	return &prettyHandler{
		mu:    &sync.Mutex{},
		w:     w,
		level: level,
		color: color,
	}
}

func (h *prettyHandler) Enabled(_ context.Context, l slog.Level) bool {
	return l >= h.level
}

func (h *prettyHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	next := *h
	next.attrs = make([]slog.Attr, len(h.attrs), len(h.attrs)+len(attrs))
	copy(next.attrs, h.attrs)
	for _, a := range attrs {
		next.attrs = append(next.attrs, prefixAttr(h.groups, a))
	}
	return &next
}

func (h *prettyHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	next := *h
	next.groups = make([]string, len(h.groups), len(h.groups)+1)
	copy(next.groups, h.groups)
	next.groups = append(next.groups, name)
	return &next
}

func (h *prettyHandler) Handle(_ context.Context, r slog.Record) error {
	t := r.Time
	if t.IsZero() {
		t = time.Now()
	}
	lvlTag, lvlColor := prettyLevel(r.Level)

	var b bytes.Buffer
	ts := t.Format("15:04:05")
	if h.color {
		b.WriteString(lvlColor)
		b.WriteString(ansiBold)
		b.WriteString(lvlTag)
		b.WriteString(ansiReset)
		b.WriteString(ansiGray)
		b.WriteByte('[')
		b.WriteString(ts)
		b.WriteByte(']')
		b.WriteString(ansiReset)
	} else {
		b.WriteString(lvlTag)
		b.WriteByte('[')
		b.WriteString(ts)
		b.WriteByte(']')
	}
	b.WriteByte(' ')

	msg := strings.ReplaceAll(r.Message, "\n", " ")
	msg = strings.ReplaceAll(msg, "\r", "")
	if h.color {
		b.WriteString(ansiBold)
		b.WriteString(msg)
		b.WriteString(ansiReset)
	} else {
		b.WriteString(msg)
	}

	var kvs []flatKV
	for _, a := range h.attrs {
		kvs = appendFlatAttr(kvs, "", a)
	}
	prefix := strings.Join(h.groups, ".")
	r.Attrs(func(a slog.Attr) bool {
		kvs = appendFlatAttr(kvs, prefix, a)
		return true
	})

	visible := kvs[:0]
	for _, kv := range kvs {
		if shouldSkipPrettyField(kv) {
			continue
		}
		visible = append(visible, kv)
	}

	if len(visible) > 0 {
		msgLen := utf8.RuneCountInString(msg)
		if msgLen < prettyMsgWidth {
			b.WriteString(strings.Repeat(" ", prettyMsgWidth-msgLen))
		}
		for _, kv := range visible {
			b.WriteByte(' ')
			if h.color {
				b.WriteString(lvlColor)
				b.WriteString(kv.key)
				b.WriteString(ansiReset)
				b.WriteString(ansiGray)
				b.WriteByte('=')
				b.WriteString(ansiReset)
				valColor := prettyValueColor(kv.key, kv.val)
				if valColor != "" {
					b.WriteString(valColor)
					b.WriteString(kv.val)
					b.WriteString(ansiReset)
				} else {
					b.WriteString(kv.val)
				}
			} else {
				b.WriteString(kv.key)
				b.WriteByte('=')
				b.WriteString(kv.val)
			}
		}
	}
	b.WriteByte('\n')

	h.mu.Lock()
	defer h.mu.Unlock()
	_, err := h.w.Write(b.Bytes())
	return err
}

func prettyLevel(l slog.Level) (tag, color string) {
	switch {
	case l < slog.LevelInfo:
		return "DEBU", ansiGray
	case l < slog.LevelWarn:
		return "INFO", ansiCyan
	case l < slog.LevelError:
		return "WARN", ansiYellow
	default:
		return "ERRO", ansiRed
	}
}

type flatKV struct {
	key     string
	val     string
	isBool  bool
	boolVal bool
}

func prefixAttr(groups []string, a slog.Attr) slog.Attr {
	if len(groups) == 0 || a.Equal(slog.Attr{}) {
		return a
	}
	return slog.Group(strings.Join(groups, "."), a)
}

func appendFlatAttr(dst []flatKV, prefix string, a slog.Attr) []flatKV {
	a.Value = a.Value.Resolve()
	if a.Equal(slog.Attr{}) {
		return dst
	}
	key := a.Key
	if prefix != "" && key != "" {
		key = prefix + "." + key
	} else if prefix != "" {
		key = prefix
	}

	if a.Value.Kind() == slog.KindGroup {
		for _, ga := range a.Value.Group() {
			dst = appendFlatAttr(dst, key, ga)
		}
		return dst
	}

	kv := flatKV{key: key}
	if a.Value.Kind() == slog.KindBool {
		kv.isBool = true
		kv.boolVal = a.Value.Bool()
		kv.val = strconv.FormatBool(kv.boolVal)
	} else {
		kv.val = formatPrettyValue(a.Value)
	}
	return append(dst, kv)
}

func leafKey(key string) string {
	if idx := strings.LastIndexByte(key, '.'); idx >= 0 {
		return key[idx+1:]
	}
	return key
}

func shouldSkipPrettyField(kv flatKV) bool {
	leaf := leafKey(kv.key)
	if kv.isBool && !kv.boolVal {
		switch leaf {
		case "is_repair", "timed_out":
			return true
		}
	}
	if leaf == "error" && kv.val == `""` {
		return true
	}
	return false
}

func formatPrettyValue(v slog.Value) string {
	switch v.Kind() {
	case slog.KindString:
		return quoteIfNeeded(v.String())
	case slog.KindInt64:
		return strconv.FormatInt(v.Int64(), 10)
	case slog.KindUint64:
		return strconv.FormatUint(v.Uint64(), 10)
	case slog.KindFloat64:
		return strconv.FormatFloat(v.Float64(), 'g', -1, 64)
	case slog.KindDuration:
		return v.Duration().String()
	case slog.KindTime:
		return v.Time().Format("15:04:05")
	default:
		return quoteIfNeeded(fmt.Sprint(v.Any()))
	}
}

func quoteIfNeeded(s string) string {
	if s == "" {
		return `""`
	}
	for _, r := range s {
		if r <= ' ' || r == '=' || r == '"' || r == '\\' || r == '\x7f' {
			return strconv.Quote(s)
		}
	}
	return s
}

func prettyValueColor(key, val string) string {
	switch leafKey(key) {
	case "err", "error":
		return ansiRed
	case "status":
		switch val {
		case "done", "approved", "ready":
			return ansiGreen
		case "failed", "error", "rejected", "timeout":
			return ansiRed
		case "cancelled", "interrupted", "waiting_approval", "queued":
			return ansiYellow
		}
	}
	return ""
}

var redactPatterns = []struct {
	re   *regexp.Regexp
	repl string
}{
	// Bearer tokens in Authorization-style headers or text.
	{regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9._~+/=-]{8,}`), "Bearer ***"},
	// OpenAI/Anthropic/GitHub-style API keys (sk-..., sk-ant-..., sk-proj-..., ghp_..., glpat-..., xox*-...).
	{regexp.MustCompile(`\b(?:sk|pk|ghp|gho|ghu|ghs|ghr|glpat|xox[baprs])-[A-Za-z0-9_-]{12,}`), "***"},
	{regexp.MustCompile(`\b(?:sk|pk)[-_][A-Za-z0-9_-]{12,}`), "***"},
	// Discord bot tokens and JWT-shaped credentials (three dot-separated segments).
	{regexp.MustCompile(`\b[A-Za-z\d_-]{20,}\.[A-Za-z\d_-]{6,}\.[A-Za-z\d_-]{20,}\b`), "***"},
	// Discord webhook URLs: keep the path prefix, mask the token.
	{regexp.MustCompile(`(?i)(discord(?:app)?\.com/api(?:/v\d+)?/webhooks/\d+/)[^\s"'<>]+`), "${1}***"},
	// key=value / key: value pairs whose key ends in a credential-ish suffix.
	{regexp.MustCompile(`(?i)([\w.-]*(?:api[-_]?key|token|secret|password|passwd|credential|authorization)[\w.-]*["']?\s*[:=]\s*["']?)[^\s"',;&]{6,}`), "${1}***"},
}

// Redact masks recognizable credentials (API keys, bearer tokens, Discord tokens,
// webhook URLs, key=value secrets) inside free-form text such as error messages
// and tool event payloads.
func Redact(s string) string {
	if s == "" {
		return s
	}
	out := s
	for _, p := range redactPatterns {
		out = p.re.ReplaceAllString(out, p.repl)
	}
	return out
}

// redactHandler wraps a slog.Handler and redacts credentials from the message
// and every string attribute (including attributes inside groups).
type redactHandler struct {
	next slog.Handler
}

func (h redactHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.next.Enabled(ctx, l)
}

func (h redactHandler) Handle(ctx context.Context, r slog.Record) error {
	r.Message = Redact(r.Message)
	attrs := make([]slog.Attr, 0, r.NumAttrs())
	r.Attrs(func(a slog.Attr) bool {
		attrs = append(attrs, redactAttr(a))
		return true
	})
	r2 := slog.NewRecord(r.Time, r.Level, r.Message, r.PC)
	r2.AddAttrs(attrs...)
	return h.next.Handle(ctx, r2)
}

func (h redactHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	redacted := make([]slog.Attr, len(attrs))
	for i, a := range attrs {
		redacted[i] = redactAttr(a)
	}
	return redactHandler{next: h.next.WithAttrs(redacted)}
}

func (h redactHandler) WithGroup(name string) slog.Handler {
	return redactHandler{next: h.next.WithGroup(name)}
}

func redactAttr(a slog.Attr) slog.Attr {
	a.Value = redactValue(a.Value.Resolve())
	return a
}

func redactValue(v slog.Value) slog.Value {
	switch v.Kind() {
	case slog.KindString:
		return slog.StringValue(Redact(v.String()))
	case slog.KindGroup:
		attrs := v.Group()
		for i, ga := range attrs {
			attrs[i] = redactAttr(ga)
		}
		return slog.GroupValue(attrs...)
	default:
		return v
	}
}
