package logging

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"regexp"
	"strings"
	"testing"
)

func TestNewLoggerLevelsAndFormats(t *testing.T) {
	var buf bytes.Buffer
	lg, err := NewLogger(&buf, "text", "warn")
	if err != nil {
		t.Fatal(err)
	}
	lg.Debug("debug-hidden")
	lg.Info("info-hidden")
	lg.Warn("warn-visible", "k", "v", "is_repair", false, "timed_out", false, "error", "")
	out := buf.String()
	if strings.Contains(out, "debug-hidden") || strings.Contains(out, "info-hidden") {
		t.Fatalf("expected info/debug suppressed at warn level, got %q", out)
	}
	if !strings.Contains(out, "WARN[") || !strings.Contains(out, "warn-visible") || !strings.Contains(out, "k=v") {
		t.Fatalf("expected logrus-style warn record with attrs, got %q", out)
	}
	if strings.Contains(out, "level=") || strings.Contains(out, "msg=") {
		t.Fatalf("expected logrus-style layout rather than raw slog text, got %q", out)
	}
	if strings.Contains(out, "is_repair=") || strings.Contains(out, "timed_out=") || strings.Contains(out, "error=") {
		t.Fatalf("expected default-false/empty noisy fields shortened in text mode, got %q", out)
	}
	if strings.Contains(out, "\x1b[") {
		t.Fatalf("expected no ANSI codes on non-TTY buffer with auto color, got %q", out)
	}

	buf.Reset()
	lg, err = NewLogger(&buf, "logfmt", "info")
	if err != nil {
		t.Fatal(err)
	}
	lg.Info("logfmt-event", "k", "v")
	if !strings.Contains(buf.String(), "level=INFO msg=logfmt-event k=v") {
		t.Fatalf("expected raw slog text for logfmt format, got %q", buf.String())
	}

	buf.Reset()
	lg, err = NewLogger(&buf, "json", "debug")
	if err != nil {
		t.Fatal(err)
	}
	lg.Info("json-event", "run_id", "run-1", "status", "done", "timed_out", false)
	var rec map[string]any
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatalf("expected json log line, got %q err=%v", buf.String(), err)
	}
	if rec["msg"] != "json-event" || rec["run_id"] != "run-1" || rec["status"] != "done" || rec["timed_out"] != false {
		t.Fatalf("unexpected json record: %v", rec)
	}
	if rec["level"] != "INFO" {
		t.Fatalf("expected INFO level, got %v", rec["level"])
	}

	if _, err := NewLogger(&buf, "xml", "info"); err == nil {
		t.Fatal("expected error for invalid format")
	}
	if _, err := NewLogger(&buf, "text", "loud"); err == nil {
		t.Fatal("expected error for invalid level")
	}
	if _, err := NewLoggerWithOptions(&buf, Options{Format: "text", Level: "info", Color: "rainbow"}); err == nil {
		t.Fatal("expected error for invalid color")
	}
	if _, err := ParseLevel("WARN"); err != nil {
		t.Fatalf("expected WARN to parse, got %v", err)
	}
}

func TestPrettyLoggerColorsGroupsAndRedaction(t *testing.T) {
	var buf bytes.Buffer
	lg, err := NewLoggerWithOptions(&buf, Options{Format: "text", Level: "debug", Color: "always"})
	if err != nil {
		t.Fatal(err)
	}
	lg.With("component", "scheduler").WithGroup("run").Info("run finished",
		"status", "done",
		"note", "hello world",
		"is_repair", true,
		"err", "dial failed token=secret123456",
	)
	out := buf.String()
	if !strings.Contains(out, "\x1b[36m") || !strings.Contains(out, "\x1b[32mdone\x1b[0m") || !strings.Contains(out, "\x1b[31m") {
		t.Fatalf("expected ANSI colors in always mode, got %q", out)
	}
	plain := regexp.MustCompile(`\x1b\[[0-9;]*m`).ReplaceAllString(out, "")
	if !strings.Contains(plain, "INFO[") || !strings.Contains(plain, "component=scheduler") || !strings.Contains(plain, "run.status=done") || !strings.Contains(plain, `run.note="hello world"`) {
		t.Fatalf("expected grouped/quoted attrs, got %q", plain)
	}
	if !strings.Contains(plain, "run.is_repair=true") {
		t.Fatalf("expected true bool preserved, got %q", plain)
	}
	if strings.Contains(out, "secret123456") {
		t.Fatalf("expected credential redacted in pretty mode, got %q", out)
	}

	buf.Reset()
	t.Setenv("NO_COLOR", "1")
	lgNoColor, err := NewLoggerWithOptions(&buf, Options{Format: "text", Level: "info", Color: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	lgNoColor.Info("plain", "status", "done")
	if strings.Contains(buf.String(), "\x1b[") {
		t.Fatalf("expected NO_COLOR=1 to disable ANSI codes, got %q", buf.String())
	}
}

func TestRedactSentinels(t *testing.T) {
	cases := []struct {
		name string
		in   string
		must []string // substrings that must NOT survive
		keep []string // substrings that must survive
	}{
		{
			name: "openai key",
			in:   `request failed: invalid api key sk-abc123def456ghi789 end`,
			must: []string{"sk-abc123def456ghi789"},
			keep: []string{"request failed", "invalid api key"},
		},
		{
			name: "bearer token",
			in:   `upstream said Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig rejected`,
			must: []string{"eyJhbGciOiJIUzI1NiJ9.payload.sig"},
			keep: []string{"upstream said", "rejected"},
		},
		{
			name: "discord webhook",
			in:   `post to https://discord.com/api/webhooks/1234567890/abcdefghijklmnopqrstuvwxyzSECRETtoken failed`,
			must: []string{"abcdefghijklmnopqrstuvwxyzSECRETtoken"},
			keep: []string{"discord.com/api/webhooks/1234567890/"},
		},
		{
			name: "kv secret",
			in:   `config dump: bot_token = "MTIzNDU2.YWJj.ZGVmZ2hpamtsbW5vcA" api_key: sk-live-999988887777`,
			must: []string{"MTIzNDU2.YWJj.ZGVmZ2hpamtsbW5vcA", "sk-live-999988887777"},
			keep: []string{"bot_token", "api_key"},
		},
		{
			name: "jwt shape",
			in:   `token eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c done`,
			must: []string{"SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"},
		},
	}
	for _, tc := range cases {
		out := Redact(tc.in)
		for _, m := range tc.must {
			if strings.Contains(out, m) {
				t.Fatalf("%s: secret %q survived redaction: %q", tc.name, m, out)
			}
		}
		for _, k := range tc.keep {
			if !strings.Contains(out, k) {
				t.Fatalf("%s: expected %q preserved in %q", tc.name, k, out)
			}
		}
	}
	// Non-secret text must pass through untouched.
	plain := `run finished status=done duration_ms=42 thread_id=th-1`
	if got := Redact(plain); got != plain {
		t.Fatalf("plain text mangled: %q -> %q", plain, got)
	}
}

func TestRedactHandlerAttrsAndGroups(t *testing.T) {
	var buf bytes.Buffer
	base := slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	lg := slog.New(redactHandler{next: base})
	lg.Info("event", "err", "dial failed token=abcdef123456", "nested", slog.Group("g", "api_key", "sk-zzz1234567890abcdef"))
	out := buf.String()
	if strings.Contains(out, "abcdef123456") || strings.Contains(out, "sk-zzz1234567890abcdef") {
		t.Fatalf("attrs not redacted: %s", out)
	}
	if !strings.Contains(out, "dial failed") {
		t.Fatalf("message lost: %s", out)
	}
}
