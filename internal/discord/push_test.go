package discord

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/store"
	"github.com/bwmarrin/discordgo"
)

type pushTestEnv struct {
	client *Client
	thread store.Thread
	agent  store.Agent
	sess   *discordgo.Session
	logs   *bytes.Buffer
	logMu  *sync.Mutex
}

type lockedBuffer struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (b lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func newPushTestEnv(t *testing.T, handler http.HandlerFunc, opts *pushPolicy) (*pushTestEnv, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse server url: %v", err)
	}
	sess, err := discordgo.New("Bot test-secret-bot-token-987654321")
	if err != nil {
		t.Fatalf("discordgo.New: %v", err)
	}
	sess.ShouldRetryOnRateLimit = true
	sess.MaxRestRetries = 3
	sess.Client = &http.Client{Transport: rewriteTransport{target: u, base: http.DefaultTransport}}

	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	ctx := context.Background()
	if err := st.CreateChannel(ctx, store.Channel{
		ID:               "ch-1",
		DiscordChannelID: "dc-1",
		Name:             "proj",
		WebhookURL:       srv.URL + "/webhooks/1/tok",
	}); err != nil {
		t.Fatalf("create channel: %v", err)
	}

	var logMu sync.Mutex
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(lockedBuffer{mu: &logMu, buf: &logs}, &slog.HandlerOptions{Level: slog.LevelDebug}))

	c := &Client{
		store:      st,
		session:    sess,
		httpClient: srv.Client(),
		logger:     logger,
		pushOpts:   opts,
	}
	th := store.Thread{ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1", WorkspacePath: "/repo"}
	ag := store.Agent{ID: "ag-1", Name: "执行者"}
	return &pushTestEnv{
		client: c,
		thread: th,
		agent:  ag,
		sess:   sess,
		logs:   &logs,
		logMu:  &logMu,
	}, srv
}

func (e *pushTestEnv) logString() string {
	e.logMu.Lock()
	defer e.logMu.Unlock()
	return e.logs.String()
}

func readJSONContent(r *http.Request) string {
	var body []byte
	if r.Body != nil {
		body, _ = io.ReadAll(r.Body)
	}
	var payload map[string]any
	_ = json.Unmarshal(body, &payload)
	if s, ok := payload["content"].(string); ok {
		return s
	}
	return ""
}

func TestSendPushMessage_NilSessionIsNoop(t *testing.T) {
	c := &Client{}
	if err := c.SendPushMessage(context.Background(), store.Thread{DiscordThreadID: "dth-1"}, "hello"); err != nil {
		t.Fatalf("expected nil error for nil session, got %v", err)
	}
}

func TestSendPushMessage_OptionalInterfaceSatisfaction(t *testing.T) {
	var _ interface {
		SendPushMessage(context.Context, store.Thread, string) error
	} = (*Client)(nil)
}

func TestSendPushMessage_RetryableFailuresAndNoStacking(t *testing.T) {
	t.Run("429 JSON retry_after recovers", func(t *testing.T) {
		var attempts atomic.Int32
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			n := attempts.Add(1)
			if n == 1 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"message":"You are being rate limited.","retry_after":0.02}`))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"msg-ok"}`))
		}, &pushPolicy{
			sendTimeout:    2 * time.Second,
			requestTimeout: time.Second,
			maxRetries:     2,
			baseBackoff:    10 * time.Millisecond,
			maxBackoff:     200 * time.Millisecond,
		})

		start := time.Now()
		if err := env.client.SendPushMessage(context.Background(), env.thread, "hello"); err != nil {
			t.Fatalf("SendPushMessage failed: %v", err)
		}
		if elapsed := time.Since(start); elapsed < 15*time.Millisecond {
			t.Fatalf("expected retry_after wait >= 15ms, got %v", elapsed)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("attempts=%d want 2", got)
		}
	})

	t.Run("429 Retry-After header recovers", func(t *testing.T) {
		var attempts atomic.Int32
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			n := attempts.Add(1)
			if n == 1 {
				w.Header().Set("Retry-After", "0.02")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`<html>rate limited</html>`))
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"msg-ok"}`))
		}, &pushPolicy{
			sendTimeout:    2 * time.Second,
			requestTimeout: time.Second,
			maxRetries:     2,
			baseBackoff:    10 * time.Millisecond,
			maxBackoff:     200 * time.Millisecond,
		})

		if err := env.client.SendPushMessage(context.Background(), env.thread, "hello"); err != nil {
			t.Fatalf("SendPushMessage failed: %v", err)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("attempts=%d want 2", got)
		}
	})

	t.Run("502 exhausts finite retries without stacking discordgo retries", func(t *testing.T) {
		var attempts atomic.Int32
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.WriteHeader(http.StatusBadGateway)
			_, _ = w.Write([]byte(`bad gateway`))
		}, &pushPolicy{
			sendTimeout:    2 * time.Second,
			requestTimeout: time.Second,
			maxRetries:     2,
			baseBackoff:    10 * time.Millisecond,
			maxBackoff:     50 * time.Millisecond,
		})

		err := env.client.SendPushMessage(context.Background(), env.thread, "hello")
		if err == nil {
			t.Fatal("expected error after exhausting retries")
		}
		// Must be 1 + maxRetries = 3, NOT stacked with discordgo's MaxRestRetries=3 (12).
		if got := attempts.Load(); got != 3 {
			t.Fatalf("attempts=%d want 3 (must not stack with discordgo retries)", got)
		}
		var pErr *pushSendError
		if !errors.As(err, &pErr) || pErr.kind != pushErrRetryable {
			t.Fatalf("unexpected error type/kind: %#v", err)
		}
	})

	t.Run("503 recovers after backoff", func(t *testing.T) {
		var attempts atomic.Int32
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"msg-ok"}`))
		}, &pushPolicy{
			sendTimeout:    2 * time.Second,
			requestTimeout: time.Second,
			maxRetries:     2,
			baseBackoff:    10 * time.Millisecond,
			maxBackoff:     50 * time.Millisecond,
		})

		if err := env.client.SendPushMessage(context.Background(), env.thread, "hello"); err != nil {
			t.Fatalf("SendPushMessage failed: %v", err)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("attempts=%d want 2", got)
		}
	})

	t.Run("pre-send dial error retries finitely", func(t *testing.T) {
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}, &pushPolicy{
			sendTimeout:    2 * time.Second,
			requestTimeout: time.Second,
			maxRetries:     2,
			baseBackoff:    10 * time.Millisecond,
			maxBackoff:     50 * time.Millisecond,
		})
		var attempts atomic.Int32
		env.sess.Client = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if attempts.Add(1) == 1 {
				return nil, &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
			}
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"id":"msg-ok"}`)),
				Header:     make(http.Header),
			}, nil
		})}

		if err := env.client.SendPushMessage(context.Background(), env.thread, "hello"); err != nil {
			t.Fatalf("SendPushMessage failed: %v", err)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("attempts=%d want 2", got)
		}
	})

	t.Run("locked discordgo ratelimiter bucket does not block push", func(t *testing.T) {
		var attempts atomic.Int32
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"msg-ok"}`))
		}, &pushPolicy{
			sendTimeout:    500 * time.Millisecond,
			requestTimeout: 300 * time.Millisecond,
			maxRetries:     1,
			baseBackoff:    10 * time.Millisecond,
			maxBackoff:     50 * time.Millisecond,
		})
		bucket := env.sess.Ratelimiter.LockBucket(discordgo.EndpointChannelMessages(env.thread.DiscordThreadID))
		if err := bucket.Release(http.Header{
			"X-RateLimit-Remaining":   []string{"0"},
			"X-RateLimit-Reset-After": []string{"30"},
		}); err != nil {
			t.Fatalf("unexpected err: %v", err)
		}

		start := time.Now()
		if err := env.client.SendPushMessage(context.Background(), env.thread, "hello"); err != nil {
			t.Fatalf("SendPushMessage blocked or failed: %v", err)
		}
		if d := time.Since(start); d > 300*time.Millisecond {
			t.Fatalf("SendPushMessage blocked on discordgo ratelimiter: %v", d)
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("attempts=%d want 1", got)
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestSendPushMessage_429RetryAfterExceedsBudgetFailsFast(t *testing.T) {
	var attempts atomic.Int32
	env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"message":"rate limited","retry_after":60}`))
	}, &pushPolicy{
		sendTimeout:    500 * time.Millisecond,
		requestTimeout: 300 * time.Millisecond,
		maxRetries:     2,
		baseBackoff:    10 * time.Millisecond,
		maxBackoff:     100 * time.Millisecond,
	})

	start := time.Now()
	err := env.client.SendPushMessage(context.Background(), env.thread, "hello")
	if err == nil {
		t.Fatal("expected error when retry_after exceeds budget")
	}
	if d := time.Since(start); d > 300*time.Millisecond {
		t.Fatalf("did not fail fast: %v", d)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("attempts=%d want 1 (must not retry early)", got)
	}
}

func TestSendPushMessage_PermanentAndUnknownFailuresNoRetryAndRedacted(t *testing.T) {
	const (
		fakeWebhook = "https://discord.com/api/v10/webhooks/123456/superSecretWebhookTok"
		fakeAPIKey  = "sk-proj-1234567890abcdef1234567890"
		fakeBearer  = "Bearer eyJhbGciOiJIUzI1NiJ9.abcdef"
	)

	cases := []struct {
		name     string
		status   int
		body     string
		wantKind pushErrorKind
	}{
		{"400 non-50083 permanent", http.StatusBadRequest, fmt.Sprintf(`{"code":50006,"message":"invalid payload token=%s %s"}`, fakeAPIKey, fakeWebhook), pushErrPermanent},
		{"403 permanent", http.StatusForbidden, fmt.Sprintf(`{"code":50013,"message":"missing perms %s %s"}`, fakeBearer, "test-secret-bot-token-987654321"), pushErrPermanent},
		{"404 permanent", http.StatusNotFound, `{"code":10003,"message":"unknown channel"}`, pushErrPermanent},
		{"500 outcome unknown", http.StatusInternalServerError, fmt.Sprintf(`internal crash api_key=%s %s`, fakeAPIKey, fakeWebhook), pushErrOutcomeUnknown},
		{"504 outcome unknown", http.StatusGatewayTimeout, `gateway timeout`, pushErrOutcomeUnknown},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var attempts atomic.Int32
			env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
				attempts.Add(1)
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}, &pushPolicy{
				sendTimeout:    2 * time.Second,
				requestTimeout: time.Second,
				maxRetries:     2,
				baseBackoff:    10 * time.Millisecond,
				maxBackoff:     50 * time.Millisecond,
			})

			err := env.client.SendPushMessage(context.Background(), env.thread, "hello")
			if err == nil {
				t.Fatal("expected error")
			}
			if got := attempts.Load(); got != 1 {
				t.Fatalf("attempts=%d want 1 (no retry for %s)", got, tc.wantKind)
			}
			var pErr *pushSendError
			if !errors.As(err, &pErr) || pErr.kind != tc.wantKind {
				t.Fatalf("got err=%#v, want kind=%s", err, tc.wantKind)
			}
			combined := err.Error() + "\n" + env.logString()
			for _, secret := range []string{"superSecretWebhookTok", fakeAPIKey, "eyJhbGciOiJIUzI1NiJ9.abcdef", "test-secret-bot-token-987654321"} {
				if strings.Contains(combined, secret) {
					t.Fatalf("secret %q leaked in error/logs:\n%s", secret, combined)
				}
			}
		})
	}

	t.Run("connection close EOF outcome unknown no retry", func(t *testing.T) {
		var attempts atomic.Int32
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
					return
				}
			}
			w.WriteHeader(http.StatusInternalServerError)
		}, &pushPolicy{
			sendTimeout:    2 * time.Second,
			requestTimeout: time.Second,
			maxRetries:     2,
			baseBackoff:    10 * time.Millisecond,
			maxBackoff:     50 * time.Millisecond,
		})

		err := env.client.SendPushMessage(context.Background(), env.thread, "hello")
		if err == nil {
			t.Fatal("expected error on dropped connection")
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("attempts=%d want 1 on EOF/reset", got)
		}
		var pErr *pushSendError
		if !errors.As(err, &pErr) || pErr.kind != pushErrOutcomeUnknown {
			t.Fatalf("got err=%#v, want kind=outcome_unknown", err)
		}
	})

	t.Run("per-request timeout outcome unknown no retry", func(t *testing.T) {
		var attempts atomic.Int32
		release := make(chan struct{})
		defer close(release)
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}, &pushPolicy{
			sendTimeout:    2 * time.Second,
			requestTimeout: 80 * time.Millisecond,
			maxRetries:     2,
			baseBackoff:    10 * time.Millisecond,
			maxBackoff:     50 * time.Millisecond,
		})

		start := time.Now()
		err := env.client.SendPushMessage(context.Background(), env.thread, "hello")
		if err == nil {
			t.Fatal("expected timeout error")
		}
		if d := time.Since(start); d > 500*time.Millisecond {
			t.Fatalf("request timeout took too long: %v", d)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded wrapped, got %v", err)
		}
		var pErr *pushSendError
		if !errors.As(err, &pErr) || pErr.kind != pushErrOutcomeUnknown {
			t.Fatalf("got err=%#v, want kind=outcome_unknown", err)
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("attempts=%d want 1 on per-request timeout", got)
		}
	})
}

func TestSendPushMessage_MultiChunkNoDuplicateSuccess(t *testing.T) {
	multiChunk := strings.Repeat("这是用于验证推送分片幂等与不重复发送的测试内容。\n", 95)
	chunks, _ := SplitDiscordMessage(FormatDiscordMarkdownWithWorkspace(multiChunk, "/repo"), 1950)
	if len(chunks) < 2 {
		t.Fatalf("expected >=2 chunks, got %d", len(chunks))
	}

	t.Run("chunk 2 transient 429 retries only chunk 2", func(t *testing.T) {
		var (
			mu        sync.Mutex
			received  []string
			chunk2Hit int
		)
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			content := readJSONContent(r)
			mu.Lock()
			received = append(received, content)
			if content == chunks[1] {
				chunk2Hit++
				if chunk2Hit == 1 {
					mu.Unlock()
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusTooManyRequests)
					_, _ = w.Write([]byte(`{"retry_after":0.01}`))
					return
				}
			}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"msg-ok"}`))
		}, &pushPolicy{
			sendTimeout:    2 * time.Second,
			requestTimeout: time.Second,
			maxRetries:     2,
			baseBackoff:    10 * time.Millisecond,
			maxBackoff:     50 * time.Millisecond,
		})

		if err := env.client.SendPushMessage(context.Background(), env.thread, multiChunk); err != nil {
			t.Fatalf("SendPushMessage failed: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(received) != len(chunks)+1 {
			t.Fatalf("expected %d POSTs (chunk2 retried once), got %d", len(chunks)+1, len(received))
		}
		if received[0] != chunks[0] || received[1] != chunks[1] || received[2] != chunks[1] {
			t.Fatalf("unexpected chunk retry sequence")
		}
	})

	t.Run("chunk 2 unknown 500 stops immediately without resending chunk 1", func(t *testing.T) {
		var (
			mu       sync.Mutex
			received []string
		)
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			content := readJSONContent(r)
			mu.Lock()
			received = append(received, content)
			mu.Unlock()
			if content == chunks[1] {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"msg-ok"}`))
		}, &pushPolicy{
			sendTimeout:    2 * time.Second,
			requestTimeout: time.Second,
			maxRetries:     2,
			baseBackoff:    10 * time.Millisecond,
			maxBackoff:     50 * time.Millisecond,
		})

		err := env.client.SendPushMessage(context.Background(), env.thread, multiChunk)
		if err == nil {
			t.Fatal("expected error on chunk 2 500")
		}
		mu.Lock()
		defer mu.Unlock()
		if len(received) != 2 || received[0] != chunks[0] || received[1] != chunks[1] {
			t.Fatalf("expected only chunk1 and chunk2 sent once, got %d requests", len(received))
		}
	})
}

func TestSendPushMessage_ArchiveRecovery(t *testing.T) {
	t.Run("unarchives once and retries chunk", func(t *testing.T) {
		var (
			mu     sync.Mutex
			events []string
			posts  int
		)
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			events = append(events, r.Method+" "+r.URL.Path)
			if r.Method == http.MethodPost {
				posts++
				p := posts
				mu.Unlock()
				if p == 1 {
					w.WriteHeader(http.StatusBadRequest)
					_, _ = w.Write([]byte(`{"code":50083,"message":"Thread is archived"}`))
					return
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"id":"msg-ok"}`))
				return
			}
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"dth-1","archived":false}`))
		}, &pushPolicy{
			sendTimeout:    2 * time.Second,
			requestTimeout: time.Second,
			maxRetries:     1,
			baseBackoff:    10 * time.Millisecond,
			maxBackoff:     50 * time.Millisecond,
		})

		if err := env.client.SendPushMessage(context.Background(), env.thread, "hello archived"); err != nil {
			t.Fatalf("SendPushMessage failed: %v", err)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(events) != 3 || !strings.HasPrefix(events[0], "POST ") || !strings.HasPrefix(events[1], "PATCH ") || !strings.HasPrefix(events[2], "POST ") {
			t.Fatalf("unexpected events: %v", events)
		}
	})

	t.Run("repeated 50083 stops without looping", func(t *testing.T) {
		var posts, patches atomic.Int32
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				posts.Add(1)
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"code":50083,"message":"Thread is archived"}`))
				return
			}
			patches.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"dth-1","archived":false}`))
		}, &pushPolicy{
			sendTimeout:    2 * time.Second,
			requestTimeout: time.Second,
			maxRetries:     2,
			baseBackoff:    10 * time.Millisecond,
			maxBackoff:     50 * time.Millisecond,
		})

		err := env.client.SendPushMessage(context.Background(), env.thread, "still archived")
		if err == nil {
			t.Fatal("expected error for repeated 50083")
		}
		if posts.Load() != 2 || patches.Load() != 1 {
			t.Fatalf("got posts=%d patches=%d, want posts=2 patches=1", posts.Load(), patches.Load())
		}
		var pErr *pushSendError
		if !errors.As(err, &pErr) || pErr.kind != pushErrPermanent {
			t.Fatalf("got err=%#v, want permanent", err)
		}
	})

	t.Run("unarchive failure returns sanitized error", func(t *testing.T) {
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"code":50083,"message":"Thread is archived"}`))
				return
			}
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"code":50013,"message":"no unarchive perm test-secret-bot-token-987654321"}`))
		}, &pushPolicy{
			sendTimeout:    2 * time.Second,
			requestTimeout: time.Second,
			maxRetries:     1,
			baseBackoff:    10 * time.Millisecond,
			maxBackoff:     50 * time.Millisecond,
		})

		err := env.client.SendPushMessage(context.Background(), env.thread, "archived fail")
		if err == nil {
			t.Fatal("expected unarchive failure error")
		}
		if strings.Contains(err.Error()+env.logString(), "test-secret-bot-token-987654321") {
			t.Fatalf("bot token leaked: err=%v log=%s", err, env.logString())
		}
	})
}

func TestSendPushMessage_StaleTimeoutSkipsSendAndReleasesBarrier(t *testing.T) {
	speechStarted := make(chan struct{})
	releaseSpeech := make(chan struct{})
	var (
		mu       sync.Mutex
		events   []string
		once     sync.Once
		pushSent atomic.Bool
	)

	env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/webhooks/") {
			content := decodeWebhookContent(r)
			if strings.Contains(content, "blocking-speech") {
				once.Do(func() { close(speechStarted) })
				<-releaseSpeech
				mu.Lock()
				events = append(events, "speech-end")
				mu.Unlock()
			} else if strings.Contains(content, "after-expired-push") {
				mu.Lock()
				events = append(events, "progress")
				mu.Unlock()
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"msg-1"}`))
			return
		}
		content := readJSONContent(r)
		if strings.Contains(content, "stale-push") {
			pushSent.Store(true)
			mu.Lock()
			events = append(events, "stale-push")
			mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg-2"}`))
	}, &pushPolicy{
		sendTimeout:    2 * time.Second,
		requestTimeout: time.Second,
		maxRetries:     1,
		baseBackoff:    10 * time.Millisecond,
		maxBackoff:     50 * time.Millisecond,
	})

	ctx := context.Background()
	if _, err := env.client.SendAgentSpeech(ctx, env.thread, env.agent, "blocking-speech", ""); err != nil {
		t.Fatalf("SendAgentSpeech: %v", err)
	}
	<-speechStarted

	// Queue push with a short deadline; it will expire before speech ends.
	pushCtx, cancelPush := context.WithTimeout(ctx, 80*time.Millisecond)
	defer cancelPush()
	pushErr := env.client.SendPushMessage(pushCtx, env.thread, "stale-push")
	if !errors.Is(pushErr, context.DeadlineExceeded) {
		close(releaseSpeech)
		t.Fatalf("expected context.DeadlineExceeded, got %v", pushErr)
	}

	// Queue progress behind the expired push; once speech finishes, the stale
	// push must be skipped (no HTTP call) and progress must unblock cleanly.
	progErr := make(chan error, 1)
	go func() {
		_, err := env.client.SendProgress(ctx, env.thread, env.agent, "after-expired-push")
		progErr <- err
	}()
	time.Sleep(50 * time.Millisecond)

	close(releaseSpeech)
	select {
	case err := <-progErr:
		if err != nil {
			t.Fatalf("SendProgress failed after expired push: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SendProgress hung after expired push")
	}
	mustDrain(t, env.client)

	if pushSent.Load() {
		t.Fatal("stale push notification was sent after timeout")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(events) != 2 || events[0] != "speech-end" || events[1] != "progress" {
		t.Fatalf("unexpected events: %v", events)
	}
}

func TestSendPushMessage_FullLaneEnqueueTimeout(t *testing.T) {
	gate := make(chan struct{})
	defer close(gate)
	env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		<-gate
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg-1"}`))
	}, &pushPolicy{
		sendTimeout:    150 * time.Millisecond,
		requestTimeout: time.Second,
		maxRetries:     1,
		baseBackoff:    10 * time.Millisecond,
		maxBackoff:     50 * time.Millisecond,
	})
	env.client.outqSize = 1

	ctx := context.Background()
	if _, err := env.client.SendAgentSpeech(ctx, env.thread, env.agent, "fill-1", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := env.client.SendAgentSpeech(ctx, env.thread, env.agent, "fill-2", ""); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	err := env.client.SendPushMessage(ctx, env.thread, "overflow-push")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded on full lane, got %v", err)
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("enqueue timeout took too long: %v", d)
	}
}

func TestSendPushMessage_CancelDuringBackoffStopsRetrying(t *testing.T) {
	t.Run("manual cancel during backoff timer", func(t *testing.T) {
		firstAttempt := make(chan struct{}, 1)
		var attempts atomic.Int32
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				select {
				case firstAttempt <- struct{}{}:
				default:
				}
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		}, &pushPolicy{
			sendTimeout:    2 * time.Second,
			requestTimeout: time.Second,
			maxRetries:     3,
			baseBackoff:    500 * time.Millisecond,
			maxBackoff:     time.Second,
		})

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		errCh := make(chan error, 1)
		start := time.Now()
		go func() {
			errCh <- env.client.SendPushMessage(ctx, env.thread, "backoff-cancel")
		}()
		<-firstAttempt
		time.Sleep(30 * time.Millisecond)
		cancel()

		err := <-errCh
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if d := time.Since(start); d > 350*time.Millisecond {
			t.Fatalf("did not abort promptly during backoff: %v", d)
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("attempts=%d want 1 (should not retry after cancel)", got)
		}
	})

	t.Run("backoff exceeding remaining deadline fails fast", func(t *testing.T) {
		var attempts atomic.Int32
		env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}, &pushPolicy{
			sendTimeout:    2 * time.Second,
			requestTimeout: time.Second,
			maxRetries:     3,
			baseBackoff:    500 * time.Millisecond,
			maxBackoff:     time.Second,
		})

		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
		defer cancel()
		start := time.Now()
		err := env.client.SendPushMessage(ctx, env.thread, "backoff-budget")
		if err == nil {
			t.Fatal("expected error when backoff exceeds remaining deadline")
		}
		if d := time.Since(start); d > 100*time.Millisecond {
			t.Fatalf("expected fail-fast before deadline, took %v", d)
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("attempts=%d want 1", got)
		}
	})
}

func TestSendPushMessage_OrderBarrierAndMarkdownFormatting(t *testing.T) {
	var (
		mu     sync.Mutex
		events []string
		body   string
	)
	speechStarted := make(chan struct{})
	releaseSpeech := make(chan struct{})
	var once sync.Once

	env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/webhooks/") {
			content := decodeWebhookContent(r)
			if strings.Contains(content, "speech-first") {
				once.Do(func() { close(speechStarted) })
				<-releaseSpeech
				mu.Lock()
				events = append(events, "speech-end")
				mu.Unlock()
			} else if strings.Contains(content, "progress-third") {
				mu.Lock()
				events = append(events, "progress")
				mu.Unlock()
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"msg-w"}`))
			return
		}
		content := readJSONContent(r)
		mu.Lock()
		events = append(events, "push-second")
		body = content
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg-p"}`))
	}, nil)

	ctx := context.Background()
	if _, err := env.client.SendAgentSpeech(ctx, env.thread, env.agent, "speech-first", ""); err != nil {
		t.Fatalf("SendAgentSpeech: %v", err)
	}
	<-speechStarted

	pushDone := make(chan error, 1)
	go func() {
		pushText := "推送进度 [main.go](file:///repo/cmd/main.go#L12)\n\n| A | B |\n|---|---|\n| 1 | 2 |"
		pushDone <- env.client.SendPushMessage(ctx, env.thread, pushText)
	}()
	time.Sleep(60 * time.Millisecond)

	progDone := make(chan error, 1)
	go func() {
		_, err := env.client.SendProgress(ctx, env.thread, env.agent, "progress-third")
		progDone <- err
	}()
	time.Sleep(60 * time.Millisecond)

	close(releaseSpeech)
	if err := <-pushDone; err != nil {
		t.Fatalf("SendPushMessage: %v", err)
	}
	if err := <-progDone; err != nil {
		t.Fatalf("SendProgress: %v", err)
	}
	mustDrain(t, env.client)

	mu.Lock()
	defer mu.Unlock()
	if len(events) != 3 || events[0] != "speech-end" || events[1] != "push-second" || events[2] != "progress" {
		t.Fatalf("wrong FIFO/barrier order: %v", events)
	}
	if !strings.Contains(body, "`cmd/main.go:12`") || !strings.Contains(body, "```text") || strings.Contains(body, "file:///repo") {
		t.Fatalf("expected Discord Markdown formatting, got:\n%s", body)
	}
}

func TestSendSystemMessage_RemainsUnchangedAfterCallerCancel(t *testing.T) {
	var delivered atomic.Bool
	env, _ := newPushTestEnv(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(readJSONContent(r), "sys-after-cancel") {
			delivered.Store(true)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg-sys"}`))
	}, nil)

	cancelledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := env.client.SendSystemMessage(cancelledCtx, env.thread, "sys-after-cancel"); err != nil {
		t.Fatalf("SendSystemMessage failed with cancelled ctx: %v", err)
	}
	mustDrain(t, env.client)
	if !delivered.Load() {
		t.Fatal("SendSystemMessage should still deliver when caller ctx is cancelled")
	}
}
