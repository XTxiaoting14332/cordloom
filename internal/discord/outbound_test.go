package discord

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/store"
	"github.com/bwmarrin/discordgo"
)

// recordedCall is one inbound HTTP hit on the fake Discord endpoint, from
// either the webhook transport or the discordgo REST transport.
type recordedCall struct {
	path    string
	content string
}

// webhookTestServer returns an httptest server that records the content of
// every POST (webhook payload_json/JSON body or REST JSON body) in order.
func webhookTestServer(t *testing.T, delay time.Duration, gate <-chan struct{}, failFirst *int32) (*httptest.Server, func() []recordedCall) {
	t.Helper()
	var mu sync.Mutex
	var calls []recordedCall
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var content string
		ct := r.Header.Get("Content-Type")
		if strings.HasPrefix(ct, "multipart/form-data") {
			if err := r.ParseMultipartForm(4 << 20); err == nil {
				var payload struct {
					Content string `json:"content"`
				}
				_ = json.Unmarshal([]byte(r.FormValue("payload_json")), &payload)
				content = payload.Content
			}
		} else {
			body, _ := io.ReadAll(r.Body)
			var payload struct {
				Content string `json:"content"`
			}
			_ = json.Unmarshal(body, &payload)
			content = payload.Content
		}
		if delay > 0 {
			time.Sleep(delay)
		}
		if gate != nil {
			select {
			case <-gate:
			case <-time.After(10 * time.Second):
			}
		}
		mu.Lock()
		calls = append(calls, recordedCall{path: r.URL.Path, content: content})
		fail := false
		if failFirst != nil && *failFirst > 0 {
			*failFirst--
			fail = true
		}
		mu.Unlock()
		if fail {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg-1"}`))
	}))
	t.Cleanup(srv.Close)
	return srv, func() []recordedCall {
		mu.Lock()
		defer mu.Unlock()
		out := make([]recordedCall, len(calls))
		copy(out, calls)
		return out
	}
}

func newQueuedClient(t *testing.T, srv *httptest.Server) (*Client, store.Thread, store.Agent) {
	t.Helper()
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
	c := &Client{store: st, session: &discordgo.Session{}, httpClient: srv.Client()}
	th := store.Thread{ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1", WorkspacePath: "/repo"}
	ag := store.Agent{ID: "ag-1", Name: "执行者"}
	return c, th, ag
}

func mustDrain(t *testing.T, c *Client) {
	t.Helper()
	if !c.queue().waitIdle(10 * time.Second) {
		t.Fatal("outbound queue did not drain")
	}
}

// TestOutboundQueue_PerThreadFIFO verifies messages on one thread are
// delivered in submission order, including a sync progress send queued
// behind async speeches.
func TestOutboundQueue_PerThreadFIFO(t *testing.T) {
	srv, calls := webhookTestServer(t, 0, nil, nil)
	c, th, ag := newQueuedClient(t, srv)
	ctx := context.Background()

	for _, text := range []string{"speech-alpha", "speech-beta", "speech-gamma"} {
		if _, err := c.SendAgentSpeech(ctx, th, ag, text, ""); err != nil {
			t.Fatalf("SendAgentSpeech %q: %v", text, err)
		}
	}
	if _, err := c.SendProgress(ctx, th, ag, "progress-delta"); err != nil {
		t.Fatalf("SendProgress: %v", err)
	}
	mustDrain(t, c)

	got := calls()
	if len(got) != 4 {
		t.Fatalf("expected 4 deliveries, got %d: %+v", len(got), got)
	}
	want := []string{"speech-alpha", "speech-beta", "speech-gamma", "progress-delta"}
	for i, w := range want {
		if !strings.Contains(got[i].content, w) {
			t.Fatalf("delivery %d = %q, want substring %q (order: %+v)", i, got[i].content, w, got)
		}
	}
}

// TestOutboundQueue_CrossThreadParallel verifies lanes for different threads
// send concurrently: thread B's request reaches the server while thread A's
// request is still blocked in flight.
func TestOutboundQueue_CrossThreadParallel(t *testing.T) {
	var mu sync.Mutex
	var events []string
	bArrived := make(chan struct{})
	var bOnce sync.Once
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			Content string `json:"content"`
		}
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &payload)
		mu.Lock()
		events = append(events, "start:"+payload.Content)
		mu.Unlock()
		if strings.Contains(payload.Content, "block-a") {
			select {
			case <-bArrived:
			case <-time.After(10 * time.Second):
			}
		} else if strings.Contains(payload.Content, "parallel-b") {
			bOnce.Do(func() { close(bArrived) })
		}
		mu.Lock()
		events = append(events, "end:"+payload.Content)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg-1"}`))
	}))
	defer srv.Close()

	c, thA, ag := newQueuedClient(t, srv)
	thB := thA
	thB.ID = "th-2"
	thB.DiscordThreadID = "dth-2"
	ctx := context.Background()

	start := time.Now()
	if _, err := c.SendAgentSpeech(ctx, thA, ag, "block-a first", ""); err != nil {
		t.Fatalf("speech A: %v", err)
	}
	if _, err := c.SendAgentSpeech(ctx, thB, ag, "parallel-b second", ""); err != nil {
		t.Fatalf("speech B: %v", err)
	}
	mustDrain(t, c)
	elapsed := time.Since(start)

	mu.Lock()
	defer mu.Unlock()
	// B must complete while A is still in flight — otherwise the lanes were
	// serialized and B would wait out A's block.
	var endA, endB int = -1, -1
	for i, e := range events {
		if e == "end:block-a first" {
			endA = i
		}
		if e == "end:parallel-b second" {
			endB = i
		}
	}
	if endA < 0 || endB < 0 {
		t.Fatalf("missing events: %v", events)
	}
	if endB > endA {
		t.Fatalf("thread B did not finish while A blocked; events=%v elapsed=%v", events, elapsed)
	}
	if elapsed > 8*time.Second {
		t.Fatalf("parallel send took too long: %v", elapsed)
	}
}

// TestOutboundQueue_SlowSendNonBlocking verifies SendAgentSpeech returns once
// the message is queued, without waiting for a slow Discord send, and that a
// different thread's synchronous send is unaffected.
func TestOutboundQueue_SlowSendNonBlocking(t *testing.T) {
	var mu sync.Mutex
	var calls []recordedCall
	gate := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			Content string `json:"content"`
		}
		body, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(body, &payload)
		if strings.Contains(payload.Content, "slow speech") {
			select {
			case <-gate:
			case <-time.After(10 * time.Second):
			}
		}
		mu.Lock()
		calls = append(calls, recordedCall{path: r.URL.Path, content: payload.Content})
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg-1"}`))
	}))
	defer srv.Close()

	c, thA, ag := newQueuedClient(t, srv)
	thB := thA
	thB.ID = "th-2"
	thB.DiscordThreadID = "dth-2"
	ctx := context.Background()

	start := time.Now()
	if _, err := c.SendAgentSpeech(ctx, thA, ag, "slow speech", ""); err != nil {
		t.Fatalf("SendAgentSpeech: %v", err)
	}
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Fatalf("SendAgentSpeech blocked on slow send: %v", d)
	}

	// Give the lane worker a moment to pick up the item and block in flight.
	time.Sleep(50 * time.Millisecond)

	// A different thread's sync send must not wait behind A's blocked lane.
	syncStart := time.Now()
	if _, err := c.SendProgress(ctx, thB, ag, "fast progress"); err != nil {
		t.Fatalf("SendProgress B: %v", err)
	}
	if d := time.Since(syncStart); d > 300*time.Millisecond {
		t.Fatalf("cross-thread sync send blocked behind slow lane: %v", d)
	}
	close(gate)
	mustDrain(t, c)
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 2 {
		t.Fatalf("expected 2 deliveries, got %+v", calls)
	}
}

// TestOutboundQueue_FailureDoesNotKillLane verifies a failed send is reported
// to synchronous callers and logged for async ones, while the lane keeps
// delivering subsequent messages.
func TestOutboundQueue_FailureDoesNotKillLane(t *testing.T) {
	var fails int32 = 1
	srv, calls := webhookTestServer(t, 0, nil, &fails)
	c, th, ag := newQueuedClient(t, srv)
	ctx := context.Background()

	if _, err := c.SendProgress(ctx, th, ag, "will-fail"); err == nil {
		t.Fatal("expected SendProgress to surface the send failure")
	}
	if _, err := c.SendAgentSpeech(ctx, th, ag, "after-failure", ""); err != nil {
		t.Fatalf("SendAgentSpeech enqueue: %v", err)
	}
	mustDrain(t, c)

	got := calls()
	if len(got) != 2 {
		t.Fatalf("expected 2 attempts, got %+v", got)
	}
	if !strings.Contains(got[1].content, "after-failure") {
		t.Fatalf("lane did not recover after failure: %+v", got)
	}
}

// TestOutboundQueue_CloseDrains verifies shutdown delivers everything
// already accepted into lanes.
func TestOutboundQueue_CloseDrains(t *testing.T) {
	srv, calls := webhookTestServer(t, 20*time.Millisecond, nil, nil)
	c, th, ag := newQueuedClient(t, srv)
	ctx := context.Background()

	for _, text := range []string{"drain-1", "drain-2", "drain-3"} {
		if _, err := c.SendAgentSpeech(ctx, th, ag, text, ""); err != nil {
			t.Fatalf("SendAgentSpeech %q: %v", text, err)
		}
	}
	// close() blocks until lanes drain (bounded by outboundDrainTimeout).
	c.queue().close()

	if got := calls(); len(got) != 3 {
		t.Fatalf("expected 3 drained deliveries, got %+v", got)
	}
	// Queue is closed: new submissions must fail, not silently drop.
	if _, err := c.SendAgentSpeech(ctx, th, ag, "post-close", ""); err == nil {
		t.Fatal("expected error submitting after queue close")
	}
}

// TestOutboundQueue_FullLaneRejects verifies a bounded lane reports
// backpressure to the caller instead of growing without limit.
func TestOutboundQueue_FullLaneRejects(t *testing.T) {
	gate := make(chan struct{})
	srv, calls := webhookTestServer(t, 0, gate, nil)
	c, th, ag := newQueuedClient(t, srv)
	c.outqSize = 2
	ctx := context.Background()

	for _, text := range []string{"fill-1", "fill-2", "fill-3"} {
		if _, err := c.SendAgentSpeech(ctx, th, ag, text, ""); err != nil {
			t.Fatalf("SendAgentSpeech %q: %v", text, err)
		}
	}
	// Lane holds 1 in-flight + 2 buffered; the next submit must fail fast
	// on context timeout rather than queue unboundedly.
	shortCtx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancel()
	if _, err := c.SendAgentSpeech(shortCtx, th, ag, "overflow", ""); err == nil {
		t.Fatal("expected backpressure error on full lane")
	}
	close(gate)
	mustDrain(t, c)
	if got := calls(); len(got) != 3 {
		t.Fatalf("expected 3 accepted deliveries, got %+v", got)
	}
}

// TestOutboundQueue_CancelledTurnKeepsMessage verifies an expired turn
// context cannot drop an already-accepted queued message: the worker sends
// with a queue-owned context.
func TestOutboundQueue_CancelledTurnKeepsMessage(t *testing.T) {
	srv, calls := webhookTestServer(t, 30*time.Millisecond, nil, nil)
	c, th, ag := newQueuedClient(t, srv)

	ctx, cancel := context.WithCancel(context.Background())
	if _, err := c.SendAgentSpeech(ctx, th, ag, "survives-cancel", ""); err != nil {
		t.Fatalf("SendAgentSpeech: %v", err)
	}
	cancel() // turn context expires right after enqueue
	mustDrain(t, c)

	got := calls()
	if len(got) != 1 || !strings.Contains(got[0].content, "survives-cancel") {
		t.Fatalf("queued message lost after turn cancel: %+v", got)
	}
}

// rewriteTransport redirects discordgo REST calls to the test server.
type rewriteTransport struct {
	target *url.URL
	base   http.RoundTripper
}

func (t rewriteTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r2 := req.Clone(req.Context())
	u := *req.URL
	u.Scheme = t.target.Scheme
	u.Host = t.target.Host
	r2.URL = &u
	return t.base.RoundTrip(r2)
}

// TestOutboundQueue_SystemMessageOrderedWithSpeech verifies SendSystemMessage
// shares the thread lane, so a system note queued after agent speech is
// delivered after it (no reordering across transports).
func TestOutboundQueue_SystemMessageOrderedWithSpeech(t *testing.T) {
	srv, calls := webhookTestServer(t, 0, nil, nil)
	u, _ := url.Parse(srv.URL)
	sess, err := discordgo.New("Bot test-token")
	if err != nil {
		t.Fatalf("discordgo.New: %v", err)
	}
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
	c := &Client{store: st, session: sess, httpClient: srv.Client()}
	th := store.Thread{ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1", WorkspacePath: "/repo"}
	ag := store.Agent{ID: "ag-1", Name: "执行者"}

	if _, err := c.SendAgentSpeech(ctx, th, ag, "lane-speech-first", ""); err != nil {
		t.Fatalf("SendAgentSpeech: %v", err)
	}
	if err := c.SendSystemMessage(ctx, th, "lane-system-second"); err != nil {
		t.Fatalf("SendSystemMessage: %v", err)
	}
	mustDrain(t, c)

	got := calls()
	if len(got) != 2 {
		t.Fatalf("expected 2 deliveries, got %+v", got)
	}
	if !strings.Contains(got[0].content, "lane-speech-first") || !strings.HasPrefix(got[0].path, "/webhooks/") {
		t.Fatalf("first delivery should be the webhook speech, got %+v", got[0])
	}
	if !strings.Contains(got[1].content, "lane-system-second") || strings.HasPrefix(got[1].path, "/webhooks/") {
		t.Fatalf("second delivery should be the REST system message, got %+v", got[1])
	}
}
