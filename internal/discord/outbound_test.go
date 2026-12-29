package discord

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

// TestOutboundQueue_PerThreadFIFO verifies messages on one thread's speech
// lane are delivered in submission order, and a subsequent SendProgress on the
// same thread does not overtake speeches that were already enqueued.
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
			t.Fatalf("delivery %d = %q, want %q (all: %+v)", i, got[i].content, w, got)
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

// TestOutboundQueue_FullLaneWaitingSubmitCompletes is the deadlock
// regression: a submit parked on a saturated lane must not hold any lock the
// worker needs to keep draining. With a small lane, a blocked transport and
// an uncancelled waiting submit, releasing the gate must deliver all items
// in FIFO order.
func TestOutboundQueue_FullLaneWaitingSubmitCompletes(t *testing.T) {
	gate := make(chan struct{})
	srv, calls := webhookTestServer(t, 0, gate, nil)
	c, th, ag := newQueuedClient(t, srv)
	c.outqSize = 2
	ctx := context.Background()

	// 1 in-flight (blocked on gate) + 2 buffered fills the lane.
	for _, text := range []string{"fill-1", "fill-2", "fill-3"} {
		if _, err := c.SendAgentSpeech(ctx, th, ag, text, ""); err != nil {
			t.Fatalf("SendAgentSpeech %q: %v", text, err)
		}
	}
	time.Sleep(100 * time.Millisecond) // let the worker pick up fill-1

	// Fourth submit parks on the full lane with no deadline.
	submitErr := make(chan error, 1)
	go func() {
		_, err := c.SendAgentSpeech(ctx, th, ag, "fill-4", "")
		submitErr <- err
	}()
	time.Sleep(100 * time.Millisecond) // ensure it is parked on the full lane

	close(gate) // release the transport; the lane must keep draining
	select {
	case err := <-submitErr:
		if err != nil {
			t.Fatalf("waiting submit failed after lane drained: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiting submit deadlocked on saturated lane")
	}
	mustDrain(t, c)

	got := calls()
	if len(got) != 4 {
		t.Fatalf("expected 4 deliveries, got %+v", got)
	}
	for i, w := range []string{"fill-1", "fill-2", "fill-3", "fill-4"} {
		if !strings.Contains(got[i].content, w) {
			t.Fatalf("delivery %d = %q, want %q (all: %+v)", i, got[i].content, w, got)
		}
	}
}

// TestOutboundQueue_ConcurrentCloseAndSubmit hammers first-time submits and
// Close from many goroutines: initialization and shutdown are synchronized,
// every accepted item drains, and rejected submits get errOutboundClosed —
// never a silent drop or a data race (run with -race).
func TestOutboundQueue_ConcurrentCloseAndSubmit(t *testing.T) {
	srv, _ := webhookTestServer(t, 0, nil, nil)
	c := &Client{httpClient: srv.Client()} // session nil: exercise queue() directly
	ctx := context.Background()

	var wg sync.WaitGroup
	errs := make(chan error, 32)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			errs <- c.queue().submit(ctx, "t:"+string(rune('a'+i%4)), outboundItem{
				desc: "concurrent",
				run:  func(ctx context.Context) error { return nil },
			})
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = c.Close() // queue().close() then nil-session early return
	}()
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil && !errors.Is(err, errOutboundClosed) {
			t.Fatalf("unexpected submit error: %v", err)
		}
	}
	// After Close the queue stays closed: new submits fail fast.
	if err := c.queue().submit(ctx, "t:a", outboundItem{
		desc: "post-close",
		run:  func(ctx context.Context) error { return nil },
	}); !errors.Is(err, errOutboundClosed) {
		t.Fatalf("expected errOutboundClosed after Close, got %v", err)
	}
}

// TestOutboundQueue_SubmitSyncWaitsThroughCancel verifies submitSync always
// waits for the worker's real result: when shutdown cancels in-flight sends
// after the drain timeout, the caller still receives the send outcome rather
// than an early torn return.
func TestOutboundQueue_SubmitSyncWaitsThroughCancel(t *testing.T) {
	gate := make(chan struct{})
	defer close(gate) // release the handler before srv.Close cleanup
	srv, _ := webhookTestServer(t, 0, gate, nil)
	c, th, ag := newQueuedClient(t, srv)
	c.outqDrain = 200 * time.Millisecond
	ctx := context.Background()

	progErr := make(chan error, 1)
	go func() {
		id, err := c.SendProgress(ctx, th, ag, "blocked progress")
		if id != "" {
			progErr <- fmt.Errorf("msgID %q returned with error %v", id, err)
			return
		}
		progErr <- err
	}()
	time.Sleep(100 * time.Millisecond) // let the send get in-flight on the gate

	done := make(chan struct{})
	go func() {
		c.queue().close()
		close(done)
	}()

	select {
	case err := <-progErr:
		if err == nil {
			t.Fatal("expected progress send to fail after queue cancel")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("submitSync did not return after queue cancel")
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("queue close did not finish after cancel grace")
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

// TestOutboundLane_SenderDoneWakesRetire pins down the retirement wakeup
// protocol: when the last in-flight sender resolves on an empty lane, the
// worker must be nudged to re-check retirement — otherwise it sleeps forever
// because no new message will ever arrive.
func TestOutboundLane_SenderDoneWakesRetire(t *testing.T) {
	q := newOutboundQueue(nil, 1, time.Second)
	lane := &outboundLane{
		ch:   make(chan outboundItem, 1),
		wake: make(chan struct{}, 1),
	}

	// Worker-side view: a sender is mid-flight, so the lane cannot retire.
	lane.mu.Lock()
	lane.pending++
	lane.mu.Unlock()
	if q.tryRetire("k", lane) {
		t.Fatal("lane retired while a sender was in flight")
	}

	// The sender resolves without enqueueing (cancelled/rejected) on an
	// empty lane: senderDone must leave a wake for the worker.
	lane.senderDone()
	select {
	case <-lane.wake:
	case <-time.After(time.Second):
		t.Fatal("senderDone did not wake the worker on an emptied lane")
	}
	if !q.tryRetire("k", lane) {
		t.Fatal("lane did not retire after the wake with an empty queue")
	}

	// A sender resolving while items remain must not produce a wake —
	// the worker will consume the channel instead.
	lane2 := &outboundLane{
		ch:   make(chan outboundItem, 1),
		wake: make(chan struct{}, 1),
	}
	lane2.ch <- outboundItem{desc: "queued"}
	lane2.mu.Lock()
	lane2.pending++
	lane2.mu.Unlock()
	lane2.senderDone()
	if n := len(lane2.wake); n != 0 {
		t.Fatalf("senderDone woke the worker with %d items still queued", n)
	}
}

// TestOutboundQueue_StrandedLaneWakesOnSenderDone reproduces the stranded
// worker end to end: the worker consumes the last item while a sender is
// mid-flight (pending > 0), skips retirement, and parks in select. When that
// sender then resolves without enqueueing — the cancelled-submit path — the
// pending->0 transition must wake the worker so the lane retires without
// any new message.
func TestOutboundQueue_StrandedLaneWakesOnSenderDone(t *testing.T) {
	ctx := context.Background()
	q := newOutboundQueue(nil, 4, 5*time.Second)
	started := make(chan struct{})
	release := make(chan struct{})
	submitErr := make(chan error, 1)
	go func() {
		submitErr <- q.submit(ctx, "k", outboundItem{
			desc: "blocker",
			run: func(ctx context.Context) error {
				close(started)
				<-release
				return nil
			},
		})
	}()
	<-started // worker is executing the blocker; the lane channel is empty

	// Simulate a sender that passed the dead-check (pending++) but whose
	// channel op resolved without enqueueing — exactly what a context-
	// cancelled submit does when its send was also ready.
	q.mu.Lock()
	lane := q.lanes["k"]
	q.mu.Unlock()
	if lane == nil {
		t.Fatal("lane was not created")
	}
	lane.mu.Lock()
	lane.pending++
	lane.mu.Unlock()

	close(release) // worker finishes the last item, sees pending > 0, skips retire
	if err := <-submitErr; err != nil {
		t.Fatalf("blocker submit: %v", err)
	}

	// The in-flight sender resolves on the now-empty lane. The buffered
	// wake is race-free: whether the worker already parked in select or is
	// still finishing tryRetire, it observes the wake and retires.
	lane.senderDone()
	if !q.waitIdle(5 * time.Second) {
		t.Fatal("lane worker stranded after pending dropped to zero")
	}
}

// TestOutboundQueue_RetiresAfterCancelledSubmit exercises a real cancelled
// submit against a saturated lane: the rejection must not strand the worker
// — once the queue drains, the lane retires on its own.
func TestOutboundQueue_RetiresAfterCancelledSubmit(t *testing.T) {
	gate := make(chan struct{})
	srv, _ := webhookTestServer(t, 0, gate, nil)
	c, th, ag := newQueuedClient(t, srv)
	c.outqSize = 1
	ctx := context.Background()

	// Item 1 occupies the worker on the transport gate; item 2 fills the
	// single-slot lane buffer.
	if _, err := c.SendAgentSpeech(ctx, th, ag, "one", ""); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // let the worker pick up item 1
	if _, err := c.SendAgentSpeech(ctx, th, ag, "two", ""); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond) // let item 2 land in the lane buffer

	// Item 3 parks on the full lane, then its context is cancelled: the
	// submit fails without enqueueing anything.
	cctx, cancel := context.WithCancel(ctx)
	submitErr := make(chan error, 1)
	go func() {
		_, err := c.SendAgentSpeech(cctx, th, ag, "three", "")
		submitErr <- err
	}()
	time.Sleep(100 * time.Millisecond) // ensure it is parked on the full lane
	cancel()
	select {
	case err := <-submitErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled submit did not return")
	}

	close(gate)
	mustDrain(t, c)
	// No new messages arrive; the lane must still retire on its own.
	if !c.queue().waitIdle(5 * time.Second) {
		t.Fatal("lane did not retire after the cancelled submit drained")
	}
}

// TestOutboundQueueDepth verifies the idle-probe signal: queued channel
// items plus in-flight senders are counted, and the count returns to zero
// once lanes drain and retire.
func TestOutboundQueueDepth(t *testing.T) {
	ctx := context.Background()
	q := newOutboundQueue(nil, 1, 5*time.Second)
	defer q.close()

	if d := q.depth(); d != 0 {
		t.Fatalf("empty queue depth=%d want 0", d)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	errCh := make(chan error, 3)
	noop := func(context.Context) error { return nil }
	// Blocker occupies the lane worker.
	go func() {
		errCh <- q.submit(ctx, "k", outboundItem{
			desc: "block",
			run: func(ctx context.Context) error {
				close(started)
				<-release
				return nil
			},
		})
	}()
	<-started
	// q1 lands in the lane channel; q2's sender parks holding pending=1.
	go func() { errCh <- q.submit(ctx, "k", outboundItem{desc: "q1", run: noop}) }()
	go func() { errCh <- q.submit(ctx, "k", outboundItem{desc: "q2", run: noop}) }()

	deadline := time.After(2 * time.Second)
	for q.depth() < 2 {
		select {
		case <-deadline:
			t.Fatalf("depth never reached 2: %d", q.depth())
		case <-time.After(5 * time.Millisecond):
		}
	}

	close(release)
	for i := 0; i < 3; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("submit %d: %v", i, err)
		}
	}
	deadline = time.After(2 * time.Second)
	for q.depth() != 0 {
		select {
		case <-deadline:
			t.Fatalf("depth did not drain: %d", q.depth())
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func decodeWebhookContent(r *http.Request) string {
	ct := r.Header.Get("Content-Type")
	if strings.HasPrefix(ct, "multipart/form-data") {
		if err := r.ParseMultipartForm(4 << 20); err == nil {
			var payload struct {
				Content string `json:"content"`
			}
			_ = json.Unmarshal([]byte(r.FormValue("payload_json")), &payload)
			return payload.Content
		}
		return ""
	}
	body, _ := io.ReadAll(r.Body)
	var payload struct {
		Content string `json:"content"`
	}
	_ = json.Unmarshal(body, &payload)
	return payload.Content
}

// TestOutboundQueue_ProgressWaitsForAllSpeechChunks reproduces the handoff
// ordering bug with controllable per-chunk webhook gates: the next agent's
// initial progress card must not even reach the webhook until every chunk of
// the already-enqueued Planner speech has completed, while SendAgentSpeech
// stays async and a different thread's SendProgress proceeds immediately.
func TestOutboundQueue_ProgressWaitsForAllSpeechChunks(t *testing.T) {
	multiChunk := strings.Repeat("这是规划者正式交棒消息的一行分片测试内容。\n", 95)
	chunks, attachFull := SplitDiscordMessage(FormatDiscordMarkdownWithWorkspace(multiChunk, "/repo"), 1950)
	if attachFull || len(chunks) < 2 {
		t.Fatalf("expected multi-chunk speech (>=2 chunks, !attachFull), got %d chunks attachFull=%v", len(chunks), attachFull)
	}

	chunk1Started := make(chan struct{})
	chunk2Started := make(chan struct{})
	releaseChunk1 := make(chan struct{})
	releaseChunk2 := make(chan struct{})
	progressHit := make(chan struct{}, 1)
	var (
		mu        sync.Mutex
		events    []string
		speechSeq int
		c1Once    sync.Once
		c2Once    sync.Once
	)
	record := func(ev string) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		content := decodeWebhookContent(r)
		threadID := r.URL.Query().Get("thread_id")
		switch {
		case threadID == "dth-2":
			record("progress-b")
		case strings.Contains(content, "规划者正式交棒"):
			mu.Lock()
			speechSeq++
			n := speechSeq
			mu.Unlock()
			record(fmt.Sprintf("speech-start-%d", n))
			if n == 1 {
				c1Once.Do(func() { close(chunk1Started) })
				<-releaseChunk1
			} else if n == 2 {
				c2Once.Do(func() { close(chunk2Started) })
				<-releaseChunk2
			}
			record(fmt.Sprintf("speech-end-%d", n))
		case strings.Contains(content, "next-agent-progress"):
			record("progress-a")
			select {
			case progressHit <- struct{}{}:
			default:
			}
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg-1"}`))
	}))
	defer srv.Close()

	c, thA, planner := newQueuedClient(t, srv)
	thB := thA
	thB.ID = "th-2"
	thB.DiscordThreadID = "dth-2"
	executor := store.Agent{ID: "ag-2", Name: "执行者"}
	ctx := context.Background()

	// Enqueue Planner's multi-chunk handoff speech asynchronously.
	start := time.Now()
	if _, err := c.SendAgentSpeech(ctx, thA, planner, multiChunk, "↳ 交棒给执行者"); err != nil {
		t.Fatalf("SendAgentSpeech: %v", err)
	}
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Fatalf("SendAgentSpeech blocked on slow webhook: %v", d)
	}

	select {
	case <-chunk1Started:
	case <-time.After(3 * time.Second):
		t.Fatal("chunk 1 never reached webhook")
	}

	// Next agent starts and submits its first progress card while chunk 1 is blocked.
	progErr := make(chan error, 1)
	go func() {
		_, err := c.SendProgress(ctx, thA, executor, "next-agent-progress")
		progErr <- err
	}()

	// A different thread's progress card must not wait on thread A's speech.
	otherStart := time.Now()
	if _, err := c.SendProgress(ctx, thB, executor, "other-thread-progress"); err != nil {
		t.Fatalf("SendProgress thB: %v", err)
	}
	if d := time.Since(otherStart); d > 300*time.Millisecond {
		t.Fatalf("thread B SendProgress blocked by thread A speech: %v", d)
	}

	// Progress for thread A must NOT hit the webhook while chunk 1 is blocked.
	select {
	case <-progressHit:
		close(releaseChunk1)
		close(releaseChunk2)
		t.Fatal("next-agent progress card overtook blocked speech chunk 1")
	case <-time.After(150 * time.Millisecond):
	}

	// Finish chunk 1; chunk 2 starts and is still blocked.
	close(releaseChunk1)
	select {
	case <-chunk2Started:
	case <-time.After(3 * time.Second):
		close(releaseChunk2)
		t.Fatal("chunk 2 never reached webhook")
	}

	// Progress for thread A must STILL NOT hit the webhook while chunk 2 is blocked.
	select {
	case <-progressHit:
		close(releaseChunk2)
		t.Fatal("next-agent progress card overtook blocked speech chunk 2")
	case <-time.After(150 * time.Millisecond):
	}

	// Finish chunk 2; now progress must be sent promptly.
	close(releaseChunk2)
	select {
	case err := <-progErr:
		if err != nil {
			t.Fatalf("SendProgress thA failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SendProgress thA did not complete after all speech chunks finished")
	}
	mustDrain(t, c)

	mu.Lock()
	defer mu.Unlock()
	lastSpeechEnd := -1
	progAIdx := -1
	for i, ev := range events {
		if strings.HasPrefix(ev, "speech-end-") {
			lastSpeechEnd = i
		}
		if ev == "progress-a" {
			progAIdx = i
		}
	}
	if lastSpeechEnd < 0 || progAIdx < 0 {
		t.Fatalf("missing expected events: %v", events)
	}
	if progAIdx < lastSpeechEnd {
		t.Fatalf("progress-a arrived before final speech chunk completed: %v", events)
	}
}

// TestOutboundQueue_ProgressEditDeleteOrderAndDecoupling verifies:
//  1. A previous turn's DeleteProgress is not blocked by a slow speech or a
//     waiting next-turn SendProgress.
//  2. EditProgress and DeleteProgress remain strictly ordered on the progress
//     lane and are not stalled by a later blocked speech on the same thread.
func TestOutboundQueue_ProgressEditDeleteOrderAndDecoupling(t *testing.T) {
	speechStarted := make(chan struct{})
	releaseSpeech := make(chan struct{})
	createNextHit := make(chan struct{}, 1)
	var (
		mu     sync.Mutex
		events []string
		once   sync.Once
	)
	record := func(ev string) {
		mu.Lock()
		events = append(events, ev)
		mu.Unlock()
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			content := decodeWebhookContent(r)
			if strings.Contains(content, "slow-handoff") {
				record("speech-start")
				once.Do(func() { close(speechStarted) })
				<-releaseSpeech
				record("speech-end")
			} else if strings.Contains(content, "next-card") {
				record("create-next")
				select {
				case createNextHit <- struct{}{}:
				default:
				}
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"id":"msg-next"}`))
				return
			}
		case http.MethodPatch:
			record("edit:" + filepath.Base(r.URL.Path))
		case http.MethodDelete:
			record("delete:" + filepath.Base(r.URL.Path))
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg-1"}`))
	}))
	defer srv.Close()

	c, th, ag := newQueuedClient(t, srv)
	ctx := context.Background()

	// Planner speech blocks in flight.
	if _, err := c.SendAgentSpeech(ctx, th, ag, "slow-handoff", ""); err != nil {
		t.Fatalf("SendAgentSpeech: %v", err)
	}
	<-speechStarted

	// Next turn's SendProgress parks on the speech barrier.
	nextErr := make(chan error, 1)
	go func() {
		id, err := c.SendProgress(ctx, th, ag, "next-card")
		if err == nil && id != "msg-next" {
			err = fmt.Errorf("got id %q, want msg-next", id)
		}
		nextErr <- err
	}()

	// Previous turn's DeleteProgress must finish immediately while speech is blocked.
	delStart := time.Now()
	if err := c.DeleteProgress(ctx, th, "msg-prev"); err != nil {
		t.Fatalf("DeleteProgress prev: %v", err)
	}
	if d := time.Since(delStart); d > 300*time.Millisecond {
		close(releaseSpeech)
		t.Fatalf("previous DeleteProgress stalled behind blocked speech: %v", d)
	}

	// next-card must still be waiting on the blocked speech.
	select {
	case <-createNextHit:
		close(releaseSpeech)
		t.Fatal("next-card created while speech was still blocked")
	case <-time.After(100 * time.Millisecond):
	}

	// Release speech so next-card creates and returns msg-next.
	close(releaseSpeech)
	if err := <-nextErr; err != nil {
		t.Fatalf("SendProgress next-card: %v", err)
	}

	// Queue a fresh blocked speech on the same thread; edit/delete of msg-next
	// must still run immediately and in strict edit -> delete order.
	speechStarted = make(chan struct{})
	releaseSpeech = make(chan struct{})
	once = sync.Once{}
	if _, err := c.SendAgentSpeech(ctx, th, ag, "slow-handoff", ""); err != nil {
		t.Fatalf("SendAgentSpeech 2: %v", err)
	}
	<-speechStarted

	editDelStart := time.Now()
	if err := c.EditProgress(ctx, th, ag, "msg-next", "updated"); err != nil {
		t.Fatalf("EditProgress: %v", err)
	}
	if err := c.DeleteProgress(ctx, th, "msg-next"); err != nil {
		t.Fatalf("DeleteProgress next: %v", err)
	}
	if d := time.Since(editDelStart); d > 500*time.Millisecond {
		t.Fatalf("Edit/Delete stalled behind later blocked speech: %v", d)
	}
	close(releaseSpeech)
	mustDrain(t, c)

	mu.Lock()
	defer mu.Unlock()
	indexOf := func(want string) int {
		for i, ev := range events {
			if ev == want {
				return i
			}
		}
		return -1
	}
	delPrev := indexOf("delete:msg-prev")
	speechEnd := indexOf("speech-end")
	createNext := indexOf("create-next")
	editNext := indexOf("edit:msg-next")
	delNext := indexOf("delete:msg-next")
	if delPrev < 0 || speechEnd < 0 || createNext < 0 || editNext < 0 || delNext < 0 {
		t.Fatalf("missing events: %v", events)
	}
	if !(speechEnd < createNext && createNext < editNext && editNext < delNext) {
		t.Fatalf("wrong progress lifecycle order: %v", events)
	}
}

// TestOutboundQueue_ProgressUnblocksOnSpeechFailure verifies a failing
// multi-chunk speech (chunk 2 returns HTTP 500) still releases the barrier so
// the next agent's progress card is delivered instead of hanging forever.
func TestOutboundQueue_ProgressUnblocksOnSpeechFailure(t *testing.T) {
	multiChunk := strings.Repeat("这是用于验证分片发送失败后解除屏障的测试行内容。\n", 95)
	chunks, attachFull := SplitDiscordMessage(FormatDiscordMarkdownWithWorkspace(multiChunk, "/repo"), 1950)
	if attachFull || len(chunks) < 2 {
		t.Fatalf("expected multi-chunk speech, got %d chunks attachFull=%v", len(chunks), attachFull)
	}

	var (
		mu        sync.Mutex
		speechSeq int
		events    []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		content := decodeWebhookContent(r)
		if strings.Contains(content, "分片发送失败") {
			mu.Lock()
			speechSeq++
			n := speechSeq
			events = append(events, fmt.Sprintf("speech-%d", n))
			mu.Unlock()
			if n == 2 {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
		} else if strings.Contains(content, "after-failed-speech") {
			mu.Lock()
			events = append(events, "progress")
			mu.Unlock()
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg-after-fail"}`))
	}))
	defer srv.Close()

	c, th, ag := newQueuedClient(t, srv)
	ctx := context.Background()

	if _, err := c.SendAgentSpeech(ctx, th, ag, multiChunk, ""); err != nil {
		t.Fatalf("SendAgentSpeech: %v", err)
	}
	id, err := c.SendProgress(ctx, th, ag, "after-failed-speech")
	if err != nil {
		t.Fatalf("SendProgress failed after speech error: %v", err)
	}
	if id != "msg-after-fail" {
		t.Fatalf("got msgID %q, want msg-after-fail", id)
	}
	mustDrain(t, c)

	mu.Lock()
	defer mu.Unlock()
	if len(events) != 3 || events[0] != "speech-1" || events[1] != "speech-2" || events[2] != "progress" {
		t.Fatalf("unexpected event order: %v", events)
	}
}

// TestOutboundQueue_ProgressWaitCancelAndQueueClose verifies cancelling a
// waiting SendProgress or closing the queue unblocks promptly without sending
// progress ahead of an in-flight speech or deadlocking shutdown.
func TestOutboundQueue_ProgressWaitCancelAndQueueClose(t *testing.T) {
	t.Run("context cancel", func(t *testing.T) {
		speechStarted := make(chan struct{})
		releaseSpeech := make(chan struct{})
		var (
			mu          sync.Mutex
			progressHit bool
			once        sync.Once
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			content := decodeWebhookContent(r)
			if strings.Contains(content, "blocked-speech") {
				once.Do(func() { close(speechStarted) })
				<-releaseSpeech
			} else if strings.Contains(content, "cancelled-progress") {
				mu.Lock()
				progressHit = true
				mu.Unlock()
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"msg-1"}`))
		}))
		defer srv.Close()

		c, th, ag := newQueuedClient(t, srv)
		ctx := context.Background()
		if _, err := c.SendAgentSpeech(ctx, th, ag, "blocked-speech", ""); err != nil {
			t.Fatalf("SendAgentSpeech: %v", err)
		}
		<-speechStarted

		pctx, cancel := context.WithCancel(ctx)
		errCh := make(chan error, 1)
		go func() {
			_, err := c.SendProgress(pctx, th, ag, "cancelled-progress")
			errCh <- err
		}()
		time.Sleep(80 * time.Millisecond)
		cancel()

		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				close(releaseSpeech)
				t.Fatalf("expected context.Canceled, got %v", err)
			}
		case <-time.After(2 * time.Second):
			close(releaseSpeech)
			t.Fatal("SendProgress did not return after context cancel")
		}

		close(releaseSpeech)
		mustDrain(t, c)
		mu.Lock()
		defer mu.Unlock()
		if progressHit {
			t.Fatal("cancelled progress card should not have been sent")
		}
	})

	t.Run("queue close", func(t *testing.T) {
		speechStarted := make(chan struct{})
		releaseSpeech := make(chan struct{})
		var (
			mu     sync.Mutex
			events []string
			once   sync.Once
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			content := decodeWebhookContent(r)
			if strings.Contains(content, "blocked-speech") {
				once.Do(func() { close(speechStarted) })
				<-releaseSpeech
				mu.Lock()
				events = append(events, "speech-end")
				mu.Unlock()
			} else if strings.Contains(content, "close-progress") {
				mu.Lock()
				events = append(events, "progress")
				mu.Unlock()
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"msg-1"}`))
		}))
		defer srv.Close()

		c, th, ag := newQueuedClient(t, srv)
		ctx := context.Background()
		if _, err := c.SendAgentSpeech(ctx, th, ag, "blocked-speech", ""); err != nil {
			t.Fatalf("SendAgentSpeech: %v", err)
		}
		<-speechStarted

		errCh := make(chan error, 1)
		go func() {
			_, err := c.SendProgress(ctx, th, ag, "close-progress")
			errCh <- err
		}()
		time.Sleep(80 * time.Millisecond)

		closed := make(chan struct{})
		go func() {
			c.queue().close()
			close(closed)
		}()

		select {
		case err := <-errCh:
			if !errors.Is(err, errOutboundClosed) {
				close(releaseSpeech)
				t.Fatalf("expected errOutboundClosed, got %v", err)
			}
		case <-time.After(2 * time.Second):
			close(releaseSpeech)
			t.Fatal("SendProgress did not return on queue close")
		}

		close(releaseSpeech)
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatal("queue close did not finish")
		}

		mu.Lock()
		defer mu.Unlock()
		if len(events) != 1 || events[0] != "speech-end" {
			t.Fatalf("expected only speech-end after close, got %v", events)
		}
	})

	t.Run("rejected speech releases barrier", func(t *testing.T) {
		gate := make(chan struct{})
		srv, calls := webhookTestServer(t, 0, gate, nil)
		c, th, ag := newQueuedClient(t, srv)
		c.outqSize = 1
		ctx := context.Background()

		// Fill in-flight + 1 buffered slot.
		if _, err := c.SendAgentSpeech(ctx, th, ag, "s1", ""); err != nil {
			t.Fatal(err)
		}
		if _, err := c.SendAgentSpeech(ctx, th, ag, "s2", ""); err != nil {
			t.Fatal(err)
		}
		// Third speech parks on the full lane, then gets cancelled.
		sctx, cancel := context.WithCancel(ctx)
		s3Err := make(chan error, 1)
		go func() {
			_, err := c.SendAgentSpeech(sctx, th, ag, "s3-rejected", "")
			s3Err <- err
		}()
		time.Sleep(80 * time.Millisecond)

		progErr := make(chan error, 1)
		go func() {
			_, err := c.SendProgress(ctx, th, ag, "after-rejected")
			progErr <- err
		}()
		time.Sleep(80 * time.Millisecond)

		cancel()
		if err := <-s3Err; !errors.Is(err, context.Canceled) {
			close(gate)
			t.Fatalf("expected context.Canceled for s3, got %v", err)
		}
		close(gate)
		select {
		case err := <-progErr:
			if err != nil {
				t.Fatalf("SendProgress failed after rejected speech: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("SendProgress hung after rejected speech")
		}
		mustDrain(t, c)

		got := calls()
		if len(got) != 3 {
			t.Fatalf("expected 3 deliveries (s1, s2, after-rejected), got %+v", got)
		}
		for i, w := range []string{"s1", "s2", "after-rejected"} {
			if !strings.Contains(got[i].content, w) {
				t.Fatalf("delivery %d = %q, want %q (all: %+v)", i, got[i].content, w, got)
			}
		}
	})
}
