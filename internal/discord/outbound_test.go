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
// lane are delivered in submission order. Progress uses a separate lane, so
// it may interleave but must still be delivered exactly once.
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
	// Speech lane FIFO: relative order of the three speeches is preserved.
	var speechOrder []string
	progressCount := 0
	for _, g := range got {
		if strings.Contains(g.content, "speech-") {
			speechOrder = append(speechOrder, g.content)
		}
		if strings.Contains(g.content, "progress-delta") {
			progressCount++
		}
	}
	want := []string{"speech-alpha", "speech-beta", "speech-gamma"}
	if len(speechOrder) != len(want) {
		t.Fatalf("expected 3 speeches in order, got %+v", speechOrder)
	}
	for i, w := range want {
		if !strings.Contains(speechOrder[i], w) {
			t.Fatalf("speech %d = %q, want %q (all: %+v)", i, speechOrder[i], w, got)
		}
	}
	if progressCount != 1 {
		t.Fatalf("expected exactly 1 progress delivery, got %d: %+v", progressCount, got)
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
