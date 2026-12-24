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

	"cordloom/internal/config"
	"cordloom/internal/scheduler"
	"cordloom/internal/store"
	"github.com/bwmarrin/discordgo"
)

func TestSendPushTimeoutMessage_ButtonOnLastChunkReturnsID(t *testing.T) {
	var mu sync.Mutex
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/messages") {
			b, _ := io.ReadAll(r.Body)
			mu.Lock()
			bodies = append(bodies, string(b))
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"msg-42"}`))
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	u, _ := url.Parse(srv.URL)
	sess, err := discordgo.New("Bot test-token")
	if err != nil {
		t.Fatal(err)
	}
	sess.Client = &http.Client{Transport: rewriteTransport{target: u, base: http.DefaultTransport}}

	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	c := &Client{store: st, session: sess, httpClient: srv.Client()}
	th := store.Thread{ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dth-1", WorkspacePath: "/repo"}

	// Long text forces multiple chunks; only the last may carry the button.
	text := strings.Repeat("推送超时了。", 400)
	id, err := c.SendPushTimeoutMessage(context.Background(), th, "tok-abc", text)
	if err != nil {
		t.Fatalf("SendPushTimeoutMessage: %v", err)
	}
	if id != "msg-42" {
		t.Fatalf("expected msg id msg-42, got %q", id)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) < 2 {
		t.Fatalf("expected multi-chunk send, got %d requests", len(bodies))
	}
	for i, b := range bodies[:len(bodies)-1] {
		if strings.Contains(b, "push_retry:") {
			t.Fatalf("chunk %d unexpectedly carries retry button: %s", i, b)
		}
	}
	last := bodies[len(bodies)-1]
	if !strings.Contains(last, `"custom_id":"push_retry:tok-abc"`) {
		t.Fatalf("last chunk missing retry button custom_id: %s", last)
	}
	if !strings.Contains(last, "重试推送") {
		t.Fatalf("last chunk missing button label: %s", last)
	}
}

func TestClearPushRetryButton_PatchesEmptyComponents(t *testing.T) {
	var mu sync.Mutex
	var method, path, body string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		method, path, body = r.Method, r.URL.Path, string(b)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"msg-9"}`))
	}))
	t.Cleanup(srv.Close)

	u, _ := url.Parse(srv.URL)
	sess, err := discordgo.New("Bot test-token")
	if err != nil {
		t.Fatal(err)
	}
	sess.Client = &http.Client{Transport: rewriteTransport{target: u, base: http.DefaultTransport}}
	c := &Client{session: sess, httpClient: srv.Client()}
	th := store.Thread{DiscordThreadID: "dth-1"}

	if err := c.ClearPushRetryButton(context.Background(), th, "msg-9"); err != nil {
		t.Fatalf("ClearPushRetryButton: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if method != http.MethodPatch {
		t.Fatalf("expected PATCH, got %s", method)
	}
	if !strings.HasSuffix(path, "/channels/dth-1/messages/msg-9") {
		t.Fatalf("unexpected path %s", path)
	}
	if !strings.Contains(body, `"components":[]`) {
		t.Fatalf("expected empty components payload, got %s", body)
	}
}

func TestClearPushRetryButton_50083UnarchivesAndRetries(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	var bodies []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.Path)
		bodies = append(bodies, string(b))
		n := len(calls)
		mu.Unlock()
		if n == 1 {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"message":"The resource is being rate limited","code":50083}`))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"ok"}`))
	}))
	t.Cleanup(srv.Close)

	u, _ := url.Parse(srv.URL)
	sess, err := discordgo.New("Bot test-token")
	if err != nil {
		t.Fatal(err)
	}
	sess.Client = &http.Client{Transport: rewriteTransport{target: u, base: http.DefaultTransport}}
	c := &Client{session: sess, httpClient: srv.Client()}
	th := store.Thread{DiscordThreadID: "dth-1"}

	if err := c.ClearPushRetryButton(context.Background(), th, "msg-9"); err != nil {
		t.Fatalf("ClearPushRetryButton: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 3 {
		t.Fatalf("expected PATCH, unarchive PATCH, PATCH retry; got %v", calls)
	}
	if !strings.HasSuffix(calls[0], "/channels/dth-1/messages/msg-9") {
		t.Fatalf("unexpected first call %s", calls[0])
	}
	if !strings.HasSuffix(calls[1], "/channels/dth-1") || strings.Contains(calls[1], "messages") {
		t.Fatalf("expected unarchive call, got %s", calls[1])
	}
	if calls[2] != calls[0] {
		t.Fatalf("expected retried message PATCH, got %s", calls[2])
	}
	if !strings.Contains(bodies[2], `"components":[]`) {
		t.Fatalf("retry body missing empty components: %s", bodies[2])
	}
}

type interactionRecorder struct {
	mu    sync.Mutex
	resps []map[string]any
	paths []string
}

func setupInteractionEnv(t *testing.T, sched *scheduler.Scheduler, humanID string) (*Client, *interactionRecorder) {
	t.Helper()
	rec := &interactionRecorder{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/interactions/") && strings.HasSuffix(r.URL.Path, "/callback") {
			var resp map[string]any
			b, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(b, &resp)
			rec.mu.Lock()
			rec.paths = append(rec.paths, r.URL.Path)
			rec.resps = append(rec.resps, resp)
			rec.mu.Unlock()
			w.WriteHeader(http.StatusNoContent)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(srv.Close)

	u, _ := url.Parse(srv.URL)
	sess, err := discordgo.New("Bot test-token")
	if err != nil {
		t.Fatal(err)
	}
	sess.Client = &http.Client{Transport: rewriteTransport{target: u, base: http.DefaultTransport}}

	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	c := &Client{
		cfg:     &config.Config{Discord: config.DiscordConfig{HumanUserID: humanID}},
		store:   st,
		session: sess,
		sched:   sched,
	}
	return c, rec
}

func makeComponentInteraction(customID, userID string) *discordgo.InteractionCreate {
	return &discordgo.InteractionCreate{
		Interaction: &discordgo.Interaction{
			ID:        "int-1",
			Token:     "tok-1",
			Type:      discordgo.InteractionMessageComponent,
			ChannelID: "dth-1",
			Data: discordgo.MessageComponentInteractionData{
				CustomID: customID,
			},
			Member: &discordgo.Member{
				User: &discordgo.User{ID: userID},
			},
		},
	}
}

func (r *interactionRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.resps)
}

func (r *interactionRecorder) last() map[string]any {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.resps[len(r.resps)-1]
}

func TestOnInteractionCreate_IgnoresNonRetryAndForeign(t *testing.T) {
	c, rec := setupInteractionEnv(t, nil, "human-1")

	// Non-component interaction type.
	c.onInteractionCreate(c.session, &discordgo.InteractionCreate{Interaction: &discordgo.Interaction{
		ID: "int-x", Token: "t", Type: discordgo.InteractionApplicationCommand,
	}})
	// Component with unrelated custom_id.
	c.onInteractionCreate(c.session, makeComponentInteraction("other:btn", "human-1"))
	// push_retry click with nil scheduler clears the (dead) button.
	c.onInteractionCreate(c.session, makeComponentInteraction("push_retry:", "human-1"))
	if rec.count() != 1 {
		t.Fatalf("expected exactly one response (nil-sched clear), got %d", rec.count())
	}
	resp := rec.last()
	if resp["type"] != float64(discordgo.InteractionResponseUpdateMessage) {
		t.Fatalf("expected UpdateMessage response, got %v", resp["type"])
	}
	data, _ := resp["data"].(map[string]any)
	comps, _ := data["components"].([]any)
	if comps == nil || len(comps) != 0 {
		t.Fatalf("expected empty components array, got %v", data["components"])
	}
}

func TestOnInteractionCreate_WrongUserGetsEphemeral(t *testing.T) {
	c, rec := setupInteractionEnv(t, nil, "human-1")
	c.onInteractionCreate(c.session, makeComponentInteraction("push_retry:tok", "intruder"))
	if rec.count() != 1 {
		t.Fatalf("expected one response, got %d", rec.count())
	}
	resp := rec.last()
	if resp["type"] != float64(discordgo.InteractionResponseChannelMessageWithSource) {
		t.Fatalf("expected ephemeral message response, got %v", resp["type"])
	}
	data, _ := resp["data"].(map[string]any)
	if data["flags"] != float64(discordgo.MessageFlagsEphemeral) {
		t.Fatalf("expected ephemeral flag, got %v", data["flags"])
	}
}

func TestOnInteractionCreate_FrozenGetsEphemeral(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	sched := scheduler.New(st, nil, nil, nil, t.TempDir())
	sched.FreezeWrites()

	c, rec := setupInteractionEnv(t, sched, "human-1")
	c.onInteractionCreate(c.session, makeComponentInteraction("push_retry:tok", "human-1"))
	if rec.count() != 1 {
		t.Fatalf("expected one response, got %d", rec.count())
	}
	data, _ := rec.last()["data"].(map[string]any)
	if data["flags"] != float64(discordgo.MessageFlagsEphemeral) {
		t.Fatalf("expected ephemeral busy/frozen notice, got %v", rec.last())
	}
}

func TestOnInteractionCreate_InvalidTokenClearsButton(t *testing.T) {
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	sched := scheduler.New(st, nil, nil, nil, t.TempDir())

	c, rec := setupInteractionEnv(t, sched, "human-1")
	c.onInteractionCreate(c.session, makeComponentInteraction("push_retry:dead-token", "human-1"))
	if rec.count() != 1 {
		t.Fatalf("expected one response, got %d", rec.count())
	}
	resp := rec.last()
	if resp["type"] != float64(discordgo.InteractionResponseUpdateMessage) {
		t.Fatalf("expected UpdateMessage for invalid token, got %v", resp["type"])
	}
	data, _ := resp["data"].(map[string]any)
	comps, ok := data["components"].([]any)
	if !ok || len(comps) != 0 {
		t.Fatalf("expected empty components to clear button, got %v", data["components"])
	}
}
