package discord

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/runtime"
	"cordloom/internal/scheduler"
	"cordloom/internal/store"
	"cordloom/internal/workspace"

	"github.com/bwmarrin/discordgo"
)

// frozenDrainFixture wires a Client whose Discord REST calls are served
// by an httptest fake: GET message returns a canned human message, POST
// endpoints ack empty.
func frozenDrainFixture(t *testing.T, canned map[string]string) (*Client, *store.Store, func() int, string) {
	t.Helper()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db", "test.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	cfg := &config.Config{
		Discord:  config.DiscordConfig{HumanUserID: "human-1"},
		Server:   config.ServerConfig{MaxAttachmentMB: 20, DBPath: dbPath},
		Defaults: config.Defaults{MaxConcurrentRuns: 1, TurnBudget: 12},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateChannel(ctx, store.Channel{
		ID: "ch-1", DiscordChannelID: "dc-1", Name: "dev",
	}); err != nil {
		t.Fatal(err)
	}
	wsPath := t.TempDir()
	if err := st.CreateThread(ctx, store.Thread{
		ID: "th-1", ChannelID: "ch-1", DiscordThreadID: "dc-1", Title: "task",
		WorkspacePath: wsPath, WorkspaceType: "empty", NodeID: "local",
		Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}

	var gets int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/messages/") {
			atomic.AddInt32(&gets, 1)
			// /api/v9/channels/{cid}/messages/{mid}
			parts := strings.Split(r.URL.Path, "/")
			mid := parts[len(parts)-1]
			if body, ok := canned[mid]; ok {
				if strings.HasPrefix(body, "@http:") {
					var code int
					_, _ = fmt.Sscanf(body, "@http:%d", &code)
					w.WriteHeader(code)
					_, _ = w.Write([]byte(`{"message":"err","code":0}`))
					return
				}
				_, _ = w.Write([]byte(body))
				return
			}
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"Unknown Message","code":10008}`))
			return
		}
		// Acknowledge everything else (message sends, typing, etc).
		_, _ = w.Write([]byte(`{"id":"ack","channel_id":"dc-1"}`))
	}))
	t.Cleanup(srv.Close)

	sess, err := discordgo.New("Bot test-token")
	if err != nil {
		t.Fatal(err)
	}
	u, _ := url.Parse(srv.URL)
	sess.Client = &http.Client{Transport: rewriteTransport{target: u, base: http.DefaultTransport}}

	mockRT := runtime.NewMockRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return "done\n```action\n{\"action\":\"report\",\"summary\":\"ok\"}\n```", nil
	})
	coord := approval.NewCoordinator(st, nil)
	sched := scheduler.New(st, map[string]runtime.Runtime{"mock": mockRT}, coord, noopSchedulerMessenger{}, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})

	c := &Client{
		cfg:        cfg,
		store:      st,
		sched:      sched,
		session:    sess,
		wsMgr:      workspace.NewManager(t.TempDir()),
		httpClient: srv.Client(),
		logger:     slog.Default(),
	}
	return c, st, func() int { return int(atomic.LoadInt32(&gets)) }, dbPath
}

func cannedMessage(id, channelID, content string) string {
	b, _ := json.Marshal(map[string]any{
		"id": id, "channel_id": channelID, "content": content,
		"author": map[string]any{"id": "human-1", "username": "u", "bot": false},
	})
	return string(b)
}

// A staged record is replayed through the normal pipeline after the freeze
// lifts: fresh message fetched, routed into the existing thread, persisted
// and deduplicated — and the staging file is drained.
func TestFrozenDrainReplaysStagedMessage(t *testing.T) {
	c, st, gets, dbPath := frozenDrainFixture(t, map[string]string{
		"m-drain-1": cannedMessage("m-drain-1", "dc-1", "升级期间的任务消息"),
	})
	ctx := context.Background()
	path := filepath.Join(filepath.Dir(dbPath), "frozen-inbound.jsonl")
	if err := rewriteFrozenRecords(path, []FrozenRecord{{
		ChannelID: "dc-1", MessageID: "m-drain-1", Content: "升级期间的任务消息", StagedAt: time.Now().Unix(),
	}}); err != nil {
		t.Fatal(err)
	}

	c.DrainFrozenInbound(ctx)

	if n := gets(); n != 1 {
		t.Fatalf("expected 1 message fetch, got %d", n)
	}
	// Staging file drained.
	if recs, _ := readFrozenRecords(path); len(recs) != 0 {
		t.Fatalf("staging file not drained: %+v", recs)
	}
	// Message persisted under th-1 via the normal pipeline.
	msgs, err := st.ListThreadMessages(ctx, "th-1", 20)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, m := range msgs {
		if m.DiscordMsgID == "m-drain-1" && m.AuthorType == "human" {
			found = true
		}
	}
	if !found {
		t.Fatal("replayed message not persisted")
	}
	// The turn was admitted (drain runs unfrozen).
	deadline := time.Now().Add(5 * time.Second)
	for {
		runs, _ := st.ListRuns(ctx, "th-1", 10)
		if len(runs) > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("replayed message never admitted a run")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// A record whose Discord message ID is already in the messages table is
// dropped WITHOUT any fetch — covers the freeze-time DB persist overlapping
// the staged copy, and post-restore dedup.
func TestFrozenDrainDedupsAlreadyPersisted(t *testing.T) {
	c, st, gets, dbPath := frozenDrainFixture(t, nil)
	ctx := context.Background()
	// Persist the human message directly (as the freeze fast path would).
	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-1", AuthorType: "human", AuthorID: "human",
		Kind: "speech", Content: "dup", DiscordMsgID: "m-dup-1",
	}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(filepath.Dir(dbPath), "frozen-inbound.jsonl")
	if err := rewriteFrozenRecords(path, []FrozenRecord{{
		ChannelID: "dc-1", MessageID: "m-dup-1", Content: "dup", StagedAt: time.Now().Unix(),
	}}); err != nil {
		t.Fatal(err)
	}

	c.DrainFrozenInbound(ctx)

	if n := gets(); n != 0 {
		t.Fatalf("deduped record still fetched from Discord: %d", n)
	}
	if recs, _ := readFrozenRecords(path); len(recs) != 0 {
		t.Fatalf("deduped record not dropped: %+v", recs)
	}
	// Exactly one human message — no double-processing.
	msgs, _ := st.ListThreadMessages(ctx, "th-1", 20)
	human := 0
	for _, m := range msgs {
		if m.AuthorType == "human" {
			human++
		}
	}
	if human != 1 {
		t.Fatalf("human messages=%d want 1", human)
	}
}

// A transient fetch failure keeps the record staged for the next boot;
// a 404 (deleted message) drops it.
func TestFrozenDrainKeepsOnFetchErrorDropsOn404(t *testing.T) {
	c, _, _, dbPath := frozenDrainFixture(t, map[string]string{
		"m-500": "@http:500",
	})
	ctx := context.Background()
	path := filepath.Join(filepath.Dir(dbPath), "frozen-inbound.jsonl")
	recs := []FrozenRecord{
		{ChannelID: "dc-1", MessageID: "m-404", Content: "x", StagedAt: time.Now().Unix()}, // unknown → 404 → drop
		{ChannelID: "dc-1", MessageID: "m-500", Content: "y", StagedAt: time.Now().Unix()}, // 500 → keep
	}
	if err := rewriteFrozenRecords(path, recs); err != nil {
		t.Fatal(err)
	}

	c.DrainFrozenInbound(ctx)

	left, err := readFrozenRecords(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 1 || left[0].MessageID != "m-500" {
		t.Fatalf("expected only m-500 to remain staged, got %+v", left)
	}
}
