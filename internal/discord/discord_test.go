package discord

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/runtime"
	"cordloom/internal/scheduler"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
	"github.com/bwmarrin/discordgo"
)

func TestWhitelistFiltering(t *testing.T) {
	human := &discordgo.MessageCreate{Message: &discordgo.Message{
		Author: &discordgo.User{ID: "123", Bot: false},
	}}
	if !IsAllowedHumanMessage(human, "123") {
		t.Fatalf("expected human allowed")
	}
	if IsAllowedHumanMessage(human, "999") {
		t.Fatalf("expected non-owner rejected")
	}
	botMsg := &discordgo.MessageCreate{Message: &discordgo.Message{
		Author: &discordgo.User{ID: "123", Bot: true},
	}}
	if IsAllowedHumanMessage(botMsg, "123") {
		t.Fatalf("expected bot rejected")
	}
	whMsg := &discordgo.MessageCreate{Message: &discordgo.Message{
		WebhookID: "wh-1",
		Author:    &discordgo.User{ID: "123", Bot: false},
	}}
	if IsAllowedHumanMessage(whMsg, "123") {
		t.Fatalf("expected webhook rejected")
	}
}

func TestSplitAndMask(t *testing.T) {
	if got := MaskWebhookURL("https://discord.com/api/v10/webhooks/111/secretToken"); got != "https://discord.com/api/v10/webhooks/111/***" {
		t.Fatalf("unexpected masked webhook: %s", got)
	}

	shortChunks, attach := SplitDiscordMessage("a\nb\nc", 10)
	if attach || len(shortChunks) != 1 {
		t.Fatalf("expected 1 chunk, got %d attach=%v", len(shortChunks), attach)
	}

	huge := strings.Repeat("line\n", 60)
	_, attachHuge := SplitDiscordMessage(huge, 40)
	if !attachHuge {
		t.Fatalf("expected attachFull=true for >3 chunks")
	}
}

func TestWebhookQueryThreadIDAndSuppressFlag(t *testing.T) {
	var mu sync.Mutex
	var calls []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls = append(calls, r.Method+" "+r.URL.String())
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg-99"}`))
	}))
	defer srv.Close()

	c := &Client{httpClient: srv.Client()}
	wh := srv.URL + "/webhooks/1/tok"
	id, _, _, err := c.webhookSend(context.Background(), wh, "th-77", "执行者", "", "hello", suppressNotificationsFlag, "", "")
	if err != nil || id != "msg-99" {
		t.Fatalf("webhookSend failed: id=%s err=%v", id, err)
	}
	if _, _, err := c.webhookEdit(context.Background(), wh, "th-77", "msg-99", "edit"); err != nil {
		t.Fatalf("webhookEdit failed: %v", err)
	}
	if _, _, err := c.webhookDelete(context.Background(), wh, "th-77", "msg-99"); err != nil {
		t.Fatalf("webhookDelete failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 3 {
		t.Fatalf("expected 3 calls, got %v", calls)
	}
	for _, call := range calls {
		if !strings.Contains(call, "thread_id=th-77") {
			t.Fatalf("expected thread_id=th-77 in %q", call)
		}
	}
	_ = store.Thread{}
}

func TestWebhookUsername(t *testing.T) {
	longName := strings.Repeat("长", 90)
	name70 := strings.Repeat("名", 70)
	cases := []struct {
		name  string
		agent store.Agent
		want  string
	}{
		{"configured model", store.Agent{Name: "规划者", Model: "gpt-6.3-astra"}, "规划者（gpt-6.3-astra）"},
		{"no model", store.Agent{Name: "规划者"}, "规划者"},
		{"default placeholder", store.Agent{Name: "规划者", Model: "default"}, "规划者"},
		{"DEFAULT placeholder", store.Agent{Name: "规划者", Model: "DEFAULT"}, "规划者"},
		{"models/default placeholder", store.Agent{Name: "规划者", Model: "models/default"}, "规划者"},
		{"models/ empty suffix", store.Agent{Name: "规划者", Model: "models/"}, "规划者"},
		{"blank model", store.Agent{Name: "规划者", Model: "   "}, "规划者"},
		{"gemini prefix stripped", store.Agent{Name: "规划者", Model: "models/gemini-2.5-pro"}, "规划者（gemini-2.5-pro）"},
		{"empty name falls back", store.Agent{Model: "m"}, "agent（m）"},
		{"overlong name truncated", store.Agent{Name: longName, Model: "m"}, strings.Repeat("长", 80)},
		{"model truncated to fit", store.Agent{Name: name70, Model: strings.Repeat("模", 30)}, name70 + "（" + strings.Repeat("模", 8) + "）"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := webhookUsername(tc.agent)
			if got != tc.want {
				t.Fatalf("webhookUsername(%+v) = %q, want %q", tc.agent, got, tc.want)
			}
			if utf8.RuneCountInString(got) > discordWebhookUsernameMax {
				t.Fatalf("username exceeds %d runes: %d", discordWebhookUsernameMax, utf8.RuneCountInString(got))
			}
		})
	}
}

func TestSendProgressAndSpeech_UsernameIncludesModel(t *testing.T) {
	var mu sync.Mutex
	var usernames []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var username string
		ct := r.Header.Get("Content-Type")
		if strings.HasPrefix(ct, "multipart/form-data") {
			if err := r.ParseMultipartForm(4 << 20); err == nil {
				var payload struct {
					Username string `json:"username"`
				}
				_ = json.Unmarshal([]byte(r.FormValue("payload_json")), &payload)
				username = payload.Username
			}
		} else {
			var payload struct {
				Username string `json:"username"`
			}
			_ = json.NewDecoder(r.Body).Decode(&payload)
			username = payload.Username
		}
		mu.Lock()
		usernames = append(usernames, username)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg-x"}`))
	}))
	defer srv.Close()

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

	c := &Client{
		store:      st,
		session:    &discordgo.Session{},
		httpClient: srv.Client(),
	}
	th := store.Thread{
		ID:              "th-1",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-1",
		WorkspacePath:   "/repo",
	}
	ag := store.Agent{ID: "ag-1", Name: "规划者", Model: "gpt-6.3-astra"}
	agNoModel := store.Agent{ID: "ag-2", Name: "执行者"}

	if _, err := c.SendProgress(ctx, th, ag, "⏳ 思考中"); err != nil {
		t.Fatalf("SendProgress failed: %v", err)
	}
	if _, err := c.SendAgentSpeech(ctx, th, ag, "短回复", ""); err != nil {
		t.Fatalf("SendAgentSpeech short failed: %v", err)
	}
	multiChunk := strings.Repeat("这是一段用于验证多段回复用户名一致性的中文测试行。\n", 95)
	if _, err := c.SendAgentSpeech(ctx, th, ag, multiChunk, ""); err != nil {
		t.Fatalf("SendAgentSpeech multiChunk failed: %v", err)
	}
	huge := strings.Repeat("这是一个很长的输出段落内容，用于触发超过三段的附件模式。\n", 260)
	if _, err := c.SendAgentSpeech(ctx, th, ag, huge, ""); err != nil {
		t.Fatalf("SendAgentSpeech huge failed: %v", err)
	}
	if _, err := c.SendAgentSpeech(ctx, th, agNoModel, "无模型回复", ""); err != nil {
		t.Fatalf("SendAgentSpeech no-model failed: %v", err)
	}
	if !c.queue().waitIdle(10 * time.Second) {
		t.Fatal("outbound queue did not drain")
	}

	mu.Lock()
	defer mu.Unlock()
	want := []string{
		"规划者（gpt-6.3-astra）", // progress
		"规划者（gpt-6.3-astra）", // short speech
		"规划者（gpt-6.3-astra）", // multi-chunk speech chunk 1
		"规划者（gpt-6.3-astra）", // multi-chunk speech chunk 2
		"规划者（gpt-6.3-astra）", // huge speech attachment fallback
		"执行者",                // no model -> bare name
	}
	if len(usernames) != len(want) {
		t.Fatalf("expected %d webhook calls, got %v", len(want), usernames)
	}
	for i, w := range want {
		if usernames[i] != w {
			t.Fatalf("call %d username = %q, want %q", i, usernames[i], w)
		}
	}
}

func TestSendAgentSpeech_FormatsDiscordMarkdownAndPreservesRawAttachment(t *testing.T) {
	var mu sync.Mutex
	type captured struct {
		content  string
		fileName string
		fileBody string
	}
	var got []captured

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ct := r.Header.Get("Content-Type")
		var c captured
		if strings.HasPrefix(ct, "multipart/form-data") {
			if err := r.ParseMultipartForm(4 << 20); err != nil {
				t.Fatalf("parse multipart: %v", err)
			}
			var payload struct {
				Content string `json:"content"`
			}
			_ = json.Unmarshal([]byte(r.FormValue("payload_json")), &payload)
			c.content = payload.Content
			f, fh, err := r.FormFile("files[0]")
			if err == nil {
				defer f.Close()
				b, _ := io.ReadAll(f)
				c.fileName = fh.Filename
				c.fileBody = string(b)
			}
		} else {
			var payload struct {
				Content string `json:"content"`
			}
			_ = json.NewDecoder(r.Body).Decode(&payload)
			c.content = payload.Content
		}
		mu.Lock()
		got = append(got, c)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg-1"}`))
	}))
	defer srv.Close()

	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	ctx := context.Background()
	err = st.CreateChannel(ctx, store.Channel{
		ID:               "ch-1",
		DiscordChannelID: "dc-1",
		Name:             "proj",
		WebhookURL:       srv.URL + "/webhooks/1/tok",
	})
	if err != nil {
		t.Fatalf("create channel: %v", err)
	}

	c := &Client{
		store:      st,
		session:    &discordgo.Session{},
		httpClient: srv.Client(),
	}
	th := store.Thread{
		ID:              "th-1",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-1",
		WorkspacePath:   "/repo",
	}
	ag := store.Agent{ID: "ag-1", Name: "规划者"}

	// Case 1: Normal message converts table & file:// link
	short := "参考 [main.go](file:///repo/cmd/main.go#L12)\n\n| A | B |\n|---|---|\n| 1 | 2 |"
	if _, err := c.SendAgentSpeech(ctx, th, ag, short, "↳ 汇报完成"); err != nil {
		t.Fatalf("SendAgentSpeech short failed: %v", err)
	}

	// Case 2: Huge message (>3 chunks) sends formatted summary + raw response.md
	huge := "#### 详情\n| Col1 | Col2 |\n|---|---|\n| val | [a.go](file:///repo/a.go) |\n\n" + strings.Repeat("这是一个很长的输出段落内容，用于触发超过三段的附件模式。\n", 260)
	if _, err := c.SendAgentSpeech(ctx, th, ag, huge, "↳ 汇报完成"); err != nil {
		t.Fatalf("SendAgentSpeech huge failed: %v", err)
	}
	if !c.queue().waitIdle(10 * time.Second) {
		t.Fatal("outbound queue did not drain")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("expected 2 webhook calls, got %d", len(got))
	}
	if !strings.Contains(got[0].content, "`cmd/main.go:12`") || !strings.Contains(got[0].content, "```text") {
		t.Fatalf("expected formatted link and code table in discord message, got:\n%s", got[0].content)
	}
	if strings.Contains(got[0].content, "file:///repo") {
		t.Fatalf("raw file:// link leaked to discord:\n%s", got[0].content)
	}
	if got[1].fileName != "response.md" {
		t.Fatalf("expected response.md attachment, got %q", got[1].fileName)
	}
	if !strings.Contains(got[1].fileBody, "#### 详情") || !strings.Contains(got[1].fileBody, "file:///repo/a.go") {
		t.Fatalf("expected raw markdown preserved in response.md attachment, got:\n%s", got[1].fileBody[:200])
	}
	if strings.Contains(got[1].content, "#### 详情") {
		t.Fatalf("expected summary formatted for discord (not raw ####), got:\n%s", got[1].content)
	}
}

// TestSendAgentSpeech_UnpairedBacktickDoesNotHang reproduces the production
// hang: agent speech containing an unpaired backtick used to spin forever in
// formatInlineMarkdown, blocking the Discord send and pinning the run slot.
func TestSendAgentSpeech_UnpairedBacktickDoesNotHang(t *testing.T) {
	var mu sync.Mutex
	var contents []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var payload struct {
			Content string `json:"content"`
		}
		if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data") {
			if err := r.ParseMultipartForm(4 << 20); err == nil {
				_ = json.Unmarshal([]byte(r.FormValue("payload_json")), &payload)
			}
		} else {
			_ = json.NewDecoder(r.Body).Decode(&payload)
		}
		mu.Lock()
		contents = append(contents, payload.Content)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"msg-1"}`))
	}))
	defer srv.Close()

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

	// The screenshot scenario: work finished, reply text carries a stray
	// unpaired backtick (e.g. a truncated inline-code example).
	text := "已完成修复，详见 `internal/discord/markdown.go:523` 处。\n\n注意：上面的 ` 只是示例说明，没有闭合。"
	done := make(chan error, 1)
	go func() {
		_, err := c.SendAgentSpeech(ctx, th, ag, text, "↳ 汇报完成")
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("SendAgentSpeech failed: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("SendAgentSpeech hung on unpaired backtick")
	}
	if !c.queue().waitIdle(10 * time.Second) {
		t.Fatal("outbound queue did not drain")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(contents) == 0 {
		t.Fatal("expected at least one webhook call")
	}
	if !strings.Contains(contents[len(contents)-1], "只是示例说明") {
		t.Fatalf("expected speech content delivered, got:\n%s", contents[len(contents)-1])
	}
}

type noopSchedulerMessenger struct{}

func (noopSchedulerMessenger) SendProgress(_ context.Context, _ store.Thread, _ store.Agent, _ string) (string, error) {
	return "", nil
}
func (noopSchedulerMessenger) EditProgress(_ context.Context, _ store.Thread, _ store.Agent, _, _ string) error {
	return nil
}
func (noopSchedulerMessenger) DeleteProgress(_ context.Context, _ store.Thread, _ string) error {
	return nil
}
func (noopSchedulerMessenger) SendAgentSpeech(_ context.Context, _ store.Thread, _ store.Agent, _, _ string) (string, error) {
	return "", nil
}
func (noopSchedulerMessenger) SendSystemMessage(_ context.Context, _ store.Thread, _ string) error {
	return nil
}

// Inbound message handling — attachment download included — must register
// as in-flight work for the update idle probe, so a switch cannot slip
// through while a download is mid-flight between samples.
func TestOnMessageCreateCountsInboundDuringAttachmentDownload(t *testing.T) {
	ctx := context.Background()
	st, err := store.Open(filepath.Join(t.TempDir(), "db", "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Discord:  config.DiscordConfig{HumanUserID: "human-1"},
		Server:   config.ServerConfig{MaxAttachmentMB: 20},
		Defaults: config.Defaults{MaxConcurrentRuns: 1, TurnBudget: 12},
		SeedChannels: []config.SeedChannel{
			{DiscordChannelID: "dc-1", Name: "dev"},
		},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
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

	release := make(chan struct{})
	fileSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		<-release
		_, _ = w.Write([]byte("attachment-bytes"))
	}))
	defer fileSrv.Close()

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
		wsMgr:      workspace.NewManager(t.TempDir()),
		httpClient: fileSrv.Client(),
		logger:     slog.Default(),
	}

	msg := &discordgo.MessageCreate{Message: &discordgo.Message{
		ID:        "m-att-1",
		ChannelID: "dc-1",
		Content:   "看看这个附件",
		Author:    &discordgo.User{ID: "human-1"},
		Attachments: []*discordgo.MessageAttachment{
			{ID: "att-1", Filename: "a.txt", URL: fileSrv.URL + "/a.txt", Size: 10},
		},
	}}

	handled := make(chan struct{})
	go func() {
		defer close(handled)
		c.onMessageCreate(nil, msg)
	}()

	// While the download is blocked the inbound counter must be non-zero.
	deadline := time.Now().Add(3 * time.Second)
	for c.PendingInbound() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := c.PendingInbound(); got != 1 {
		t.Fatalf("PendingInbound=%d want 1 during attachment download", got)
	}

	close(release)
	select {
	case <-handled:
	case <-time.After(5 * time.Second):
		t.Fatal("onMessageCreate did not finish")
	}
	if got := c.PendingInbound(); got != 0 {
		t.Fatalf("PendingInbound=%d want 0 after handling", got)
	}

	// The message was persisted and the attachment landed in the inbox.
	msgs, err := st.ListThreadMessages(ctx, "th-1", 20)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, m := range msgs {
		if m.AuthorType == "human" && strings.Contains(m.Content, "附带了文件") {
			found = true
		}
	}
	if !found {
		t.Fatal("attachment note missing from persisted message")
	}
	matches, _ := filepath.Glob(filepath.Join(wsPath, workspace.InboxDirName, "*a.txt"))
	if len(matches) == 0 {
		t.Fatal("attachment file not written to workspace inbox")
	}
}

// While the final switch freeze is engaged, inbound messages on an existing
// thread must be persisted immediately (deduplicated, with an explicit
// attachment note) WITHOUT downloading attachments or admitting work — the
// post-restart resume scan re-drives them.
func TestFrozenInboundPersistsWithoutDownloads(t *testing.T) {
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
		SeedChannels: []config.SeedChannel{
			{DiscordChannelID: "dc-1", Name: "dev"},
		},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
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

	// Any attachment fetch during the freeze is a bug: fail loudly.
	fileSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("attachment downloaded while writes were frozen")
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer fileSrv.Close()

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
	sched.FreezeWrites()

	c := &Client{
		cfg:        cfg,
		store:      st,
		sched:      sched,
		wsMgr:      workspace.NewManager(t.TempDir()),
		httpClient: fileSrv.Client(),
		logger:     slog.Default(),
	}

	msg := &discordgo.MessageCreate{Message: &discordgo.Message{
		ID:        "m-frz-1",
		ChannelID: "dc-1",
		Content:   "冻结期间到达的消息",
		Author:    &discordgo.User{ID: "human-1"},
		Attachments: []*discordgo.MessageAttachment{
			{ID: "att-1", Filename: "a.txt", URL: fileSrv.URL + "/a.txt", Size: 10},
		},
	}}
	c.onMessageCreate(nil, msg)

	msgs, err := st.ListThreadMessages(ctx, "th-1", 20)
	if err != nil {
		t.Fatal(err)
	}
	var human *store.Message
	for i := range msgs {
		if msgs[i].AuthorType == "human" {
			human = &msgs[i]
		}
	}
	if human == nil {
		t.Fatal("frozen inbound message was not persisted")
	}
	if !strings.Contains(human.Content, "附件将在重启后随暂存记录自动下载处理") {
		t.Fatalf("persisted content missing staged-attachment note: %q", human.Content)
	}
	// The message must ALSO be staged in the DB-independent JSONL file —
	// that is what survives a pre-upgrade backup restore.
	staged, err := readFrozenRecords(filepath.Join(filepath.Dir(dbPath), "frozen-inbound.jsonl"))
	if err != nil || len(staged) != 1 {
		t.Fatalf("frozen staging records = %v err=%v", staged, err)
	}
	if staged[0].MessageID != "m-frz-1" || staged[0].ChannelID != "dc-1" ||
		len(staged[0].Attachments) != 1 || staged[0].Attachments[0].Filename != "a.txt" {
		t.Fatalf("staged record wrong: %+v", staged[0])
	}
	if human.DiscordMsgID != "m-frz-1" {
		t.Fatalf("discord_msg_id=%q want m-frz-1 (dedup boundary)", human.DiscordMsgID)
	}
	// No turn may be admitted while frozen.
	runs, _ := st.ListRuns(ctx, "th-1", 10)
	if len(runs) != 0 {
		t.Fatalf("runs created while frozen: %d", len(runs))
	}
	// Duplicate delivery dedups even on the frozen path.
	c.onMessageCreate(nil, msg)
	msgs, _ = st.ListThreadMessages(ctx, "th-1", 20)
	humanCount := 0
	for _, m := range msgs {
		if m.AuthorType == "human" {
			humanCount++
		}
	}
	if humanCount != 1 {
		t.Fatalf("duplicate frozen delivery inserted again: human=%d", humanCount)
	}
}
