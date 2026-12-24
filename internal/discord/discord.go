package discord

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"cordloom/internal/activity"
	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/node"
	"cordloom/internal/scheduler"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
	"github.com/bwmarrin/discordgo"
)

const suppressNotificationsFlag = 1 << 12 // Discord SUPPRESS_NOTIFICATIONS

type Client struct {
	cfg     *config.Config
	store   *store.Store
	wsMgr   *workspace.Manager
	nodeMgr *node.Manager
	sched   *scheduler.Scheduler
	coord   *approval.Coordinator
	logger  *slog.Logger

	session    *discordgo.Session
	httpClient *http.Client
	roleMgr    *RoleManager

	whMu      sync.Mutex // serializes per-channel webhook creation
	outqOnce  sync.Once
	outq      *outboundQueue
	outqSize  int           // test override; 0 = outboundLaneQueueSize
	outqDrain time.Duration // test override; 0 = outboundDrainTimeout
	pushOpts  *pushPolicy   // test override; nil = defaultPushPolicy()

	inflight atomic.Int64 // inbound message handling in flight (update idle probe)
}

// queue returns the lazily-created outbound send queue. All Messenger sends
// are serialized per Discord thread through it: agent speech is accepted
// asynchronously while progress/system sends wait for their result, so slow
// Discord I/O never blocks turn completion or execution slots.
func (c *Client) queue() *outboundQueue {
	c.outqOnce.Do(func() {
		c.outq = newOutboundQueue(c.logger, c.outqSize, c.outqDrain)
	})
	return c.outq
}

// PendingOutbound reports queued plus in-flight outbound Discord sends.
// Non-zero means outbound work is still draining — the update idle probe
// treats it as busy.
func (c *Client) PendingOutbound() int {
	return c.queue().depth()
}

// PendingInbound reports human-message handling currently in flight —
// attachment downloads, thread creation and workspace preparation all
// happen before the scheduler sees the message, so they are counted here
// to keep the update idle probe honest. Read-only Discord traffic is not
// counted.
func (c *Client) PendingInbound() int {
	return int(c.inflight.Load())
}

// outboundLaneKey picks the FIFO domain for a thread's outbound messages.
func outboundLaneKey(th store.Thread) string {
	if id := strings.TrimSpace(th.DiscordThreadID); id != "" {
		return "t:" + id
	}
	if id := strings.TrimSpace(th.ID); id != "" {
		return "th:" + id
	}
	return "ch:" + th.ChannelID
}

// outboundProgressLaneKey gives transient progress messages their own lane
// per thread. Progress create/edit/delete stay ordered among themselves and
// edits/deletes never queue behind later agent speeches, while SendProgress
// waits for the thread's already-enqueued formal messages before creating a
// new progress card.
func outboundProgressLaneKey(th store.Thread) string {
	return "progress:" + outboundLaneKey(th)
}

func NewClient(
	cfg *config.Config,
	st *store.Store,
	wsMgr *workspace.Manager,
	sched *scheduler.Scheduler,
	coord *approval.Coordinator,
	logger *slog.Logger,
) (*Client, error) {
	if logger == nil {
		logger = slog.Default()
	}
	c := &Client{
		cfg:        cfg,
		store:      st,
		wsMgr:      wsMgr,
		sched:      sched,
		coord:      coord,
		logger:     logger,
		httpClient: &http.Client{Timeout: 30 * time.Second},
	}

	if strings.TrimSpace(cfg.Discord.BotToken) == "" || strings.Contains(cfg.Discord.BotToken, "YOUR_DISCORD_BOT_TOKEN") {
		return c, nil
	}

	dg, err := discordgo.New("Bot " + cfg.Discord.BotToken)
	if err != nil {
		return nil, fmt.Errorf("create discordgo session: %w", err)
	}
	dg.Identify.Intents = discordgo.IntentsGuilds |
		discordgo.IntentsGuildMessages |
		discordgo.IntentsMessageContent |
		discordgo.IntentsGuildMessageReactions

	dg.AddHandler(c.onMessageCreate)
	dg.AddHandler(c.onReactionAdd)
	dg.AddHandler(c.onInteractionCreate)
	c.session = dg
	c.roleMgr = NewRoleManager(st, dg, logger)
	return c, nil
}

// Roles returns the agent role manager, or nil when no bot token is configured.
func (c *Client) Roles() *RoleManager {
	return c.roleMgr
}

// SetNodeManager configures the multi-machine node registry for remote workspace prep and attachments.
func (c *Client) SetNodeManager(m *node.Manager) {
	c.nodeMgr = m
}

func (c *Client) Start() error {
	if c.session == nil {
		c.logger.Warn("discord bot_token not configured; discord gateway disabled")
		return nil
	}
	return c.session.Open()
}

func (c *Client) Close() error {
	// Drain queued outbound sends before closing the gateway session.
	// queue() forces lazy init under outqOnce, so Close serializes with any
	// in-flight first submit; afterwards every queue() call returns this
	// same closed queue and submissions fail fast instead of leaking a new
	// queue or racing an unset pointer.
	c.queue().close()
	if c.session == nil {
		return nil
	}
	return c.session.Close()
}

// IsAllowedHumanMessage enforces strict anti-loop whitelist filtering (§5).
func IsAllowedHumanMessage(m *discordgo.MessageCreate, humanUserID string) bool {
	if m == nil || m.Message == nil || m.Author == nil {
		return false
	}
	if m.Author.Bot || m.WebhookID != "" {
		return false
	}
	return humanUserID != "" && m.Author.ID == humanUserID
}

func (c *Client) onMessageCreate(s *discordgo.Session, m *discordgo.MessageCreate) {
	if !IsAllowedHumanMessage(m, c.cfg.Discord.HumanUserID) {
		return
	}
	// Count the whole inbound pipeline — attachment downloads, thread
	// creation and workspace preparation all run before the scheduler
	// admission check, so a switch must wait for them to settle.
	c.inflight.Add(1)
	defer c.inflight.Add(-1)
	activity.Touch()
	ctx := context.Background()

	// Final switch freeze: take the persist-only fast path. The message is
	// staged durably (independent of the DB so a backup restore cannot
	// lose it) and, for existing threads, also persisted through the
	// scheduler for immediate dedup; the post-commit drain replays the
	// staged record through this same pipeline.
	if c.sched != nil && c.sched.WritesFrozen() {
		c.handleFrozenInbound(s, m, ctx)
		return
	}

	c.processInbound(s, m, ctx)
}

// processInbound is the full inbound pipeline shared by live gateway
// messages and frozen-record replays: existing-thread routing, bound
// channel handling, control commands, Discord thread creation, workspace
// preparation and scheduler admission.
func (c *Client) processInbound(s *discordgo.Session, m *discordgo.MessageCreate, ctx context.Context) {
	// 1. Is this inside an existing registered thread?
	if th, err := c.store.GetThreadByDiscordID(ctx, m.ChannelID); err == nil {
		nodeID := strings.TrimSpace(th.NodeID)
		content := m.Content
		if nodeID != "" {
			content = c.downloadAttachmentsIntoInbox(ctx, nodeID, th.WorkspacePath, m.Message)
		}
		if err := c.sched.HandleHumanMessage(ctx, th.ID, content, m.ID); err != nil {
			c.logger.Error("handle thread message", "thread_id", th.ID, "err", err)
		}
		return
	}

	// 2. Is this a bound main channel?
	ch, err := c.store.GetChannelByDiscordID(ctx, m.ChannelID)
	if err != nil {
		return // Unbound channel: ignore
	}

	if trimmed := strings.TrimSpace(m.Content); strings.HasPrefix(trimmed, "!") && len(m.Attachments) == 0 {
		fields := strings.Fields(trimmed)
		if len(fields) > 0 && strings.ToLower(fields[0]) == "!remember" {
			note := strings.TrimSpace(strings.TrimPrefix(trimmed, fields[0]))
			if note != "" && c.wsMgr != nil {
				if err := c.wsMgr.AppendChannelMemory(ch.ID, note, workspace.DefaultMemoryMax); err == nil {
					_, _ = s.ChannelMessageSend(m.ChannelID, fmt.Sprintf("已写入频道长期记忆（`MEMORY.md`）：`%s`，新回合将自动生效。", note))
					return
				}
			}
		}
		_, _ = s.ChannelMessageSend(m.ChannelID, "ℹ️ `!stop` / `!status` / `!bypass` / `!reset` 等控制命令请在对应的**任务子区（Thread）**内发送（主频道仅支持 `!remember <内容>` 或直接发任务消息开启新子区）。")
		return
	}

	var exec node.Executor
	if c.nodeMgr != nil {
		var nErr error
		exec, nErr = c.nodeMgr.Get(ch.NodeID)
		if nErr != nil {
			_, _ = s.ChannelMessageSend(m.ChannelID, fmt.Sprintf("⚠️ 该频道绑定的执行节点 `%s` 当前离线，请先在对应机器上启动 `agent-channel worker` 后重试。", node.NormalizeNodeID(ch.NodeID)))
			return
		}
		if ch.LocalWorktreeEnabled && !exec.Info().Capabilities.LocalWorktree {
			_, _ = s.ChannelMessageSend(m.ChannelID, fmt.Sprintf("⚠️ 执行节点 `%s` 版本较旧，不支持托管本地工作树隔离。请升级该 Worker 后重试，已拒绝静默降级为直连模式。", node.NormalizeNodeID(ch.NodeID)))
			return
		}
	}

	title := makeThreadTitle(m.Content)
	dThread, err := s.MessageThreadStartComplex(m.ChannelID, m.ID, &discordgo.ThreadStart{
		Name:                title,
		AutoArchiveDuration: 1440,
	})
	if err != nil {
		c.logger.Error("create discord thread", "channel", m.ChannelID, "err", err)
		return
	}

	threadID := fmt.Sprintf("th-%d", time.Now().UnixNano())
	var prep workspace.PrepareResult
	if exec != nil {
		prep, err = exec.PrepareWorkspace(ctx, threadID, ch)
	} else {
		prep, err = c.wsMgr.Prepare(ctx, threadID, ch)
	}
	if err != nil {
		c.logger.Error("prepare workspace", "thread_id", threadID, "node_id", ch.NodeID, "err", err)
		_, _ = s.ChannelMessageSend(dThread.ID, fmt.Sprintf("[系统错误] 创建工作区失败：%v", err))
		return
	}

	budget := ch.TurnBudget
	if budget <= 0 {
		budget = c.store.GetSettingInt(ctx, "turn_budget", 12)
	}
	th := store.Thread{
		ID:              threadID,
		ChannelID:       ch.ID,
		DiscordThreadID: dThread.ID,
		Title:           title,
		WorkspacePath:   prep.WorkspacePath,
		WorkspaceType:   prep.WorkspaceType,
		BranchName:      prep.BranchName,
		BaseRef:         prep.BaseRef,
		NodeID:          node.NormalizeNodeID(ch.NodeID),
		Status:          "open",
		TurnBudget:      budget,
	}
	if err := c.store.CreateThread(ctx, th); err != nil {
		c.logger.Error("save thread", "thread_id", threadID, "err", err)
		return
	}

	content := c.downloadAttachmentsIntoInbox(ctx, th.NodeID, th.WorkspacePath, m.Message)
	if err := c.sched.HandleHumanMessage(ctx, th.ID, content, m.ID); err != nil {
		c.logger.Error("handle initial thread message", "thread_id", th.ID, "err", err)
	}
}

// handleFrozenInbound stages a human message received while the final
// switch freeze is engaged. EVERY record goes to the durable JSONL staging
// file first — independent of the database, so a pre-upgrade backup
// restore cannot lose it — then, for messages inside an existing thread,
// also through the scheduler (persisted + deduplicated on discord_msg_id;
// the drain's HumanMessageExists check makes the overlap harmless).
// New-channel messages cannot cheaply create their Discord thread/workspace
// during the freeze, so staging + post-commit replay is their only path —
// the user is told it will be handled automatically, never asked to resend.
func (c *Client) handleFrozenInbound(s *discordgo.Session, m *discordgo.MessageCreate, ctx context.Context) {
	if err := c.stageFrozen(m); err != nil {
		c.logger.Error("stage frozen inbound failed", "channel", m.ChannelID, "msg", m.ID, "err", err)
		if s != nil {
			_, _ = s.ChannelMessageSend(m.ChannelID, "⚠️ 系统正在升级且暂存失败，请在重启完成后重新发送本条消息。")
		}
		return
	}
	content := m.Content
	if len(m.Attachments) > 0 {
		content += fmt.Sprintf("\n[系统附注: 系统正在升级，%d 个附件将在重启后随暂存记录自动下载处理]", len(m.Attachments))
	}
	if th, err := c.store.GetThreadByDiscordID(ctx, m.ChannelID); err == nil {
		if err := c.sched.HandleHumanMessage(ctx, th.ID, content, m.ID); err != nil {
			c.logger.Error("handle frozen inbound message", "thread_id", th.ID, "err", err)
		}
	}
	if s != nil {
		_, _ = s.ChannelMessageSend(m.ChannelID, "🔄 系统正在升级并即将重启，本条消息已暂存，将在重启完成后自动处理，无需重发。")
	}
}

func (c *Client) onReactionAdd(_ *discordgo.Session, r *discordgo.MessageReactionAdd) {
	if r == nil || r.UserID != c.cfg.Discord.HumanUserID {
		return
	}
	var status string
	switch r.Emoji.Name {
	case "✅":
		status = "approved"
	case "❌":
		status = "rejected"
	default:
		return
	}
	_, _ = c.coord.DecideByDiscordMsgID(context.Background(), r.MessageID, status)
}

func (c *Client) downloadAttachmentsIntoInbox(ctx context.Context, nodeID, wsPath string, m *discordgo.Message) string {
	content := m.Content
	if len(m.Attachments) == 0 || wsPath == "" {
		return content
	}
	maxBytes := int64(c.cfg.Server.MaxAttachmentMB) * 1024 * 1024
	if maxBytes <= 0 {
		maxBytes = 20 * 1024 * 1024
	}

	isRemote := c.nodeMgr != nil && node.NormalizeNodeID(nodeID) != node.LocalNodeID
	var remoteExec node.Executor
	if isRemote {
		if ex, err := c.nodeMgr.Get(nodeID); err == nil {
			remoteExec = ex
		}
	}

	var notes []string
	for _, att := range m.Attachments {
		if att.Size > int(maxBytes) {
			notes = append(notes, fmt.Sprintf("[系统附注: 附件 %s 超过 %dMB 上限，已跳过下载]", att.Filename, c.cfg.Server.MaxAttachmentMB))
			continue
		}
		if isRemote {
			if remoteExec == nil {
				notes = append(notes, fmt.Sprintf("[系统附注: 附件 %s 写入失败: 执行节点 %s 当前离线]", att.Filename, node.NormalizeNodeID(nodeID)))
				continue
			}
			data, err := c.downloadBytes(ctx, att.URL, maxBytes)
			if err != nil {
				notes = append(notes, fmt.Sprintf("[系统附注: 附件 %s 下载失败: %v]", att.Filename, err))
				continue
			}
			relPath, err := remoteExec.WriteInboxFile(ctx, wsPath, m.ID, att.Filename, data)
			if err != nil {
				notes = append(notes, fmt.Sprintf("[系统附注: 附件 %s 同步至远端节点失败: %v]", att.Filename, err))
				continue
			}
			notes = append(notes, fmt.Sprintf("[系统附注: 人类附带了文件 %s，需要时自行读取]", relPath))
			continue
		}
		absPath, relPath, err := workspace.InboxPath(wsPath, m.ID, att.Filename)
		if err != nil {
			continue
		}
		if err := c.streamDownload(ctx, att.URL, absPath, maxBytes); err != nil {
			_ = os.Remove(absPath)
			notes = append(notes, fmt.Sprintf("[系统附注: 附件 %s 下载失败: %v]", att.Filename, err))
			continue
		}
		notes = append(notes, fmt.Sprintf("[系统附注: 人类附带了文件 %s，需要时自行读取]", relPath))
	}
	if len(notes) > 0 {
		if strings.TrimSpace(content) != "" {
			content += "\n\n"
		}
		content += strings.Join(notes, "\n")
	}
	return content
}

func (c *Client) downloadBytes(ctx context.Context, rawURL string, maxBytes int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("http %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("file exceeds %d bytes", maxBytes)
	}
	return data, nil
}

func (c *Client) streamDownload(ctx context.Context, rawURL, dstPath string, maxBytes int64) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("http %d", resp.StatusCode)
	}
	f, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()

	n, err := io.Copy(f, io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return err
	}
	if n > maxBytes {
		return fmt.Errorf("file exceeds %d bytes", maxBytes)
	}
	return nil
}

// --- scheduler.Messenger implementation ---

func progressBody(text string) string {
	body := strings.TrimSpace(text)
	body = strings.TrimPrefix(body, "⏳ ")
	return TruncateDiscordMarkdown(body, 1900)
}

func (c *Client) SendProgress(ctx context.Context, thread store.Thread, agent store.Agent, text string) (string, error) {
	if c.session == nil {
		return "", nil
	}
	if err := c.queue().waitBarrier(ctx, outboundLaneKey(thread)); err != nil {
		return "", err
	}
	var msgID string
	err := c.queue().submitSync(ctx, outboundProgressLaneKey(thread), outboundItem{
		desc: "progress",
		run: func(ctx context.Context) error {
			whURL, err := c.ensureWebhook(ctx, thread.ChannelID)
			if err != nil {
				return err
			}
			id, err := c.webhookSendWithUnarchive(ctx, thread.ChannelID, whURL, thread.DiscordThreadID, webhookUsername(agent), agent.AvatarURL, progressBody(text), suppressNotificationsFlag, "", "")
			msgID = id
			return err
		},
	})
	return msgID, err
}

func (c *Client) EditProgress(ctx context.Context, thread store.Thread, _ store.Agent, discordMsgID, text string) error {
	if c.session == nil || discordMsgID == "" {
		return nil
	}
	return c.queue().submitSync(ctx, outboundProgressLaneKey(thread), outboundItem{
		desc: "progress edit",
		run: func(ctx context.Context) error {
			whURL, err := c.ensureWebhook(ctx, thread.ChannelID)
			if err != nil {
				return err
			}
			return c.webhookEditWithUnarchive(ctx, thread.ChannelID, whURL, thread.DiscordThreadID, discordMsgID, progressBody(text))
		},
	})
}

func (c *Client) DeleteProgress(ctx context.Context, thread store.Thread, discordMsgID string) error {
	if c.session == nil || discordMsgID == "" {
		return nil
	}
	return c.queue().submitSync(ctx, outboundProgressLaneKey(thread), outboundItem{
		desc: "progress delete",
		run: func(ctx context.Context) error {
			whURL, err := c.ensureWebhook(ctx, thread.ChannelID)
			if err != nil {
				return err
			}
			return c.webhookDeleteWithUnarchive(ctx, thread.ChannelID, whURL, thread.DiscordThreadID, discordMsgID)
		},
	})
}

// SendAgentSpeech enqueues the formatted speech on the thread's outbound
// lane and returns once it is accepted — the actual Discord send happens on
// the lane worker, so slow webhook I/O never blocks turn completion or
// releases of the execution slot. There is no per-message Discord ID to
// return; callers that need IDs use SendProgress.
func (c *Client) SendAgentSpeech(ctx context.Context, thread store.Thread, agent store.Agent, cleanText, badge string) (string, error) {
	if c.session == nil {
		return "", nil
	}
	rawFull := strings.TrimSpace(cleanText)
	if badge != "" {
		if rawFull != "" {
			rawFull += "\n\n" + badge
		} else {
			rawFull = badge
		}
	}
	if rawFull == "" {
		rawFull = "（无输出内容）"
	}

	formatted := FormatDiscordMarkdownWithWorkspace(rawFull, thread.WorkspacePath)
	chunks, attachFull := SplitDiscordMessage(formatted, 1950)
	username := webhookUsername(agent)
	channelID, threadID := thread.ChannelID, thread.DiscordThreadID
	avatarURL := agent.AvatarURL
	err := c.queue().submit(ctx, outboundLaneKey(thread), outboundItem{
		desc:    "agent speech",
		barrier: true,
		run: func(ctx context.Context) error {
			_, err := c.sendSpeechChunks(ctx, channelID, threadID, username, avatarURL, formatted, chunks, attachFull, badge, rawFull)
			return err
		},
	})
	if err != nil {
		return "", err
	}
	return "", nil
}

func (c *Client) sendSpeechChunks(ctx context.Context, channelID, threadID, username, avatarURL, formatted string, chunks []string, attachFull bool, badge, rawFull string) (string, error) {
	whURL, err := c.ensureWebhook(ctx, channelID)
	if err != nil {
		return "", err
	}
	if !attachFull {
		var lastID string
		for _, chunk := range chunks {
			id, err := c.webhookSendWithUnarchive(ctx, channelID, whURL, threadID, username, avatarURL, chunk, 0, "", "")
			if err != nil {
				return lastID, err
			}
			lastID = id
		}
		return lastID, nil
	}

	summary := TruncateDiscordMarkdown(formatted, 1500) + "\n\n（完整内容超过分段上限，详见附件 `response.md`）"
	if badge != "" && !strings.Contains(summary, badge) {
		summary += "\n" + badge
	}
	return c.webhookSendWithUnarchive(ctx, channelID, whURL, threadID, username, avatarURL, summary, 0, "response.md", rawFull)
}

func (c *Client) SendSystemMessage(_ context.Context, thread store.Thread, text string) error {
	if c.session == nil {
		return nil
	}
	formatted := FormatDiscordMarkdownWithWorkspace(text, thread.WorkspacePath)
	chunks, _ := SplitDiscordMessage(formatted, 1950)
	channelID := thread.DiscordThreadID
	return c.queue().submitSync(context.Background(), outboundLaneKey(thread), outboundItem{
		desc:    "system message",
		barrier: true,
		run: func(ctx context.Context) error {
			for _, chunk := range chunks {
				_, err := c.session.ChannelMessageSend(channelID, chunk)
				if isArchivedThreadErr(err) {
					if unErr := c.unarchiveThread(channelID); unErr == nil {
						_, err = c.session.ChannelMessageSend(channelID, chunk)
					}
				}
				if err != nil {
					return err
				}
			}
			return nil
		},
	})
}

// --- approval.Notifier implementation ---

func (c *Client) SendApprovalPrompt(ctx context.Context, threadID, approvalID, actionDesc string) (string, error) {
	if c.session == nil {
		return "", nil
	}
	th, err := c.store.GetThread(ctx, threadID)
	if err != nil {
		return "", err
	}
	note := ""
	if c.sched != nil {
		snap := c.sched.QueueStatus(ctx)
		for _, t := range snap.Threads {
			if t.ThreadID != threadID && t.WaitReason != "" {
				note = "\n⏳ 当前并发队列有其他频道任务正在等待此槽位释放。"
				break
			}
		}
	}
	content := fmt.Sprintf("⚠️ **高风险操作需要批准**（ID: `%s`）\n> %s%s\n请点击 ✅ 批准 或 ❌ 拒绝。", approvalID, actionDesc, note)
	msg, err := c.session.ChannelMessageSend(th.DiscordThreadID, content)
	if isArchivedThreadErr(err) {
		if unErr := c.unarchiveThread(th.DiscordThreadID); unErr == nil {
			msg, err = c.session.ChannelMessageSend(th.DiscordThreadID, content)
		}
	}
	if err != nil {
		return "", err
	}
	_ = c.session.MessageReactionAdd(th.DiscordThreadID, msg.ID, "✅")
	_ = c.session.MessageReactionAdd(th.DiscordThreadID, msg.ID, "❌")
	return msg.ID, nil
}

func (c *Client) UpdateApprovalPrompt(ctx context.Context, threadID, discordMsgID, actionDesc, status string) error {
	if c.session == nil || discordMsgID == "" {
		return nil
	}
	th, err := c.store.GetThread(ctx, threadID)
	if err != nil {
		return err
	}
	label := status
	switch status {
	case "approved":
		label = "✅ 已批准"
	case "rejected":
		label = "❌ 已拒绝"
	case "timeout":
		label = "⏱️ 已超时（按拒绝处理）"
	case "cancelled":
		label = "🚫 已取消"
	}
	content := fmt.Sprintf("⚠️ **高风险操作审批结果：%s**\n> %s", label, actionDesc)
	_, err = c.session.ChannelMessageEdit(th.DiscordThreadID, discordMsgID, content)
	if isArchivedThreadErr(err) {
		if unErr := c.unarchiveThread(th.DiscordThreadID); unErr == nil {
			_, err = c.session.ChannelMessageEdit(th.DiscordThreadID, discordMsgID, content)
		}
	}
	return err
}

// --- Webhook HTTP helpers with explicit ?thread_id= and 50083 retry ---

func (c *Client) ensureWebhook(ctx context.Context, channelID string) (string, error) {
	ch, err := c.store.GetChannel(ctx, channelID)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(ch.WebhookURL) != "" {
		return ch.WebhookURL, nil
	}

	c.whMu.Lock()
	defer c.whMu.Unlock()

	ch, err = c.store.GetChannel(ctx, channelID)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(ch.WebhookURL) != "" {
		return ch.WebhookURL, nil
	}
	if c.session == nil {
		return "", fmt.Errorf("discord session not initialized")
	}

	wh, err := c.session.WebhookCreate(ch.DiscordChannelID, "agent-channel", "")
	if err != nil {
		return "", fmt.Errorf("create webhook on channel %s: %w", ch.DiscordChannelID, err)
	}
	whURL := fmt.Sprintf("https://discord.com/api/v10/webhooks/%s/%s", wh.ID, wh.Token)
	if err := c.store.UpdateChannelWebhook(ctx, ch.ID, whURL); err != nil {
		return "", err
	}
	return whURL, nil
}

func (c *Client) recreateWebhook(ctx context.Context, channelID, failedURL string) (string, error) {
	c.whMu.Lock()
	defer c.whMu.Unlock()

	ch, err := c.store.GetChannel(ctx, channelID)
	if err != nil {
		return "", err
	}
	if cur := strings.TrimSpace(ch.WebhookURL); cur != "" && cur != strings.TrimSpace(failedURL) {
		return cur, nil
	}
	if c.session == nil {
		return "", fmt.Errorf("discord session not initialized")
	}

	wh, err := c.session.WebhookCreate(ch.DiscordChannelID, "agent-channel", "")
	if err != nil {
		return "", fmt.Errorf("recreate webhook on channel %s: %w", ch.DiscordChannelID, err)
	}
	whURL := fmt.Sprintf("https://discord.com/api/v10/webhooks/%s/%s", wh.ID, wh.Token)
	if err := c.store.UpdateChannelWebhook(ctx, ch.ID, whURL); err != nil {
		return "", err
	}
	c.logger.Warn("recreated invalid discord webhook", "component", "discord", "channel_id", ch.ID, "discord_channel_id", ch.DiscordChannelID)
	return whURL, nil
}

func (c *Client) webhookSendWithUnarchive(ctx context.Context, channelID, whURL, threadID, username, avatarURL, content string, flags int, fileName, fileContent string) (string, error) {
	id, status, body, err := c.webhookSend(ctx, whURL, threadID, username, avatarURL, content, flags, fileName, fileContent)
	if err != nil && isDiscord10015(status, body) && channelID != "" {
		if newURL, rErr := c.recreateWebhook(ctx, channelID, whURL); rErr == nil {
			whURL = newURL
			id, status, body, err = c.webhookSend(ctx, whURL, threadID, username, avatarURL, content, flags, fileName, fileContent)
		}
	}
	if err != nil && isDiscord50083(status, body) {
		if unErr := c.unarchiveThread(threadID); unErr == nil {
			id, _, _, err = c.webhookSend(ctx, whURL, threadID, username, avatarURL, content, flags, fileName, fileContent)
		}
	}
	return id, err
}

func (c *Client) webhookEditWithUnarchive(ctx context.Context, channelID, whURL, threadID, msgID, content string) error {
	status, body, err := c.webhookEdit(ctx, whURL, threadID, msgID, content)
	if err != nil && isDiscord10015(status, body) && channelID != "" {
		_, _ = c.recreateWebhook(ctx, channelID, whURL)
		return err
	}
	if err != nil && isDiscord50083(status, body) {
		if unErr := c.unarchiveThread(threadID); unErr == nil {
			_, _, err = c.webhookEdit(ctx, whURL, threadID, msgID, content)
		}
	}
	return err
}

func (c *Client) webhookDeleteWithUnarchive(ctx context.Context, channelID, whURL, threadID, msgID string) error {
	status, body, err := c.webhookDelete(ctx, whURL, threadID, msgID)
	if err != nil && isDiscord10015(status, body) && channelID != "" {
		_, _ = c.recreateWebhook(ctx, channelID, whURL)
		return err
	}
	if err != nil && isDiscord50083(status, body) {
		if unErr := c.unarchiveThread(threadID); unErr == nil {
			_, _, err = c.webhookDelete(ctx, whURL, threadID, msgID)
		}
	}
	return err
}

func (c *Client) webhookSend(ctx context.Context, whURL, threadID, username, avatarURL, content string, flags int, fileName, fileContent string) (string, int, []byte, error) {
	endpoint := fmt.Sprintf("%s?wait=true&thread_id=%s", strings.TrimRight(whURL, "/"), url.QueryEscape(threadID))
	payload := map[string]any{
		"content":  content,
		"username": username,
	}
	publicBase := ""
	if c.cfg != nil {
		publicBase = c.cfg.Server.WebUIPublicURL
	}
	if resolved := resolveWebhookAvatarURL(avatarURL, publicBase); resolved != "" {
		payload["avatar_url"] = resolved
	}
	if flags != 0 {
		payload["flags"] = flags
	}

	var req *http.Request
	var err error
	if fileName == "" {
		b, _ := json.Marshal(payload)
		req, err = http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(b))
		if err != nil {
			return "", 0, nil, err
		}
		req.Header.Set("Content-Type", "application/json")
	} else {
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		pj, _ := json.Marshal(payload)
		_ = mw.WriteField("payload_json", string(pj))
		part, err := mw.CreateFormFile("files[0]", fileName)
		if err != nil {
			return "", 0, nil, err
		}
		_, _ = io.WriteString(part, fileContent)
		_ = mw.Close()
		req, err = http.NewRequestWithContext(ctx, http.MethodPost, endpoint, &buf)
		if err != nil {
			return "", 0, nil, err
		}
		req.Header.Set("Content-Type", mw.FormDataContentType())
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", 0, nil, err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", resp.StatusCode, respBody, fmt.Errorf("webhook send http %d: %s", resp.StatusCode, string(respBody))
	}
	var out struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(respBody, &out)
	return out.ID, resp.StatusCode, respBody, nil
}

func (c *Client) webhookEdit(ctx context.Context, whURL, threadID, msgID, content string) (int, []byte, error) {
	endpoint := fmt.Sprintf("%s/messages/%s?thread_id=%s", strings.TrimRight(whURL, "/"), url.PathEscape(msgID), url.QueryEscape(threadID))
	b, _ := json.Marshal(map[string]any{"content": content})
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, endpoint, bytes.NewReader(b))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, respBody, fmt.Errorf("webhook edit http %d: %s", resp.StatusCode, string(respBody))
	}
	return resp.StatusCode, respBody, nil
}

func (c *Client) webhookDelete(ctx context.Context, whURL, threadID, msgID string) (int, []byte, error) {
	endpoint := fmt.Sprintf("%s/messages/%s?thread_id=%s", strings.TrimRight(whURL, "/"), url.PathEscape(msgID), url.QueryEscape(threadID))
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint, nil)
	if err != nil {
		return 0, nil, err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, respBody, fmt.Errorf("webhook delete http %d: %s", resp.StatusCode, string(respBody))
	}
	return resp.StatusCode, respBody, nil
}

func (c *Client) unarchiveThread(threadID string) error {
	if c.session == nil {
		return nil
	}
	archived := false
	_, err := c.session.ChannelEditComplex(threadID, &discordgo.ChannelEdit{
		Archived: &archived,
	})
	return err
}

func isArchivedThreadErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "50083")
}

func isDiscord50083(status int, body []byte) bool {
	return status == 400 && strings.Contains(string(body), "50083")
}

func isDiscord10015(status int, body []byte) bool {
	return status == http.StatusNotFound && strings.Contains(string(body), "10015")
}

func resolveWebhookAvatarURL(raw, publicBase string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.HasPrefix(raw, "https://") || strings.HasPrefix(raw, "http://") {
		return raw
	}
	if strings.HasPrefix(raw, "/avatars/") {
		base := strings.TrimRight(strings.TrimSpace(publicBase), "/")
		if strings.HasPrefix(base, "https://") || strings.HasPrefix(base, "http://") {
			return base + raw
		}
	}
	return ""
}

// MaskWebhookURL hides the secret token portion of a Discord webhook URL.
func MaskWebhookURL(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	idx := strings.LastIndex(raw, "/")
	if idx <= 0 {
		return "***"
	}
	return raw[:idx+1] + "***"
}

const discordWebhookUsernameMax = 80 // Discord webhook username limit (characters)

// webhookUsername renders the webhook speaker label as "Agent名（模型名）".
// The model suffix is omitted when no concrete model is known (empty or
// placeholder values like "default"); the result is truncated to Discord's
// 80-character username limit, keeping the agent name intact where possible.
func webhookUsername(agent store.Agent) string {
	name := strings.TrimSpace(agent.Name)
	if name == "" {
		name = "agent"
	}
	model := webhookModelSuffix(agent.Model)
	if model == "" {
		return truncateRunes(name, discordWebhookUsernameMax)
	}
	budget := discordWebhookUsernameMax - utf8.RuneCountInString(name) - 2 // （ ）
	if budget <= 0 {
		return truncateRunes(name, discordWebhookUsernameMax)
	}
	if mr := []rune(model); len(mr) > budget {
		model = string(mr[:budget])
	}
	if model == "" {
		return name
	}
	return name + "（" + model + "）"
}

func webhookModelSuffix(raw string) string {
	m := strings.TrimSpace(raw)
	m = strings.TrimSpace(strings.TrimPrefix(m, "models/"))
	if m == "" || strings.EqualFold(m, "default") {
		return ""
	}
	return m
}

func truncateRunes(s string, max int) string {
	if utf8.RuneCountInString(s) <= max {
		return s
	}
	return string([]rune(s)[:max])
}

func makeThreadTitle(content string) string {
	line := strings.TrimSpace(strings.Split(content, "\n")[0])
	if line == "" {
		return "新任务"
	}
	r := []rune(line)
	if len(r) > 50 {
		return string(r[:50])
	}
	return line
}
