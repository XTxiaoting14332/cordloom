package discord

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"cordloom/internal/scheduler"
	"cordloom/internal/store"
	"github.com/bwmarrin/discordgo"
)

// pushRetryCustomIDPrefix prefixes the button custom_id carrying the
// single-use retry token: "push_retry:<token>".
const pushRetryCustomIDPrefix = "push_retry:"

// pushRetryComponents builds the ActionsRow carrying the Primary
// "重试推送" button for the last chunk of a push-timeout message.
func pushRetryComponents(token string) []discordgo.MessageComponent {
	return []discordgo.MessageComponent{
		discordgo.ActionsRow{
			Components: []discordgo.MessageComponent{
				discordgo.Button{
					Style:    discordgo.PrimaryButton,
					Label:    "重试推送",
					CustomID: pushRetryCustomIDPrefix + token,
				},
			},
		},
	}
}

// SendPushTimeoutMessage posts a push-timeout notice on the thread's outbound
// lane (same bounded/retry policy as SendPushMessage) with a Primary
// "重试推送" button attached to the last chunk. It returns the Discord
// message ID so the caller can later clear the button via
// ClearPushRetryButton.
func (c *Client) SendPushTimeoutMessage(ctx context.Context, thread store.Thread, token, text string) (string, error) {
	if c.session == nil {
		return "", nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	policy := c.effectivePushPolicy()
	sendCtx, cancelSend := context.WithTimeout(ctx, policy.sendTimeout)
	defer cancelSend()

	channelID := thread.DiscordThreadID
	if err := sendCtx.Err(); err != nil {
		return "", c.failPush(channelID, ctxErrToPushError(err, false, 0, 0, 0))
	}

	formatted := FormatDiscordMarkdownWithWorkspace(text, thread.WorkspacePath)
	chunks, _ := SplitDiscordMessage(formatted, 1950)
	components := pushRetryComponents(token)

	var (
		enqueued atomic.Bool
		inFlight atomic.Bool
		msgID    atomic.Value
	)
	err := c.queue().submitPush(sendCtx, outboundLaneKey(thread), outboundItem{
		desc:       "push timeout message",
		barrier:    true,
		skipErrLog: true,
		run: func(queueCtx context.Context) error {
			enqueued.Store(true)
			if err := sendCtx.Err(); err != nil {
				return ctxErrToPushError(err, false, 0, len(chunks), 0)
			}
			reqCtx, cancelReq := mergeContext(queueCtx, sendCtx)
			defer cancelReq()
			id, err := c.sendPushChunks(reqCtx, policy, channelID, chunks, components, &inFlight)
			if id != "" {
				msgID.Store(id)
			}
			return err
		},
	})
	if err == nil {
		if v, ok := msgID.Load().(string); ok {
			return v, nil
		}
		return "", nil
	}

	var pErr *pushSendError
	if errors.As(err, &pErr) {
		return "", c.failPush(channelID, pErr)
	}
	if !enqueued.Load() && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
		return "", c.failPush(channelID, ctxErrToPushError(err, false, 0, len(chunks), 0))
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return "", c.failPush(channelID, ctxErrToPushError(err, inFlight.Load(), 0, len(chunks), 0))
	}
	return "", c.failPush(channelID, &pushSendError{
		kind:  pushErrEnqueueFailed,
		total: len(chunks),
		msg:   c.redactPushText(err.Error()),
		cause: err,
	})
}

// ClearPushRetryButton removes all components (the retry button) from the
// given Discord message via a direct REST PATCH, keeping the message text.
// An archived thread (HTTP 400 + code 50083) is unarchived once and retried.
func (c *Client) ClearPushRetryButton(ctx context.Context, thread store.Thread, discordMsgID string) error {
	if c.session == nil || discordMsgID == "" {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	policy := c.effectivePushPolicy()
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, policy.requestTimeout)
		defer cancel()
	}

	channelID := thread.DiscordThreadID
	status, body, err := c.patchMessageComponents(ctx, policy.requestTimeout, channelID, discordMsgID)
	if err != nil && isDiscord50083(status, body) {
		if unErr := c.unarchiveThreadCtx(ctx, policy.requestTimeout, channelID); unErr == nil {
			status, body, err = c.patchMessageComponents(ctx, policy.requestTimeout, channelID, discordMsgID)
		}
	}
	if err != nil {
		c.pushLogger().Warn("discord clear push retry button failed",
			"component", "discord",
			"channel_id", channelID,
			"msg_id", discordMsgID,
			"status", status,
			"err", c.redactPushText(err.Error()))
	}
	return err
}

// patchMessageComponents issues one PATCH /channels/{id}/messages/{msg}
// with an empty components array.
func (c *Client) patchMessageComponents(ctx context.Context, reqTimeout time.Duration, channelID, msgID string) (int, []byte, error) {
	payload := []byte(`{"components":[]}`)
	endpoint := discordgo.EndpointChannelMessage(channelID, msgID)

	attemptCtx, cancel := context.WithTimeout(ctx, reqTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodPatch, endpoint, strings.NewReader(string(payload)))
	if err != nil {
		return 0, nil, err
	}
	c.applyDiscordHeaders(req, true)

	resp, err := c.pushHTTPClient().Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, pushMaxErrorBodyBytes))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return resp.StatusCode, respBody, fmt.Errorf("clear components http %d: %s", resp.StatusCode, c.redactPushText(string(respBody)))
	}
	return resp.StatusCode, respBody, nil
}

// interactionUserID resolves the clicking user for both guild (Member) and
// DM (User) interactions.
func interactionUserID(i *discordgo.InteractionCreate) string {
	if i == nil || i.Interaction == nil {
		return ""
	}
	if i.User != nil {
		return i.User.ID
	}
	if i.Member != nil && i.Member.User != nil {
		return i.Member.User.ID
	}
	return ""
}

func (c *Client) respondInteraction(s *discordgo.Session, i *discordgo.InteractionCreate, resp *discordgo.InteractionResponse) {
	if err := s.InteractionRespond(i.Interaction, resp); err != nil {
		c.pushLogger().Warn("discord interaction respond failed",
			"component", "discord",
			"custom_id", i.MessageComponentData().CustomID,
			"err", c.redactPushText(err.Error()))
	}
}

func ephemeralInteractionResponse(content string) *discordgo.InteractionResponse {
	return &discordgo.InteractionResponse{
		Type: discordgo.InteractionResponseChannelMessageWithSource,
		Data: &discordgo.InteractionResponseData{
			Content: content,
			Flags:   discordgo.MessageFlagsEphemeral,
		},
	}
}

// clearRetryButtonResponse acknowledges the click by updating the original
// message with an empty components array — the text stays, the button goes.
func clearRetryButtonResponse() *discordgo.InteractionResponse {
	return &discordgo.InteractionResponse{
		Type: discordgo.InteractionResponseUpdateMessage,
		Data: &discordgo.InteractionResponseData{
			Components: []discordgo.MessageComponent{},
		},
	}
}

// onInteractionCreate handles component interactions. Only the configured
// human user's "push_retry:<token>" clicks are honored; every other
// interaction type or foreign button is ignored.
func (c *Client) onInteractionCreate(s *discordgo.Session, i *discordgo.InteractionCreate) {
	if i == nil || i.Interaction == nil || i.Type != discordgo.InteractionMessageComponent {
		return
	}
	data := i.MessageComponentData()
	if !strings.HasPrefix(data.CustomID, pushRetryCustomIDPrefix) {
		return
	}
	token := strings.TrimPrefix(data.CustomID, pushRetryCustomIDPrefix)

	humanID := ""
	if c.cfg != nil {
		humanID = c.cfg.Discord.HumanUserID
	}
	if uid := interactionUserID(i); uid == "" || uid != humanID {
		c.respondInteraction(s, i, ephemeralInteractionResponse("仅授权用户可以操作此按钮。"))
		return
	}
	if c.sched != nil && c.sched.WritesFrozen() {
		c.respondInteraction(s, i, ephemeralInteractionResponse("系统正在升级，暂时无法重试推送，请稍后再试。"))
		return
	}
	if c.sched == nil {
		c.respondInteraction(s, i, clearRetryButtonResponse())
		return
	}

	err := c.sched.RetryTimedOutPush(context.Background(), token)
	switch {
	case err == nil:
		// The push pipeline posts its own progress/terminal notices; just
		// retire the button.
		c.respondInteraction(s, i, clearRetryButtonResponse())
	case errors.Is(err, scheduler.ErrPushRetryBusy):
		// Keep the button: the record was not consumed, so the user can
		// click again once the in-flight push or freeze clears.
		c.respondInteraction(s, i, ephemeralInteractionResponse("当前有推送正在进行或系统繁忙，请稍后再试。"))
	default:
		// Invalid or already-consumed token: retire the dead button.
		c.respondInteraction(s, i, clearRetryButtonResponse())
	}
}
