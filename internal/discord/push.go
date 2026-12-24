package discord

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"cordloom/internal/logging"
	"cordloom/internal/store"
	"github.com/bwmarrin/discordgo"
)

const (
	defaultPushSendTimeout    = 15 * time.Second
	defaultPushRequestTimeout = 5 * time.Second
	defaultPushMaxRetries     = 2
	defaultPushBaseBackoff    = 200 * time.Millisecond
	defaultPushMaxBackoff     = 2 * time.Second
	pushMaxErrorBodyBytes     = 64 << 10
)

type pushPolicy struct {
	sendTimeout    time.Duration
	requestTimeout time.Duration
	maxRetries     int
	baseBackoff    time.Duration
	maxBackoff     time.Duration
}

func defaultPushPolicy() pushPolicy {
	return pushPolicy{
		sendTimeout:    defaultPushSendTimeout,
		requestTimeout: defaultPushRequestTimeout,
		maxRetries:     defaultPushMaxRetries,
		baseBackoff:    defaultPushBaseBackoff,
		maxBackoff:     defaultPushMaxBackoff,
	}
}

func (c *Client) effectivePushPolicy() pushPolicy {
	if c.pushOpts == nil {
		return defaultPushPolicy()
	}
	p := *c.pushOpts
	if p.sendTimeout <= 0 {
		p.sendTimeout = defaultPushSendTimeout
	}
	if p.requestTimeout <= 0 {
		p.requestTimeout = defaultPushRequestTimeout
	}
	if p.maxRetries < 0 {
		p.maxRetries = 0
	}
	if p.baseBackoff <= 0 {
		p.baseBackoff = defaultPushBaseBackoff
	}
	if p.maxBackoff <= 0 {
		p.maxBackoff = defaultPushMaxBackoff
	}
	if p.maxBackoff < p.baseBackoff {
		p.maxBackoff = p.baseBackoff
	}
	return p
}

type pushErrorKind string

const (
	pushErrRetryable      pushErrorKind = "retryable"
	pushErrPermanent      pushErrorKind = "permanent"
	pushErrOutcomeUnknown pushErrorKind = "outcome_unknown"
	pushErrTimeout        pushErrorKind = "timeout"
	pushErrCanceled       pushErrorKind = "cancelled"
	pushErrEnqueueFailed  pushErrorKind = "enqueue_failed"
	pushErrArchived       pushErrorKind = "archived"
)

type pushSendError struct {
	kind     pushErrorKind
	status   int
	code     int
	chunk    int
	total    int
	attempts int
	msg      string
	cause    error
}

func (e *pushSendError) Error() string {
	var b strings.Builder
	b.WriteString("discord push send failed (")
	b.WriteString(string(e.kind))
	if e.status > 0 {
		fmt.Fprintf(&b, ", http %d", e.status)
	}
	if e.code > 0 {
		fmt.Fprintf(&b, ", code %d", e.code)
	}
	if e.total > 0 {
		fmt.Fprintf(&b, ", chunk %d/%d", e.chunk, e.total)
	}
	if e.attempts > 0 {
		fmt.Fprintf(&b, ", attempts %d", e.attempts)
	}
	b.WriteString(")")
	if e.msg != "" {
		b.WriteString(": ")
		b.WriteString(e.msg)
	}
	return b.String()
}

func (e *pushSendError) Unwrap() error {
	return e.cause
}

// SendPushMessage sends push progress or terminal notifications on the
// thread's outbound FIFO lane with a barrier, Markdown formatting, and
// archived-thread recovery. Unlike SendSystemMessage, enqueue, wait, and each
// HTTP request are strictly bounded by ctx and policy timeouts, expired items
// are skipped before issuing HTTP requests, and only explicitly retryable
// failures are retried with finite backoff (without stacking discordgo's
// built-in 429/502 retries or blocking on its non-cancellable ratelimiter).
func (c *Client) SendPushMessage(ctx context.Context, thread store.Thread, text string) error {
	if c.session == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	policy := c.effectivePushPolicy()
	sendCtx, cancelSend := context.WithTimeout(ctx, policy.sendTimeout)
	defer cancelSend()

	channelID := thread.DiscordThreadID
	if err := sendCtx.Err(); err != nil {
		return c.failPush(channelID, ctxErrToPushError(err, false, 0, 0, 0))
	}

	formatted := FormatDiscordMarkdownWithWorkspace(text, thread.WorkspacePath)
	chunks, _ := SplitDiscordMessage(formatted, 1950)

	var (
		enqueued atomic.Bool
		inFlight atomic.Bool
	)
	err := c.queue().submitPush(sendCtx, outboundLaneKey(thread), outboundItem{
		desc:       "push message",
		barrier:    true,
		skipErrLog: true,
		run: func(queueCtx context.Context) error {
			enqueued.Store(true)
			if err := sendCtx.Err(); err != nil {
				return ctxErrToPushError(err, false, 0, len(chunks), 0)
			}
			reqCtx, cancelReq := mergeContext(queueCtx, sendCtx)
			defer cancelReq()
			_, err := c.sendPushChunks(reqCtx, policy, channelID, chunks, nil, &inFlight)
			return err
		},
	})
	if err == nil {
		return nil
	}

	var pErr *pushSendError
	if errors.As(err, &pErr) {
		return c.failPush(channelID, pErr)
	}
	if !enqueued.Load() && (errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)) {
		return c.failPush(channelID, ctxErrToPushError(err, false, 0, len(chunks), 0))
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return c.failPush(channelID, ctxErrToPushError(err, inFlight.Load(), 0, len(chunks), 0))
	}
	return c.failPush(channelID, &pushSendError{
		kind:  pushErrEnqueueFailed,
		total: len(chunks),
		msg:   c.redactPushText(err.Error()),
		cause: err,
	})
}

func (c *Client) sendPushChunks(reqCtx context.Context, policy pushPolicy, channelID string, chunks []string, lastComponents []discordgo.MessageComponent, inFlight *atomic.Bool) (string, error) {
	total := len(chunks)
	var lastMsgID string
	for i, chunk := range chunks {
		var comps []discordgo.MessageComponent
		if i == total-1 {
			comps = lastComponents
		}
		id, err := c.sendPushChunkWithRetry(reqCtx, policy, channelID, chunk, comps, i+1, total, inFlight)
		if err != nil {
			return lastMsgID, err
		}
		lastMsgID = id
	}
	return lastMsgID, nil
}

func (c *Client) sendPushChunkWithRetry(reqCtx context.Context, policy pushPolicy, channelID, content string, components []discordgo.MessageComponent, chunkIdx, total int, inFlight *atomic.Bool) (string, error) {
	logger := c.pushLogger()
	unarchived := false
	transientAttempts := 0
	totalAttempts := 0

	for {
		if err := reqCtx.Err(); err != nil {
			return "", ctxErrToPushError(err, false, chunkIdx, total, totalAttempts)
		}

		totalAttempts++
		res := c.doPushPost(reqCtx, policy.requestTimeout, channelID, content, components, inFlight)
		if res.err == nil {
			return res.msgID, nil
		}

		// Explicit archived thread rejection (HTTP 400 + code 50083): Discord
		// definitely did not create the message. Recover by unarchiving once.
		if res.kind == pushErrArchived && !unarchived {
			unarchived = true
			if unErr := c.unarchiveThreadCtx(reqCtx, policy.requestTimeout, channelID); unErr != nil {
				var pErr *pushSendError
				if errors.As(unErr, &pErr) {
					pErr.chunk = chunkIdx
					pErr.total = total
					pErr.attempts = totalAttempts
				}
				return "", unErr
			}
			continue
		}
		if res.kind == pushErrArchived {
			res.kind = pushErrPermanent
		}

		if res.kind != pushErrRetryable {
			return "", &pushSendError{
				kind:     res.kind,
				status:   res.status,
				code:     res.code,
				chunk:    chunkIdx,
				total:    total,
				attempts: totalAttempts,
				msg:      res.msg,
				cause:    res.err,
			}
		}

		if transientAttempts >= policy.maxRetries {
			return "", &pushSendError{
				kind:     pushErrRetryable,
				status:   res.status,
				code:     res.code,
				chunk:    chunkIdx,
				total:    total,
				attempts: totalAttempts,
				msg:      res.msg,
				cause:    res.err,
			}
		}

		delay, ok := computeRetryDelay(reqCtx, policy, transientAttempts, res.retryAfter, res.hasRetryAfter)
		if !ok {
			msg := res.msg
			if msg == "" {
				msg = "retry delay exceeds timeout budget"
			} else {
				msg += "; retry delay exceeds timeout budget"
			}
			return "", &pushSendError{
				kind:     pushErrRetryable,
				status:   res.status,
				code:     res.code,
				chunk:    chunkIdx,
				total:    total,
				attempts: totalAttempts,
				msg:      msg,
				cause:    res.err,
			}
		}

		transientAttempts++
		logger.Warn("discord push send retrying",
			"component", "discord",
			"channel_id", channelID,
			"chunk", fmt.Sprintf("%d/%d", chunkIdx, total),
			"attempt", totalAttempts,
			"status", res.status,
			"delay", delay.String(),
			"err", res.msg,
		)

		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-reqCtx.Done():
			timer.Stop()
			return "", ctxErrToPushError(reqCtx.Err(), false, chunkIdx, total, totalAttempts)
		}
	}
}

type pushAttemptResult struct {
	kind          pushErrorKind
	status        int
	code          int
	msg           string
	msgID         string
	retryAfter    time.Duration
	hasRetryAfter bool
	err           error
}

// doPushPost sends one Discord REST POST /channels/{id}/messages request
// directly through the session's HTTP client, bypassing discordgo's hidden
// 429/502 retries and non-cancellable ratelimiter sleeps.
func (c *Client) doPushPost(reqCtx context.Context, reqTimeout time.Duration, channelID, content string, components []discordgo.MessageComponent, inFlight *atomic.Bool) pushAttemptResult {
	payload := map[string]any{"content": content}
	if len(components) > 0 {
		payload["components"] = components
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return pushAttemptResult{kind: pushErrPermanent, msg: c.redactPushText(err.Error()), err: err}
	}
	endpoint := discordgo.EndpointChannelMessages(channelID)

	attemptCtx, cancel := context.WithTimeout(reqCtx, reqTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return pushAttemptResult{kind: pushErrPermanent, msg: c.redactPushText(err.Error()), err: err}
	}
	c.applyDiscordHeaders(req, true)

	inFlight.Store(true)
	resp, err := c.pushHTTPClient().Do(req)
	if err != nil {
		res := c.classifyTransportErr(attemptCtx, reqCtx, err)
		if res.kind == pushErrRetryable {
			inFlight.Store(false)
		}
		return res
	}
	defer resp.Body.Close()

	respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, pushMaxErrorBodyBytes))
	if readErr != nil {
		cause := readErr
		if ce := attemptCtx.Err(); ce != nil {
			cause = ce
		}
		return pushAttemptResult{
			kind:   pushErrOutcomeUnknown,
			status: resp.StatusCode,
			msg:    c.redactPushText("read response failed: " + cause.Error()),
			err:    cause,
		}
	}
	inFlight.Store(false)

	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated, http.StatusNoContent:
		var out struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(respBody, &out)
		return pushAttemptResult{msgID: out.ID}
	}
	return c.classifyHTTPError(resp.StatusCode, resp.Header, respBody)
}

func (c *Client) unarchiveThreadCtx(reqCtx context.Context, reqTimeout time.Duration, threadID string) error {
	payload := []byte(`{"archived":false}`)
	endpoint := discordgo.EndpointChannel(threadID)

	attemptCtx, cancel := context.WithTimeout(reqCtx, reqTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(attemptCtx, http.MethodPatch, endpoint, bytes.NewReader(payload))
	if err != nil {
		return &pushSendError{
			kind:  pushErrPermanent,
			msg:   c.redactPushText("unarchive request invalid: " + err.Error()),
			cause: err,
		}
	}
	c.applyDiscordHeaders(req, true)

	resp, err := c.pushHTTPClient().Do(req)
	if err != nil {
		res := c.classifyTransportErr(attemptCtx, reqCtx, err)
		return &pushSendError{
			kind:  res.kind,
			msg:   "unarchive thread failed: " + res.msg,
			cause: res.err,
		}
	}
	defer resp.Body.Close()

	respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, pushMaxErrorBodyBytes))
	if readErr != nil {
		cause := readErr
		if ce := attemptCtx.Err(); ce != nil {
			cause = ce
		}
		return &pushSendError{
			kind:   pushErrOutcomeUnknown,
			status: resp.StatusCode,
			msg:    c.redactPushText("unarchive read response failed: " + cause.Error()),
			cause:  cause,
		}
	}
	switch resp.StatusCode {
	case http.StatusOK, http.StatusCreated, http.StatusNoContent:
		return nil
	}
	res := c.classifyHTTPError(resp.StatusCode, resp.Header, respBody)
	return &pushSendError{
		kind:   res.kind,
		status: res.status,
		code:   res.code,
		msg:    "unarchive thread failed: " + res.msg,
		cause:  res.err,
	}
}

func (c *Client) applyDiscordHeaders(req *http.Request, hasJSONBody bool) {
	if c.session != nil {
		if c.session.Token != "" {
			req.Header.Set("Authorization", c.session.Token)
		}
		if c.session.UserAgent != "" {
			req.Header.Set("User-Agent", c.session.UserAgent)
		}
	}
	if hasJSONBody {
		req.Header.Set("Content-Type", "application/json")
	}
}

func (c *Client) pushHTTPClient() *http.Client {
	if c.session != nil && c.session.Client != nil {
		return c.session.Client
	}
	if c.httpClient != nil {
		return c.httpClient
	}
	return http.DefaultClient
}

func (c *Client) pushLogger() *slog.Logger {
	if c.logger != nil {
		return c.logger
	}
	return slog.Default()
}

func (c *Client) classifyTransportErr(attemptCtx, reqCtx context.Context, err error) pushAttemptResult {
	if ce := reqCtx.Err(); ce != nil {
		return pushAttemptResult{
			kind: pushErrOutcomeUnknown,
			msg:  c.redactPushText("request interrupted with unknown outcome: " + ce.Error()),
			err:  ce,
		}
	}
	if ce := attemptCtx.Err(); ce != nil {
		return pushAttemptResult{
			kind: pushErrOutcomeUnknown,
			msg:  c.redactPushText("request timed out with unknown outcome: " + ce.Error()),
			err:  ce,
		}
	}
	if isPreSendNetError(err) {
		return pushAttemptResult{
			kind: pushErrRetryable,
			msg:  c.redactPushText(err.Error()),
			err:  err,
		}
	}
	return pushAttemptResult{
		kind: pushErrOutcomeUnknown,
		msg:  c.redactPushText("transport error with unknown outcome: " + err.Error()),
		err:  err,
	}
}

func (c *Client) classifyHTTPError(status int, header http.Header, body []byte) pushAttemptResult {
	code, apiMsg := extractDiscordAPIError(body)
	msg := c.redactPushText(apiMsg)
	if msg == "" {
		msg = c.redactPushText(string(body))
	}
	baseErr := fmt.Errorf("http %d", status)
	if code > 0 {
		baseErr = fmt.Errorf("http %d (code %d)", status, code)
	}

	if status == http.StatusBadRequest && code == 50083 {
		return pushAttemptResult{
			kind:   pushErrArchived,
			status: status,
			code:   code,
			msg:    msg,
			err:    baseErr,
		}
	}
	if status == http.StatusTooManyRequests {
		delay, ok := parseRetryAfter(body, header)
		return pushAttemptResult{
			kind:          pushErrRetryable,
			status:        status,
			code:          code,
			msg:           msg,
			retryAfter:    delay,
			hasRetryAfter: ok,
			err:           baseErr,
		}
	}
	if status == http.StatusBadGateway || status == http.StatusServiceUnavailable {
		delay, ok := parseRetryAfterHeader(header)
		return pushAttemptResult{
			kind:          pushErrRetryable,
			status:        status,
			code:          code,
			msg:           msg,
			retryAfter:    delay,
			hasRetryAfter: ok,
			err:           baseErr,
		}
	}
	if status >= 400 && status < 500 {
		return pushAttemptResult{
			kind:   pushErrPermanent,
			status: status,
			code:   code,
			msg:    msg,
			err:    baseErr,
		}
	}
	// 500, 504, and other unexpected statuses may have been accepted upstream.
	return pushAttemptResult{
		kind:   pushErrOutcomeUnknown,
		status: status,
		code:   code,
		msg:    msg,
		err:    baseErr,
	}
}

func (c *Client) failPush(channelID string, pErr *pushSendError) error {
	if pErr == nil {
		return nil
	}
	pErr.msg = c.redactPushText(pErr.msg)
	c.pushLogger().Warn("discord push send failed",
		"component", "discord",
		"channel_id", channelID,
		"kind", string(pErr.kind),
		"status", pErr.status,
		"code", pErr.code,
		"chunk", formatChunkProgress(pErr.chunk, pErr.total),
		"attempts", pErr.attempts,
		"err", pErr.msg,
	)
	return pErr
}

func formatChunkProgress(chunk, total int) string {
	if total <= 0 {
		return ""
	}
	if chunk <= 0 {
		return fmt.Sprintf("0/%d", total)
	}
	return fmt.Sprintf("%d/%d", chunk, total)
}

func ctxErrToPushError(err error, inFlight bool, chunk, total, attempts int) *pushSendError {
	if inFlight {
		return &pushSendError{
			kind:     pushErrOutcomeUnknown,
			chunk:    chunk,
			total:    total,
			attempts: attempts,
			msg:      "request interrupted while in flight; outcome unknown: " + err.Error(),
			cause:    err,
		}
	}
	kind := pushErrCanceled
	if errors.Is(err, context.DeadlineExceeded) {
		kind = pushErrTimeout
	}
	return &pushSendError{
		kind:     kind,
		chunk:    chunk,
		total:    total,
		attempts: attempts,
		msg:      err.Error(),
		cause:    err,
	}
}

func (c *Client) redactPushText(s string) string {
	if s == "" {
		return ""
	}
	out := logging.Redact(s)
	if c.session != nil {
		if tok := strings.TrimSpace(c.session.Token); tok != "" {
			out = strings.ReplaceAll(out, tok, "***")
			if raw := strings.TrimSpace(strings.TrimPrefix(tok, "Bot ")); len(raw) >= 4 {
				out = strings.ReplaceAll(out, raw, "***")
			}
		}
	}
	out = strings.NewReplacer("\r", " ", "\n", " ").Replace(out)
	return truncateRunes(strings.TrimSpace(out), 200)
}

func extractDiscordAPIError(body []byte) (int, string) {
	if len(body) == 0 {
		return 0, ""
	}
	var payload struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return 0, ""
	}
	return payload.Code, payload.Message
}

func parseRetryAfter(body []byte, header http.Header) (time.Duration, bool) {
	if len(body) > 0 {
		var rl struct {
			RetryAfter *float64 `json:"retry_after"`
		}
		if err := json.Unmarshal(body, &rl); err == nil && rl.RetryAfter != nil {
			if d, ok := secondsFloatToDuration(*rl.RetryAfter); ok {
				return d, true
			}
		}
	}
	return parseRetryAfterHeader(header)
}

func parseRetryAfterHeader(header http.Header) (time.Duration, bool) {
	if header == nil {
		return 0, false
	}
	if raw := strings.TrimSpace(header.Get("Retry-After")); raw != "" {
		if secs, err := strconv.ParseFloat(raw, 64); err == nil {
			return secondsFloatToDuration(secs)
		}
		if t, err := http.ParseTime(raw); err == nil {
			d := time.Until(t)
			if d < 0 {
				d = 0
			}
			return d, true
		}
	}
	if raw := strings.TrimSpace(header.Get("X-RateLimit-Reset-After")); raw != "" {
		if secs, err := strconv.ParseFloat(raw, 64); err == nil {
			return secondsFloatToDuration(secs)
		}
	}
	return 0, false
}

func secondsFloatToDuration(secs float64) (time.Duration, bool) {
	if math.IsNaN(secs) || math.IsInf(secs, 0) {
		return 0, false
	}
	if secs <= 0 {
		return 0, true
	}
	// Guard against int64 duration overflow (~292 years).
	const maxSeconds = float64(math.MaxInt64 / int64(time.Second))
	if secs > maxSeconds {
		return time.Duration(math.MaxInt64), true
	}
	return time.Duration(secs * float64(time.Second)), true
}

func computeRetryDelay(reqCtx context.Context, policy pushPolicy, transientAttempts int, serverDelay time.Duration, hasServerDelay bool) (time.Duration, bool) {
	var delay time.Duration
	if hasServerDelay {
		delay = serverDelay
		// Do not retry earlier than server-instructed retry_after, and do not
		// sleep past maxBackoff.
		if delay > policy.maxBackoff {
			return 0, false
		}
	} else {
		delay = policy.baseBackoff
		for i := 0; i < transientAttempts; i++ {
			if delay >= policy.maxBackoff/2 {
				delay = policy.maxBackoff
				break
			}
			delay *= 2
		}
		if delay > policy.maxBackoff {
			delay = policy.maxBackoff
		}
	}
	if deadline, ok := reqCtx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining <= 0 || delay >= remaining {
			return 0, false
		}
	}
	return delay, true
}

func isPreSendNetError(err error) bool {
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && opErr.Op == "dial" {
		return true
	}
	return false
}

func mergeContext(parent, other context.Context) (context.Context, context.CancelFunc) {
	var (
		ctx    context.Context
		cancel context.CancelFunc
	)
	if d, ok := other.Deadline(); ok {
		ctx, cancel = context.WithDeadline(parent, d)
	} else {
		ctx, cancel = context.WithCancel(parent)
	}
	stop := context.AfterFunc(other, cancel)
	return ctx, func() {
		stop()
		cancel()
	}
}
