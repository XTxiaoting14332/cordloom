package scheduler

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"cordloom/internal/store"
)

// PushRetryMessenger is an optional extension of Messenger for push-timeout
// responses that carry a "retry push" button (implemented by
// *discord.Client.SendPushTimeoutMessage / ClearPushRetryButton).
type PushRetryMessenger interface {
	// SendPushTimeoutMessage posts the timeout notice with a Primary
	// "重试推送" button whose custom_id embeds token, and returns the
	// Discord message ID so the button can be cleared later.
	SendPushTimeoutMessage(ctx context.Context, thread store.Thread, token, text string) (string, error)
	// ClearPushRetryButton removes the components (button) from the given
	// Discord message, leaving its text untouched.
	ClearPushRetryButton(ctx context.Context, thread store.Thread, discordMsgID string) error
}

var (
	// ErrPushRetryInvalid means the button token is unknown, malformed, or
	// already consumed — the Discord side clears the button silently.
	ErrPushRetryInvalid = errors.New("push retry token invalid or already used")
	// ErrPushRetryBusy means the retry was refused because writes are frozen,
	// the scheduler is shutting down, or another push is in progress — the
	// record is kept so the button remains usable once the block clears.
	ErrPushRetryBusy = errors.New("push retry blocked: system busy or push in progress")
)

func newPushRetryToken() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("t%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(b[:])
}

func (s *Scheduler) pushRetryMessenger() PushRetryMessenger {
	if pm, ok := s.getMessenger().(PushRetryMessenger); ok {
		return pm
	}
	return nil
}

// sendPushTimeoutNotice posts a push-timeout response. When the messenger
// supports retry buttons it first persists a single-use token record (so a
// fast click never races an absent row), then sends the button message and
// backfills the Discord message ID; on any failure it falls back to the
// plain bounded push notice.
func (s *Scheduler) sendPushTimeoutNotice(th store.Thread, headSHA, runID, text string) {
	pm := s.pushRetryMessenger()
	if pm == nil || s.store == nil {
		_ = s.sendPushNoticeDetached(th, headSHA, "push_timeout", text)
		return
	}
	token := newPushRetryToken()
	if err := s.store.UpsertThreadPushRetry(context.Background(), th.ID, token, headSHA, runID); err != nil {
		s.logPushWarn(th, headSHA, "push_retry_upsert", err)
		_ = s.sendPushNoticeDetached(th, headSHA, "push_timeout", text)
		return
	}
	policy := s.effectivePushPolicy()
	nctx, cancel := context.WithTimeout(context.Background(), policy.notifyTimeout)
	msgID, err := pm.SendPushTimeoutMessage(nctx, th, token, text)
	cancel()
	if err != nil {
		_ = s.store.DeleteThreadPushRetry(context.Background(), th.ID)
		s.logPushWarn(th, headSHA, "push_retry_send", err)
		_ = s.sendPushNoticeDetached(th, headSHA, "push_timeout", text)
		return
	}
	if msgID != "" {
		if err := s.store.UpdateThreadPushRetryMsgID(context.Background(), th.ID, msgID); err != nil {
			s.logPushWarn(th, headSHA, "push_retry_msgid", err)
		}
	}
}

// clearPushRetry drops the thread's outstanding retry record and removes the
// button from its Discord message. Called when a new push starts executing,
// when a push is confirmed on the remote, and on thread reset — any of
// which supersedes the timed-out attempt the button referred to. Store and
// Discord calls run on detached bounded contexts because callers may hold an
// already-cancelled push context.
func (s *Scheduler) clearPushRetry(threadID string) {
	if s.store == nil {
		return
	}
	bg := context.Background()
	rec, err := s.store.GetThreadPushRetry(bg, threadID)
	if err != nil {
		return
	}
	if err := s.store.DeleteThreadPushRetry(bg, threadID); err != nil {
		s.logPushWarn(store.Thread{ID: threadID}, rec.HeadSHA, "push_retry_delete", err)
		return
	}
	if rec.DiscordMsgID == "" {
		return
	}
	pm := s.pushRetryMessenger()
	if pm == nil {
		return
	}
	th, err := s.store.GetThread(bg, threadID)
	if err != nil {
		return
	}
	policy := s.effectivePushPolicy()
	cctx, cancel := context.WithTimeout(bg, policy.notifyTimeout)
	defer cancel()
	if err := pm.ClearPushRetryButton(cctx, th, rec.DiscordMsgID); err != nil {
		s.logPushWarn(th, rec.HeadSHA, "push_retry_clear_button", err)
	}
}

// RetryTimedOutPush handles a "重试推送" button click: it validates the
// single-use token, refuses while writes are frozen / shutting down / a push
// is in flight, then re-runs the normal push pipeline for the thread in a
// registered background push context. When nothing pushable remains it
// consumes the token and posts a short notice instead.
func (s *Scheduler) RetryTimedOutPush(ctx context.Context, token string) error {
	token = strings.TrimSpace(token)
	if token == "" || s.store == nil {
		return ErrPushRetryInvalid
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rec, err := s.store.GetThreadPushRetryByToken(ctx, token)
	if err != nil {
		return ErrPushRetryInvalid
	}
	th, err := s.store.GetThread(ctx, rec.ThreadID)
	if err != nil {
		return ErrPushRetryInvalid
	}
	ch, err := s.store.GetChannel(ctx, th.ChannelID)
	if err != nil {
		return ErrPushRetryInvalid
	}

	if s.WritesFrozen() {
		return ErrPushRetryBusy
	}
	s.mu.Lock()
	shuttingDown := s.shuttingDown
	var pushActive, resetting bool
	if tc := s.threads[th.ID]; tc != nil {
		pushActive = len(tc.activePushes) > 0
		resetting = tc.resetting
	}
	s.mu.Unlock()
	if shuttingDown || pushActive || resetting {
		return ErrPushRetryBusy
	}

	// Pre-flight: re-collect the diff exactly like the push pipeline does so
	// a stale button on an already-pushed or clean tree gets a notice rather
	// than a silent no-op. The pipeline re-collects again inside; the extra
	// read is bounded and keeps the retry semantics honest.
	headSHA := ""
	pushable := false
	if diff, derr := s.collectDiff(ctx, th.NodeID, th.WorkspacePath, th.BaseRef, 256*1024); derr == nil {
		diff = s.narrowDiffToUnpushedBaseline(ctx, th, diff)
		headSHA = strings.ToLower(strings.TrimSpace(diff.HeadSHA))
		upstreamSHA := strings.ToLower(strings.TrimSpace(diff.UpstreamSHA))
		alreadyPushed := false
		if isValidFullCommitSHA(headSHA) {
			if pushed, perr := s.store.HasThreadGitPushHead(ctx, th.ID, headSHA); perr == nil {
				alreadyPushed = pushed
			}
		}
		pushable = !diff.LocalSnapshot &&
			!diff.Dirty &&
			strings.TrimSpace(ch.RepoURL) != "" &&
			strings.TrimSpace(diff.Commits) != "" &&
			isValidFullCommitSHA(headSHA) &&
			upstreamSHA != headSHA &&
			!alreadyPushed
	}

	consumed, err := s.store.ConsumeThreadPushRetryByToken(ctx, token)
	if err != nil {
		return ErrPushRetryInvalid
	}
	if !pushable {
		_ = s.sendPushNoticeDetached(th, headSHA, "retry_noop",
			fmt.Sprintf("分支 `%s` 当前没有可推送的新提交，重试未执行。", th.BranchName))
		return nil
	}

	pushCtx, cancel := context.WithCancel(context.Background())
	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		cancel()
		return ErrPushRetryBusy
	}
	pushID, _ := s.registerPushCancelLocked(th.ID, cancel)
	s.wg.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.wg.Done()
		defer func() {
			cancel()
			s.unregisterPushCancel(th.ID, pushID)
		}()
		s.handleGitReportPushWithCtx(pushCtx, th, ch, consumed.RunID, "", true)
	}()
	return nil
}
