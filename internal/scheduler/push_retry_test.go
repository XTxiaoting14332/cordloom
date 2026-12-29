package scheduler

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

type retryMsgSent struct {
	token string
	text  string
}

// fakePushRetryMessenger implements both PushMessenger (via embedded
// fakePushMessenger) and PushRetryMessenger for retry-button tests.
type fakePushRetryMessenger struct {
	fakePushMessenger
	mu            sync.Mutex
	timeoutMsgs   []retryMsgSent
	cleared       []string
	sendErr       error
	clearErr      error
	nextMsgID     string
	onSendTimeout func()
}

func (f *fakePushRetryMessenger) SendPushTimeoutMessage(_ context.Context, _ store.Thread, token, text string) (string, error) {
	f.mu.Lock()
	if f.sendErr != nil {
		f.mu.Unlock()
		return "", f.sendErr
	}
	f.timeoutMsgs = append(f.timeoutMsgs, retryMsgSent{token: token, text: text})
	msgID := f.nextMsgID
	if msgID == "" {
		msgID = "retry-msg-" + token
	}
	cb := f.onSendTimeout
	f.mu.Unlock()
	if cb != nil {
		cb()
	}
	return msgID, nil
}

func (f *fakePushRetryMessenger) ClearPushRetryButton(_ context.Context, _ store.Thread, msgID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.clearErr != nil {
		return f.clearErr
	}
	f.cleared = append(f.cleared, msgID)
	return nil
}

func (f *fakePushRetryMessenger) timeoutCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.timeoutMsgs)
}

func (f *fakePushRetryMessenger) lastTimeout() retryMsgSent {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.timeoutMsgs[len(f.timeoutMsgs)-1]
}

func (f *fakePushRetryMessenger) clearedIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.cleared))
	copy(out, f.cleared)
	return out
}

func setupPushRetryEnv(t *testing.T, autoPush bool) (*store.Store, *Scheduler, *fakePushRetryMessenger, *spyPushExecutor, store.Channel, store.Thread) {
	t.Helper()
	ctx := context.Background()
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return reportAction("完成。"), nil
	})
	pm := &fakePushRetryMessenger{nextMsgID: ""}
	sched.SetMessenger(pm)
	sched.pushOpts = newTestPushPolicy()
	spy := &spyPushExecutor{}
	sched.nodeExecOverride = func(string) (node.Executor, error) { return spy, nil }

	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.RepoURL = "https://github.com/org/repo"
	ch.AutoPushBranch = autoPush
	if err := st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}
	th := newTestPushThread("th-retry", "agent-thread-th-retry")
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	return st, sched, pm, spy, ch, th
}

func waitForPushCalls(t *testing.T, spy *spyPushExecutor, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		pushCalls, _ := spy.counts()
		if pushCalls >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected %d push calls, got %d", want, pushCalls)
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func TestPushApprovalTimeoutOffersRetryButton(t *testing.T) {
	ctx := context.Background()
	const headSHA = "4444444444444444444444444444444444444444"

	st, sched, pm, spy, ch, th := setupPushRetryEnv(t, false)
	// First approval request times out; later ones approve so the manual
	// retry can proceed end-to-end.
	var approveCalls int32
	sched.coord = approval.NewRemoteCoordinator(func(_ context.Context, _, _, _ string, _ time.Duration) (bool, string, error) {
		approveCalls++
		if approveCalls == 1 {
			return false, "timeout", nil
		}
		return true, "approved", nil
	})
	spy.diff = newTestDiff(headSHA)

	sched.handleGitReportPush(ctx, th, ch, "run-appr", "done")

	pushCalls, _ := spy.counts()
	if pushCalls != 0 {
		t.Fatalf("expected no push after approval timeout, got %d", pushCalls)
	}
	if pm.timeoutCount() != 1 {
		t.Fatalf("expected one retry-button timeout message, got %d", pm.timeoutCount())
	}
	sent := pm.lastTimeout()
	if sent.token == "" || !strings.Contains(sent.text, "重试推送") {
		t.Fatalf("unexpected timeout message: %+v", sent)
	}
	rec, err := st.GetThreadPushRetry(ctx, th.ID)
	if err != nil {
		t.Fatalf("expected retry record: %v", err)
	}
	if rec.Token != sent.token || rec.HeadSHA != headSHA || rec.DiscordMsgID != "retry-msg-"+sent.token {
		t.Fatalf("unexpected retry record: %+v", rec)
	}

	// Clicking the button consumes the token and re-runs the push pipeline.
	if err := sched.RetryTimedOutPush(ctx, sent.token); err != nil {
		t.Fatalf("RetryTimedOutPush: %v", err)
	}
	waitForPushCalls(t, spy, 1)
	deadline := time.Now().Add(5 * time.Second)
	for {
		pushed, _ := st.HasThreadGitPushHead(ctx, th.ID, headSHA)
		if pushed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("expected head recorded as pushed after retry")
		}
		time.Sleep(15 * time.Millisecond)
	}
	// Token is single-use.
	if err := sched.RetryTimedOutPush(ctx, sent.token); !errors.Is(err, ErrPushRetryInvalid) {
		t.Fatalf("expected ErrPushRetryInvalid on second click, got %v", err)
	}
	// Push confirmed → any stale record/button is cleared (record already
	// consumed, so no ClearPushRetryButton call is required).
	for _, id := range pm.clearedIDs() {
		if id == rec.DiscordMsgID {
			t.Fatal("unexpected clear of consumed retry message")
		}
	}
}

func TestPushExecTimeoutUnconfirmedOffersRetry(t *testing.T) {
	ctx := context.Background()
	const headSHA = "5555555555555555555555555555555555555555"

	st, sched, pm, spy, ch, th := setupPushRetryEnv(t, true)
	spy.diff = newTestDiff(headSHA)
	spy.onPush = func(pushCtx context.Context, _ workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
		<-pushCtx.Done()
		return workspace.PushBranchResult{}, pushCtx.Err()
	}
	// Remote never shows the branch → outcome stays unconfirmed.
	spy.onQuery = func(_ context.Context, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
		return workspace.RemoteBranchStatus{
			BranchName: req.BranchName,
			TargetRef:  "refs/heads/" + req.BranchName,
			Exists:     false,
		}, nil
	}

	sched.handleGitReportPush(ctx, th, ch, "run-exec", "done")

	if pm.timeoutCount() != 1 {
		t.Fatalf("expected retry-button message on exec timeout, got %d timeout msgs", pm.timeoutCount())
	}
	rec, err := st.GetThreadPushRetry(ctx, th.ID)
	if err != nil {
		t.Fatalf("expected retry record: %v", err)
	}
	if pushed, _ := st.HasThreadGitPushHead(ctx, th.ID, headSHA); pushed {
		t.Fatal("unconfirmed push must not record dedup")
	}
	_ = rec
}

func TestPushRetryClearedWhenNewPushStarts(t *testing.T) {
	ctx := context.Background()
	const headSHA = "6666666666666666666666666666666666666666"

	st, sched, pm, spy, ch, th := setupPushRetryEnv(t, true)
	// Seed an outstanding retry record as if an earlier attempt timed out.
	if err := st.UpsertThreadPushRetry(ctx, th.ID, "old-tok", headSHA, "run-old"); err != nil {
		t.Fatal(err)
	}
	updated, err := st.UpdateThreadPushRetryMsgID(ctx, th.ID, "old-tok", "old-msg")
	if err != nil || !updated {
		t.Fatalf("UpdateThreadPushRetryMsgID: updated=%v err=%v", updated, err)
	}
	spy.diff = newTestDiff(headSHA)

	sched.handleGitReportPush(ctx, th, ch, "run-new", "done")

	cleared := pm.clearedIDs()
	found := false
	for _, id := range cleared {
		if id == "old-msg" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected old retry button cleared on new push, cleared=%v", cleared)
	}
	if _, err := st.GetThreadPushRetry(ctx, th.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected retry record removed, got %v", err)
	}
	// Old token no longer works.
	if err := sched.RetryTimedOutPush(ctx, "old-tok"); !errors.Is(err, ErrPushRetryInvalid) {
		t.Fatalf("expected ErrPushRetryInvalid for superseded token, got %v", err)
	}
}

func TestPushRetryBusyAndInvalid(t *testing.T) {
	ctx := context.Background()
	const headSHA = "7777777777777777777777777777777777777777"

	st, sched, pm, spy, ch, th := setupPushRetryEnv(t, true)
	spy.diff = newTestDiff(headSHA)

	// Approval-timeout path to mint a real token.
	sched.coord = approval.NewRemoteCoordinator(func(_ context.Context, _, _, _ string, _ time.Duration) (bool, string, error) {
		return false, "timeout", nil
	})
	// Auto-push channel skips approval; flip to manual for this test.
	ch.AutoPushBranch = false
	if err := st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}
	sched.handleGitReportPush(ctx, th, ch, "run-busy", "done")
	sent := pm.lastTimeout()

	// Frozen writes → busy, record kept.
	sched.FreezeWrites()
	if err := sched.RetryTimedOutPush(ctx, sent.token); !errors.Is(err, ErrPushRetryBusy) {
		t.Fatalf("expected ErrPushRetryBusy while frozen, got %v", err)
	}
	sched.UnfreezeWrites()

	// In-flight push → busy, record kept.
	sched.mu.Lock()
	pushID, _ := sched.registerPushCancelLocked(th.ID, func() {})
	sched.mu.Unlock()
	defer sched.unregisterPushCancel(th.ID, pushID)
	if err := sched.RetryTimedOutPush(ctx, sent.token); !errors.Is(err, ErrPushRetryBusy) {
		t.Fatalf("expected ErrPushRetryBusy during active push, got %v", err)
	}

	// Unknown token → invalid.
	if err := sched.RetryTimedOutPush(ctx, "no-such-token"); !errors.Is(err, ErrPushRetryInvalid) {
		t.Fatalf("expected ErrPushRetryInvalid, got %v", err)
	}
}

func TestPushRetryNoPushableCommitsNotices(t *testing.T) {
	ctx := context.Background()

	st, sched, pm, spy, _, th := setupPushRetryEnv(t, true)
	// Nothing to push: empty diff.
	spy.diff = workspace.DiffSummary{HeadSHA: ""}
	if err := st.UpsertThreadPushRetry(ctx, th.ID, "noop-tok", "", "run-noop"); err != nil {
		t.Fatal(err)
	}

	if err := sched.RetryTimedOutPush(ctx, "noop-tok"); err != nil {
		t.Fatalf("RetryTimedOutPush: %v", err)
	}
	// Token consumed even though nothing was pushed.
	if _, err := st.GetThreadPushRetryByToken(ctx, "noop-tok"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected token consumed, got %v", err)
	}
	// The no-pushable notice is posted from the background retry goroutine.
	deadline := time.Now().Add(3 * time.Second)
	for !pm.hasPush("没有可推送") {
		if time.Now().After(deadline) {
			t.Fatalf("expected no-pushable notice, got %v", pm.messages())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestPushRetryApprovalEntryClearsOldButton(t *testing.T) {
	ctx := context.Background()
	const headSHA = "8888888888888888888888888888888888888888"

	st, sched, pm, spy, ch, th := setupPushRetryEnv(t, false)
	// Seed an outstanding retry record as if an earlier attempt timed out.
	if err := st.UpsertThreadPushRetry(ctx, th.ID, "old-tok", headSHA, "run-old"); err != nil {
		t.Fatal(err)
	}
	if updated, err := st.UpdateThreadPushRetryMsgID(ctx, th.ID, "old-tok", "old-msg"); err != nil || !updated {
		t.Fatalf("UpdateThreadPushRetryMsgID: updated=%v err=%v", updated, err)
	}

	// Manual push: the approval request blocks until released so we can
	// observe the state while approval is still pending.
	entered := make(chan struct{})
	release := make(chan struct{})
	sched.coord = approval.NewRemoteCoordinator(func(_ context.Context, _, _, _ string, _ time.Duration) (bool, string, error) {
		close(entered)
		<-release
		return true, "approved", nil
	})
	spy.diff = newTestDiff(headSHA)

	done := make(chan struct{})
	go func() {
		defer close(done)
		sched.handleGitReportPush(ctx, th, ch, "run-new", "done")
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("approval request not reached")
	}

	// The old retry button must already be cleared while the new approval
	// is still pending — not only after the push executes.
	deadline := time.Now().Add(2 * time.Second)
	for {
		_, err := st.GetThreadPushRetry(ctx, th.ID)
		if errors.Is(err, store.ErrNotFound) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected old retry record cleared at approval entry, got err=%v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	deadline = time.Now().Add(2 * time.Second)
	for {
		found := false
		for _, id := range pm.clearedIDs() {
			if id == "old-msg" {
				found = true
			}
		}
		if found {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected old retry button cleared at approval entry, cleared=%v", pm.clearedIDs())
		}
		time.Sleep(10 * time.Millisecond)
	}

	close(release)
	waitForPushCalls(t, spy, 1)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("handleGitReportPush did not finish after approval")
	}
}

func TestPushTimeoutSendRaceClearsOrphanButton(t *testing.T) {
	ctx := context.Background()
	const headSHA = "9999999999999999999999999999999999999999"

	st, sched, pm, _, _, th := setupPushRetryEnv(t, true)
	// While the timeout message send is in flight, a newer attempt replaces
	// the record: the backfill must not stamp the new row, and the orphaned
	// Discord button must be cleared.
	pm.onSendTimeout = func() {
		if err := st.UpsertThreadPushRetry(ctx, th.ID, "newer-tok", headSHA, "run-newer"); err != nil {
			t.Errorf("UpsertThreadPushRetry in send hook: %v", err)
		}
	}

	sched.sendPushTimeoutNotice(th, headSHA, "run-old", "timeout text")

	rec, err := st.GetThreadPushRetry(ctx, th.ID)
	if err != nil {
		t.Fatalf("expected newer retry record to survive: %v", err)
	}
	if rec.Token != "newer-tok" || rec.DiscordMsgID != "" {
		t.Fatalf("stale send stamped newer record: %+v", rec)
	}
	cleared := pm.clearedIDs()
	if len(cleared) != 1 || !strings.HasPrefix(cleared[0], "retry-msg-") {
		t.Fatalf("expected exactly one orphan button cleared, got %v", cleared)
	}
}

func TestPushRetrySlowDiffDoesNotBlock(t *testing.T) {
	ctx := context.Background()
	const headSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

	st, sched, pm, spy, _, th := setupPushRetryEnv(t, true)
	release := make(chan struct{})
	spy.onDiff = func(diffCtx context.Context, _, _ string, _ int) (workspace.DiffSummary, error) {
		select {
		case <-release:
			return newTestDiff(headSHA), nil
		case <-diffCtx.Done():
			return workspace.DiffSummary{}, diffCtx.Err()
		}
	}
	if err := st.UpsertThreadPushRetry(ctx, th.ID, "slow-tok", headSHA, "run-slow"); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	if err := sched.RetryTimedOutPush(ctx, "slow-tok"); err != nil {
		t.Fatalf("RetryTimedOutPush: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("RetryTimedOutPush blocked on diff collection for %v", elapsed)
	}
	// The token is consumed synchronously even though the push runs later.
	if _, err := st.GetThreadPushRetryByToken(ctx, "slow-tok"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected token consumed before return, got %v", err)
	}

	close(release)
	waitForPushCalls(t, spy, 1)
	// Wait for the pipeline to settle so wg cleanup is observable.
	deadline := time.Now().Add(5 * time.Second)
	for sched.InFlightCounts()["active_pushes"] != 0 {
		if time.Now().After(deadline) {
			t.Fatal("background retry push did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
	_ = pm
}

func TestPushRetryCollectDiffFailureNotices(t *testing.T) {
	ctx := context.Background()

	st, sched, pm, spy, _, th := setupPushRetryEnv(t, true)
	spy.diffErr = errors.New("collect boom")
	if err := st.UpsertThreadPushRetry(ctx, th.ID, "fail-tok", "", "run-fail"); err != nil {
		t.Fatal(err)
	}

	if err := sched.RetryTimedOutPush(ctx, "fail-tok"); err != nil {
		t.Fatalf("RetryTimedOutPush: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for !pm.hasPush("重试推送失败") {
		if time.Now().After(deadline) {
			t.Fatalf("expected collect-diff failure notice, got %v", pm.messages())
		}
		time.Sleep(10 * time.Millisecond)
	}
	pushCalls, _ := spy.counts()
	if pushCalls != 0 {
		t.Fatalf("expected no push after collect failure, got %d", pushCalls)
	}
}
