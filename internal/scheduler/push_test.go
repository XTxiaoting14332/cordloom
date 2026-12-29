package scheduler

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

type fakePushMessenger struct {
	fakeMessenger
	mu            sync.Mutex
	pushMsgs      []string
	pushCtxErrs   []error
	onPushMessage func(ctx context.Context, text string) error
}

func (f *fakePushMessenger) SendPushMessage(ctx context.Context, _ store.Thread, text string) error {
	f.mu.Lock()
	f.pushMsgs = append(f.pushMsgs, text)
	f.pushCtxErrs = append(f.pushCtxErrs, ctx.Err())
	cb := f.onPushMessage
	f.mu.Unlock()
	if cb != nil {
		return cb(ctx, text)
	}
	return nil
}

func (f *fakePushMessenger) messages() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.pushMsgs))
	copy(out, f.pushMsgs)
	return out
}

func (f *fakePushMessenger) hasPush(substr string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, msg := range f.pushMsgs {
		if strings.Contains(msg, substr) {
			return true
		}
	}
	return false
}

func (f *fakePushMessenger) countPush(substr string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, msg := range f.pushMsgs {
		if strings.Contains(msg, substr) {
			n++
		}
	}
	return n
}

type blockingSystemMessenger struct {
	fakeMessenger
	blockCh chan struct{}
	calls   atomic.Int32
}

func (b *blockingSystemMessenger) SendSystemMessage(_ context.Context, _ store.Thread, text string) error {
	b.calls.Add(1)
	b.mu.Lock()
	b.events = append(b.events, recordedEvent{kind: "system", content: text})
	b.mu.Unlock()
	if strings.Contains(text, "推送") {
		<-b.blockCh
	}
	return nil
}

type spyPushExecutor struct {
	node.Executor

	mu           sync.Mutex
	diff         workspace.DiffSummary
	diffErr      error
	onDiff       func(ctx context.Context, wsPath, baseRef string, maxBytes int) (workspace.DiffSummary, error)
	diffBases    []string
	pushCalls    int
	pushReqs     []workspace.PushBranchRequest
	queryCalls   int
	queryReqs    []workspace.RemoteBranchRequest
	queryCtxErrs []error

	onPush  func(ctx context.Context, req workspace.PushBranchRequest) (workspace.PushBranchResult, error)
	onQuery func(ctx context.Context, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error)
}

func (s *spyPushExecutor) CollectDiff(ctx context.Context, wsPath, baseRef string, maxBytes int) (workspace.DiffSummary, error) {
	s.mu.Lock()
	s.diffBases = append(s.diffBases, baseRef)
	cb := s.onDiff
	s.mu.Unlock()
	if cb != nil {
		return cb(ctx, wsPath, baseRef, maxBytes)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.diff, s.diffErr
}

func (s *spyPushExecutor) bases() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.diffBases))
	copy(out, s.diffBases)
	return out
}

func (s *spyPushExecutor) PushBranchChecked(ctx context.Context, req workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
	s.mu.Lock()
	s.pushCalls++
	s.pushReqs = append(s.pushReqs, req)
	cb := s.onPush
	s.mu.Unlock()
	if cb != nil {
		return cb(ctx, req)
	}
	return workspace.PushBranchResult{
		BranchName:         req.BranchName,
		TargetRef:          "refs/heads/" + req.BranchName,
		PushedSHA:          req.ExpectedSHA,
		TrackingConfigured: true,
	}, nil
}

func (s *spyPushExecutor) QueryRemoteBranch(ctx context.Context, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
	s.mu.Lock()
	s.queryCalls++
	s.queryReqs = append(s.queryReqs, req)
	s.queryCtxErrs = append(s.queryCtxErrs, ctx.Err())
	cb := s.onQuery
	headSHA := s.diff.HeadSHA
	s.mu.Unlock()
	if cb != nil {
		return cb(ctx, req)
	}
	return workspace.RemoteBranchStatus{
		BranchName: req.BranchName,
		TargetRef:  "refs/heads/" + req.BranchName,
		Exists:     true,
		SHA:        headSHA,
	}, nil
}

func (s *spyPushExecutor) counts() (pushCalls, queryCalls int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pushCalls, s.queryCalls
}

func (s *spyPushExecutor) lastPushReq() workspace.PushBranchRequest {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.pushReqs[len(s.pushReqs)-1]
}

func newTestPushPolicy() *pushPolicy {
	return &pushPolicy{
		execTimeout:          200 * time.Millisecond,
		verifyTimeout:        120 * time.Millisecond,
		reconcileBudget:      400 * time.Millisecond,
		reconcileMaxAttempts: 2,
		reconcileBackoff:     15 * time.Millisecond,
		notifyTimeout:        120 * time.Millisecond,
		persistTimeout:       2 * time.Second,
	}
}

func newTestPushThread(id, branch string) store.Thread {
	return store.Thread{
		ID:              id,
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-" + id,
		Title:           "push test",
		WorkspacePath:   "/tmp/ws-" + id,
		WorkspaceType:   "worktree",
		BranchName:      branch,
		BaseRef:         "main",
		NodeID:          store.DefaultNodeID,
		Status:          "open",
		TurnBudget:      12,
	}
}

func newTestDiff(sha string) workspace.DiffSummary {
	return workspace.DiffSummary{
		HeadSHA: sha,
		Commits: sha[:7] + " test commit",
		Stat:    " a.txt | 1 +\n 1 file changed, 1 insertion(+)",
	}
}

func setupPushUnitScheduler(t *testing.T, autoPush bool) (*store.Store, *Scheduler, *fakePushMessenger, *spyPushExecutor, *bytes.Buffer) {
	t.Helper()
	st, sched, _, _ := setupSchedulerTest(t, func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return reportAction("完成。"), nil
	})
	pm := &fakePushMessenger{}
	sched.SetMessenger(pm)

	var logBuf bytes.Buffer
	sched.SetLogger(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))

	sched.pushOpts = newTestPushPolicy()
	spy := &spyPushExecutor{}
	sched.nodeExecOverride = func(string) (node.Executor, error) { return spy, nil }

	ch, err := st.GetChannel(context.Background(), "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.RepoURL = "https://github.com/org/repo"
	ch.AutoPushBranch = autoPush
	if err := st.UpdateChannel(context.Background(), ch); err != nil {
		t.Fatal(err)
	}
	return st, sched, pm, spy, &logBuf
}

func TestPushManualApprovalProgressAndConfirm(t *testing.T) {
	ctx := context.Background()
	const headSHA = "1111111111111111111111111111111111111111"
	const branch = "agent-thread-th-push-ok"

	st, sched, pm, spy, _ := setupPushUnitScheduler(t, false)
	notifier := &autoApproveNotifier{coord: sched.coord}
	sched.coord.SetNotifier(notifier)
	th := newTestPushThread("th-push-ok", branch)
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	ch, _ := st.GetChannel(ctx, "ch-1")
	spy.diff = newTestDiff(headSHA)

	var sawProgressBeforePush bool
	spy.onPush = func(_ context.Context, req workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
		sawProgressBeforePush = pm.hasPush("正在推送")
		if req.ExpectedSHA != headSHA {
			return workspace.PushBranchResult{}, fmt.Errorf("unexpected expectedSHA %q", req.ExpectedSHA)
		}
		if req.TimeoutSec <= 0 {
			return workspace.PushBranchResult{}, fmt.Errorf("expected positive timeoutSec, got %d", req.TimeoutSec)
		}
		return workspace.PushBranchResult{
			BranchName:         req.BranchName,
			TargetRef:          "refs/heads/" + req.BranchName,
			PushedSHA:          headSHA,
			TrackingConfigured: true,
		}, nil
	}

	sched.handleGitReportPush(ctx, th, ch, "run-1", "done")

	if !sawProgressBeforePush {
		t.Fatal("expected '正在推送' notice before PushBranchChecked executed")
	}
	if got := notifier.count(headSHA[:12]); got != 1 {
		t.Fatalf("expected approval prompt to include target short SHA, got %d", got)
	}
	pushCalls, queryCalls := spy.counts()
	if pushCalls != 1 || queryCalls != 1 {
		t.Fatalf("pushCalls=%d queryCalls=%d, want 1 and 1", pushCalls, queryCalls)
	}
	if pushed, err := st.HasThreadGitPushHead(ctx, th.ID, headSHA); err != nil || !pushed {
		t.Fatalf("expected headSHA recorded as pushed (pushed=%v err=%v)", pushed, err)
	}
	if !pm.hasPush("已推送至远端并核实") {
		t.Fatalf("expected confirmed success push message, got %v", pm.messages())
	}
	if !pm.hasPush("GitHub Compare") {
		t.Fatalf("expected Compare link in push message, got %v", pm.messages())
	}
	// Diff summary uses SendSystemMessage; push notices must use SendPushMessage.
	if pm.countSystem("已推送至远端") != 0 {
		t.Fatalf("expected push notice to use SendPushMessage, not SendSystemMessage")
	}
	if counts := sched.InFlightCounts(); counts["active_pushes"] != 0 || counts["waiting_approvals"] != 0 {
		t.Fatalf("expected clean scheduler state after push, got %v", counts)
	}
	if prot := sched.ThreadProtection(ctx, th.ID); prot.Protected {
		t.Fatalf("expected thread unprotected after push completion, got %+v", prot)
	}
}

func TestPushExplicitRejectionSanitizedNoRetryNoDedup(t *testing.T) {
	ctx := context.Background()
	const headSHA = "2222222222222222222222222222222222222222"
	const otherSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	const branch = "agent-thread-th-push-rej"
	const secretToken = "ghp_superSecretTokenValue1234567890"
	const urlPass = "mySuperSecretPass"

	st, sched, pm, spy, logBuf := setupPushUnitScheduler(t, true)
	th := newTestPushThread("th-push-rej", branch)
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	ch, _ := st.GetChannel(ctx, "ch-1")
	spy.diff = newTestDiff(headSHA)
	spy.onPush = func(_ context.Context, _ workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
		return workspace.PushBranchResult{}, fmt.Errorf("git push failed (exit 1): [rejected] https://alice:%s@github.com/org/repo.git token=%s non-fast-forward", urlPass, secretToken)
	}
	spy.onQuery = func(_ context.Context, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
		return workspace.RemoteBranchStatus{
			BranchName: req.BranchName,
			TargetRef:  "refs/heads/" + req.BranchName,
			Exists:     true,
			SHA:        otherSHA,
		}, nil
	}

	sched.handleGitReportPush(ctx, th, ch, "run-rej", "done")

	pushCalls, queryCalls := spy.counts()
	if pushCalls != 1 || queryCalls != 1 {
		t.Fatalf("pushCalls=%d queryCalls=%d, want 1 and 1", pushCalls, queryCalls)
	}
	if pushed, err := st.HasThreadGitPushHead(ctx, th.ID, headSHA); err != nil || pushed {
		t.Fatalf("rejected push must not record dedup (pushed=%v err=%v)", pushed, err)
	}
	msgs := strings.Join(pm.messages(), "\n")
	if !strings.Contains(msgs, "失败") || !strings.Contains(msgs, "non-fast-forward") {
		t.Fatalf("expected sanitized rejection failure notice, got %q", msgs)
	}
	if strings.Contains(msgs, secretToken) || strings.Contains(msgs, urlPass) {
		t.Fatalf("secret leaked in push notice: %q", msgs)
	}
	if strings.Contains(logBuf.String(), secretToken) || strings.Contains(logBuf.String(), urlPass) {
		t.Fatalf("secret leaked in scheduler log: %q", logBuf.String())
	}
}

func TestPushPrePushCommitMismatchSkipsRemote(t *testing.T) {
	ctx := context.Background()
	const headSHA = "3333333333333333333333333333333333333333"
	const branch = "agent-thread-th-push-mismatch"

	st, sched, pm, spy, _ := setupPushUnitScheduler(t, true)
	th := newTestPushThread("th-push-mismatch", branch)
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	ch, _ := st.GetChannel(ctx, "ch-1")
	spy.diff = newTestDiff(headSHA)
	spy.onPush = func(_ context.Context, _ workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
		return workspace.PushBranchResult{}, fmt.Errorf("%w: local branch moved", workspace.ErrPushCommitMismatch)
	}

	sched.handleGitReportPush(ctx, th, ch, "run-mm", "done")

	pushCalls, queryCalls := spy.counts()
	if pushCalls != 1 || queryCalls != 0 {
		t.Fatalf("pushCalls=%d queryCalls=%d, want 1 and 0", pushCalls, queryCalls)
	}
	if pushed, _ := st.HasThreadGitPushHead(ctx, th.ID, headSHA); pushed {
		t.Fatal("commit mismatch must not write dedup record")
	}
	if !pm.hasPush("已拒绝推送") || !pm.hasPush("不一致") {
		t.Fatalf("expected mismatch rejection message, got %v", pm.messages())
	}
}

func TestPushResponseLostReconcilesAndRecordsSuccess(t *testing.T) {
	ctx := context.Background()
	const headSHA = "4444444444444444444444444444444444444444"
	const branch = "agent-thread-th-push-lost"

	st, sched, pm, spy, _ := setupPushUnitScheduler(t, true)
	th := newTestPushThread("th-push-lost", branch)
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	ch, _ := st.GetChannel(ctx, "ch-1")
	spy.diff = newTestDiff(headSHA)
	spy.onPush = func(_ context.Context, _ workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
		return workspace.PushBranchResult{}, fmt.Errorf("%w: worker connection dropped", workspace.ErrPushOutcomeUnknown)
	}
	var attempt atomic.Int32
	spy.onQuery = func(qctx context.Context, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
		if qctx.Err() != nil {
			return workspace.RemoteBranchStatus{}, qctx.Err()
		}
		if attempt.Add(1) == 1 {
			return workspace.RemoteBranchStatus{}, fmt.Errorf("%w: transient EOF", workspace.ErrRemoteQueryFailed)
		}
		return workspace.RemoteBranchStatus{
			BranchName: req.BranchName,
			TargetRef:  "refs/heads/" + req.BranchName,
			Exists:     true,
			SHA:        headSHA,
		}, nil
	}

	sched.handleGitReportPush(ctx, th, ch, "run-lost", "done")

	pushCalls, queryCalls := spy.counts()
	if pushCalls != 1 {
		t.Fatalf("must never auto-retry push, got pushCalls=%d", pushCalls)
	}
	if queryCalls != 2 {
		t.Fatalf("expected bounded read-only retry (2 queries), got %d", queryCalls)
	}
	if pushed, err := st.HasThreadGitPushHead(ctx, th.ID, headSHA); err != nil || !pushed {
		t.Fatalf("reconciled remote match must record dedup (pushed=%v err=%v)", pushed, err)
	}
	if !pm.hasPush("经远端只读核实确认已到达目标提交") || !pm.hasPush("GitHub Compare") {
		t.Fatalf("expected reconciled confirmation with Compare link, got %v", pm.messages())
	}
}

func TestPushCancelBeforePushNeverInvokesGit(t *testing.T) {
	ctx := context.Background()
	const headSHA = "5555555555555555555555555555555555555555"
	const branch = "agent-thread-th-push-pre-cancel"

	st, sched, pm, spy, _ := setupPushUnitScheduler(t, false)
	th := newTestPushThread("th-push-pre-cancel", branch)
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	ch, _ := st.GetChannel(ctx, "ch-1")
	spy.diff = newTestDiff(headSHA)

	entered := make(chan struct{})
	sched.coord.SetNotifier(&callbackApprovalNotifier{
		onSend: func(approvalID string) {
			close(entered)
		},
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		sched.handleGitReportPush(ctx, th, ch, "run-pc", "done")
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("approval prompt not reached")
	}

	if prot := sched.ThreadProtection(ctx, th.ID); !prot.Protected {
		t.Fatalf("expected thread protected while push approval pending, got %+v", prot)
	}
	if !sched.StopThread(ctx, th.ID) {
		t.Fatal("expected StopThread to cancel pending push approval")
	}

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("handleGitReportPush did not exit after cancel")
	}

	pushCalls, queryCalls := spy.counts()
	if pushCalls != 0 || queryCalls != 0 {
		t.Fatalf("expected 0 push and 0 query after cancel before push, got push=%d query=%d", pushCalls, queryCalls)
	}
	if pushed, _ := st.HasThreadGitPushHead(ctx, th.ID, headSHA); pushed {
		t.Fatal("cancelled push before git execution must not record dedup")
	}
	if !pm.hasPush("已取消") {
		t.Fatalf("expected cancelled approval notice, got %v", pm.messages())
	}
	if prot := sched.ThreadProtection(ctx, th.ID); prot.Protected {
		t.Fatalf("expected thread unprotected after cancel, got %+v", prot)
	}
}

type callbackApprovalNotifier struct {
	onSend func(approvalID string)
}

func (c *callbackApprovalNotifier) SendApprovalPrompt(_ context.Context, _, approvalID, _ string) (string, error) {
	if c.onSend != nil {
		c.onSend(approvalID)
	}
	return "msg-" + approvalID, nil
}

func (c *callbackApprovalNotifier) UpdateApprovalPrompt(_ context.Context, _, _, _, _ string) error {
	return nil
}

func TestDagBackgroundPushStopAndUnconfirmedReconcile(t *testing.T) {
	ctx := context.Background()
	const headSHA = "6666666666666666666666666666666666666666"
	const branch = "agent-thread-th-dag-push"

	st, sched, pm, spy, _ := setupPushUnitScheduler(t, true)
	th := newTestPushThread("th-dag-push", branch)
	th.Status = "done"
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	ch, _ := st.GetChannel(ctx, "ch-1")
	spy.diff = newTestDiff(headSHA)

	pushStarted := make(chan struct{})
	spy.onPush = func(pctx context.Context, _ workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
		close(pushStarted)
		<-pctx.Done()
		return workspace.PushBranchResult{}, fmt.Errorf("%w: %w", workspace.ErrPushOutcomeUnknown, pctx.Err())
	}
	spy.onQuery = func(qctx context.Context, _ workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
		if qctx.Err() != nil {
			t.Errorf("reconcile query ctx must be detached from cancelled push ctx, got %v", qctx.Err())
		}
		return workspace.RemoteBranchStatus{}, fmt.Errorf("%w: remote unreachable", workspace.ErrRemoteQueryFailed)
	}

	if !sched.startBackgroundGitReportPush(th, ch, "dag-1", "summary") {
		t.Fatal("expected background push to start")
	}
	select {
	case <-pushStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("background push did not start")
	}

	if counts := sched.InFlightCounts(); counts["active_pushes"] != 1 {
		t.Fatalf("expected active_pushes=1, got %v", counts)
	}
	if prot := sched.ThreadProtection(ctx, th.ID); !prot.Protected || prot.Code != "push_in_progress" {
		t.Fatalf("expected push_in_progress protection, got %+v", prot)
	}

	if !sched.StopThread(ctx, th.ID) {
		t.Fatal("expected StopThread to stop background DAG push")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if sched.InFlightCounts()["active_pushes"] == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if counts := sched.InFlightCounts(); counts["active_pushes"] != 0 {
		t.Fatalf("expected background push cleaned up after !stop, got %v", counts)
	}

	pushCalls, queryCalls := spy.counts()
	if pushCalls != 1 {
		t.Fatalf("must not auto-retry cancelled push, got pushCalls=%d", pushCalls)
	}
	if queryCalls == 0 {
		t.Fatal("expected detached read-only reconcile after cancel")
	}
	if pushed, _ := st.HasThreadGitPushHead(ctx, th.ID, headSHA); pushed {
		t.Fatal("unconfirmed push must not write dedup record")
	}
	if !pm.hasPush("结果未确认") || !pm.hasPush("未写入推送去重记录") || !pm.hasPush("不会自动重推") {
		t.Fatalf("expected honest unconfirmed notice, got %v", pm.messages())
	}
	if pm.hasPush("已推送至远端并核实") || pm.hasPush("推送分支 `"+branch+"` 失败") {
		t.Fatalf("must not misreport unconfirmed outcome as success or failure, got %v", pm.messages())
	}
}

func TestPushTimeoutReconcilesWithoutAutoRetry(t *testing.T) {
	ctx := context.Background()
	const headSHA = "7777777777777777777777777777777777777777"
	const branch = "agent-thread-th-push-timeout"

	st, sched, pm, spy, _ := setupPushUnitScheduler(t, true)
	sched.pushOpts.execTimeout = 60 * time.Millisecond
	th := newTestPushThread("th-push-timeout", branch)
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	ch, _ := st.GetChannel(ctx, "ch-1")
	spy.diff = newTestDiff(headSHA)
	spy.onPush = func(pctx context.Context, _ workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
		<-pctx.Done()
		return workspace.PushBranchResult{}, fmt.Errorf("%w: %w", workspace.ErrPushOutcomeUnknown, pctx.Err())
	}
	spy.onQuery = func(qctx context.Context, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
		if qctx.Err() != nil {
			return workspace.RemoteBranchStatus{}, qctx.Err()
		}
		return workspace.RemoteBranchStatus{
			BranchName: req.BranchName,
			TargetRef:  "refs/heads/" + req.BranchName,
			Exists:     false,
		}, nil
	}

	sched.handleGitReportPush(ctx, th, ch, "run-to", "done")

	pushCalls, queryCalls := spy.counts()
	if pushCalls != 1 || queryCalls != 1 {
		t.Fatalf("pushCalls=%d queryCalls=%d, want 1 and 1", pushCalls, queryCalls)
	}
	if pushed, _ := st.HasThreadGitPushHead(ctx, th.ID, headSHA); pushed {
		t.Fatal("timed-out unconfirmed push must not write dedup record")
	}
	if !pm.hasPush("超时") || !pm.hasPush("未确认") {
		t.Fatalf("expected timeout unconfirmed notice, got %v", pm.messages())
	}
}

func TestPushSuccessButRemoteMismatchOrUnreachableDoesNotDedup(t *testing.T) {
	cases := []struct {
		name      string
		queryFn   func(context.Context, workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error)
		wantMatch string
	}{
		{
			name: "mismatch",
			queryFn: func(_ context.Context, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
				return workspace.RemoteBranchStatus{
					BranchName: req.BranchName,
					TargetRef:  "refs/heads/" + req.BranchName,
					Exists:     true,
					SHA:        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
				}, nil
			},
			wantMatch: "实际提交为",
		},
		{
			name: "absent",
			queryFn: func(_ context.Context, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
				return workspace.RemoteBranchStatus{
					BranchName: req.BranchName,
					TargetRef:  "refs/heads/" + req.BranchName,
					Exists:     false,
				}, nil
			},
			wantMatch: "暂未查询到该分支",
		},
		{
			name: "unreachable",
			queryFn: func(_ context.Context, _ workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
				return workspace.RemoteBranchStatus{}, fmt.Errorf("%w: network down", workspace.ErrRemoteQueryFailed)
			},
			wantMatch: "远端核实未能确认",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			const headSHA = "8888888888888888888888888888888888888888"
			branch := "agent-thread-th-verify-" + tc.name

			st, sched, pm, spy, _ := setupPushUnitScheduler(t, true)
			th := newTestPushThread("th-verify-"+tc.name, branch)
			if err := st.CreateThread(ctx, th); err != nil {
				t.Fatal(err)
			}
			ch, _ := st.GetChannel(ctx, "ch-1")
			spy.diff = newTestDiff(headSHA)
			spy.onQuery = tc.queryFn

			sched.handleGitReportPush(ctx, th, ch, "run-v", "done")

			if pushed, _ := st.HasThreadGitPushHead(ctx, th.ID, headSHA); pushed {
				t.Fatalf("case %s must not record dedup when remote not matched", tc.name)
			}
			if !pm.hasPush(tc.wantMatch) || !pm.hasPush("未写入推送去重记录") {
				t.Fatalf("case %s expected %q in %v", tc.name, tc.wantMatch, pm.messages())
			}
			if pushCalls, _ := spy.counts(); pushCalls != 1 {
				t.Fatalf("case %s expected 1 push call, got %d", tc.name, pushCalls)
			}
		})
	}
}

func TestPushErrorButRemoteConfirmedRecordsSuccess(t *testing.T) {
	ctx := context.Background()
	const headSHA = "9999999999999999999999999999999999999999"
	const branch = "agent-thread-th-push-err-ok"

	st, sched, pm, spy, _ := setupPushUnitScheduler(t, true)
	th := newTestPushThread("th-push-err-ok", branch)
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	ch, _ := st.GetChannel(ctx, "ch-1")
	spy.diff = newTestDiff(headSHA)
	spy.onPush = func(_ context.Context, _ workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
		return workspace.PushBranchResult{}, errors.New("git push exit 128: RPC failed; curl 56")
	}
	spy.onQuery = func(_ context.Context, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
		return workspace.RemoteBranchStatus{
			BranchName: req.BranchName,
			TargetRef:  "refs/heads/" + req.BranchName,
			Exists:     true,
			SHA:        headSHA,
		}, nil
	}

	sched.handleGitReportPush(ctx, th, ch, "run-eok", "done")

	if pushed, err := st.HasThreadGitPushHead(ctx, th.ID, headSHA); err != nil || !pushed {
		t.Fatalf("confirmed remote SHA after git exit error must record dedup (pushed=%v err=%v)", pushed, err)
	}
	if !pm.hasPush("经远端只读核实确认已到达目标提交") || !pm.hasPush("GitHub Compare") {
		t.Fatalf("expected confirmed remote notice with Compare link, got %v", pm.messages())
	}
}

func TestPushNotificationFailureDoesNotAlterGitResultOrBlockSubsequentTask(t *testing.T) {
	ctx := context.Background()
	const head1 = "1212121212121212121212121212121212121212"
	const head2 = "3434343434343434343434343434343434343434"
	const branch = "agent-thread-th-push-notify-fail"
	const leaked = "Bearer secretDiscordBearerToken987654321"

	st, sched, pm, spy, logBuf := setupPushUnitScheduler(t, true)
	th := newTestPushThread("th-push-notify-fail", branch)
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	spy.diff = newTestDiff(head1)
	pm.onPushMessage = func(_ context.Context, _ string) error {
		return fmt.Errorf("discord 500: %s", leaked)
	}

	// Turn 1: push succeeds even though both progress and terminal notices fail.
	if err := sched.HandleHumanMessage(ctx, th.ID, "第一轮", "m-nf-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, th.ID)

	if pushed, err := st.HasThreadGitPushHead(ctx, th.ID, head1); err != nil || !pushed {
		t.Fatalf("notification failure must not alter git result or skip dedup (pushed=%v err=%v)", pushed, err)
	}
	if strings.Contains(logBuf.String(), "secretDiscordBearerToken987654321") {
		t.Fatalf("notification error secret leaked in logs: %s", logBuf.String())
	}

	// Turn 2: subsequent task continues smoothly and pushes head2.
	pm.onPushMessage = nil
	spy.diff = newTestDiff(head2)
	if err := sched.HandleHumanMessage(ctx, th.ID, "第二轮", "m-nf-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, th.ID)

	if pushed, err := st.HasThreadGitPushHead(ctx, th.ID, head2); err != nil || !pushed {
		t.Fatalf("subsequent turn must continue and push head2 (pushed=%v err=%v)", pushed, err)
	}
	if pushCalls, _ := spy.counts(); pushCalls != 2 {
		t.Fatalf("expected 2 total pushes across both turns, got %d", pushCalls)
	}
}

func TestPushLegacyBlockingMessengerIsBounded(t *testing.T) {
	ctx := context.Background()
	const headSHA = "5656565656565656565656565656565656565656"
	const branch = "agent-thread-th-push-hang-msg"

	st, sched, _, spy, _ := setupPushUnitScheduler(t, true)
	sched.pushOpts.notifyTimeout = 80 * time.Millisecond
	bm := &blockingSystemMessenger{blockCh: make(chan struct{})}
	defer close(bm.blockCh)
	sched.SetMessenger(bm)

	th := newTestPushThread("th-push-hang-msg", branch)
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	ch, _ := st.GetChannel(ctx, "ch-1")
	spy.diff = newTestDiff(headSHA)

	start := time.Now()
	sched.handleGitReportPush(ctx, th, ch, "run-hang", "done")
	elapsed := time.Since(start)

	if elapsed > time.Second {
		t.Fatalf("blocking legacy messenger hung push for %v", elapsed)
	}
	if pushed, err := st.HasThreadGitPushHead(ctx, th.ID, headSHA); err != nil || !pushed {
		t.Fatalf("blocking messenger must not alter git result (pushed=%v err=%v)", pushed, err)
	}
	if pushCalls, _ := spy.counts(); pushCalls != 1 {
		t.Fatalf("expected push to complete once, got %d", pushCalls)
	}
}

func TestPushDedupRecheckAndCancelAfterProgress(t *testing.T) {
	ctx := context.Background()
	const headSHA = "abababababababababababababababababababab"
	const branch = "agent-thread-th-push-recheck"

	st, sched, pm, spy, _ := setupPushUnitScheduler(t, true)
	th := newTestPushThread("th-push-recheck", branch)
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	ch, _ := st.GetChannel(ctx, "ch-1")
	spy.diff = newTestDiff(headSHA)

	runCtx, cancel := context.WithCancel(ctx)
	pm.onPushMessage = func(_ context.Context, text string) error {
		if strings.Contains(text, "正在推送") {
			cancel()
		}
		return nil
	}

	sched.handleGitReportPush(runCtx, th, ch, "run-rc", "done")
	if pushCalls, _ := spy.counts(); pushCalls != 0 {
		t.Fatalf("cancel during progress notice must prevent git push, got %d", pushCalls)
	}
	if pushed, _ := st.HasThreadGitPushHead(ctx, th.ID, headSHA); pushed {
		t.Fatal("must not write dedup record when cancelled before push")
	}
	if !pm.hasPush("尚未执行远端推送") {
		t.Fatalf("expected detached cancelled-before-push notice, got %v", pm.messages())
	}
}

func TestPushPersistErrorLoggedAndDoesNotMisreportFailure(t *testing.T) {
	ctx := context.Background()
	const headSHA = "cdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcdcd"
	const branch = "agent-thread-th-push-persist-err"

	dbPath := filepath.Join(t.TempDir(), "db", "test.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults: config.Defaults{
			MaxConcurrentRuns:  1,
			MaxIdleACPProcs:    1,
			TurnBudget:         12,
			TurnTimeoutMin:     15,
			ApprovalTimeoutMin: 5,
			ACPIdleTimeoutMin:  10,
		},
		SeedChannels: []config.SeedChannel{
			{DiscordChannelID: "dc-1", Name: "dev"},
		},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.RepoURL = "https://github.com/org/repo"
	ch.AutoPushBranch = true
	if err := st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}

	mockRT := runtime.NewMockRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return reportAction("完成。"), nil
	})
	pm := &fakePushMessenger{}
	coord := approval.NewCoordinator(st, nil)
	sched := New(st, map[string]runtime.Runtime{"mock": mockRT}, coord, pm, t.TempDir())
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	var logBuf bytes.Buffer
	sched.SetLogger(slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	sched.pushOpts = newTestPushPolicy()
	spy := &spyPushExecutor{diff: newTestDiff(headSHA)}
	sched.nodeExecOverride = func(string) (node.Executor, error) { return spy, nil }

	th := newTestPushThread("th-push-persist-err", branch)
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}

	// Force MarkThreadGitPushHead to fail via a SQLite trigger inside the test DB.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	defer rawDB.Close()
	if _, err := rawDB.ExecContext(ctx, `
		CREATE TRIGGER fail_push_insert BEFORE INSERT ON thread_git_pushes
		BEGIN
			SELECT RAISE(ABORT, 'disk full secret=persistSecret999');
		END;
	`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}

	sched.handleGitReportPush(ctx, th, ch, "run-pe", "done")

	if !pm.hasPush("已推送至远端并核实") {
		t.Fatalf("expected confirmed success even when dedup persistence fails, got %v", pm.messages())
	}
	if !pm.hasPush("本地去重记录写入失败") {
		t.Fatalf("expected persistence failure warning in terminal notice, got %v", pm.messages())
	}
	if strings.Contains(strings.Join(pm.messages(), "\n"), "persistSecret999") || strings.Contains(logBuf.String(), "persistSecret999") {
		t.Fatalf("persistence error secret leaked in message or logs")
	}
}

func TestPushOtherPrePushRejections(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		wantMatch string
	}{
		{name: "local_snapshot", err: workspace.ErrLocalSnapshotPushDisabled, wantMatch: "受管本地快照工作区禁止推送"},
		{name: "invalid_branch", err: workspace.ErrInvalidPushBranch, wantMatch: "分支名不合法"},
		{name: "unsupported_worker", err: node.ErrPushTransportUnsupported, wantMatch: "不支持安全推送"},
		{name: "origin_target", err: fmt.Errorf("%w: origin has 2 push urls", workspace.ErrRemoteQueryFailed), wantMatch: "推送分支"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			const headSHA = "efefefefefefefefefefefefefefefefefefefef"
			branch := "agent-thread-th-rej-" + tc.name

			st, sched, pm, spy, _ := setupPushUnitScheduler(t, true)
			th := newTestPushThread("th-rej-"+tc.name, branch)
			if err := st.CreateThread(ctx, th); err != nil {
				t.Fatal(err)
			}
			ch, _ := st.GetChannel(ctx, "ch-1")
			spy.diff = newTestDiff(headSHA)
			spy.onPush = func(_ context.Context, _ workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
				return workspace.PushBranchResult{}, tc.err
			}

			sched.handleGitReportPush(ctx, th, ch, "run-rej-other", "done")

			pushCalls, queryCalls := spy.counts()
			if pushCalls != 1 || queryCalls != 0 {
				t.Fatalf("case %s expected push=1 query=0, got push=%d query=%d", tc.name, pushCalls, queryCalls)
			}
			if pushed, _ := st.HasThreadGitPushHead(ctx, th.ID, headSHA); pushed {
				t.Fatalf("case %s must not write dedup record", tc.name)
			}
			if !pm.hasPush(tc.wantMatch) {
				t.Fatalf("case %s expected %q in %v", tc.name, tc.wantMatch, pm.messages())
			}
		})
	}
}

func TestPushNormalTurnStopConfirmsRemoteAndSubsequentTurnContinues(t *testing.T) {
	ctx := context.Background()
	const head1 = "1313131313131313131313131313131313131313"
	const head2 = "1414141414141414141414141414141414141414"
	const branch = "agent-thread-th-turn-stop-push"

	st, sched, _, spy, _ := setupPushUnitScheduler(t, true)
	// Use a legacy Messenger (no SendPushMessage) to verify fallback compatibility.
	fm := &fakeMessenger{}
	sched.SetMessenger(fm)

	th := newTestPushThread("th-turn-stop-push", branch)
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	spy.mu.Lock()
	spy.diff = newTestDiff(head1)
	spy.mu.Unlock()

	pushStarted := make(chan struct{})
	var firstPush atomic.Bool
	firstPush.Store(true)
	spy.onPush = func(pctx context.Context, req workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
		if firstPush.CompareAndSwap(true, false) {
			close(pushStarted)
			<-pctx.Done()
			// Simulate push having reached remote just as !stop landed.
			return workspace.PushBranchResult{}, fmt.Errorf("%w: %w", workspace.ErrPushOutcomeUnknown, pctx.Err())
		}
		return workspace.PushBranchResult{
			BranchName:         req.BranchName,
			TargetRef:          "refs/heads/" + req.BranchName,
			PushedSHA:          req.ExpectedSHA,
			TrackingConfigured: true,
		}, nil
	}
	spy.onQuery = func(qctx context.Context, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
		if qctx.Err() != nil {
			t.Errorf("reconcile query ctx must not inherit cancelled turn ctx: %v", qctx.Err())
		}
		spy.mu.Lock()
		sha := spy.diff.HeadSHA
		spy.mu.Unlock()
		return workspace.RemoteBranchStatus{
			BranchName: req.BranchName,
			TargetRef:  "refs/heads/" + req.BranchName,
			Exists:     true,
			SHA:        sha,
		}, nil
	}

	if err := sched.HandleHumanMessage(ctx, th.ID, "第一轮", "m-ts-1"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-pushStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("push did not start in normal turn")
	}

	if !sched.StopThread(ctx, th.ID) {
		t.Fatal("expected StopThread to cancel in-flight push in normal turn")
	}
	waitIdle(t, sched, th.ID)

	if pushed, err := st.HasThreadGitPushHead(ctx, th.ID, head1); err != nil || !pushed {
		t.Fatalf("remote-confirmed head1 after !stop must record dedup (pushed=%v err=%v)", pushed, err)
	}
	if !fm.hasSystem("经远端只读核实确认已到达目标提交") || !fm.hasSystem("GitHub Compare") {
		t.Fatalf("expected legacy Messenger fallback to receive confirmed reconcile notice")
	}

	// Next human turn runs cleanly and pushes head2.
	spy.mu.Lock()
	spy.diff = newTestDiff(head2)
	spy.mu.Unlock()
	if err := sched.HandleHumanMessage(ctx, th.ID, "第二轮", "m-ts-2"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, th.ID)

	if pushed, err := st.HasThreadGitPushHead(ctx, th.ID, head2); err != nil || !pushed {
		t.Fatalf("subsequent turn must continue and push head2 (pushed=%v err=%v)", pushed, err)
	}
}

func TestPushDedupAndGateRecheckAfterApproval(t *testing.T) {
	t.Run("dedup_written_during_approval", func(t *testing.T) {
		ctx := context.Background()
		const headSHA = "1515151515151515151515151515151515151515"
		const branch = "agent-thread-th-recheck-dedup"

		st, sched, _, spy, _ := setupPushUnitScheduler(t, false)
		th := newTestPushThread("th-recheck-dedup", branch)
		if err := st.CreateThread(ctx, th); err != nil {
			t.Fatal(err)
		}
		ch, _ := st.GetChannel(ctx, "ch-1")
		spy.diff = newTestDiff(headSHA)

		sched.coord.SetNotifier(&callbackApprovalNotifier{
			onSend: func(approvalID string) {
				go func() {
					_ = st.MarkThreadGitPushHead(context.Background(), th.ID, headSHA)
					_, _ = sched.coord.Decide(context.Background(), approvalID, "approved")
				}()
			},
		})

		sched.handleGitReportPush(ctx, th, ch, "run-rd", "done")
		if pushCalls, _ := spy.counts(); pushCalls != 0 {
			t.Fatalf("expected 0 pushes when head already marked during approval, got %d", pushCalls)
		}
	})

	t.Run("reset_waits_for_cancelled_background_push", func(t *testing.T) {
		ctx := context.Background()
		const headSHA = "1616161616161616161616161616161616161616"
		const branch = "agent-thread-th-reset-push"

		st, sched, _, spy, _ := setupPushUnitScheduler(t, true)
		th := newTestPushThread("th-reset-push", branch)
		th.Status = "done"
		if err := st.CreateThread(ctx, th); err != nil {
			t.Fatal(err)
		}
		ch, _ := st.GetChannel(ctx, "ch-1")
		spy.diff = newTestDiff(headSHA)

		pushStarted := make(chan struct{})
		reconcileDone := make(chan struct{})
		spy.onPush = func(pctx context.Context, _ workspace.PushBranchRequest) (workspace.PushBranchResult, error) {
			close(pushStarted)
			<-pctx.Done()
			return workspace.PushBranchResult{}, fmt.Errorf("%w: %w", workspace.ErrPushOutcomeUnknown, pctx.Err())
		}
		spy.onQuery = func(_ context.Context, req workspace.RemoteBranchRequest) (workspace.RemoteBranchStatus, error) {
			time.Sleep(40 * time.Millisecond)
			close(reconcileDone)
			return workspace.RemoteBranchStatus{
				BranchName: req.BranchName,
				TargetRef:  "refs/heads/" + req.BranchName,
				Exists:     false,
			}, nil
		}

		if !sched.startBackgroundGitReportPush(th, ch, "dag-reset", "summary") {
			t.Fatal("expected background push to start")
		}
		<-pushStarted

		rctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := sched.ResetThread(rctx, th.ID); err != nil {
			t.Fatalf("ResetThread failed: %v", err)
		}
		select {
		case <-reconcileDone:
		default:
			t.Fatal("ResetThread returned before cancelled background push finished cleanup")
		}
		if counts := sched.InFlightCounts(); counts["active_pushes"] != 0 {
			t.Fatalf("expected active_pushes=0 after ResetThread, got %v", counts)
		}
	})
}

func setupUnpushedScopeScheduler(t *testing.T, threadID string) (*store.Store, *Scheduler, *fakePushMessenger, *spyPushExecutor, store.Thread, store.Channel) {
	t.Helper()
	ctx := context.Background()
	st, sched, pm, spy, _ := setupPushUnitScheduler(t, true)
	th := newTestPushThread(threadID, "agent-"+threadID)
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}
	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	return st, sched, pm, spy, th, ch
}

func TestPushReportFirstPushShowsAllCommits(t *testing.T) {
	ctx := context.Background()
	const headSHA = "1111111111111111111111111111111111111111"
	_, sched, pm, spy, th, ch := setupUnpushedScopeScheduler(t, "th-scope-first")

	spy.diff = workspace.DiffSummary{
		HeadSHA:     headSHA,
		Commits:     "aaa1111 commit-alpha\nbbb2222 commit-beta",
		Stat:        " a.txt | 1 +\n 1 file changed, 1 insertion(+)",
		UpstreamSHA: "",
	}
	sched.handleGitReportPush(ctx, th, ch, "run-scope-1", "done")

	if !pm.hasSystem("commit-alpha") || !pm.hasSystem("commit-beta") {
		t.Fatalf("first push should report all commits vs base, got %v", pm.events)
	}
	if pushCalls, _ := spy.counts(); pushCalls != 1 {
		t.Fatalf("expected 1 push, got %d", pushCalls)
	}
	if bases := spy.bases(); len(bases) != 1 || bases[0] != th.BaseRef {
		t.Fatalf("expected single baseRef collectDiff, got %v", bases)
	}
}

func TestPushReportScopesDiffToRecordedPushHead(t *testing.T) {
	ctx := context.Background()
	const (
		headSHA = "1111111111111111111111111111111111111111"
		pushSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)
	st, sched, pm, spy, th, ch := setupUnpushedScopeScheduler(t, "th-scope-pushed")
	if err := st.MarkThreadGitPushHead(ctx, th.ID, pushSHA); err != nil {
		t.Fatal(err)
	}

	spy.onDiff = func(_ context.Context, _, baseRef string, _ int) (workspace.DiffSummary, error) {
		switch baseRef {
		case th.BaseRef:
			return workspace.DiffSummary{
				HeadSHA:     headSHA,
				UpstreamSHA: pushSHA,
				Commits:     "aaa1111 commit-alpha\nbbb2222 commit-beta",
				Stat:        " a.txt | 2 +\n 1 file changed, 2 insertions(+)",
				BaseSHA:     "dddddddddddddddddddddddddddddddddddddddd",
			}, nil
		case pushSHA:
			return workspace.DiffSummary{
				HeadSHA:     headSHA,
				UpstreamSHA: pushSHA,
				Commits:     "bbb2222 commit-beta",
				Stat:        " b.txt | 1 +\n 1 file changed, 1 insertion(+)",
				BaseSHA:     pushSHA,
			}, nil
		}
		return workspace.DiffSummary{}, fmt.Errorf("unexpected baseRef %q", baseRef)
	}

	sched.handleGitReportPush(ctx, th, ch, "run-scope-2", "done")

	if !pm.hasSystem("commit-beta") {
		t.Fatalf("expected unpushed commit in summary, got %v", pm.events)
	}
	if pm.hasSystem("commit-alpha") {
		t.Fatalf("already-pushed commit must not appear in summary, got %v", pm.events)
	}
	if bases := spy.bases(); len(bases) != 2 || bases[0] != th.BaseRef || bases[1] != pushSHA {
		t.Fatalf("expected collectDiff for baseRef then push head, got %v", bases)
	}
	if pushCalls, _ := spy.counts(); pushCalls != 1 {
		t.Fatalf("expected 1 push, got %d", pushCalls)
	}
	if req := spy.lastPushReq(); req.ExpectedSHA != headSHA {
		t.Fatalf("expected push of head %s, got %s", headSHA, req.ExpectedSHA)
	}
}

func TestPushReportPrefersNarrowerUpstreamBaseline(t *testing.T) {
	ctx := context.Background()
	const (
		headSHA = "1111111111111111111111111111111111111111"
		pushSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		upSHA   = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	)
	st, sched, pm, spy, th, ch := setupUnpushedScopeScheduler(t, "th-scope-upstream")
	if err := st.MarkThreadGitPushHead(ctx, th.ID, pushSHA); err != nil {
		t.Fatal(err)
	}

	spy.onDiff = func(_ context.Context, _, baseRef string, _ int) (workspace.DiffSummary, error) {
		switch baseRef {
		case th.BaseRef:
			return workspace.DiffSummary{
				HeadSHA:     headSHA,
				UpstreamSHA: upSHA,
				Commits:     "a1 commit-alpha\na2 commit-beta\na3 commit-gamma",
				Stat:        " a.txt | 3 +",
				BaseSHA:     "dddddddddddddddddddddddddddddddddddddddd",
			}, nil
		case pushSHA:
			return workspace.DiffSummary{
				HeadSHA:     headSHA,
				UpstreamSHA: upSHA,
				Commits:     "a2 commit-beta\na3 commit-gamma",
				Stat:        " b.txt | 2 +",
				BaseSHA:     pushSHA,
			}, nil
		case upSHA:
			return workspace.DiffSummary{
				HeadSHA:     headSHA,
				UpstreamSHA: upSHA,
				Commits:     "a3 commit-gamma",
				Stat:        " c.txt | 1 +",
				BaseSHA:     upSHA,
			}, nil
		}
		return workspace.DiffSummary{}, fmt.Errorf("unexpected baseRef %q", baseRef)
	}

	sched.handleGitReportPush(ctx, th, ch, "run-scope-3", "done")

	if !pm.hasSystem("commit-gamma") {
		t.Fatalf("expected narrowest unpushed commit in summary, got %v", pm.events)
	}
	if pm.hasSystem("commit-beta") || pm.hasSystem("commit-alpha") {
		t.Fatalf("wider-range commits must not appear in summary, got %v", pm.events)
	}
	if bases := spy.bases(); len(bases) != 3 {
		t.Fatalf("expected collectDiff for baseRef + 2 candidates, got %v", bases)
	}
}

func TestPushReportUsesStorePushHeadWithoutUpstream(t *testing.T) {
	ctx := context.Background()
	const (
		headSHA = "1111111111111111111111111111111111111111"
		pushSHA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)
	st, sched, pm, spy, th, ch := setupUnpushedScopeScheduler(t, "th-scope-store-only")
	if err := st.MarkThreadGitPushHead(ctx, th.ID, pushSHA); err != nil {
		t.Fatal(err)
	}

	spy.onDiff = func(_ context.Context, _, baseRef string, _ int) (workspace.DiffSummary, error) {
		if baseRef == pushSHA {
			return workspace.DiffSummary{
				HeadSHA: headSHA,
				Commits: "bbb2222 commit-beta",
				Stat:    " b.txt | 1 +",
				BaseSHA: pushSHA,
			}, nil
		}
		return workspace.DiffSummary{
			HeadSHA: headSHA,
			Commits: "aaa1111 commit-alpha\nbbb2222 commit-beta",
			Stat:    " a.txt | 2 +",
			BaseSHA: "dddddddddddddddddddddddddddddddddddddddd",
		}, nil
	}

	sched.handleGitReportPush(ctx, th, ch, "run-scope-4", "done")

	if pm.hasSystem("commit-alpha") || !pm.hasSystem("commit-beta") {
		t.Fatalf("expected only post-push commits in summary, got %v", pm.events)
	}
	if bases := spy.bases(); len(bases) != 2 || bases[1] != pushSHA {
		t.Fatalf("expected collectDiff scoped to store push head, got %v", bases)
	}
}

func TestPushReportFallsBackToBaseRefOnStalePushHead(t *testing.T) {
	ctx := context.Background()
	const (
		headSHA = "1111111111111111111111111111111111111111"
		badSHA  = "cccccccccccccccccccccccccccccccccccccccc"
	)
	st, sched, pm, spy, th, ch := setupUnpushedScopeScheduler(t, "th-scope-stale")
	// Well-formed SHA that no longer resolves in the workspace: the candidate
	// diff reports an empty BaseSHA and must be discarded.
	if err := st.MarkThreadGitPushHead(ctx, th.ID, badSHA); err != nil {
		t.Fatal(err)
	}

	spy.onDiff = func(_ context.Context, _, baseRef string, _ int) (workspace.DiffSummary, error) {
		if baseRef == badSHA {
			return workspace.DiffSummary{HeadSHA: headSHA}, nil
		}
		return workspace.DiffSummary{
			HeadSHA: headSHA,
			Commits: "aaa1111 commit-alpha\nbbb2222 commit-beta",
			Stat:    " a.txt | 2 +",
			BaseSHA: "dddddddddddddddddddddddddddddddddddddddd",
		}, nil
	}

	sched.handleGitReportPush(ctx, th, ch, "run-scope-5", "done")

	if !pm.hasSystem("commit-alpha") || !pm.hasSystem("commit-beta") {
		t.Fatalf("stale push head must fall back to baseRef diff, got %v", pm.events)
	}
	if bases := spy.bases(); len(bases) != 2 || bases[1] != badSHA {
		t.Fatalf("expected stale candidate to be probed then discarded, got %v", bases)
	}
}

func TestPushReportIgnoresMalformedPushHead(t *testing.T) {
	ctx := context.Background()
	const headSHA = "1111111111111111111111111111111111111111"
	st, sched, pm, spy, th, ch := setupUnpushedScopeScheduler(t, "th-scope-malformed")
	if err := st.MarkThreadGitPushHead(ctx, th.ID, "deadbeef"); err != nil {
		t.Fatal(err)
	}

	spy.diff = workspace.DiffSummary{
		HeadSHA: headSHA,
		Commits: "aaa1111 commit-alpha",
		Stat:    " a.txt | 1 +",
	}
	sched.handleGitReportPush(ctx, th, ch, "run-scope-6", "done")

	if !pm.hasSystem("commit-alpha") {
		t.Fatalf("malformed push head must fall back to baseRef diff, got %v", pm.events)
	}
	if bases := spy.bases(); len(bases) != 1 || bases[0] != th.BaseRef {
		t.Fatalf("malformed push head must not trigger extra collectDiff, got %v", bases)
	}
}

func TestGitReportSummaryHelpersPreserveShortInput(t *testing.T) {
	commits := "abc1234 first commit\ndef5678 second commit"
	if got := formatGitReportCommits(commits); got != commits {
		t.Fatalf("short commits must be preserved, got %q want %q", got, commits)
	}
	stat := " a.txt | 1 +\n 1 file changed, 1 insertion(+)"
	if got := formatGitReportStat(stat); got != stat {
		t.Fatalf("short stat must be preserved, got %q want %q", got, stat)
	}
	parts := []string{
		"**提交记录**：\n```\n" + commits + "\n```",
		"**变更统计**：\n```\n" + stat + "\n```",
		"🔎 WebUI Diff 审阅：http://127.0.0.1:8787/#diff/th-1",
	}
	want := strings.Join(parts, "\n")
	if got := boundedGitReportSummary(parts); got != want {
		t.Fatalf("short summary must keep original layout, got %q want %q", got, want)
	}
}

func TestFormatGitReportStatKeepsLeadingSummaries(t *testing.T) {
	statLines := []string{
		" tracked1.go | 10 +",
		" tracked2.go | 10 +",
		" tracked3.go | 10 +",
		" tracked4.go | 10 +",
		" tracked5.go | 10 +",
		" tracked6.go | 10 +",
		" 6 files changed, 60 insertions(+)",
		" /dev/null => untracked1.go | 1 +",
		" 1 file changed, 1 insertion(+)",
		" /dev/null => untracked2.go | 1 +",
		" 1 file changed, 1 insertion(+)",
		" /dev/null => untracked3.go | 1 +",
		" 1 file changed, 1 insertion(+)",
		" /dev/null => untracked4.go | 1 +",
		" 1 file changed, 1 insertion(+)",
	}
	got := formatGitReportStat(strings.Join(statLines, "\n"))
	if !strings.Contains(got, "6 files changed, 60 insertions(+)") {
		t.Fatalf("tracked aggregate summary must be kept, got %q", got)
	}
	if !strings.Contains(got, "另有 2 行变更汇总已省略") {
		t.Fatalf("hidden untracked summaries must be counted, got %q", got)
	}
	if strings.Contains(got, "untracked4.go") {
		t.Fatalf("file detail lines must stay omitted, got %q", got)
	}
	if strings.Index(got, "6 files changed") > strings.Index(got, "1 file changed") {
		t.Fatalf("tracked aggregate must precede untracked summaries, got %q", got)
	}
}

func TestPushReportSummaryStaysSingleBoundedMessage(t *testing.T) {
	ctx := context.Background()
	const headSHA = "1111111111111111111111111111111111111111"
	_, sched, pm, spy, th, ch := setupUnpushedScopeScheduler(t, "th-summary-bounds")
	sched.SetWebUIPublicURL("http://127.0.0.1:8787")

	commitLines := []string{"deadbeef " + strings.Repeat("x", 1000)}
	for i := 2; i <= 12; i++ {
		commitLines = append(commitLines, fmt.Sprintf("c%02d commit-%02d", i, i))
	}
	var statLines []string
	for i := 1; i <= 15; i++ {
		statLines = append(statLines, fmt.Sprintf(" file%02d.txt | %d +", i, i))
	}
	statLines = append(statLines, "", " 15 files changed, 105 insertions(+)")

	spy.diff = workspace.DiffSummary{
		HeadSHA:       headSHA,
		Commits:       strings.Join(commitLines, "\n"),
		Stat:          strings.Join(statLines, "\n"),
		Patch:         "diff --git a/a.txt b/a.txt\n+hello\n",
		LineCount:     5,
		LocalSnapshot: true,
	}
	sched.handleGitReportPush(ctx, th, ch, "run-summary-bounds", "done")

	var systemMsgs []string
	for _, event := range pm.events {
		if event.kind == "system" {
			systemMsgs = append(systemMsgs, event.content)
		}
	}
	if len(systemMsgs) != 1 {
		t.Fatalf("expected exactly one Git summary message, got %d: %v", len(systemMsgs), systemMsgs)
	}
	msg := systemMsgs[0]
	if got := utf8.RuneCountInString(msg); got > gitReportSummaryMaxRunes {
		t.Fatalf("Git summary exceeds Discord single-message budget: %d runes", got)
	}
	for _, want := range []string{
		"**提交记录**",
		"另有 7 条提交已省略",
		"部分提交内容已截断",
		"**变更统计**",
		"另有 15 行变更明细已省略",
		"15 files changed",
		"```diff",
		"WebUI Diff 审阅",
	} {
		if !strings.Contains(msg, want) {
			t.Fatalf("Git summary missing %q:\n%s", want, msg)
		}
	}
	for _, unwanted := range []string{"commit-06", "file06.txt", strings.Repeat("x", 200)} {
		if strings.Contains(msg, unwanted) {
			t.Fatalf("Git summary leaked omitted content %q:\n%s", unwanted, msg)
		}
	}
}
