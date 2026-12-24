package scheduler

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

type progressCall struct {
	op       string // "send" | "edit" | "delete"
	threadID string
	agentID  string
	agent    string
	msgID    string
	text     string
	at       time.Time
}

type recordingProgressMessenger struct {
	mu             sync.Mutex
	calls          []progressCall
	speeches       int
	systems        int
	seq            int
	inFlight       int32
	maxInFlight    int32
	sendErr        error
	editErr        error
	deleteErr      error
	onCall         func(c progressCall)
	blockSendCh    chan struct{}
	sendEntered    chan struct{}
	sendOnce       sync.Once
	blockDeleteCh  chan struct{}
	deleteEntered  chan struct{}
	deleteOnce     sync.Once
	ignoreSendCtx  bool
	respectSendCtx bool
}

func (m *recordingProgressMessenger) enter() {
	cur := atomic.AddInt32(&m.inFlight, 1)
	for {
		prev := atomic.LoadInt32(&m.maxInFlight)
		if cur <= prev || atomic.CompareAndSwapInt32(&m.maxInFlight, prev, cur) {
			break
		}
	}
}

func (m *recordingProgressMessenger) leave() {
	atomic.AddInt32(&m.inFlight, -1)
}

func (m *recordingProgressMessenger) SendProgress(ctx context.Context, th store.Thread, a store.Agent, text string) (string, error) {
	m.enter()
	defer m.leave()

	if m.blockSendCh != nil {
		m.sendOnce.Do(func() {
			if m.sendEntered != nil {
				close(m.sendEntered)
			}
		})
		if m.respectSendCtx && !m.ignoreSendCtx {
			select {
			case <-m.blockSendCh:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		} else {
			<-m.blockSendCh
		}
	}

	m.mu.Lock()
	m.seq++
	id := fmt.Sprintf("dag-prog-%d", m.seq)
	err := m.sendErr
	if err != nil {
		id = ""
	}
	c := progressCall{
		op:       "send",
		threadID: th.ID,
		agentID:  a.ID,
		agent:    a.Name,
		msgID:    id,
		text:     text,
		at:       time.Now(),
	}
	m.calls = append(m.calls, c)
	cb := m.onCall
	m.mu.Unlock()
	if cb != nil {
		cb(c)
	}
	return id, err
}

func (m *recordingProgressMessenger) EditProgress(_ context.Context, th store.Thread, a store.Agent, msgID, text string) error {
	m.enter()
	defer m.leave()

	m.mu.Lock()
	err := m.editErr
	c := progressCall{
		op:       "edit",
		threadID: th.ID,
		agentID:  a.ID,
		agent:    a.Name,
		msgID:    msgID,
		text:     text,
		at:       time.Now(),
	}
	m.calls = append(m.calls, c)
	cb := m.onCall
	m.mu.Unlock()
	if cb != nil {
		cb(c)
	}
	return err
}

func (m *recordingProgressMessenger) DeleteProgress(_ context.Context, th store.Thread, msgID string) error {
	m.enter()
	defer m.leave()

	if m.blockDeleteCh != nil {
		m.deleteOnce.Do(func() {
			if m.deleteEntered != nil {
				close(m.deleteEntered)
			}
		})
		<-m.blockDeleteCh
	}

	m.mu.Lock()
	err := m.deleteErr
	c := progressCall{
		op:       "delete",
		threadID: th.ID,
		msgID:    msgID,
		at:       time.Now(),
	}
	m.calls = append(m.calls, c)
	cb := m.onCall
	m.mu.Unlock()
	if cb != nil {
		cb(c)
	}
	return err
}

func (m *recordingProgressMessenger) SendAgentSpeech(_ context.Context, _ store.Thread, _ store.Agent, _, _ string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.speeches++
	return "sp-1", nil
}

func (m *recordingProgressMessenger) SendSystemMessage(_ context.Context, _ store.Thread, _ string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.systems++
	return nil
}

func (m *recordingProgressMessenger) snapshot() []progressCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]progressCall, len(m.calls))
	copy(out, m.calls)
	return out
}

func (m *recordingProgressMessenger) waitFor(t *testing.T, desc string, pred func([]progressCall) bool) []progressCall {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		calls := m.snapshot()
		if pred(calls) {
			return calls
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s; calls=%+v", desc, m.snapshot())
	return nil
}

func setFastDagProgressIntervals(t *testing.T, tick, edit time.Duration) {
	t.Helper()
	oldTick, oldEdit := dagProgressTickInterval, dagProgressEditInterval
	dagProgressTickInterval = tick
	dagProgressEditInterval = edit
	t.Cleanup(func() {
		dagProgressTickInterval = oldTick
		dagProgressEditInterval = oldEdit
	})
}

func setSchedulerMessenger(s *Scheduler, m Messenger) {
	s.mu.Lock()
	s.messenger = m
	s.mu.Unlock()
}

func TestDagProgressParallelEventsSingleMessageEdit(t *testing.T) {
	setFastDagProgressIntervals(t, 200*time.Millisecond, 35*time.Millisecond)
	ctx := context.Background()

	bothStarted := make(chan struct{})
	var startedCount int32
	release := make(chan struct{})

	rt := newRecRuntime(func(ctx context.Context, agent store.Agent, _ store.Thread, _, prompt string, onEvent func(runtime.Event)) (string, error) {
		switch {
		case strings.Contains(prompt, "并行A") || strings.Contains(prompt, "并行B"):
			if atomic.AddInt32(&startedCount, 1) == 2 {
				close(bothStarted)
			}
			// Burst events including secrets, URLs, paths, raw notice/text/plan payloads.
			for i := 0; i < 25; i++ {
				onEvent(runtime.Event{Kind: "text", Text: "SECRET_BODY_TEXT sk-abc1234567890"})
				onEvent(runtime.Event{Kind: "plan", Text: "SECRET_PLAN_PAYLOAD"})
				onEvent(runtime.Event{Kind: "notice", Text: "SECRET_NOTICE_PAYLOAD"})
				onEvent(runtime.Event{Kind: "tool", Text: "go_test --token=sk-secret999999 /etc/passwd https://user:pass@example.com (running)"})
			}
			select {
			case <-release:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		return "完成\n```action\n{\"action\":\"report\"}\n```", nil
	})

	st, sched, _ := setupContextLayerTest(t, rt)
	msg := &recordingProgressMessenger{}
	setSchedulerMessenger(sched, msg)
	if err := st.SetSetting(ctx, "max_concurrent_runs", "4"); err != nil {
		t.Fatal(err)
	}

	// Empty coordinator avoids the post-aggregation serial turn whose agent
	// speech would race the speeches==0 assertion below.
	seedDagGraph(t, st, "th-1", "g-prog-par", "",
		dagTask("t1", "planner", "规划者", "read", "并行A"),
		dagTask("t2", "reviewer", "审查者", "read", "并行B"),
		dagTask("t3", "executor", "执行者", "read", "汇总C", "t1", "t2"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-prog-par")

	select {
	case <-bothStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("parallel tasks did not overlap")
	}

	// Wait until the single board reflects both sanitized tool calls and dep waiting.
	calls := msg.waitFor(t, "sanitized parallel tool activity", func(cs []progressCall) bool {
		for _, c := range cs {
			if (c.op == "send" || c.op == "edit") &&
				strings.Contains(c.text, "[t1]") &&
				strings.Contains(c.text, "[t2]") &&
				strings.Contains(c.text, "go_test") &&
				strings.Contains(c.text, "依赖等待(2)") {
				return true
			}
		}
		return false
	})

	// All updates must share one message ID, use coordinator identity, and avoid leaks.
	var msgID string
	sends, edits := 0, 0
	for _, c := range calls {
		if c.threadID != "th-1" {
			t.Fatalf("unexpected threadID %q", c.threadID)
		}
		switch c.op {
		case "send":
			sends++
			if c.agentID != "planner" {
				t.Fatalf("SendProgress agentID = %q, want coordinator planner", c.agentID)
			}
			msgID = c.msgID
		case "edit":
			edits++
			if c.msgID != msgID {
				t.Fatalf("EditProgress msgID = %q, want %q", c.msgID, msgID)
			}
		}
		if c.op == "send" || c.op == "edit" {
			for _, bad := range []string{"SECRET_BODY_TEXT", "SECRET_PLAN_PAYLOAD", "SECRET_NOTICE_PAYLOAD", "sk-secret", "sk-abc", "/etc/passwd", "user:pass"} {
				if strings.Contains(c.text, bad) {
					t.Fatalf("progress message leaked %q:\n%s", bad, c.text)
				}
			}
		}
	}
	if sends != 1 {
		t.Fatalf("expected exactly 1 SendProgress, got %d", sends)
	}
	// 50 burst events must coalesce well below 50 edits.
	if edits > 10 {
		t.Fatalf("expected burst events to coalesce, got %d edits", edits)
	}
	if maxIF := atomic.LoadInt32(&msg.maxInFlight); maxIF != 1 {
		t.Fatalf("expected serialized Messenger I/O (maxInFlight=1), got %d", maxIF)
	}

	close(release)
	g := waitDagTerminal(t, st, "g-prog-par")
	if g.Status != "done" {
		t.Fatalf("graph status = %q", g.Status)
	}
	waitDagAggregateMsg(t, st, "th-1")

	msg.waitFor(t, "progress delete", func(cs []progressCall) bool {
		for _, c := range cs {
			if c.op == "delete" && c.msgID == msgID {
				return true
			}
		}
		return false
	})

	sched.progressWG.Wait()

	// Ensure temporary progress never entered conversation history.
	msgs, err := st.ListMessagesSince(ctx, "th-1", 0, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range msgs {
		if strings.Contains(m.Content, "任务图进度") {
			t.Fatalf("temporary progress leaked into thread messages: %+v", m)
		}
	}
	// Ensure no speech/system messages were emitted for progress updates.
	msg.mu.Lock()
	speeches := msg.speeches
	msg.mu.Unlock()
	if speeches != 0 {
		t.Fatalf("unexpected agent speech calls during DAG progress: %d", speeches)
	}
}

func TestDagProgressReviewReworkAndApproval(t *testing.T) {
	setFastDagProgressIntervals(t, 200*time.Millisecond, 25*time.Millisecond)
	ctx := context.Background()

	var writeAttempt int32
	var reviewAttempt int32
	gateApproval := make(chan struct{})
	gateRevApproval := make(chan struct{})
	gateRework := make(chan struct{})
	sawRework := make(chan struct{})
	var sawReworkOnce sync.Once

	rt := newRecRuntime(func(ctx context.Context, agent store.Agent, _ store.Thread, _, prompt string, onEvent func(runtime.Event)) (string, error) {
		meta := runtime.TurnMetaFromContext(ctx)
		if strings.Contains(prompt, "进行单卡审查") {
			att := atomic.AddInt32(&reviewAttempt, 1)
			if att == 1 {
				if meta.OnApprovalWait != nil {
					meta.OnApprovalWait(true)
				}
				select {
				case <-gateRevApproval:
				case <-ctx.Done():
					return "", ctx.Err()
				}
				if meta.OnApprovalWait != nil {
					meta.OnApprovalWait(false)
				}
				onEvent(runtime.Event{Kind: "tool", Text: "git_diff (running)"})
				return "TASK_FAILED: 需要补充边界测试", nil
			}
			return "审查通过", nil
		}

		att := atomic.AddInt32(&writeAttempt, 1)
		if att == 1 {
			if meta.OnApprovalWait != nil {
				meta.OnApprovalWait(true)
			}
			select {
			case <-gateApproval:
			case <-ctx.Done():
				return "", ctx.Err()
			}
			if meta.OnApprovalWait != nil {
				meta.OnApprovalWait(false)
			}
			onEvent(runtime.Event{Kind: "tool", Text: "write_file (running)"})
			return "初版完成", nil
		}

		sawReworkOnce.Do(func() { close(sawRework) })
		onEvent(runtime.Event{Kind: "tool", Text: "go_test (running)"})
		select {
		case <-gateRework:
		case <-ctx.Done():
			return "", ctx.Err()
		}
		return "返工完成", nil
	})

	st, sched, _ := setupContextLayerTest(t, rt)
	msg := &recordingProgressMessenger{}
	setSchedulerMessenger(sched, msg)

	task := dagTask("t-rw", "executor", "执行者", "write", "实现鉴权")
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, st, "th-1", "g-rev", "planner", task)
	sched.launchTaskGraph(ctx, "th-1", "g-rev")

	// 1. Write-turn approval state.
	msg.waitFor(t, "write approval state", func(cs []progressCall) bool {
		for _, c := range cs {
			if (c.op == "send" || c.op == "edit") && strings.Contains(c.text, "待审批") && strings.Contains(c.text, "执行者") {
				return true
			}
		}
		return false
	})
	close(gateApproval)

	// 2. Review-turn approval state showing actual reviewer agent.
	msg.waitFor(t, "review approval state", func(cs []progressCall) bool {
		for _, c := range cs {
			if (c.op == "send" || c.op == "edit") && strings.Contains(c.text, "审查待审批") && strings.Contains(c.text, "审查者") {
				return true
			}
		}
		return false
	})
	close(gateRevApproval)

	// 3. Rework attempt shows 返工#1 and tool name.
	select {
	case <-sawRework:
	case <-time.After(3 * time.Second):
		t.Fatal("rework attempt did not start")
	}
	msg.waitFor(t, "rework tool state", func(cs []progressCall) bool {
		for _, c := range cs {
			if (c.op == "send" || c.op == "edit") && strings.Contains(c.text, "返工#1") && strings.Contains(c.text, "go_test") {
				return true
			}
		}
		return false
	})
	close(gateRework)

	g := waitDagTerminal(t, st, "g-rev")
	if g.Status != "done" {
		t.Fatalf("graph status = %q summary=%q", g.Status, g.Summary)
	}
	msg.waitFor(t, "delete after review/rework graph", func(cs []progressCall) bool {
		for _, c := range cs {
			if c.op == "delete" {
				return true
			}
		}
		return false
	})
	sched.progressWG.Wait()
}

func TestDagProgressFailureCancelAndReplaceCleanup(t *testing.T) {
	setFastDagProgressIntervals(t, 200*time.Millisecond, 25*time.Millisecond)
	ctx := context.Background()

	t.Run("failure stops and deletes", func(t *testing.T) {
		gate := make(chan struct{})
		rt := newRecRuntime(func(ctx context.Context, _ store.Agent, _ store.Thread, _, _ string, onEvent func(runtime.Event)) (string, error) {
			onEvent(runtime.Event{Kind: "tool", Text: "build (running)"})
			select {
			case <-gate:
			case <-ctx.Done():
				return "", ctx.Err()
			}
			return "TASK_FAILED: build broken", nil
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		msg := &recordingProgressMessenger{}
		setSchedulerMessenger(sched, msg)

		seedDagGraph(t, st, "th-1", "g-fail-p", "planner",
			dagTask("t1", "executor", "执行者", "read", "构建"),
			dagTask("t2", "planner", "规划者", "read", "后续", "t1"),
		)
		sched.launchTaskGraph(ctx, "th-1", "g-fail-p")
		msg.waitFor(t, "initial send", func(cs []progressCall) bool {
			return len(cs) > 0 && cs[0].op == "send"
		})
		close(gate)

		g := waitDagTerminal(t, st, "g-fail-p")
		if g.Status != "failed" {
			t.Fatalf("status = %q, want failed", g.Status)
		}
		msg.waitFor(t, "delete on failure", func(cs []progressCall) bool {
			for _, c := range cs {
				if c.op == "delete" {
					return true
				}
			}
			return false
		})
		sched.progressWG.Wait()
	})

	t.Run("cancel stops and deletes without late edits", func(t *testing.T) {
		rt := newRecRuntime(func(ctx context.Context, _ store.Agent, _ store.Thread, _, _ string, onEvent func(runtime.Event)) (string, error) {
			onEvent(runtime.Event{Kind: "tool", Text: "scan (running)"})
			<-ctx.Done()
			onEvent(runtime.Event{Kind: "tool", Text: "late_tool (running)"})
			return "", ctx.Err()
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		msg := &recordingProgressMessenger{}
		setSchedulerMessenger(sched, msg)

		seedDagGraph(t, st, "th-1", "g-cancel-p", "planner",
			dagTask("t1", "executor", "执行者", "read", "扫描"),
		)
		sched.launchTaskGraph(ctx, "th-1", "g-cancel-p")
		msg.waitFor(t, "initial send with scan tool", func(cs []progressCall) bool {
			for _, c := range cs {
				if (c.op == "send" || c.op == "edit") && strings.Contains(c.text, "scan") {
					return true
				}
			}
			return false
		})

		sched.cancelDagEngine("th-1")
		g := waitDagTerminal(t, st, "g-cancel-p")
		if g.Status != "cancelled" {
			t.Fatalf("status = %q, want cancelled", g.Status)
		}
		calls := msg.waitFor(t, "delete on cancel", func(cs []progressCall) bool {
			for _, c := range cs {
				if c.op == "delete" {
					return true
				}
			}
			return false
		})
		sched.progressWG.Wait()
		delIdx := -1
		for i, c := range calls {
			if c.op == "delete" {
				delIdx = i
				break
			}
		}
		for i := delIdx + 1; i < len(calls); i++ {
			if calls[i].op == "edit" || calls[i].op == "send" {
				t.Fatalf("late %s after delete: %+v", calls[i].op, calls[i])
			}
		}
	})

	t.Run("replace isolates graphs without cross-talk", func(t *testing.T) {
		releaseG2 := make(chan struct{})
		rt := newRecRuntime(func(ctx context.Context, _ store.Agent, _ store.Thread, _, prompt string, onEvent func(runtime.Event)) (string, error) {
			switch {
			case strings.Contains(prompt, "新图任务"):
				onEvent(runtime.Event{Kind: "tool", Text: "new_tool (running)"})
				select {
				case <-releaseG2:
				case <-ctx.Done():
					return "", ctx.Err()
				}
				return "done", nil
			case strings.Contains(prompt, "旧图任务"):
				// Only the superseded graph's in-flight task blocks until
				// replace cancels it. The post-aggregation coordinator turn
				// must complete normally — blocking it deadlocks the test.
				onEvent(runtime.Event{Kind: "tool", Text: "old_tool (running)"})
				<-ctx.Done()
				return "", ctx.Err()
			default:
				return "完成\n```action\n{\"action\":\"report\"}\n```", nil
			}
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		msg := &recordingProgressMessenger{}
		setSchedulerMessenger(sched, msg)

		res1, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
			CoordinatorAgentID: "planner",
			Tasks:              []BoardTaskInput{{ID: "old-1", Agent: "executor", Goal: "旧图任务"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		var msg1 string
		msg.waitFor(t, "g1 send", func(cs []progressCall) bool {
			for _, c := range cs {
				if c.op == "send" && strings.Contains(c.text, res1.GraphID) {
					msg1 = c.msgID
					return true
				}
			}
			return false
		})

		res2, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
			CoordinatorAgentID: "planner",
			Append:             false,
			Tasks:              []BoardTaskInput{{ID: "new-1", Agent: "executor", Goal: "新图任务"}},
		})
		if err != nil {
			t.Fatal(err)
		}

		var msg2 string
		msg.waitFor(t, "g1 deleted and g2 sent", func(cs []progressCall) bool {
			del1, got2 := false, false
			for _, c := range cs {
				if c.op == "delete" && c.msgID == msg1 {
					del1 = true
				}
				if c.op == "send" && strings.Contains(c.text, res2.GraphID) {
					msg2 = c.msgID
					got2 = true
				}
			}
			return del1 && got2
		})
		if msg1 == msg2 {
			t.Fatalf("expected distinct progress message IDs across replaced graphs, both %q", msg1)
		}

		close(releaseG2)
		g2 := waitDagTerminal(t, st, res2.GraphID)
		if g2.Status != "done" {
			t.Fatalf("g2 status = %q", g2.Status)
		}
		calls := msg.waitFor(t, "g2 deleted", func(cs []progressCall) bool {
			for _, c := range cs {
				if c.op == "delete" && c.msgID == msg2 {
					return true
				}
			}
			return false
		})
		sched.progressWG.Wait()

		for _, c := range calls {
			if c.op == "edit" && c.msgID == msg2 && strings.Contains(c.text, res1.GraphID) {
				t.Fatalf("old graph edited new graph message: %+v", c)
			}
			if c.op == "edit" && c.msgID == msg1 && strings.Contains(c.text, res2.GraphID) {
				t.Fatalf("new graph edited old graph message: %+v", c)
			}
		}
	})
}

func TestDagProgressSlowAndUnavailableDiscord(t *testing.T) {
	setFastDagProgressIntervals(t, 100*time.Millisecond, 25*time.Millisecond)
	ctx := context.Background()

	t.Run("slow send does not block task completion or slot release", func(t *testing.T) {
		rt := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, onEvent func(runtime.Event)) (string, error) {
			onEvent(runtime.Event{Kind: "tool", Text: "fast_op (running)"})
			return "ok", nil
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		msg := &recordingProgressMessenger{
			blockSendCh:   make(chan struct{}),
			sendEntered:   make(chan struct{}),
			blockDeleteCh: make(chan struct{}),
			deleteEntered: make(chan struct{}),
			ignoreSendCtx: true,
		}
		var closeSendOnce, closeDelOnce sync.Once
		unblockSend := func() { closeSendOnce.Do(func() { close(msg.blockSendCh) }) }
		unblockDelete := func() { closeDelOnce.Do(func() { close(msg.blockDeleteCh) }) }
		t.Cleanup(func() {
			unblockSend()
			unblockDelete()
		})
		setSchedulerMessenger(sched, msg)

		// Empty coordinator avoids launching a follow-up serial planner turn
		// that would immediately re-acquire the thread's execution slot right
		// after the DAG finishes.
		seedDagGraph(t, st, "th-1", "g-slow", "",
			dagTask("t1", "executor", "执行者", "read", "快任务"),
		)
		sched.launchTaskGraph(ctx, "th-1", "g-slow")

		select {
		case <-msg.sendEntered:
		case <-time.After(3 * time.Second):
			t.Fatal("SendProgress was not entered")
		}

		// While SendProgress is still blocked, the graph MUST finish and release slots.
		g := waitDagTerminal(t, st, "g-slow")
		if g.Status != "done" {
			t.Fatalf("graph status = %q, want done", g.Status)
		}
		deadline := time.Now().Add(2 * time.Second)
		for sched.dagEngineFor("th-1") != nil && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if sched.dagEngineFor("th-1") != nil {
			t.Fatal("dag engine did not release ownership while SendProgress was blocked")
		}
		if q := sched.QueueStatus(ctx); q.ActiveSlots != 0 {
			t.Fatalf("expected ActiveSlots=0 while SendProgress blocked, got %d", q.ActiveSlots)
		}

		// Unblock send: because stop() already fired, it must immediately delete without editing.
		unblockSend()
		select {
		case <-msg.deleteEntered:
		case <-time.After(3 * time.Second):
			t.Fatal("DeleteProgress was not entered after blocked SendProgress returned")
		}
		unblockDelete()
		sched.progressWG.Wait()

		for _, c := range msg.snapshot() {
			if c.op == "edit" {
				t.Fatalf("unexpected late edit after graph completed while send was blocked: %+v", c)
			}
		}
	})

	t.Run("unavailable discord does not break execution or spam retries", func(t *testing.T) {
		rt := newRecRuntime(func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, onEvent func(runtime.Event)) (string, error) {
			for i := 0; i < 30; i++ {
				onEvent(runtime.Event{Kind: "tool", Text: "op (running)"})
			}
			return "ok", nil
		})
		st, sched, _ := setupContextLayerTest(t, rt)
		msg := &recordingProgressMessenger{
			sendErr: errors.New("discord 503"),
		}
		setSchedulerMessenger(sched, msg)

		seedDagGraph(t, st, "th-1", "g-down", "planner",
			dagTask("t1", "executor", "执行者", "read", "任务"),
		)
		sched.launchTaskGraph(ctx, "th-1", "g-down")

		g := waitDagTerminal(t, st, "g-down")
		if g.Status != "done" {
			t.Fatalf("graph status = %q, want done", g.Status)
		}
		sched.progressWG.Wait()

		calls := msg.snapshot()
		sends := 0
		for _, c := range calls {
			if c.op == "delete" {
				t.Fatalf("DeleteProgress should not be called when SendProgress never returned an ID: %+v", c)
			}
			if c.op == "send" {
				sends++
			}
		}
		if sends > 3 {
			t.Fatalf("expected failed SendProgress to respect cooldown, got %d attempts", sends)
		}
	})
}

func TestDagProgressAppendTasks(t *testing.T) {
	setFastDagProgressIntervals(t, 200*time.Millisecond, 25*time.Millisecond)
	ctx := context.Background()
	release := make(chan struct{})
	t1Started := make(chan struct{})
	var once sync.Once

	rt := newRecRuntime(func(ctx context.Context, _ store.Agent, _ store.Thread, _, prompt string, onEvent func(runtime.Event)) (string, error) {
		if strings.Contains(prompt, "首任务") {
			once.Do(func() { close(t1Started) })
			onEvent(runtime.Event{Kind: "tool", Text: "step1 (running)"})
			select {
			case <-release:
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		return "ok", nil
	})
	st, sched, _ := setupContextLayerTest(t, rt)
	msg := &recordingProgressMessenger{}
	setSchedulerMessenger(sched, msg)

	res, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		CoordinatorAgentID: "planner",
		Tasks:              []BoardTaskInput{{ID: "t1", Agent: "executor", Goal: "首任务"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-t1Started:
	case <-time.After(3 * time.Second):
		t.Fatal("t1 did not start")
	}
	msg.waitFor(t, "initial t1 board", func(cs []progressCall) bool {
		for _, c := range cs {
			if c.op == "send" && strings.Contains(c.text, "[t1]") {
				return true
			}
		}
		return false
	})

	appRes, err := sched.SubmitBoardTasks(ctx, "th-1", SubmitBoardRequest{
		CoordinatorAgentID: "planner",
		Append:             true,
		Tasks:              []BoardTaskInput{{ID: "t2", Agent: "planner", Goal: "追加任务", Deps: []string{"t1"}}},
	})
	if err != nil || !appRes.Appended || appRes.GraphID != res.GraphID {
		t.Fatalf("append failed: res=%+v err=%v", appRes, err)
	}

	msg.waitFor(t, "appended task rendered on same board", func(cs []progressCall) bool {
		for _, c := range cs {
			if c.op == "edit" && strings.Contains(c.text, "[t2]") && strings.Contains(c.text, "依赖等待(1)") && strings.Contains(c.text, "0/2") {
				return true
			}
		}
		return false
	})

	close(release)
	g := waitDagTerminal(t, st, res.GraphID)
	if g.Status != "done" {
		t.Fatalf("status = %q", g.Status)
	}
	sched.progressWG.Wait()
}

func TestDagProgressStaleActivityAndParallelApprovalWait(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	s := New(nil, nil, nil, nil, "")
	s.nowFn = func() time.Time { return now }
	s.threads["th-1"] = &threadCtrl{}

	p := newDagProgress(s, store.Thread{ID: "th-1"}, store.TaskGraph{ID: "g-1", Status: "active"})
	h1 := p.beginTurn("t1", "执行者甲", false)
	h1.onEvent(runtime.Event{Kind: "tool", Text: "https://user:pass@evil.example/a?token=123 (failed)"})
	if got := p.tasks["t1"].activity.Label; got != "tool (failed)" {
		t.Fatalf("safeDagToolLabel = %q, want %q", got, "tool (failed)")
	}

	// Closing h1 invalidates late events and clears dangling approval state.
	h1.setApproval(true)
	h1.close()
	h1.onEvent(runtime.Event{Kind: "tool", Text: "late_tool (running)"})
	if p.tasks["t1"].waitingApproval {
		t.Fatal("expected close() to clear dangling waitingApproval")
	}
	if strings.Contains(p.tasks["t1"].activity.Label, "late_tool") {
		t.Fatal("late event after close() should be ignored")
	}

	// Terminal store status suppresses any lingering activity.
	h2 := p.beginTurn("t2", "执行者乙", false)
	h2.onEvent(runtime.Event{Kind: "tool", Text: "go_test (running)"})
	act, _ := p.snapshot([]store.DagTask{
		{ID: "t2", Status: "succeeded", AgentName: "执行者乙"},
		{ID: "t1", Status: "pending", AgentName: "执行者甲"},
	})
	if _, exists := act["t2"]; exists {
		t.Fatalf("terminal task t2 should not retain activity: %+v", act["t2"])
	}
	if act["t1"].Kind != "" {
		t.Fatalf("pending task t1 should not retain stale tool activity: %+v", act["t1"])
	}

	// Rework status preserved on pending card.
	p.taskRequeued("t1")
	act, _ = p.snapshot([]store.DagTask{{ID: "t1", Status: "pending", RetryCount: 1}})
	if act["t1"].Kind != "rework" {
		t.Fatalf("expected rework kind preserved for pending rework task, got %+v", act["t1"])
	}

	// Parallel approval ref-counting on threadCtrl.
	e := &dagEngine{sched: s, threadID: "th-1"}
	e.setTaskApprovalWait("run-1", true)
	e.setTaskApprovalWait("run-2", true)
	e.setTaskApprovalWait("run-1", false)
	s.mu.Lock()
	stillWaiting := s.threads["th-1"].waitingApproval
	s.mu.Unlock()
	if !stillWaiting {
		t.Fatal("expected tc.waitingApproval to stay true while run-2 still waits")
	}
	e.setTaskApprovalWait("run-2", false)
	s.mu.Lock()
	cleared := !s.threads["th-1"].waitingApproval
	s.mu.Unlock()
	if !cleared {
		t.Fatal("expected tc.waitingApproval to clear once all tasks resumed")
	}
}

func TestDagProgressPeriodicTickAndIntegrationPhases(t *testing.T) {
	setFastDagProgressIntervals(t, 25*time.Millisecond, 15*time.Millisecond)
	ctx := context.Background()

	var curMu sync.Mutex
	curNow := time.Now().UTC().Truncate(time.Second)
	getNow := func() time.Time {
		curMu.Lock()
		defer curMu.Unlock()
		return curNow
	}
	advance := func(d time.Duration) {
		curMu.Lock()
		curNow = curNow.Add(d)
		curMu.Unlock()
	}

	release := make(chan struct{})
	started := make(chan struct{})
	var startOnce sync.Once
	rt := newRecRuntime(func(ctx context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		startOnce.Do(func() { close(started) })
		select {
		case <-release:
		case <-ctx.Done():
			return "", ctx.Err()
		}
		return "ok", nil
	})
	st, sched, _ := setupContextLayerTest(t, rt)
	sched.nowFn = getNow
	msg := &recordingProgressMessenger{}
	setSchedulerMessenger(sched, msg)

	seedDagGraph(t, st, "th-1", "g-tick", "planner",
		dagTask("t1", "executor", "执行者", "read", "长任务"),
	)
	sched.launchTaskGraph(ctx, "th-1", "g-tick")
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("task did not start")
	}
	msg.waitFor(t, "running state rendered", func(cs []progressCall) bool {
		for _, c := range cs {
			if (c.op == "send" || c.op == "edit") && strings.Contains(c.text, "运行中") {
				return true
			}
		}
		return false
	})

	// Advance clock without emitting any events; periodic tick must refresh the board.
	advance(3 * time.Minute)
	msg.waitFor(t, "periodic tick refresh with stall warning", func(cs []progressCall) bool {
		for _, c := range cs {
			if c.op == "edit" && strings.Contains(c.text, "静默") {
				return true
			}
		}
		return false
	})

	e := sched.dagEngineFor("th-1")
	if e == nil {
		t.Fatal("expected live engine")
	}
	e.setProgressPhase("integrating")
	advance(time.Second)
	msg.waitFor(t, "integrating phase", func(cs []progressCall) bool {
		for _, c := range cs {
			if c.op == "edit" && strings.Contains(c.text, "集成中") {
				return true
			}
		}
		return false
	})

	e.setProgressPhase("verifying")
	advance(time.Second)
	msg.waitFor(t, "verifying phase", func(cs []progressCall) bool {
		for _, c := range cs {
			if c.op == "edit" && strings.Contains(c.text, "集成验证中") {
				return true
			}
		}
		return false
	})

	e.setProgressPhase("integration_failed")
	advance(time.Second)
	msg.waitFor(t, "integration_failed phase", func(cs []progressCall) bool {
		for _, c := range cs {
			if c.op == "edit" && strings.Contains(c.text, "集成验证失败") {
				return true
			}
		}
		return false
	})

	close(release)
	g := waitDagTerminal(t, st, "g-tick")
	if g.Status != "done" {
		t.Fatalf("status = %q", g.Status)
	}
	sched.progressWG.Wait()
}
