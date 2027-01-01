package scheduler

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// serial_quarantine_restart_test.go — the SERIAL counterpart of the
// store-level corrupt-verdict quarantine regression
// (internal/store/resume_guard_test.go), driven through the real
// scheduler restart paths instead of direct store calls.
//
// Scenario: a file-backed database holds an OPEN thread whose plain
// serial turn was STARTED on a remote node when the daemon died —
// running, never finalized, no DAG, no wake claim, no freeze marker
// and no main-db 'online' attribution — plus one NEWER human message
// sitting above the consumption boundary. A verdict record exists for
// that run but is CORRUPT, so the first RecoverOnStartup must report
// the damage and quarantine the record aside; every later recovery
// succeeds while the .corrupt-* remnant keeps failing closed for
// exactly that run.
//
// The desired end state — what the fix must deliver — is that the
// quarantined evidence still protects the possibly-executed turn:
// thread AND run stay outcome_unknown across repeated restarts and
// node reconnects, wake_pending stays 0, no recovery note or notice is
// produced, no new execution happens, and the queued human message
// survives WITHOUT entering automatic catch-up. An unrelated thread
// frozen by a plain startup interruption must still auto-resume
// normally, proving the evidence stays scoped to its own run.
//
// On the unfixed baseline the corrupt record is quarantined but its
// evidence is never consulted by RecoverOnStartup's
// interrupted→outcome_unknown upgrade: the run lands on plain
// 'interrupted', the thread stays open, ResumeUnconsumedHumanWork
// re-drives the queued message and a fresh turn executes — exactly the
// possibly-executed-work replay the verdict side log exists to
// prevent. This test therefore FAILS on the baseline by design; the
// post-fix pass is verified by the integration gate.

// sqMessenger is a thread-aware Messenger: fakeMessenger records
// events without the thread id, but this regression must prove no
// recovery notice was ever delivered FOR the quarantined thread while
// an unrelated thread legitimately receives its own.
type sqMessenger struct {
	mu     sync.Mutex
	events []sqMessengerEvent
}

type sqMessengerEvent struct {
	threadID string
	kind     string
	content  string
}

func (m *sqMessenger) record(threadID, kind, content string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events = append(m.events, sqMessengerEvent{threadID: threadID, kind: kind, content: content})
}

func (m *sqMessenger) systemCount(threadID, substr string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, e := range m.events {
		if e.threadID == threadID && e.kind == "system" && strings.Contains(e.content, substr) {
			n++
		}
	}
	return n
}

// systemCountExcept counts system events containing substr but not except —
// used to exclude the node-reconnect reminder, which legitimately mentions
// outcome_unknown without announcing a recovery.
func (m *sqMessenger) systemCountExcept(threadID, substr, except string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, e := range m.events {
		if e.threadID == threadID && e.kind == "system" && strings.Contains(e.content, substr) && !strings.Contains(e.content, except) {
			n++
		}
	}
	return n
}

func (m *sqMessenger) SendProgress(_ context.Context, th store.Thread, _ store.Agent, text string) (string, error) {
	m.record(th.ID, "progress", text)
	return "prog", nil
}

func (m *sqMessenger) EditProgress(context.Context, store.Thread, store.Agent, string, string) error {
	return nil
}

func (m *sqMessenger) DeleteProgress(context.Context, store.Thread, string) error {
	return nil
}

func (m *sqMessenger) SendAgentSpeech(_ context.Context, th store.Thread, _ store.Agent, clean, _ string) (string, error) {
	m.record(th.ID, "speech", clean)
	return "speech", nil
}

func (m *sqMessenger) SendSystemMessage(_ context.Context, th store.Thread, text string) error {
	m.record(th.ID, "system", text)
	return nil
}

func TestSerialQuarantinedVerdictRestartKeepsProtection(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")

	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{
		Defaults: config.Defaults{
			MaxConcurrentRuns:  1,
			MaxIdleACPProcs:    1,
			TurnBudget:         50,
			TurnTimeoutMin:     15,
			ApprovalTimeoutMin: 5,
			ACPIdleTimeoutMin:  10,
		},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	seedRemoteAgent(t, st, "remoter", "remote-mock", "accept-edits")

	mkThread := func(id string) {
		t.Helper()
		if err := st.CreateThread(ctx, store.Thread{
			ID:              id,
			ChannelID:       "ch-1",
			DiscordThreadID: "dt-" + id,
			Title:           id,
			WorkspacePath:   filepath.Join(dir, "ws-"+id),
			WorkspaceType:   "empty",
			Status:          "open",
			TurnBudget:      50,
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.UpdateThreadNodeID(ctx, id, "node-a"); err != nil {
			t.Fatal(err)
		}
	}
	mkThread("th-q")
	mkThread("th-ok")

	// th-q: the consumed trigger of the started serial turn, then the
	// run row itself — 'running' with started_at set, exactly what a
	// daemon kill mid-turn leaves behind.
	trig, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-q", AuthorType: "human", AuthorID: "human", Kind: "speech",
		Content: "@remoter QSERIAL-ORIGIN",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, store.Run{
		ID: "run-q-serial", ThreadID: "th-q", AgentID: "remoter",
		TriggerMsgID: trig.ID, Status: "running", StartedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatal(err)
	}
	// The newer human message that was persisted but never consumed —
	// it must survive every restart WITHOUT auto catch-up while the
	// turn's outcome is protected.
	queued, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-q", AuthorType: "human", AuthorID: "human", Kind: "speech",
		Content: "@remoter QSERIAL-QUEUED",
	})
	if err != nil {
		t.Fatal(err)
	}

	// th-ok: an unrelated thread frozen by a plain startup interruption
	// — fully eligible for automatic resume once node-a is back. Its
	// clean recovery proves the quarantine evidence stays scoped to
	// run-q-serial.
	freezeSerialUnknown(t, st, "th-ok", "remoter", "OK-ORIGIN", "startup", "", "", "run", "")

	// The verdict record corresponding to the running turn exists but
	// is CORRUPT: the first recovery must report the damage and move
	// the record aside for forensics.
	vdir := dbPath + ".online-verdicts"
	if err := os.MkdirAll(vdir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(vdir, "run-q-serial.json"), []byte("{corrupt"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := st.RecoverOnStartup(ctx); err == nil || !strings.Contains(err.Error(), "corrupt") {
		t.Fatalf("first RecoverOnStartup = %v, want corrupt-record error", err)
	}
	if _, err := os.Stat(filepath.Join(vdir, "run-q-serial.json")); !os.IsNotExist(err) {
		t.Fatal("corrupt verdict record was not quarantined")
	}
	entries, err := os.ReadDir(vdir)
	if err != nil {
		t.Fatal(err)
	}
	quarantined := false
	for _, e := range entries {
		if strings.Contains(e.Name(), ".corrupt-") {
			quarantined = true
		}
	}
	if !quarantined {
		t.Fatal("no .corrupt-* quarantine remnant found")
	}

	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}

	// At least two successful startup recoveries, each on a freshly
	// opened store — the quarantine remnant must keep failing closed
	// for run-q-serial across every restart.
	var stLive *store.Store
	for round := 0; round < 2; round++ {
		cur, err := store.Open(dbPath)
		if err != nil {
			t.Fatalf("reopen store (round %d): %v", round, err)
		}
		if _, err := cur.RecoverOnStartup(ctx); err != nil {
			_ = cur.CheckpointAndClose()
			t.Fatalf("RecoverOnStartup round %d: %v", round, err)
		}
		th, _ := cur.GetThread(ctx, "th-q")
		rn, _ := cur.GetRun(ctx, "run-q-serial")
		t.Logf("after recovery round %d: th-q=%s run-q-serial=%s", round, th.Status, rn.Status)
		if round == 0 {
			if err := cur.CheckpointAndClose(); err != nil {
				t.Fatal(err)
			}
		} else {
			stLive = cur
		}
	}
	t.Cleanup(func() { _ = stLive.CheckpointAndClose() })

	// Fresh scheduler on the reopened store, attached to a BRAND-NEW
	// hub whose worker dials only after SetNodeManager — the worker
	// registration IS the node-reconnect path and its online callback
	// already runs both resume scans before the explicit repeats below.
	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	fm := &sqMessenger{}
	coord := approval.NewCoordinator(stLive, nil)
	sched := New(stLive, map[string]runtime.Runtime{"mock": localRT}, coord, fm, filepath.Join(dir, "runlogs"))
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	sched.SetWorkspaceManager(workspace.NewManager(filepath.Join(dir, "ws-mgr")))
	startFreshHubWorker(t, sched, localRT, remoteRT, "node-a")

	for i := 0; i < 3; i++ {
		sched.ResumeUnconsumedHumanWork(ctx)
		sched.ResumeOutcomeUnknownThreads(ctx)
		time.Sleep(150 * time.Millisecond)
	}

	// th-ok's legitimate disconnect recovery completes asynchronously;
	// th-q must never start a chain at all.
	waitThreadDone(t, stLive, "th-ok")
	waitIdle(t, sched, "th-ok")
	waitIdle(t, sched, "th-q")
	time.Sleep(300 * time.Millisecond)

	// ---- th-q: thread and turn stay outcome_unknown ----
	thQ, err := stLive.GetThread(ctx, "th-q")
	if err != nil {
		t.Fatal(err)
	}
	if thQ.Status != "outcome_unknown" {
		t.Fatalf("th-q status = %s, want outcome_unknown (quarantined verdict must keep the protection)", thQ.Status)
	}
	runQ, err := stLive.GetRun(ctx, "run-q-serial")
	if err != nil {
		t.Fatal(err)
	}
	if runQ.Status != "outcome_unknown" {
		t.Fatalf("run-q-serial status = %s, want outcome_unknown", runQ.Status)
	}

	// ---- no wake, no recovery note, no notice ----
	wk, err := stLive.GetOutcomeWake(ctx, "th-q")
	if err != nil {
		t.Fatal(err)
	}
	if wk.WakePending || wk.WakeNoteMsgID != 0 || wk.WakeNotice != "" {
		t.Fatalf("th-q wake armed for a quarantined verdict: %+v", wk)
	}
	msgs, err := stLive.ListThreadMessages(ctx, "th-q", 50)
	if err != nil {
		t.Fatal(err)
	}
	queuedSeen := false
	for _, m := range msgs {
		if m.ID == queued.ID {
			queuedSeen = true
		}
		if strings.Contains(m.Content, "已自动解除") || strings.Contains(m.Content, "执行结果未知") {
			t.Fatalf("recovery note persisted on quarantined thread: %q", m.Content)
		}
	}
	if !queuedSeen {
		t.Fatal("queued human message vanished from th-q")
	}
	if n := fm.systemCount("th-q", "已自动解除"); n != 0 {
		t.Fatalf("auto-resume notice delivered for quarantined thread %d time(s)", n)
	}

	// ---- no new execution; the queued message never auto catch-up ----
	if n := runCount(t, stLive, "th-q"); n != 1 {
		t.Fatalf("th-q runs = %d, want 1 (no auto catch-up execution)", n)
	}
	runs, err := stLive.ListRuns(ctx, "th-q", 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range runs {
		if r.TriggerMsgID == queued.ID {
			t.Fatalf("queued message auto-consumed by run %s (status %s)", r.ID, r.Status)
		}
	}
	_, _, _, turns := remoteRT.snapshot()
	for _, tc := range turns {
		if strings.Contains(tc.prompt, "QSERIAL-QUEUED") {
			t.Fatalf("worker executed the queued message despite quarantine: %.200s", tc.prompt)
		}
	}

	// ---- the unrelated thread recovered normally ----
	thOK, err := stLive.GetThread(ctx, "th-ok")
	if err != nil {
		t.Fatal(err)
	}
	if thOK.Status != "done" {
		t.Fatalf("unrelated thread th-ok = %s, want done (clean recovery unaffected by quarantine)", thOK.Status)
	}
	okRun, err := stLive.GetRun(ctx, "run-lost-OK-ORIGIN")
	if err != nil {
		t.Fatal(err)
	}
	if okRun.Status != "auto_resumed" {
		t.Fatalf("th-ok frozen run = %s, want auto_resumed", okRun.Status)
	}
	if len(turns) == 0 {
		t.Fatal("unrelated recovery never reached the worker")
	}
}
