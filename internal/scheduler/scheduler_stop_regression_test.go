package scheduler

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/approval"
	"cordloom/internal/config"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

// scheduler_stop_regression_test.go — the !stop-boundary counterpart of
// the serial quarantine restart regression
// (serial_quarantine_restart_test.go): the SAME corrupt-verdict
// isolation evidence sits on an old same-thread turn, but this time a
// manual !stop boundary covers the old messages BEFORE the restart.
//
// Scenario: a file-backed database holds an OPEN thread whose old
// serial round was started on a remote node, never finalized, and has
// a CORRUPT online-verdict record — durable proof an online-anomaly
// verdict existed for that run. A human !stop then landed on that
// thread (persisted as the system note plus the cancel_seq boundary
// below every old message id), and the daemon restarted twice. The
// Store contract is explicit about what recovery may do with that
// evidence: the human boundary vetoes the outcome_unknown upgrade, so
// the covered run keeps its plain 'interrupted' row with the 'online'
// attribution stamped — it must NEVER be upgraded, flipped to
// 'auto_resumed', or executed. A NEW human message must still start a
// fresh turn; when THAT turn is lost to a real worker disconnect and
// the node reconnects, automatic recovery must wake exactly one
// verification turn — while the boundary-vetoed old round and its
// queued message stay dead forever, across every repeated restart and
// reconnect.
//
// Two controls ride the same database: th-quar carries the identical
// corrupt evidence with NO !stop, so its uncancelled isolation
// protection must survive every restart and reconnect untouched;
// th-frozen is a round already frozen outcome_unknown awaiting MANUAL
// confirmation — a real !stop on it must still record the boundary
// without ever downgrading the guard.
//
// On the pre-fix baseline the boundary-blind upgrade parks
// run-stop-old as outcome_unknown/'online': the freeze-scope guard
// then sees an unknown run the NEW freeze does not cover and refuses
// every auto-resume, so th-stop wedges in outcome_unknown even though
// the human already stopped the old work and the new turn's disconnect
// is exactly the auto-resumable kind. This test therefore FAILS on
// the pre-fix baseline by design; the post-fix pass is verified by
// the integration gate.

// assertStopBoundaryEndState verifies the full desired end state on
// one store generation: the new round auto-recovered exactly once, the
// boundary-covered old round kept its interrupted/'online' attribution
// without ever executing or being mislabeled, every cancelled/old
// message stayed dead, and both controls kept their protection. It
// runs on the post-reconnect store and again after a second restart
// to prove repeated recovery stays idempotent.
func assertStopBoundaryEndState(t *testing.T, st *store.Store, fm *sqMessenger, remoteRT *recRuntime,
	vdir string, mOldID, mOldQID, mNewID, qQueuedID int64) {
	t.Helper()
	ctx := context.Background()

	// ---- th-stop: the new round recovered, exactly once ----
	thStop, err := st.GetThread(ctx, "th-stop")
	if err != nil {
		t.Fatal(err)
	}
	if thStop.Status != "done" {
		t.Fatalf("th-stop = %s, want done (new round must auto-recover)", thStop.Status)
	}

	msgs, err := st.ListThreadMessages(ctx, "th-stop", 100)
	if err != nil {
		t.Fatal(err)
	}
	noteCount := 0
	var noteID int64
	for _, m := range msgs {
		if m.AuthorType == "system" && strings.Contains(m.Content, "执行结果未知") {
			noteCount++
			noteID = m.ID
		}
	}
	if noteCount != 1 || noteID == 0 {
		t.Fatalf("th-stop persisted recovery notes = %d, want exactly 1", noteCount)
	}

	runs, err := st.ListRuns(ctx, "th-stop", 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 3 {
		t.Fatalf("th-stop runs = %d, want exactly 3 (old round + lost new round + resumed)", len(runs))
	}
	var runOld, runNew, runResumed store.Run
	oldTriggers, resumedTriggers := 0, 0
	for _, r := range runs {
		switch r.TriggerMsgID {
		case mOldID:
			oldTriggers++
			runOld = r
		case mOldQID:
			t.Fatalf("cancelled old message %d was consumed by run %s (status %s)", mOldQID, r.ID, r.Status)
		case mNewID:
			runNew = r
		case noteID:
			resumedTriggers++
			runResumed = r
		}
	}
	if oldTriggers != 1 || runOld.ID != "run-stop-old" {
		t.Fatalf("old-round run triggers = %d (run %q), want exactly run-stop-old", oldTriggers, runOld.ID)
	}
	if runNew.ID == "" {
		t.Fatal("new-round run (triggered by the post-restart human message) missing")
	}
	if runNew.Status != "auto_resumed" {
		t.Fatalf("new-round run = %s, want auto_resumed", runNew.Status)
	}
	if resumedTriggers != 1 || runResumed.ID == "" || runResumed.Status != "done" {
		t.Fatalf("resumed wake runs = %d (status %q), want exactly 1 done turn", resumedTriggers, runResumed.Status)
	}
	// The boundary-vetoed old round keeps its honest interrupted
	// attribution: the !stop boundary vetoed the outcome_unknown
	// upgrade, the 'online' verdict evidence stays stamped for
	// forensics, and the run must never be flipped to auto_resumed —
	// stamping it would fake a safe recovery of possibly-executed work
	// the operator already chose to set aside.
	if runOld.Status != "interrupted" {
		t.Fatalf("old round run-stop-old = %s, want interrupted (!stop-covered: never outcome_unknown, never auto_resumed)", runOld.Status)
	}
	if oc, _, _, oerr := st.RunOutcomeAttribution(ctx, "run-stop-old"); oerr != nil || oc != "online" {
		t.Fatalf("run-stop-old attribution = %q err=%v, want 'online'", oc, oerr)
	}

	// The wake fired exactly once: one notice, the claim bound to the
	// resumed run + note, and the dispatch mark proving the request
	// reached the executor.
	if n := fm.systemCount("th-stop", "已自动解除"); n != 1 {
		t.Fatalf("auto-resume notices for th-stop = %d, want exactly 1", n)
	}
	wk, err := st.GetOutcomeWake(ctx, "th-stop")
	if err != nil {
		t.Fatal(err)
	}
	if wk.WakePending || wk.WakeClaimRunID != runResumed.ID || wk.WakeClaimNoteID != noteID || wk.WakeDispatchAt <= 0 {
		t.Fatalf("th-stop wake record = %+v, want consumed claim on run %s note %d dispatched", wk, runResumed.ID, noteID)
	}

	// Exactly two remote executions ever: the lost new round and the
	// single recovery turn — never the old round or its queued message.
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 2 {
		t.Fatalf("remote turns = %d, want exactly 2 (lost round + one recovery)", len(turns))
	}
	if !strings.Contains(turns[0].prompt, "STOP-NEW-TASK") {
		t.Fatalf("first remote turn is not the new round: %.200s", turns[0].prompt)
	}
	if !strings.Contains(turns[1].prompt, "执行结果未知") {
		t.Fatalf("second remote turn is not the recovery wake: %.200s", turns[1].prompt)
	}

	// ---- th-quar: identical corrupt evidence, NO !stop — the
	// uncancelled isolation protection must be fully retained ----
	thQuar, err := st.GetThread(ctx, "th-quar")
	if err != nil {
		t.Fatal(err)
	}
	if thQuar.Status != "outcome_unknown" {
		t.Fatalf("th-quar = %s, want outcome_unknown (uncancelled isolation protection)", thQuar.Status)
	}
	runQuar, err := st.GetRun(ctx, "run-quar-old")
	if err != nil {
		t.Fatal(err)
	}
	if runQuar.Status != "outcome_unknown" {
		t.Fatalf("run-quar-old = %s, want outcome_unknown", runQuar.Status)
	}
	if n := runCount(t, st, "th-quar"); n != 1 {
		t.Fatalf("th-quar runs = %d, want 1 (queued message never consumed)", n)
	}
	quarRuns, err := st.ListRuns(ctx, "th-quar", 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range quarRuns {
		if r.TriggerMsgID == qQueuedID {
			t.Fatalf("th-quar queued message %d consumed by run %s", qQueuedID, r.ID)
		}
	}
	wk, err = st.GetOutcomeWake(ctx, "th-quar")
	if err != nil {
		t.Fatal(err)
	}
	if wk.WakePending {
		t.Fatal("th-quar wake armed — isolation protection lost")
	}

	// ---- th-frozen: a real !stop on an awaiting-manual freeze keeps
	// the guard and records the boundary ----
	thFrozen, err := st.GetThread(ctx, "th-frozen")
	if err != nil {
		t.Fatal(err)
	}
	if thFrozen.Status != "outcome_unknown" {
		t.Fatalf("th-frozen = %s, want outcome_unknown (!stop must not downgrade)", thFrozen.Status)
	}
	frozen := mustListFrozen(t, st)
	var ftFrozen *store.FrozenOutcomeThread
	for i := range frozen {
		if frozen[i].ID == "th-frozen" {
			ftFrozen = &frozen[i]
		}
	}
	if ftFrozen == nil {
		t.Fatal("th-frozen missing from the frozen list")
	}
	if thFrozen.CancelSeq < ftFrozen.OutcomeHead {
		t.Fatalf("th-frozen cancel_seq=%d < freeze head=%d — !stop boundary missing", thFrozen.CancelSeq, ftFrozen.OutcomeHead)
	}
	wk, err = st.GetOutcomeWake(ctx, "th-frozen")
	if err != nil {
		t.Fatal(err)
	}
	if wk.WakePending {
		t.Fatal("th-frozen wake armed — manual freeze auto-resumed")
	}

	// No thread may hold unconsumed human work left over from the
	// cancelled rounds.
	unconsumed, err := st.ListThreadsWithUnconsumedHuman(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, th := range unconsumed {
		switch th.ID {
		case "th-stop", "th-quar", "th-frozen":
			t.Fatalf("thread %s has unconsumed human work", th.ID)
		}
	}

	// The quarantine evidence persists for forensics — protection
	// fails closed, never silently dropped.
	entries, err := os.ReadDir(vdir)
	if err != nil {
		t.Fatal(err)
	}
	remnants := 0
	for _, e := range entries {
		if strings.Contains(e.Name(), ".corrupt-") {
			remnants++
		}
	}
	if remnants != 2 {
		t.Fatalf("verdict quarantine remnants = %d, want 2", remnants)
	}
}

func TestSchedulerStopBoundaryQuarantineRestartRegression(t *testing.T) {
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
	mkThread("th-stop")
	mkThread("th-quar")
	mkThread("th-frozen")

	// th-stop's OLD round: the consumed trigger, the run row a daemon
	// kill mid-turn leaves ('running', never finalized), and a still
	// queued human message above it — all later covered by !stop.
	mOld, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-stop", AuthorType: "human", AuthorID: "human", Kind: "speech",
		Content: "@remoter STOP-OLD-TASK", DiscordMsgID: "m-stop-old",
	})
	if err != nil {
		t.Fatal(err)
	}
	mOldQ, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-stop", AuthorType: "human", AuthorID: "human", Kind: "speech",
		Content: "@remoter STOP-OLD-QUEUED", DiscordMsgID: "m-stop-oldq",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, store.Run{
		ID: "run-stop-old", ThreadID: "th-stop", AgentID: "remoter",
		TriggerMsgID: mOld.ID, Status: "running", StartedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatal(err)
	}

	// th-quar: the identical old-round shape WITHOUT a !stop — the
	// uncancelled isolation anomaly whose protection must survive
	// every restart and reconnect untouched.
	qTrig, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-quar", AuthorType: "human", AuthorID: "human", Kind: "speech",
		Content: "@remoter QUAR-ORIGIN", DiscordMsgID: "m-quar-trig",
	})
	if err != nil {
		t.Fatal(err)
	}
	qQueued, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-quar", AuthorType: "human", AuthorID: "human", Kind: "speech",
		Content: "@remoter QUAR-QUEUED", DiscordMsgID: "m-quar-q",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, store.Run{
		ID: "run-quar-old", ThreadID: "th-quar", AgentID: "remoter",
		TriggerMsgID: qTrig.ID, Status: "running", StartedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatal(err)
	}

	// th-frozen: already frozen outcome_unknown awaiting MANUAL
	// confirmation (unattributed cause — the !confirm/!retry path).
	freezeSerialUnknown(t, st, "th-frozen", "remoter", "FROZEN-MANUAL", "", "", "", "run", "")

	// The human !stop boundary covering th-stop's old messages. A real
	// StopThread cannot run pre-restart — nothing is live to stop, so
	// it would report "nothing to stop" and write nothing — so the
	// persisted effects are seeded directly, in StopThread's own
	// order: the system note lands first (below the boundary), then
	// cancel_seq pins the current head so every message at/below it is
	// cancelled work that restart recovery must never resurrect.
	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: "th-stop", AuthorType: "system", AuthorID: "system", Kind: "speech",
		Content: "（系统提示）人类执行了 !stop/停止操作：运行中的回合、后台验证任务、任务图及当前活动批次均已终止或取消。请勿假设此前任务仍在运行；如需继续请等待新的人工指令或批次下发。",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadStopBoundary(ctx, "th-stop"); err != nil {
		t.Fatal(err)
	}

	// CORRUPT verdict records for BOTH old rounds: each recovery pass
	// quarantines one aside and fails loudly; the .corrupt-* remnants
	// then keep failing closed for exactly their runs forever.
	vdir := dbPath + ".online-verdicts"
	if err := os.MkdirAll(vdir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, rid := range []string{"run-stop-old", "run-quar-old"} {
		if err := os.WriteFile(filepath.Join(vdir, rid+".json"), []byte("{corrupt"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}

	// ---- Phase 1: repeated startup recovery -------------------------
	// Two corrupt records are quarantined one per pass; the third pass
	// merges the remnant evidence ('online' attribution) and runs the
	// interrupted/orphan audits; the fourth proves the state is stable.
	var stLive *store.Store
	for round := 0; round < 4; round++ {
		cur, err := store.Open(dbPath)
		if err != nil {
			t.Fatalf("reopen store (round %d): %v", round, err)
		}
		res, rerr := cur.RecoverOnStartup(ctx)
		if round < 2 {
			if rerr == nil || !strings.Contains(rerr.Error(), "corrupt") {
				_ = cur.CheckpointAndClose()
				t.Fatalf("RecoverOnStartup round %d = %v, want corrupt-record error", round, rerr)
			}
		} else if rerr != nil {
			_ = cur.CheckpointAndClose()
			t.Fatalf("RecoverOnStartup round %d: %v", round, rerr)
		}
		if round == 2 && res.MergedQuarantinedVerdicts != 2 {
			_ = cur.CheckpointAndClose()
			t.Fatalf("round 2 merged %d quarantined verdicts, want 2", res.MergedQuarantinedVerdicts)
		}
		if round == 3 {
			stLive = cur
		} else if err := cur.CheckpointAndClose(); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _ = stLive.CheckpointAndClose() })

	// ---- post-recovery state: boundary veto vs. retained protection --
	thStop, err := stLive.GetThread(ctx, "th-stop")
	if err != nil {
		t.Fatal(err)
	}
	if thStop.Status != "open" {
		t.Fatalf("th-stop = %s after recovery, want open (!stop boundary must veto the freeze)", thStop.Status)
	}
	if thStop.CancelSeq < mOldQ.ID {
		t.Fatalf("th-stop cancel_seq=%d does not cover queued old message %d", thStop.CancelSeq, mOldQ.ID)
	}
	runOld, err := stLive.GetRun(ctx, "run-stop-old")
	if err != nil {
		t.Fatal(err)
	}
	// !stop-covered: the boundary vetoes the outcome_unknown upgrade —
	// the run keeps 'interrupted' with the 'online' verdict attribution
	// stamped for forensics, never executed, never auto_resumed.
	if runOld.Status != "interrupted" {
		t.Fatalf("run-stop-old = %s, want interrupted (stop-covered, protected, never executed)", runOld.Status)
	}
	if oc, _, _, oerr := stLive.RunOutcomeAttribution(ctx, "run-stop-old"); oerr != nil || oc != "online" {
		t.Fatalf("run-stop-old attribution = %q err=%v, want 'online'", oc, oerr)
	}
	thQuar, err := stLive.GetThread(ctx, "th-quar")
	if err != nil {
		t.Fatal(err)
	}
	if thQuar.Status != "outcome_unknown" {
		t.Fatalf("th-quar = %s after recovery, want outcome_unknown", thQuar.Status)
	}
	runQuar, err := stLive.GetRun(ctx, "run-quar-old")
	if err != nil {
		t.Fatal(err)
	}
	if runQuar.Status != "outcome_unknown" {
		t.Fatalf("run-quar-old = %s, want outcome_unknown", runQuar.Status)
	}
	thFrozen, err := stLive.GetThread(ctx, "th-frozen")
	if err != nil {
		t.Fatal(err)
	}
	if thFrozen.Status != "outcome_unknown" {
		t.Fatalf("th-frozen = %s after recovery, want outcome_unknown", thFrozen.Status)
	}
	frozen := mustListFrozen(t, stLive)
	var ftQuar, ftFrozen *store.FrozenOutcomeThread
	thStopFrozen := false
	for i := range frozen {
		switch frozen[i].ID {
		case "th-quar":
			ftQuar = &frozen[i]
		case "th-frozen":
			ftFrozen = &frozen[i]
		case "th-stop":
			thStopFrozen = true
		}
	}
	if thStopFrozen {
		t.Fatal("th-stop must not be frozen — the !stop boundary vetoed the orphan freeze")
	}
	if ftQuar == nil || ftQuar.Cause != "online" || ftQuar.CauseKind != "run" || ftQuar.CauseRef != "run-quar-old" {
		t.Fatalf("th-quar freeze marker = %+v, want cause=online kind=run ref=run-quar-old", ftQuar)
	}
	if ftFrozen == nil || ftFrozen.Cause != "" {
		t.Fatalf("th-frozen freeze marker = %+v, want unattributed manual freeze", ftFrozen)
	}
	for _, tid := range []string{"th-stop", "th-quar", "th-frozen"} {
		wk, werr := stLive.GetOutcomeWake(ctx, tid)
		if werr != nil {
			t.Fatal(werr)
		}
		if wk.WakePending {
			t.Fatalf("%s wake pending before any reconnect", tid)
		}
	}

	// ---- Phase 2: scheduler + real worker; new round; real disconnect -
	localRT := newRecRuntime(reportHandler)
	turnStarted := make(chan struct{})
	unblock := make(chan struct{})
	var unblockOnce sync.Once
	releaseTurn := func() { unblockOnce.Do(func() { close(unblock) }) }
	t.Cleanup(releaseTurn)
	var gated atomic.Int32
	remoteRT := newRecRuntime(func(tctx context.Context, agent store.Agent, th store.Thread, initPrompt, prompt string, onEvent func(runtime.Event)) (string, error) {
		// Only the FIRST th-stop turn blocks past cancellation: it is
		// the in-flight request the worker kill below drops for real.
		// Every later th-stop turn (the recovery wake) answers normally.
		if th.ID != "th-stop" || gated.Add(1) != 1 {
			return reportHandler(tctx, agent, th, initPrompt, prompt, onEvent)
		}
		close(turnStarted)
		<-unblock
		return reportHandler(tctx, agent, th, initPrompt, prompt, onEvent)
	})

	fm := &sqMessenger{}
	coord := approval.NewCoordinator(stLive, nil)
	sched := New(stLive, map[string]runtime.Runtime{"mock": localRT}, coord, fm, filepath.Join(dir, "runlogs"))
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	wsMgr := workspace.NewManager(filepath.Join(dir, "ws-mgr"))
	sched.SetWorkspaceManager(wsMgr)
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)

	// Control: a real !stop on the already-frozen awaiting-manual
	// thread records the boundary but must never downgrade the guard.
	if err := sched.HandleHumanMessage(ctx, "th-frozen", "!stop", "dm-fstop"); err != nil {
		t.Fatal(err)
	}
	thF, err := stLive.GetThread(ctx, "th-frozen")
	if err != nil {
		t.Fatal(err)
	}
	if thF.Status != "outcome_unknown" {
		t.Fatalf("th-frozen after !stop = %s, want outcome_unknown", thF.Status)
	}

	// The NEW human message starts a fresh turn on the SAME thread —
	// the !stop boundary covers only messages at/below cancel_seq.
	if err := sched.HandleHumanMessage(ctx, "th-stop", "@remoter STOP-NEW-TASK", "m-stop-new"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-turnStarted:
	case <-time.After(8 * time.Second):
		t.Fatal("post-restart human message never reached the remote worker")
	}
	msgs, err := stLive.ListThreadMessages(ctx, "th-stop", 100)
	if err != nil {
		t.Fatal(err)
	}
	var mNewID int64
	for _, m := range msgs {
		if m.DiscordMsgID == "m-stop-new" {
			mNewID = m.ID
		}
	}
	if mNewID == 0 {
		t.Fatal("new human message not persisted")
	}

	// Real disconnect: kill the worker while its turn request is
	// genuinely in flight — never a timeout, never a spoofed verdict.
	deadConn := workerConnID(t, workers[0])
	stopDagWorker(t, workers[0])
	waitThreadOutcomeUnknown(t, stLive, "th-stop")
	releaseTurn()

	// The freeze must carry disconnect attribution pinned to the NEW
	// run — the old boundary-covered run stays outside this freeze.
	frozen = mustListFrozen(t, stLive)
	var ftStop *store.FrozenOutcomeThread
	for i := range frozen {
		if frozen[i].ID == "th-stop" {
			ftStop = &frozen[i]
		}
	}
	if ftStop == nil {
		t.Fatal("th-stop did not freeze after the real disconnect")
	}
	if ftStop.Cause != "node" || ftStop.CauseNode != "node-a" || ftStop.LostConn != deadConn || ftStop.CauseKind != "run" {
		t.Fatalf("th-stop freeze marker = %+v, want cause=node node=node-a lost_conn=%s kind=run", ftStop, deadConn)
	}
	runs, err := stLive.ListRuns(ctx, "th-stop", 100)
	if err != nil {
		t.Fatal(err)
	}
	var runNewID string
	for _, r := range runs {
		if r.TriggerMsgID == mNewID {
			runNewID = r.ID
		}
	}
	if runNewID == "" {
		t.Fatal("new-round run row missing")
	}
	if ftStop.CauseRef != runNewID {
		t.Fatalf("freeze ref = %q, want new run %q", ftStop.CauseRef, runNewID)
	}

	// Reconnect on a newer connection generation: the node-online
	// callback drives the same scans the explicit repeats below do.
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})

	// Desired end state — on the pre-fix baseline the boundary-blind
	// upgrade leaves run-stop-old outcome_unknown and the stale row
	// vetoes this freeze's auto-resume forever, so th-stop wedges in
	// outcome_unknown instead of recovering.
	waitThreadDone(t, stLive, "th-stop")
	waitIdle(t, sched, "th-stop")

	assertStopBoundaryEndState(t, stLive, fm, remoteRT, vdir, mOld.ID, mOldQ.ID, mNewID, qQueued.ID)

	// Repeated sweeps on the same generation must not duplicate
	// anything.
	for i := 0; i < 3; i++ {
		sched.ResumeOutcomeUnknownThreads(ctx)
		sched.ResumeUnconsumedHumanWork(ctx)
		time.Sleep(150 * time.Millisecond)
	}
	assertStopBoundaryEndState(t, stLive, fm, remoteRT, vdir, mOld.ID, mOldQ.ID, mNewID, qQueued.ID)

	// ---- Phase 3: a second restart + reconnect stays idempotent -----
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	sched.Shutdown(shutdownCtx)
	cancel()
	if err := stLive.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}
	stD, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stD.CheckpointAndClose() })
	resD, err := stD.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("second restart recovery: %v", err)
	}
	if resD.RearmedOutcomeWakes != 0 || resD.FrozenWakeRuns != 0 {
		t.Fatalf("second recovery re-armed/froze wakes: %+v", resD)
	}

	schedD := New(stD, map[string]runtime.Runtime{"mock": localRT},
		approval.NewCoordinator(stD, nil), fm, filepath.Join(dir, "runlogs-d"))
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		schedD.Shutdown(c)
	})
	wsMgrD := workspace.NewManager(filepath.Join(dir, "ws-mgr-d"))
	schedD.SetWorkspaceManager(wsMgrD)
	_, workers2 := startDagNodeWorkers(t, schedD, wsMgrD, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)

	for i := 0; i < 3; i++ {
		schedD.ResumeOutcomeUnknownThreads(ctx)
		schedD.ResumeUnconsumedHumanWork(ctx)
		time.Sleep(150 * time.Millisecond)
	}
	// Worker reconnect on a newer generation of a brand-new hub.
	restartDagWorker(t, ctx, workers2[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	for i := 0; i < 3; i++ {
		schedD.ResumeOutcomeUnknownThreads(ctx)
		schedD.ResumeUnconsumedHumanWork(ctx)
		time.Sleep(150 * time.Millisecond)
	}
	waitIdle(t, schedD, "th-stop")

	assertStopBoundaryEndState(t, stD, fm, remoteRT, vdir, mOld.ID, mOldQ.ID, mNewID, qQueued.ID)
}

// ---------------------------------------------------------------------
// Second regression in this file: the SAME human-boundary rules applied
// to a TRIGGERLESS (internal/scheduled) turn created AFTER the
// historical !stop/!reset boundary.
//
// A run with no message trigger — the shape DAG task turns and other
// internally dispatched work take — cannot be covered by a message-id
// boundary. The historical-boundary veto exists for work the operator
// already decided; a triggerless turn that only STARTED after the
// boundary is new, undecided work and must keep the full online-anomaly
// protection: outcome_unknown run + frozen thread + quarantine
// evidence, forever, across every restart and reconnect — the queued
// human message above the boundary included. The pre-boundary
// triggerless run on the same threads is the control: genuinely old
// decided work still keeps its interrupted/'online' row.
//
// On the current implementation humanBoundaryCoveredRun treats ANY
// triggerless run on a boundary-touched thread as decided, so the new
// turn's corrupt-verdict evidence is ignored: both runs stay
// 'interrupted', both threads stay 'open', and the queued message is
// auto-consumed and executed — exactly the confirmation skip this test
// forbids. It therefore FAILS until the store-side boundary semantics
// distinguish pre- from post-boundary triggerless work; the post-fix
// pass is verified by the integration gate.
// ---------------------------------------------------------------------

// tlBoundaryCase is one thread's seeded boundary scenario: a
// pre-boundary triggerless run (decided), a post-boundary triggerless
// run (new undecided work), and a post-boundary queued human message.
type tlBoundaryCase struct {
	threadID string
	oldRunID string
	newRunID string
	queuedID int64
}

// assertTriggerlessBoundaryEndState verifies the desired end state on
// one store generation for every seeded boundary thread: the new
// triggerless turn and its thread sit outcome_unknown with 'online'
// attribution, no wake is armed, nothing was noticed or executed, and
// the covered old turn plus the queued message stayed dead.
func assertTriggerlessBoundaryEndState(t *testing.T, st *store.Store, fm *sqMessenger, remoteRT *recRuntime, vdir string, cases []tlBoundaryCase) {
	t.Helper()
	ctx := context.Background()

	frozen := mustListFrozen(t, st)
	ftByID := make(map[string]store.FrozenOutcomeThread, len(frozen))
	for _, ft := range frozen {
		ftByID[ft.ID] = ft
	}

	for _, c := range cases {
		th, err := st.GetThread(ctx, c.threadID)
		if err != nil {
			t.Fatal(err)
		}
		if th.Status != "outcome_unknown" {
			t.Fatalf("%s = %s, want outcome_unknown (post-boundary anomaly must keep human confirmation — the historical boundary must not skip it)", c.threadID, th.Status)
		}
		ft, ok := ftByID[c.threadID]
		if !ok {
			t.Fatalf("%s missing from the frozen list", c.threadID)
		}
		if ft.Cause != "online" || ft.CauseKind != "run" || ft.CauseRef != c.newRunID {
			t.Fatalf("%s freeze marker = %+v, want cause=online kind=run ref=%s", c.threadID, ft, c.newRunID)
		}
		wk, err := st.GetOutcomeWake(ctx, c.threadID)
		if err != nil {
			t.Fatal(err)
		}
		if wk.WakePending || wk.WakeNoteMsgID != 0 || wk.WakeNotice != "" || wk.WakeClaimRunID != "" {
			t.Fatalf("%s wake record = %+v, want fully empty (no auto-resume may arm)", c.threadID, wk)
		}

		runNew, err := st.GetRun(ctx, c.newRunID)
		if err != nil {
			t.Fatal(err)
		}
		if runNew.Status != "outcome_unknown" {
			t.Fatalf("%s %s = %s, want outcome_unknown", c.threadID, c.newRunID, runNew.Status)
		}
		if oc, _, _, oerr := st.RunOutcomeAttribution(ctx, c.newRunID); oerr != nil || oc != "online" {
			t.Fatalf("%s %s attribution = %q err=%v, want 'online'", c.threadID, c.newRunID, oc, oerr)
		}

		// The pre-boundary triggerless run IS decided work: the
		// historical boundary covers it, so it keeps its interrupted/
		// 'online' row and is never upgraded, resumed or executed.
		runOld, err := st.GetRun(ctx, c.oldRunID)
		if err != nil {
			t.Fatal(err)
		}
		if runOld.Status != "interrupted" {
			t.Fatalf("%s %s = %s, want interrupted (boundary-covered)", c.threadID, c.oldRunID, runOld.Status)
		}
		if oc, _, _, oerr := st.RunOutcomeAttribution(ctx, c.oldRunID); oerr != nil || oc != "online" {
			t.Fatalf("%s %s attribution = %q err=%v, want 'online'", c.threadID, c.oldRunID, oc, oerr)
		}

		if n := runCount(t, st, c.threadID); n != 2 {
			t.Fatalf("%s runs = %d, want 2 (old + new triggerless; queued message never consumed)", c.threadID, n)
		}
		runs, err := st.ListRuns(ctx, c.threadID, 100)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range runs {
			if r.TriggerMsgID == c.queuedID {
				t.Fatalf("%s queued message %d consumed by run %s (status %s)", c.threadID, c.queuedID, r.ID, r.Status)
			}
		}

		msgs, err := st.ListThreadMessages(ctx, c.threadID, 100)
		if err != nil {
			t.Fatal(err)
		}
		queuedSeen := false
		for _, m := range msgs {
			if m.ID == c.queuedID {
				queuedSeen = true
			}
			if strings.Contains(m.Content, "已自动解除") || strings.Contains(m.Content, "执行结果未知") {
				t.Fatalf("%s persisted a recovery note despite the freeze: %q", c.threadID, m.Content)
			}
		}
		if !queuedSeen {
			t.Fatalf("%s queued human message vanished", c.threadID)
		}
		// systemCountExcept with an empty substring counts EVERY system
		// notice except the node-reconnect reminder ("已恢复连接...仍处于"),
		// which legitimately fires for a still-frozen thread: an
		// online-attributed freeze must never announce an automatic
		// recovery it cannot perform.
		if n := fm.systemCountExcept(c.threadID, "", "已恢复连接"); n != 0 {
			t.Fatalf("%s system notices = %d, want 0", c.threadID, n)
		}
	}

	// Nothing may ever reach the remote worker: neither the covered
	// old turn, the protected new turn, nor the queued human message.
	_, _, _, turns := remoteRT.snapshot()
	if len(turns) != 0 {
		t.Fatalf("remote turns = %d, want 0 (no execution may reach the worker); first: %.200s", len(turns), turns[0].prompt)
	}
}

func TestSchedulerStopBoundaryTriggerlessVerdictRestartRegression(t *testing.T) {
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
	const (
		tlStop  = "th-tl-stop"
		tlReset = "th-tl-reset"
	)
	mkThread(tlStop)
	mkThread(tlReset)

	mkTriggerlessRun := func(runID, tid string, startedAt int64) {
		t.Helper()
		if err := st.CreateRun(ctx, store.Run{
			ID: runID, ThreadID: tid, AgentID: "remoter",
			Status: "running", StartedAt: startedAt,
		}); err != nil {
			t.Fatal(err)
		}
	}
	mkHumanMsg := func(tid, discordID, content string) store.Message {
		t.Helper()
		m, _, err := st.InsertMessage(ctx, store.Message{
			ThreadID: tid, AuthorType: "human", AuthorID: "human", Kind: "speech",
			Content: content, DiscordMsgID: discordID,
		})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}

	// ---- Phase A: historical state on both threads -------------------
	// Each carries a pre-boundary human message, a pre-boundary
	// TRIGGERLESS turn still in flight (internal/scheduled work — no
	// message trigger) whose online-anomaly verdict arrived on a live
	// connection, and then the human boundary itself.
	mkHumanMsg(tlStop, "m-tlstop-old", "@remoter TLSTOP-OLD-WORK")
	mkTriggerlessRun("run-tlstop-old", tlStop, time.Now().Unix()-120)
	if applied, err := st.MarkRunOutcomeOnline(ctx, "run-tlstop-old", "ambiguous worker outcome"); err != nil || !applied {
		t.Fatalf("MarkRunOutcomeOnline run-tlstop-old = applied %v err %v", applied, err)
	}
	// StopThread's persisted effects, in its own order: the system note
	// lands first (below the boundary), then cancel_seq pins the head
	// so every message at/below it is cancelled work.
	if _, _, err := st.InsertMessage(ctx, store.Message{
		ThreadID: tlStop, AuthorType: "system", AuthorID: "system", Kind: "speech",
		Content: "（系统提示）人类执行了 !stop/停止操作：运行中的回合、后台验证任务、任务图及当前活动批次均已终止或取消。请勿假设此前任务仍在运行；如需继续请等待新的人工指令或批次下发。",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadStopBoundary(ctx, tlStop); err != nil {
		t.Fatal(err)
	}

	mkHumanMsg(tlReset, "m-tlreset-old", "@remoter TLRESET-OLD-WORK")
	mkTriggerlessRun("run-tlreset-old", tlReset, time.Now().Unix()-120)
	if applied, err := st.MarkRunOutcomeOnline(ctx, "run-tlreset-old", "ambiguous worker outcome"); err != nil || !applied {
		t.Fatalf("MarkRunOutcomeOnline run-tlreset-old = applied %v err %v", applied, err)
	}
	// !reset's persisted effect on an idle thread: reset_seq advances
	// to the current head (ResetThreadSeq also clears sessions).
	if _, err := st.ResetThreadSeq(ctx, tlReset); err != nil {
		t.Fatal(err)
	}

	// started_at has one-second granularity: pause so every
	// post-boundary run's start strictly postdates the boundary
	// however the store timestamps it — the new turns must be
	// distinguishable from the decided pre-boundary work.
	time.Sleep(1200 * time.Millisecond)

	// ---- Phase B: post-boundary triggerless turns + queued work ------
	// These turns STARTED after the historical boundary existed: new,
	// undecided work that must keep full anomaly protection. Each gets
	// a CORRUPT verdict record — the isolation evidence recovery must
	// quarantine and keep failing closed on.
	mkTriggerlessRun("run-tlstop-new", tlStop, time.Now().Unix())
	mkTriggerlessRun("run-tlreset-new", tlReset, time.Now().Unix())
	qStop := mkHumanMsg(tlStop, "m-tlstop-q", "@remoter TLSTOP-QUEUED")
	qReset := mkHumanMsg(tlReset, "m-tlreset-q", "@remoter TLRESET-QUEUED")

	vdir := dbPath + ".online-verdicts"
	if err := os.MkdirAll(vdir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, rid := range []string{"run-tlstop-new", "run-tlreset-new"} {
		if err := os.WriteFile(filepath.Join(vdir, rid+".json"), []byte("{corrupt"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}

	// ---- Phase C: repeated startup recovery --------------------------
	// Two corrupt records are quarantined one per pass; the next pass
	// merges the valid verdicts AND the quarantined remnants ('online'
	// attribution) and runs the interrupted/orphan audits; the last
	// proves the state is stable.
	var stLive *store.Store
	for round := 0; round < 4; round++ {
		cur, err := store.Open(dbPath)
		if err != nil {
			t.Fatalf("reopen store (round %d): %v", round, err)
		}
		res, rerr := cur.RecoverOnStartup(ctx)
		if round < 2 {
			if rerr == nil || !strings.Contains(rerr.Error(), "corrupt") {
				_ = cur.CheckpointAndClose()
				t.Fatalf("RecoverOnStartup round %d = %v, want corrupt-record error", round, rerr)
			}
		} else if rerr != nil {
			_ = cur.CheckpointAndClose()
			t.Fatalf("RecoverOnStartup round %d: %v", round, rerr)
		}
		if round == 2 && res.MergedQuarantinedVerdicts != 2 {
			_ = cur.CheckpointAndClose()
			t.Fatalf("round 2 merged %d quarantined verdicts, want 2", res.MergedQuarantinedVerdicts)
		}
		if round == 3 {
			stLive = cur
		} else if err := cur.CheckpointAndClose(); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _ = stLive.CheckpointAndClose() })

	localRT := newRecRuntime(reportHandler)
	remoteRT := newRecRuntime(reportHandler)
	fm := &sqMessenger{}

	cases := []tlBoundaryCase{
		{threadID: tlStop, oldRunID: "run-tlstop-old", newRunID: "run-tlstop-new", queuedID: qStop.ID},
		{threadID: tlReset, oldRunID: "run-tlreset-old", newRunID: "run-tlreset-new", queuedID: qReset.ID},
	}

	// The freeze must already be complete straight out of recovery —
	// before any scheduler or worker exists.
	assertTriggerlessBoundaryEndState(t, stLive, fm, remoteRT, vdir, cases)

	// ---- Phase D: scheduler + real worker; scans; real reconnect -----
	coord := approval.NewCoordinator(stLive, nil)
	sched := New(stLive, map[string]runtime.Runtime{"mock": localRT}, coord, fm, filepath.Join(dir, "runlogs"))
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		sched.Shutdown(c)
	})
	wsMgr := workspace.NewManager(filepath.Join(dir, "ws-mgr"))
	sched.SetWorkspaceManager(wsMgr)
	_, workers := startDagNodeWorkers(t, sched, wsMgr, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)

	for i := 0; i < 3; i++ {
		sched.ResumeOutcomeUnknownThreads(ctx)
		sched.ResumeUnconsumedHumanWork(ctx)
		time.Sleep(150 * time.Millisecond)
	}
	// A real disconnect + reconnect on a newer connection generation —
	// the node-online callback drives the same scans the explicit
	// repeats above do.
	stopDagWorker(t, workers[0])
	restartDagWorker(t, ctx, workers[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	for i := 0; i < 3; i++ {
		sched.ResumeOutcomeUnknownThreads(ctx)
		sched.ResumeUnconsumedHumanWork(ctx)
		time.Sleep(150 * time.Millisecond)
	}
	waitIdle(t, sched, tlStop)
	waitIdle(t, sched, tlReset)
	time.Sleep(300 * time.Millisecond)

	assertTriggerlessBoundaryEndState(t, stLive, fm, remoteRT, vdir, cases)

	// ---- Phase E: a second restart + reconnect stays idempotent ------
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	sched.Shutdown(shutdownCtx)
	cancel()
	if err := stLive.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}
	stD, err := store.Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stD.CheckpointAndClose() })
	resD, err := stD.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("second restart recovery: %v", err)
	}
	if resD.RearmedOutcomeWakes != 0 || resD.FrozenWakeRuns != 0 {
		t.Fatalf("second recovery re-armed/froze wakes: %+v", resD)
	}

	schedD := New(stD, map[string]runtime.Runtime{"mock": localRT},
		approval.NewCoordinator(stD, nil), fm, filepath.Join(dir, "runlogs-d"))
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		schedD.Shutdown(c)
	})
	wsMgrD := workspace.NewManager(filepath.Join(dir, "ws-mgr-d"))
	schedD.SetWorkspaceManager(wsMgrD)
	_, workers2 := startDagNodeWorkers(t, schedD, wsMgrD, localRT,
		struct {
			id       string
			runtimes map[string]runtime.Runtime
			maxConc  int
		}{id: "node-a", runtimes: map[string]runtime.Runtime{"remote-mock": remoteRT}},
	)

	for i := 0; i < 3; i++ {
		schedD.ResumeOutcomeUnknownThreads(ctx)
		schedD.ResumeUnconsumedHumanWork(ctx)
		time.Sleep(150 * time.Millisecond)
	}
	// Worker reconnect on a newer generation of a brand-new hub.
	restartDagWorker(t, ctx, workers2[0], map[string]runtime.Runtime{"remote-mock": remoteRT})
	for i := 0; i < 3; i++ {
		schedD.ResumeOutcomeUnknownThreads(ctx)
		schedD.ResumeUnconsumedHumanWork(ctx)
		time.Sleep(150 * time.Millisecond)
	}
	waitIdle(t, schedD, tlStop)
	waitIdle(t, schedD, tlReset)

	assertTriggerlessBoundaryEndState(t, stD, fm, remoteRT, vdir, cases)
}
