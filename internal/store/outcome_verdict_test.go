package store

import (
	"context"
	"errors"
	"testing"
)

// runAttribution reads a run's persisted outcome_cause/outcome_node/
// outcome_lost_conn triple — the freeze proof the finalize, verdict and
// startup-audit paths all write.
func runAttribution(t *testing.T, st *Store, runID string) (cause, node, lostConn string) {
	t.Helper()
	cause, node, lostConn, err := st.RunOutcomeAttribution(context.Background(), runID)
	if err != nil {
		t.Fatalf("RunOutcomeAttribution %s: %v", runID, err)
	}
	return cause, node, lostConn
}

func assertOnlineVerdict(t *testing.T, st *Store, runID string) {
	t.Helper()
	cause, node, lostConn := runAttribution(t, st, runID)
	if cause != OutcomeCauseOnline || node != "" || lostConn != "" {
		t.Fatalf("run %s attribution = (%q, %q, %q), want (%q, '', '')",
			runID, cause, node, lostConn, OutcomeCauseOnline)
	}
}

// TestMarkRunOutcomeOnlineBidirectionalInterleave pins the two write
// orders the online-anomaly verdict races: a disconnect stamp landing
// BEFORE the verdict must be overwritten by it, and a disconnect stamp
// landing AFTER the verdict must never attach node proof to it. Both
// orders must end on the same ('online', '', '') triple.
func TestMarkRunOutcomeOnlineBidirectionalInterleave(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-iv")

	newRun := func(id, status string) {
		t.Helper()
		if err := st.CreateRun(ctx, Run{
			ID: id, ThreadID: "th-iv", AgentID: "executor",
			Status: status, StartedAt: 1,
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Order 1 — stamp first, verdict second: the disconnect callback's
	// 'node' attribution is the mis-attribution the verdict exists to
	// correct, including on an already-'outcome_unknown' row.
	newRun("run-stamp-first", "running")
	if err := st.MarkDagRunOutcomeUnknown(ctx, "run-stamp-first", "node lost", "node", "node-a", "conn-1"); err != nil {
		t.Fatal(err)
	}
	if got := outcomeCauseOf(t, st, "run-stamp-first"); got != "node" {
		t.Fatalf("precondition outcome_cause = %q, want node", got)
	}
	applied, err := st.MarkRunOutcomeOnline(ctx, "run-stamp-first", "worker reported ambiguous outcome")
	if err != nil || !applied {
		t.Fatalf("verdict after node stamp = %v err=%v, want applied", applied, err)
	}
	assertOnlineVerdict(t, st, "run-stamp-first")

	// Idempotent: repeating the verdict lands the same triple.
	applied, err = st.MarkRunOutcomeOnline(ctx, "run-stamp-first", "duplicate report")
	if err != nil || !applied {
		t.Fatalf("repeat verdict = %v err=%v, want applied", applied, err)
	}
	assertOnlineVerdict(t, st, "run-stamp-first")

	// Order 2 — verdict first, stamp second: the run still transitions
	// to outcome_unknown (the disconnect is real) but the attribution
	// stays the online verdict — no node proof may attach to it.
	newRun("run-verdict-first", "running")
	applied, err = st.MarkRunOutcomeOnline(ctx, "run-verdict-first", "ambiguous")
	if err != nil || !applied {
		t.Fatalf("verdict on running run = %v err=%v, want applied", applied, err)
	}
	if err := st.MarkDagRunOutcomeUnknown(ctx, "run-verdict-first", "node lost", "node", "node-b", "conn-2"); err != nil {
		t.Fatal(err)
	}
	assertOnlineVerdict(t, st, "run-verdict-first")
	if r, _ := st.GetRun(ctx, "run-verdict-first"); r.Status != "outcome_unknown" {
		t.Fatalf("run-verdict-first status = %s, want outcome_unknown", r.Status)
	}
}

// TestMarkRunOutcomeOnlineProtectsResolvedRuns proves the verdict never
// rewrites terminal or human/system-resolved states: every status outside
// the in-flight/unresolved set reports applied=false and leaves the row
// untouched.
func TestMarkRunOutcomeOnlineProtectsResolvedRuns(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-prot")

	for _, status := range []string{
		"done", "failed", "cancelled", "interrupted",
		"confirmed_done", "auto_resumed", "retried",
	} {
		id := "run-" + status
		if err := st.CreateRun(ctx, Run{
			ID: id, ThreadID: "th-prot", AgentID: "executor",
			Status: status, StartedAt: 1, EndedAt: 2,
		}); err != nil {
			t.Fatal(err)
		}
		applied, err := st.MarkRunOutcomeOnline(ctx, id, "late anomaly report")
		if err != nil {
			t.Fatalf("verdict on %s: %v", status, err)
		}
		if applied {
			t.Fatalf("verdict applied to resolved status %s", status)
		}
		if cause, _, _ := runAttribution(t, st, id); cause != "" {
			t.Fatalf("resolved run %s outcome_cause = %q, want untouched", id, cause)
		}
	}

	// Missing run and empty id are harmless no-ops.
	if applied, err := st.MarkRunOutcomeOnline(ctx, "run-missing", "x"); err != nil || applied {
		t.Fatalf("missing run verdict = %v err=%v, want (false, nil)", applied, err)
	}
	if applied, err := st.MarkRunOutcomeOnline(ctx, "", "x"); err != nil || applied {
		t.Fatalf("empty id verdict = %v err=%v, want (false, nil)", applied, err)
	}
}

// TestMarkRunOutcomeOnlineSurvivesFinalize proves the verdict is sticky
// through the terminal write in BOTH commit orders: verdict-then-
// finalize keeps 'online' even when the finalize carries explicit 'node'
// attribution, and finalize-then-verdict corrects the already-committed
// 'node' stamp — after which the auto-resume scope guard still refuses.
func TestMarkRunOutcomeOnlineSurvivesFinalize(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	seed := func(id string) int64 {
		t.Helper()
		createBatchTestThread(t, ctx, st, id)
		trigger, _, err := st.InsertMessage(ctx, Message{
			ThreadID: id, AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK",
		})
		if err != nil {
			t.Fatal(err)
		}
		return trigger.ID
	}

	// Order A — verdict first, finalize second with explicit 'node'
	// attribution (the shape CompleteRunAndFreezeOutcome writes for an
	// in-flight disconnect): the sticky verdict must win on the run row
	// AND mirror onto the freeze marker.
	triggerA := seed("th-fa")
	if err := st.CreateRun(ctx, Run{
		ID: "run-fa", ThreadID: "th-fa", AgentID: "executor",
		TriggerMsgID: triggerA, Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if applied, err := st.MarkRunOutcomeOnline(ctx, "run-fa", "ambiguous"); err != nil || !applied {
		t.Fatalf("verdict = %v err=%v", applied, err)
	}
	if err := st.CompleteRunAndFreezeOutcome(ctx, RunCompletion{
		ID: "run-fa", ThreadID: "th-fa", Status: "outcome_unknown",
		OutcomeCause: "node", OutcomeNode: "node-a", OutcomeLostConn: "conn-1",
		OutcomeExplicit: true, EndedAt: 2, DurationMs: 1,
	}, OutcomeFreezeAttribution{
		Cause: "node", CauseNode: "node-a", LostConn: "conn-1",
		CauseKind: "run", CauseRef: "run-fa",
	}); err != nil {
		t.Fatalf("freeze finalize: %v", err)
	}
	assertOnlineVerdict(t, st, "run-fa")
	idn, err := st.FreezeIdentity(ctx, "th-fa")
	if err != nil {
		t.Fatal(err)
	}
	if idn.Cause != OutcomeCauseOnline {
		t.Fatalf("freeze marker cause = %q, want %q", idn.Cause, OutcomeCauseOnline)
	}
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-fa", idn, "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume over online verdict = %v, want ErrNoUnknownOutcome", err)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-fa"); w.WakePending {
		t.Fatal("refused resume left a pending wake")
	}

	// Order B — finalize first with 'node' attribution, verdict second:
	// the verdict corrects the committed stamp; the marker keeps its
	// 'node' text but the scope guard refuses the resume anyway.
	triggerB := seed("th-fb")
	if err := st.CreateRun(ctx, Run{
		ID: "run-fb", ThreadID: "th-fb", AgentID: "executor",
		TriggerMsgID: triggerB, Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteRunAndFreezeOutcome(ctx, RunCompletion{
		ID: "run-fb", ThreadID: "th-fb", Status: "outcome_unknown",
		OutcomeCause: "node", OutcomeNode: "node-a", OutcomeLostConn: "conn-1",
		OutcomeExplicit: true, EndedAt: 2, DurationMs: 1,
	}, OutcomeFreezeAttribution{
		Cause: "node", CauseNode: "node-a", LostConn: "conn-1",
		CauseKind: "run", CauseRef: "run-fb",
	}); err != nil {
		t.Fatalf("freeze finalize B: %v", err)
	}
	if got := outcomeCauseOf(t, st, "run-fb"); got != "node" {
		t.Fatalf("precondition outcome_cause = %q, want node", got)
	}
	if applied, err := st.MarkRunOutcomeOnline(ctx, "run-fb", "actually an online anomaly"); err != nil || !applied {
		t.Fatalf("post-finalize verdict = %v err=%v, want applied", applied, err)
	}
	assertOnlineVerdict(t, st, "run-fb")
	idnB, err := st.FreezeIdentity(ctx, "th-fb")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-fb", idnB, "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume after verdict correction = %v, want ErrNoUnknownOutcome", err)
	}
	if th, _ := st.GetThread(ctx, "th-fb"); th.Status != "outcome_unknown" {
		t.Fatalf("thread = %s, want outcome_unknown", th.Status)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-fb"); w.WakePending {
		t.Fatal("refused resume left a pending wake")
	}

	// The human path still resolves both freezes — protection is
	// preserved, not removed.
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-fa", "open"); err != nil {
		t.Fatalf("confirm th-fa: %v", err)
	}
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-fb", "open"); err != nil {
		t.Fatalf("confirm th-fb: %v", err)
	}
}

// TestRecoverOnStartupOnlineVerdictWithoutFinalize reproduces the crash
// window the verdict exists for: the anomaly was received and persisted
// via MarkRunOutcomeOnline, but the daemon died BEFORE the run's
// terminal finalize. Startup recovery must classify the interrupted
// run by its verdict — outcome_unknown with 'online' attribution and a
// matching freeze — never 'startup'/'node' proof that would let
// AutoResumeUnknownOutcome wake a possibly-executed turn.
func TestRecoverOnStartupOnlineVerdictWithoutFinalize(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	// --- serial turn: verdict on a still-running run, no finalize ----
	createBatchTestThread(t, ctx, st, "th-ser")
	trigger, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-ser", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK-SER",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-ser", ThreadID: "th-ser", AgentID: "executor",
		TriggerMsgID: trigger.ID, Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if applied, err := st.MarkRunOutcomeOnline(ctx, "run-ser", "ambiguous"); err != nil || !applied {
		t.Fatalf("serial verdict = %v err=%v", applied, err)
	}

	// --- DAG task turn: same verdict, referenced by a running task ---
	createBatchTestThread(t, ctx, st, "th-dag")
	g, tasks := dagTestGraph("g-verd", "th-dag",
		DagTask{ID: "t1", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "write", Deps: "[]", Status: "running", RunID: "run-dag"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-dag", ThreadID: "th-dag", AgentID: "executor",
		Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if applied, err := st.MarkRunOutcomeOnline(ctx, "run-dag", "ambiguous"); err != nil || !applied {
		t.Fatalf("dag verdict = %v err=%v", applied, err)
	}

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}

	// Serial verdicted run: upgraded to outcome_unknown with the 'online'
	// verdict intact — the orphan audit froze its thread for humans.
	run, _ := st.GetRun(ctx, "run-ser")
	if run.Status != "outcome_unknown" {
		t.Fatalf("run-ser = %s, want outcome_unknown", run.Status)
	}
	assertOnlineVerdict(t, st, "run-ser")
	th, _ := st.GetThread(ctx, "th-ser")
	if th.Status != "outcome_unknown" {
		t.Fatalf("th-ser = %s, want outcome_unknown", th.Status)
	}
	idnSer, err := st.FreezeIdentity(ctx, "th-ser")
	if err != nil {
		t.Fatal(err)
	}
	if idnSer.Cause != OutcomeCauseOnline || idnSer.CauseKind != "run" || idnSer.CauseRef != "run-ser" {
		t.Fatalf("serial freeze identity = %+v, want online/run/run-ser", idnSer)
	}
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-ser", idnSer, "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("serial auto resume = %v, want ErrNoUnknownOutcome", err)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-ser"); w.WakePending {
		t.Fatal("serial refused resume left a pending wake")
	}

	// DAG verdicted run: task and run both outcome_unknown; the thread
	// froze 'startup'/'graphs' for the in-flight loss, but the run's
	// 'online' verdict vetoes the scope guard — fresh identity refused.
	task, err := st.GetDagTask(ctx, "g-verd", "t1")
	if err != nil {
		t.Fatal(err)
	}
	if task.Status != "outcome_unknown" {
		t.Fatalf("dag task = %s, want outcome_unknown", task.Status)
	}
	runDag, _ := st.GetRun(ctx, "run-dag")
	if runDag.Status != "outcome_unknown" {
		t.Fatalf("run-dag = %s, want outcome_unknown", runDag.Status)
	}
	assertOnlineVerdict(t, st, "run-dag")
	thDag, _ := st.GetThread(ctx, "th-dag")
	if thDag.Status != "outcome_unknown" {
		t.Fatalf("th-dag = %s, want outcome_unknown", thDag.Status)
	}
	idnDag, err := st.FreezeIdentity(ctx, "th-dag")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-dag", idnDag, "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("dag auto resume = %v, want ErrNoUnknownOutcome", err)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-dag"); w.WakePending {
		t.Fatal("dag refused resume left a pending wake")
	}
}

// TestRecoverOnStartupVerdictClaimedWake covers the wake audit: a run
// that consumed an outcome wake, was flagged with the online verdict,
// and crashed before finalize must freeze — never re-arm — because the
// anomaly means the recovery turn may have executed. The unverdicted
// control proves pure startup interruption still auto-recovers.
func TestRecoverOnStartupVerdictClaimedWake(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	resolveAndClaim := func(id string) (noteMsgID int64, runID string) {
		t.Helper()
		seedOutcomeThread(t, ctx, st, id)
		if err := st.MarkThreadOutcomeUnknown(ctx, id, "node", "node-a", "conn-1", "run", ""); err != nil {
			t.Fatal(err)
		}
		res, err := autoResumeOutcome(t, ctx, st, id, "note-"+id, "executor", "notice-"+id, false)
		if err != nil {
			t.Fatal(err)
		}
		runID = "run-claim-" + id
		ok, err := st.ClaimOutcomeWakeAndCreateRun(ctx, id, Run{
			ID: runID, ThreadID: id, AgentID: "executor",
			TriggerMsgID: res.NoteMsgID, Status: "running", StartedAt: 1,
		})
		if err != nil || !ok {
			t.Fatalf("claim+create %s = %v err=%v", id, ok, err)
		}
		// Both claims reached dispatch: an anomaly verdict can only be
		// received after the request went out, and the control needs
		// the dispatch mark to freeze rather than re-arm.
		marked, err := st.MarkOutcomeWakeDispatching(ctx, id, runID)
		if err != nil || !marked {
			t.Fatalf("mark dispatching %s = %v err=%v", id, marked, err)
		}
		return res.NoteMsgID, runID
	}

	// Verdicted claim: crash between verdict and finalize.
	noteV, runV := resolveAndClaim("th-wv")
	if applied, err := st.MarkRunOutcomeOnline(ctx, runV, "ambiguous"); err != nil || !applied {
		t.Fatalf("wake-run verdict = %v err=%v", applied, err)
	}
	// Control claim: genuine in-flight interruption, no verdict — the
	// restart itself is the proven cause and auto-resume must still work.
	_, runC := resolveAndClaim("th-wc")

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}

	// --- verdicted claim: frozen for humans, wake never re-armed -----
	run, _ := st.GetRun(ctx, runV)
	if run.Status != "outcome_unknown" {
		t.Fatalf("verdicted claim run = %s, want outcome_unknown", run.Status)
	}
	assertOnlineVerdict(t, st, runV)
	th, _ := st.GetThread(ctx, "th-wv")
	if th.Status != "outcome_unknown" {
		t.Fatalf("th-wv = %s, want outcome_unknown", th.Status)
	}
	w, _ := st.GetOutcomeWake(ctx, "th-wv")
	if w.WakePending {
		t.Fatal("verdicted claim re-armed its wake — possibly-executed work would replay")
	}
	if w.WakeClaimRunID != runV || w.WakeClaimNoteID != noteV {
		t.Fatalf("claim audit trail lost: %+v", w)
	}
	idnV, err := st.FreezeIdentity(ctx, "th-wv")
	if err != nil {
		t.Fatal(err)
	}
	if idnV.Cause != OutcomeCauseOnline {
		t.Fatalf("verdicted claim freeze cause = %q, want %q", idnV.Cause, OutcomeCauseOnline)
	}
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-wv", idnV, "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("verdicted claim auto resume = %v, want ErrNoUnknownOutcome", err)
	}

	// --- control claim: startup interruption auto-resumes as before --
	runC2, _ := st.GetRun(ctx, runC)
	if runC2.Status != "outcome_unknown" {
		t.Fatalf("control claim run = %s, want outcome_unknown", runC2.Status)
	}
	thC, _ := st.GetThread(ctx, "th-wc")
	if thC.Status != "outcome_unknown" {
		t.Fatalf("th-wc = %s, want outcome_unknown", thC.Status)
	}
	idnC, err := st.FreezeIdentity(ctx, "th-wc")
	if err != nil {
		t.Fatal(err)
	}
	if idnC.Cause != "startup" {
		t.Fatalf("control freeze cause = %q, want startup", idnC.Cause)
	}
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-wc", idnC, "note", "executor", "notice", false); err != nil {
		t.Fatalf("control auto resume = %v, want success (pure startup interruption still recovers)", err)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-wc"); !w.WakePending {
		t.Fatal("control auto resume did not arm the wake")
	}
}

// TestRecoverOnStartupMixedAttributionSameGraph covers the same-graph
// mixed attribution case end to end: inside ONE graph freeze, task A's
// run carries the explicit online verdict while task B's run is a
// genuine startup interruption. The freeze marker legitimately says
// 'startup'/'graphs' — yet the scope guard must refuse the auto-resume
// on the LATEST scanned freeze identity because A's anomaly was never
// disconnect/startup work.
func TestRecoverOnStartupMixedAttributionSameGraph(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-mixv")

	g, tasks := dagTestGraph("g-mixv", "th-mixv",
		DagTask{ID: "tA", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "write", Deps: "[]", Status: "running", RunID: "run-mixv-a"},
		DagTask{ID: "tB", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "read", Deps: `["tA"]`, Status: "running", RunID: "run-mixv-b"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	for _, rid := range []string{"run-mixv-a", "run-mixv-b"} {
		if err := st.CreateRun(ctx, Run{
			ID: rid, ThreadID: "th-mixv", AgentID: "executor",
			Status: "running", StartedAt: 1,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// Only A's anomaly was received before the crash; B is pure startup.
	if applied, err := st.MarkRunOutcomeOnline(ctx, "run-mixv-a", "ambiguous"); err != nil || !applied {
		t.Fatalf("mixed verdict = %v err=%v", applied, err)
	}

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}

	assertOnlineVerdict(t, st, "run-mixv-a")
	if got := outcomeCauseOf(t, st, "run-mixv-b"); got != "startup" {
		t.Fatalf("run-mixv-b outcome_cause = %q, want startup", got)
	}
	th, _ := st.GetThread(ctx, "th-mixv")
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread = %s, want outcome_unknown", th.Status)
	}
	// The freeze legitimately attributes the LOSS to the restart —
	// 'startup'/'graphs' over both tasks — the run-level verdict is what
	// vetoes the resume inside the transaction.
	idn, err := st.FreezeIdentity(ctx, "th-mixv")
	if err != nil {
		t.Fatal(err)
	}
	if idn.Cause != "startup" || idn.CauseKind != "graphs" || idn.CauseRef != "g-mixv" {
		t.Fatalf("freeze identity = %+v, want startup/graphs/g-mixv", idn)
	}
	// The LATEST freeze identity — scanned after recovery, not a stale
	// pre-restart snapshot — is still refused by the recovery
	// transaction itself.
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-mixv", idn, "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("mixed-attribution auto resume = %v, want ErrNoUnknownOutcome", err)
	}
	for _, rid := range []string{"run-mixv-a", "run-mixv-b"} {
		if r, _ := st.GetRun(ctx, rid); r.Status != "outcome_unknown" {
			t.Fatalf("run %s = %s, want outcome_unknown", rid, r.Status)
		}
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-mixv"); w.WakePending {
		t.Fatal("refused resume left a pending wake")
	}

	// Human confirmation still resolves the whole freeze.
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-mixv", "open"); err != nil {
		t.Fatalf("confirm: %v", err)
	}
}
