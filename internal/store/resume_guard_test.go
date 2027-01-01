package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// resume_guard_test.go — AutoResumeUnknownOutcome must not trust the
// main database alone: a durable online-verdict record in
// <db>.online-verdicts/ proves an anomaly whose SQLite attribution
// never committed, and resuming past it would stamp 'auto_resumed' so
// verdict cleanup retires the record as resolved — silently dropping a
// possibly-executed turn's human-confirmation protection.

// blockOnlineVerdictWrite installs a trigger aborting every runs UPDATE
// that would stamp outcome_cause='online' — the "main-db attribution
// write failed" window the durable side log exists for. The returned
// func removes the trigger and closes the raw connection.
func blockOnlineVerdictWrite(t *testing.T, dbPath string) func() {
	t.Helper()
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	rawDB.SetMaxOpenConns(1)
	if _, err := rawDB.Exec("PRAGMA busy_timeout=5000"); err != nil {
		t.Fatal(err)
	}
	const trig = "block_online_verdict"
	if _, err := rawDB.Exec(`CREATE TRIGGER ` + trig + ` BEFORE UPDATE ON runs
		WHEN NEW.outcome_cause = 'online'
		BEGIN SELECT RAISE(ABORT, 'injected verdict block'); END`); err != nil {
		t.Fatal(err)
	}
	return func() {
		if _, err := rawDB.Exec(`DROP TRIGGER IF EXISTS ` + trig); err != nil {
			t.Errorf("drop verdict block trigger: %v", err)
		}
		_ = rawDB.Close()
	}
}

// TestAutoResumeRefusesPendingVerdictRecord is the headline gap: the
// freeze marker, the scope guard and the per-run 'node' proof all
// qualify, but a durable verdict record whose attribution UPDATE never
// committed must still veto the automatic resume. Once the live retry
// merges 'online' onto the row the resume keeps refusing — now on the
// committed cause — and only the human path resolves the freeze.
func TestAutoResumeRefusesPendingVerdictRecord(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	// Disconnect freeze; the same run then reports an online anomaly
	// whose durable record lands while its SQLite attribution is
	// blocked — exactly the crash/failure window verdict_log.go covers.
	seedOutcomeThread(t, ctx, st, "th-pv")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-pv", "node", "node-a", "conn-1", "run", "run-th-pv"); err != nil {
		t.Fatal(err)
	}
	unblock := blockOnlineVerdictWrite(t, dbPath)
	applied, err := st.MarkRunOutcomeOnline(ctx, "run-th-pv", "ambiguous worker outcome")
	unblock()
	if err == nil {
		t.Fatal("verdict DB write should have been blocked by the trigger")
	}
	if applied {
		t.Fatal("blocked verdict reported applied")
	}
	if !verdictFileExists(dbPath, "run-th-pv") {
		t.Fatal("durable verdict record missing after blocked DB write")
	}
	// The main-db row still carries the disconnect proof — the gap the
	// resume guard must close.
	if got := outcomeCauseOf(t, st, "run-th-pv"); got != "node" {
		t.Fatalf("precondition outcome_cause = %q, want node", got)
	}

	idn, err := st.FreezeIdentity(ctx, "th-pv")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-pv", idn, "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume over pending verdict record = %v, want ErrNoUnknownOutcome", err)
	}
	th, _ := st.GetThread(ctx, "th-pv")
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread = %s, want outcome_unknown", th.Status)
	}
	if r, _ := st.GetRun(ctx, "run-th-pv"); r.Status != "outcome_unknown" {
		t.Fatalf("run = %s, want outcome_unknown", r.Status)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-pv"); w.WakePending {
		t.Fatal("refused resume left a pending wake")
	}

	// The live retry merges the durable verdict: attribution becomes
	// 'online', the record is cleaned — and the resume STILL refuses,
	// now on the committed cause rather than the side log.
	merged, err := st.ApplyOnlineVerdicts(ctx)
	if err != nil {
		t.Fatalf("ApplyOnlineVerdicts: %v", err)
	}
	if merged != 1 {
		t.Fatalf("merged = %d, want 1", merged)
	}
	assertOnlineVerdict(t, st, "run-th-pv")
	assertNoPendingVerdicts(t, st)
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-pv", idn, "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume after verdict merge = %v, want ErrNoUnknownOutcome", err)
	}

	// The human path still resolves — protection is preserved, not
	// removed, and the resolved run's bookkeeping stays consistent.
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-pv", "open"); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	if r, _ := st.GetRun(ctx, "run-th-pv"); r.Status != "confirmed_done" {
		t.Fatalf("run = %s, want confirmed_done", r.Status)
	}
}

// TestAutoResumeRefusesVerdictRecordedBeforeDisconnectFreeze covers the
// production ordering: the anomaly verdict is received on a LIVE
// connection while the turn is still running, its attribution write
// fails, and only THEN does the node drop freeze the run as a plain
// 'node' interruption. Every persisted proof reads disconnect — only
// the side-log record betrays the anomaly.
func TestAutoResumeRefusesVerdictRecordedBeforeDisconnectFreeze(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)
	createBatchTestThread(t, ctx, st, "th-seq")
	trigger, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-seq", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK-SEQ",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-seq", ThreadID: "th-seq", AgentID: "executor",
		TriggerMsgID: trigger.ID, Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}

	unblock := blockOnlineVerdictWrite(t, dbPath)
	applied, err := st.MarkRunOutcomeOnline(ctx, "run-seq", "ambiguous")
	unblock()
	if err == nil || applied {
		t.Fatalf("blocked verdict = applied %v err %v, want (false, err)", applied, err)
	}
	if !verdictFileExists(dbPath, "run-seq") {
		t.Fatal("durable verdict record missing")
	}

	// The node drops before the finalize: disconnect bookkeeping
	// freezes the run and the thread — all with 'node' attribution.
	if err := st.MarkDagRunOutcomeUnknown(ctx, "run-seq", "node lost", "node", "node-a", "conn-1"); err != nil {
		t.Fatal(err)
	}
	if got := outcomeCauseOf(t, st, "run-seq"); got != "node" {
		t.Fatalf("precondition outcome_cause = %q, want node", got)
	}
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-seq", "node", "node-a", "conn-1", "run", "run-seq"); err != nil {
		t.Fatal(err)
	}

	if _, err := autoResumeOutcome(t, ctx, st, "th-seq", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume = %v, want ErrNoUnknownOutcome", err)
	}
	if r, _ := st.GetRun(ctx, "run-seq"); r.Status != "outcome_unknown" {
		t.Fatalf("run = %s, want outcome_unknown", r.Status)
	}
	if _, err := st.ApplyOnlineVerdicts(ctx); err != nil {
		t.Fatalf("ApplyOnlineVerdicts: %v", err)
	}
	assertOnlineVerdict(t, st, "run-seq")
	if _, err := autoResumeOutcome(t, ctx, st, "th-seq", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume after merge = %v, want ErrNoUnknownOutcome", err)
	}
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-seq", "open"); err != nil {
		t.Fatalf("confirm: %v", err)
	}
}

// TestAutoResumeRefusesPendingVerdictSameGraph covers mixed causes
// inside ONE graph freeze: every covered run carries admissible
// 'node'/'startup' proof, but one of them has a durable verdict record
// whose attribution never committed — the resume must refuse the whole
// freeze rather than auto_resumed the possibly-executed task.
func TestAutoResumeRefusesPendingVerdictSameGraph(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)
	createBatchTestThread(t, ctx, st, "th-sg")

	g, tasks := dagTestGraph("g-sg", "th-sg",
		DagTask{ID: "t1", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "write", Deps: "[]", Status: "outcome_unknown", RunID: "run-sg-a"},
		DagTask{ID: "t2", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "read", Deps: `["t1"]`, Status: "outcome_unknown", RunID: "run-sg-b"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	for _, rid := range []string{"run-sg-a", "run-sg-b"} {
		if err := st.CreateRun(ctx, Run{
			ID: rid, ThreadID: "th-sg", AgentID: "executor", Status: "outcome_unknown", StartedAt: 1,
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.CompleteRunDetailed(ctx, RunCompletion{
			ID: rid, ThreadID: "th-sg", Status: "outcome_unknown",
			OutcomeCause: "node", OutcomeNode: "node-a", OutcomeLostConn: "conn-1",
			EndedAt: 1, DurationMs: 1,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-sg", "node", "node-a", "conn-1", "graphs", "g-sg"); err != nil {
		t.Fatal(err)
	}
	// Task B's anomaly verdict is durable but its 'online' attribution
	// never committed: the row still shows the disconnect proof.
	if err := st.recordOnlineVerdict("run-sg-b"); err != nil {
		t.Fatal(err)
	}
	if !verdictFileExists(dbPath, "run-sg-b") {
		t.Fatal("verdict record for run-sg-b missing")
	}

	if _, err := autoResumeOutcome(t, ctx, st, "th-sg", "note", "executor", "notice", true); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("same-graph auto resume = %v, want ErrNoUnknownOutcome", err)
	}
	for _, rid := range []string{"run-sg-a", "run-sg-b"} {
		if r, _ := st.GetRun(ctx, rid); r.Status != "outcome_unknown" {
			t.Fatalf("run %s = %s, want outcome_unknown", rid, r.Status)
		}
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-sg"); w.WakePending {
		t.Fatal("refused resume left a pending wake")
	}

	// Merging the verdict keeps the refusal — now via committed 'online'
	// attribution on the covered run — while the clean sibling run is
	// untouched by the veto until the human resolves the freeze.
	if _, err := st.ApplyOnlineVerdicts(ctx); err != nil {
		t.Fatalf("ApplyOnlineVerdicts: %v", err)
	}
	assertOnlineVerdict(t, st, "run-sg-b")
	if got := outcomeCauseOf(t, st, "run-sg-a"); got != "node" {
		t.Fatalf("run-sg-a outcome_cause = %q, want node (untouched)", got)
	}
	if _, err := autoResumeOutcome(t, ctx, st, "th-sg", "note", "executor", "notice", true); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("same-graph auto resume after merge = %v, want ErrNoUnknownOutcome", err)
	}
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-sg", "open"); err != nil {
		t.Fatalf("confirm: %v", err)
	}
}

// TestAutoResumeVerdictRecordsScopedToRun proves the guard is scoped to
// exactly the runs a resume would transition: pending records on OTHER
// threads — or on a still-running run of the SAME thread — never block
// an otherwise-clean freeze, so unrelated work is never wedged.
func TestAutoResumeVerdictRecordsScopedToRun(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	// th-a: frozen run carries the pending verdict record.
	seedOutcomeThread(t, ctx, st, "th-a")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-a", "node", "node-a", "conn-1", "run", "run-th-a"); err != nil {
		t.Fatal(err)
	}
	if err := st.recordOnlineVerdict("run-th-a"); err != nil {
		t.Fatal(err)
	}

	// th-b: clean disconnect freeze on the same store.
	seedOutcomeThread(t, ctx, st, "th-b")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-b", "node", "node-a", "conn-1", "run", "run-th-b"); err != nil {
		t.Fatal(err)
	}

	// th-c: frozen on run-th-c while a DIFFERENT still-running run on
	// the same thread holds a pending verdict — not part of this
	// freeze's transition set.
	seedOutcomeThread(t, ctx, st, "th-c")
	if err := st.CreateRun(ctx, Run{
		ID: "run-th-c-live", ThreadID: "th-c", AgentID: "executor",
		Status: "running", StartedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-c", "node", "node-a", "conn-1", "run", "run-th-c"); err != nil {
		t.Fatal(err)
	}
	if err := st.recordOnlineVerdict("run-th-c-live"); err != nil {
		t.Fatal(err)
	}

	// Unrelated freezes resume normally.
	if _, err := autoResumeOutcome(t, ctx, st, "th-b", "note", "executor", "notice", false); err != nil {
		t.Fatalf("th-b auto resume = %v, want success", err)
	}
	if _, err := autoResumeOutcome(t, ctx, st, "th-c", "note", "executor", "notice", false); err != nil {
		t.Fatalf("th-c auto resume = %v, want success", err)
	}
	if r, _ := st.GetRun(ctx, "run-th-c"); r.Status != "auto_resumed" {
		t.Fatalf("run-th-c = %s, want auto_resumed", r.Status)
	}
	// The running run's verdict record is untouched by th-c's resume.
	if r, _ := st.GetRun(ctx, "run-th-c-live"); r.Status != "running" {
		t.Fatalf("run-th-c-live = %s, want running", r.Status)
	}
	if !verdictFileExists(dbPath, "run-th-c-live") {
		t.Fatal("th-c resume disturbed the running run's verdict record")
	}

	// Only th-a refuses — its own unknown run carries the record.
	if _, err := autoResumeOutcome(t, ctx, st, "th-a", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("th-a auto resume = %v, want ErrNoUnknownOutcome", err)
	}

	// The live merge protects the running run's anomaly; th-a's record
	// merges onto its still-unknown run and keeps it refused.
	if _, err := st.ApplyOnlineVerdicts(ctx); err != nil {
		t.Fatalf("ApplyOnlineVerdicts: %v", err)
	}
	assertOnlineVerdict(t, st, "run-th-c-live")
	assertOnlineVerdict(t, st, "run-th-a")
	if _, err := autoResumeOutcome(t, ctx, st, "th-a", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("th-a auto resume after merge = %v, want ErrNoUnknownOutcome", err)
	}
	// Human confirmation resolves th-a; its now-resolved run's record
	// bookkeeping stays consistent.
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-a", "open"); err != nil {
		t.Fatalf("confirm th-a: %v", err)
	}
}

// TestAutoResumeCorruptVerdictRecordScopedAndQuarantined proves a
// damaged record fails CLOSED for exactly its own run — never leaking
// onto unrelated threads — and that quarantining it does NOT lift the
// protection: the .corrupt-* remnant keeps vetoing auto-resume for its
// run across repeated restarts and fresh freeze identities, until a
// human resolves the freeze through the manual path.
func TestAutoResumeCorruptVerdictRecordScopedAndQuarantined(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	seedOutcomeThread(t, ctx, st, "th-cor")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-cor", "node", "node-a", "conn-1", "run", "run-th-cor"); err != nil {
		t.Fatal(err)
	}
	seedOutcomeThread(t, ctx, st, "th-ok")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-ok", "node", "node-a", "conn-1", "run", "run-th-ok"); err != nil {
		t.Fatal(err)
	}
	// th-ok2 stays frozen through the whole test: quarantine evidence
	// must never leak onto an unrelated thread's resume.
	seedOutcomeThread(t, ctx, st, "th-ok2")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-ok2", "node", "node-a", "conn-1", "run", "run-th-ok2"); err != nil {
		t.Fatal(err)
	}

	vdir := verdictDirOf(dbPath)
	if err := os.MkdirAll(vdir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(vdir, "run-th-cor.json"), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}

	// The corrupt record is bound to run-th-cor: th-ok's identical
	// freeze resumes without ever touching it.
	if _, err := autoResumeOutcome(t, ctx, st, "th-ok", "note", "executor", "notice", false); err != nil {
		t.Fatalf("th-ok auto resume = %v, want success", err)
	}
	// th-cor fails closed while the damaged record exists.
	if _, err := autoResumeOutcome(t, ctx, st, "th-cor", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("th-cor auto resume over corrupt record = %v, want ErrNoUnknownOutcome", err)
	}

	// Startup recovery reports the corruption and quarantines the
	// record aside; the next pass is clean.
	if _, err := st.RecoverOnStartup(ctx); err == nil {
		t.Fatal("RecoverOnStartup over corrupt record returned nil error")
	}
	if verdictFileExists(dbPath, "run-th-cor") {
		t.Fatal("corrupt record was not quarantined")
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
		t.Fatal("no .corrupt-* quarantine file found")
	}

	// Restart — repeatedly: reopen the store and run recovery again.
	// The 'node' marker is re-attributed 'startup' (conn generations
	// reset), so each pass pins the FRESH identity — and each pass must
	// still refuse: the quarantined record is durable evidence that a
	// verdict existed for run-th-cor, and only a human may lift it.
	for i := 0; i < 2; i++ {
		if err := st.CheckpointAndClose(); err != nil {
			t.Fatal(err)
		}
		st, err = Open(dbPath)
		if err != nil {
			t.Fatalf("reopen store (cycle %d): %v", i, err)
		}
		stCur := st
		t.Cleanup(func() { _ = stCur.CheckpointAndClose() })
		if _, err := st.RecoverOnStartup(ctx); err != nil {
			t.Fatalf("RecoverOnStartup after quarantine (cycle %d): %v", i, err)
		}
		idn, err := st.FreezeIdentity(ctx, "th-cor")
		if err != nil {
			t.Fatal(err)
		}
		if idn.Cause != "startup" {
			t.Fatalf("post-restart freeze cause = %q, want startup", idn.Cause)
		}
		if _, err := st.AutoResumeUnknownOutcome(ctx, "th-cor", idn, "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
			t.Fatalf("th-cor auto resume after quarantine+restart (cycle %d) = %v, want ErrNoUnknownOutcome", i, err)
		}
		if r, _ := st.GetRun(ctx, "run-th-cor"); r.Status != "outcome_unknown" {
			t.Fatalf("run-th-cor = %s, want outcome_unknown", r.Status)
		}
		if th, _ := st.GetThread(ctx, "th-cor"); th.Status != "outcome_unknown" {
			t.Fatalf("th-cor = %s, want outcome_unknown", th.Status)
		}
	}

	// The quarantined evidence stays on disk — it is the forensic
	// record of the anomaly, never silently dropped.
	entries, err = os.ReadDir(vdir)
	if err != nil {
		t.Fatal(err)
	}
	stillQuarantined := false
	for _, e := range entries {
		if strings.Contains(e.Name(), ".corrupt-") {
			stillQuarantined = true
		}
	}
	if !stillQuarantined {
		t.Fatal("quarantine evidence vanished across restarts")
	}

	// Unrelated threads still auto-resume on their own clean proof —
	// the quarantine evidence is scoped to run-th-cor only.
	if _, err := autoResumeOutcome(t, ctx, st, "th-ok2", "note", "executor", "notice", false); err != nil {
		t.Fatalf("th-ok2 auto resume = %v, want success", err)
	}
	// And the manual boundary resolves th-cor — protection is
	// preserved for humans, not removed.
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-cor", "open"); err != nil {
		t.Fatalf("confirm th-cor: %v", err)
	}
	if r, _ := st.GetRun(ctx, "run-th-cor"); r.Status != "confirmed_done" {
		t.Fatalf("run-th-cor = %s, want confirmed_done", r.Status)
	}
}

// TestAutoResumeVerdictWriteRaceStaysConsistent hammers the exact race
// the guard closes: durable verdict records landing while auto-resume
// attempts commit. Whichever side wins the linearization, the end
// state must be consistent — never an auto_resumed run whose pending
// verdict record survives as if resolved, and never a wedged freeze
// once the anomaly's protection has verifiably committed.
func TestAutoResumeVerdictWriteRaceStaysConsistent(t *testing.T) {
	ctx := context.Background()
	st, _ := openVerdictStore(t)
	seedOutcomeThread(t, ctx, st, "th-race")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-race", "node", "node-a", "conn-1", "run", "run-th-race"); err != nil {
		t.Fatal(err)
	}
	idn, err := st.FreezeIdentity(ctx, "th-race")
	if err != nil {
		t.Fatal(err)
	}

	const writers, perWriter = 4, 40
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				_, _ = st.MarkRunOutcomeOnline(ctx, "run-th-race", "ambiguous")
			}
		}()
	}

	resumed := false
	for attempts := 0; attempts < 400 && !resumed; attempts++ {
		_, err := st.AutoResumeUnknownOutcome(ctx, "th-race", idn, "note", "executor", "notice", false)
		switch {
		case err == nil:
			resumed = true
		case errors.Is(err, ErrNoUnknownOutcome):
		default:
			t.Fatalf("auto resume attempt %d: %v", attempts, err)
		}
	}
	wg.Wait()

	run, _ := st.GetRun(ctx, "run-th-race")
	th, _ := st.GetThread(ctx, "th-race")
	if resumed {
		if run.Status != "auto_resumed" || th.Status != "open" {
			t.Fatalf("resumed but run=%s thread=%s", run.Status, th.Status)
		}
	} else {
		if run.Status != "outcome_unknown" || th.Status != "outcome_unknown" {
			t.Fatalf("not resumed but run=%s thread=%s", run.Status, th.Status)
		}
	}

	// Settle the side log: verdicts that lost the race to a resolved
	// run are obsolete and cleaned; committed 'online' protection on a
	// still-unknown run merges and stays refused.
	if _, err := st.ApplyOnlineVerdicts(ctx); err != nil {
		t.Fatalf("ApplyOnlineVerdicts: %v", err)
	}
	assertNoPendingVerdicts(t, st)

	if resumed {
		// A verdict arriving after the resolve can never rewrite the
		// resolved row — and its record is cleaned as obsolete.
		applied, err := st.MarkRunOutcomeOnline(ctx, "run-th-race", "late anomaly")
		if err != nil || applied {
			t.Fatalf("late verdict = applied %v err %v, want (false, nil)", applied, err)
		}
		if _, err := st.ApplyOnlineVerdicts(ctx); err != nil {
			t.Fatalf("ApplyOnlineVerdicts after late verdict: %v", err)
		}
		assertNoPendingVerdicts(t, st)
		if r, _ := st.GetRun(ctx, "run-th-race"); r.Status != "auto_resumed" {
			t.Fatalf("run = %s, want auto_resumed", r.Status)
		}
	} else {
		// The anomaly won: 'online' protection is committed and the
		// freeze keeps refusing auto-resume until a human resolves it.
		assertOnlineVerdict(t, st, "run-th-race")
		if _, err := st.AutoResumeUnknownOutcome(ctx, "th-race", idn, "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
			t.Fatalf("auto resume after verdict commit = %v, want ErrNoUnknownOutcome", err)
		}
		if _, err := st.ConfirmUnknownOutcome(ctx, "th-race", "open"); err != nil {
			t.Fatalf("confirm: %v", err)
		}
	}
}
