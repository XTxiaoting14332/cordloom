package store

import (
	"context"
	"database/sql"
	"errors"
	"testing"
)

// stop_boundary_test.go — a turn whose trigger a human !stop/!reset
// boundary already covers must never linger as an outcome_unknown run
// that blocks a LATER freeze's automatic recovery on the same thread.
// Startup recovery's online upgrade and the orphan freeze audit share
// the same per-run boundary veto; AutoResumeUnknownOutcome applies it
// to foreign (out-of-scope) unknown runs only, so the current freeze's
// own per-run attribution checks stay fully enforced.

// seedStoppedVerdictRun builds the bug's precondition: a serial turn
// that received an online-anomaly verdict, was covered by a human stop
// boundary, and was still 'running' when the daemon died — so startup
// recovery is what classifies it.
func seedStoppedVerdictRun(t *testing.T, ctx context.Context, st *Store, threadID, runID string) int64 {
	t.Helper()
	triggerID := seedRunningVerdictRun(t, ctx, st, threadID, runID)
	applied, err := st.MarkRunOutcomeOnline(ctx, runID, "ambiguous worker outcome")
	if err != nil || !applied {
		t.Fatalf("MarkRunOutcomeOnline = applied %v err %v", applied, err)
	}
	if err := st.MarkThreadStopBoundary(ctx, threadID); err != nil {
		t.Fatal(err)
	}
	return triggerID
}

// freezeNewDisconnectRun simulates a NEW turn on the same thread that
// then hit a node disconnect: outcome_unknown run + 'node'-attributed
// thread freeze scoped to exactly that run.
func freezeNewDisconnectRun(t *testing.T, ctx context.Context, st *Store, threadID, runID string) {
	t.Helper()
	trigger, _, err := st.InsertMessage(ctx, Message{
		ThreadID: threadID, AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "NEXT",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: runID, ThreadID: threadID, AgentID: "executor",
		TriggerMsgID: trigger.ID, Status: "running", StartedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID: runID, ThreadID: threadID, Status: "outcome_unknown",
		OutcomeCause: "node", OutcomeNode: "node-a", OutcomeLostConn: "conn-9",
		EndedAt: 3, DurationMs: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadOutcomeUnknown(ctx, threadID, "node", "node-a", "conn-9", "run", runID); err != nil {
		t.Fatal(err)
	}
}

// TestStopCoveredVerdictRunDoesNotBlockNewFreezeResume is the headline
// regression: an online-anomaly turn already covered by !stop must not
// be upgraded to outcome_unknown by startup recovery — and even when a
// database already carries that stale outcome_unknown row (produced by
// an older build), the new disconnect freeze's auto-resume must not be
// vetoed by it.
func TestStopCoveredVerdictRunDoesNotBlockNewFreezeResume(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	triggerID := seedStoppedVerdictRun(t, ctx, st, "th-sb", "run-old")
	if triggerID == 0 {
		t.Fatal("no trigger")
	}

	// Daemon restart: the stopped turn must NOT become outcome_unknown —
	// the human boundary already decided its fate, exactly like the
	// orphan freeze audit's per-run veto.
	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	if r, _ := st.GetRun(ctx, "run-old"); r.Status == "outcome_unknown" {
		t.Fatalf("run-old = outcome_unknown, want interrupted (stop-covered)")
	}
	if th, _ := st.GetThread(ctx, "th-sb"); th.Status == "outcome_unknown" {
		t.Fatalf("th-sb frozen by stop-covered run, want open/stopped")
	}

	// A NEW turn on the same thread disconnects and freezes.
	freezeNewDisconnectRun(t, ctx, st, "th-sb", "run-new")

	// The new freeze auto-resumes: the old stop-covered work is not
	// part of this transition.
	res, err := autoResumeOutcome(t, ctx, st, "th-sb", "note", "executor", "notice", false)
	if err != nil {
		t.Fatalf("auto resume = %v, want success", err)
	}
	if res.Run.ID != "run-new" {
		t.Fatalf("resume run = %s, want run-new", res.Run.ID)
	}
	if r, _ := st.GetRun(ctx, "run-new"); r.Status != "auto_resumed" {
		t.Fatalf("run-new = %s, want auto_resumed", r.Status)
	}
	if r, _ := st.GetRun(ctx, "run-old"); r.Status == "auto_resumed" {
		t.Fatal("stop-covered run-old must never be flipped by auto-resume")
	}
	if th, _ := st.GetThread(ctx, "th-sb"); th.Status != "open" {
		t.Fatalf("th-sb = %s, want open", th.Status)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-sb"); !w.WakePending {
		t.Fatal("auto resume left no pending wake")
	}
	// The verdict record bookkeeping stays consistent.
	assertNoPendingVerdicts(t, st)
	_ = dbPath

	// A second recovery pass over the same state is idempotent: the
	// stop-covered run keeps its interrupted attribution and the new
	// freeze's resolved runs are untouched.
	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("second RecoverOnStartup: %v", err)
	}
	if r, _ := st.GetRun(ctx, "run-old"); r.Status == "outcome_unknown" {
		t.Fatal("second recovery upgraded stop-covered run-old")
	}
	if r, _ := st.GetRun(ctx, "run-new"); r.Status != "auto_resumed" {
		t.Fatalf("run-new = %s after second recovery, want auto_resumed", r.Status)
	}
}

// TestStaleOutcomeUnknownCompatDoesNotBlockResume covers databases an
// older build already affected: run-old is outcome_unknown+'online'
// (the buggy upgrade already fired) and its verdict remnant is
// quarantined on disk. Recovery must stay idempotent and the NEW
// freeze's auto-resume must still succeed — the stale row keeps its
// honest outcome_unknown status for the human path but no longer
// vetoes disconnect recovery.
func TestStaleOutcomeUnknownCompatDoesNotBlockResume(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	// Old turn: trigger covered by !stop, verdict evidence quarantined
	// (corrupt remnant — the forensic record that must survive).
	triggerID := seedRunningVerdictRun(t, ctx, st, "th-compat", "run-old")
	if err := st.MarkThreadStopBoundary(ctx, "th-compat"); err != nil {
		t.Fatal(err)
	}
	writeQuarantinedVerdictFile(t, dbPath, "run-old", []byte("{not json"))
	// Simulate the affected state an older build produced: the run is
	// already outcome_unknown with 'online' attribution.
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID: "run-old", ThreadID: "th-compat", Status: "outcome_unknown",
		OutcomeCause: OutcomeCauseOnline, OutcomeExplicit: true,
		EndedAt: 2, DurationMs: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if triggerID == 0 {
		t.Fatal("no trigger")
	}

	// Restart cycles: recovery must be idempotent over the stale row.
	for i := 0; i < 2; i++ {
		if err := st.CheckpointAndClose(); err != nil {
			t.Fatal(err)
		}
		var err error
		st, err = Open(dbPath)
		if err != nil {
			t.Fatalf("reopen (cycle %d): %v", i, err)
		}
		stCur := st
		t.Cleanup(func() { _ = stCur.CheckpointAndClose() })
		if _, err := st.RecoverOnStartup(ctx); err != nil {
			t.Fatalf("RecoverOnStartup (cycle %d): %v", i, err)
		}
	}
	// The quarantine remnant is forensic evidence — never deleted.
	if got := quarantinedVerdictFiles(t, dbPath); len(got) == 0 {
		t.Fatal("quarantine evidence vanished")
	}

	// New disconnect freeze on the same thread.
	freezeNewDisconnectRun(t, ctx, st, "th-compat", "run-new")
	if _, err := autoResumeOutcome(t, ctx, st, "th-compat", "note", "executor", "notice", false); err != nil {
		t.Fatalf("auto resume = %v, want success", err)
	}
	if r, _ := st.GetRun(ctx, "run-new"); r.Status != "auto_resumed" {
		t.Fatalf("run-new = %s, want auto_resumed", r.Status)
	}
	// The stale row keeps its honest unknown status — it is NOT flipped
	// to auto_resumed (that would fake a safe recovery of possibly-
	// executed work) and it does not block the new freeze.
	if r, _ := st.GetRun(ctx, "run-old"); r.Status != "outcome_unknown" {
		t.Fatalf("run-old = %s, want outcome_unknown (human path preserved)", r.Status)
	}
	if th, _ := st.GetThread(ctx, "th-compat"); th.Status != "open" {
		t.Fatalf("th-compat = %s, want open", th.Status)
	}
	// A second freeze still resumes: the stale row never wedges again.
	freezeNewDisconnectRun(t, ctx, st, "th-compat", "run-new2")
	if _, err := autoResumeOutcome(t, ctx, st, "th-compat", "note", "executor", "notice", false); err != nil {
		t.Fatalf("second auto resume = %v, want success", err)
	}
}

// TestResetCoveredVerdictRunDoesNotBlockResume is the !reset variant:
// reset_seq covers the old turn's trigger exactly like cancel_seq.
func TestResetCoveredVerdictRunDoesNotBlockResume(t *testing.T) {
	ctx := context.Background()
	st, _ := openVerdictStore(t)

	seedRunningVerdictRun(t, ctx, st, "th-rs", "run-old")
	if _, err := st.MarkRunOutcomeOnline(ctx, "run-old", "ambiguous"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ResetThreadSeq(ctx, "th-rs"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	if r, _ := st.GetRun(ctx, "run-old"); r.Status == "outcome_unknown" {
		t.Fatal("reset-covered run-old upgraded to outcome_unknown")
	}

	freezeNewDisconnectRun(t, ctx, st, "th-rs", "run-new")
	if _, err := autoResumeOutcome(t, ctx, st, "th-rs", "note", "executor", "notice", false); err != nil {
		t.Fatalf("auto resume = %v, want success", err)
	}
}

// TestTriggerlessVerdictRunBoundarySemantics pins the triggerless
// rule the orphan audit already uses: a run with no message trigger is
// human-decided once ANY reset/cancel boundary ever landed, and live
// again only on a boundary-free thread.
func TestTriggerlessVerdictRunBoundarySemantics(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	// Triggerless running turn + verdict + a later !stop. The thread
	// needs a real message for the boundary to land: cancel_seq is
	// message-id based, so !stop on a message-less thread records
	// nothing (same limit the orphan audit's triggerless rule has).
	createBatchTestThread(t, ctx, st, "th-tl")
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-tl", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "PRIOR",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-tl", ThreadID: "th-tl", AgentID: "executor",
		Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.MarkRunOutcomeOnline(ctx, "run-tl", "ambiguous"); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadStopBoundary(ctx, "th-tl"); err != nil {
		t.Fatal(err)
	}
	writeQuarantinedVerdictFile(t, dbPath, "run-tl", []byte("{not json"))

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	if r, _ := st.GetRun(ctx, "run-tl"); r.Status == "outcome_unknown" {
		t.Fatal("triggerless run on boundary-touched thread upgraded to outcome_unknown")
	}

	// Control: a triggerless turn on a boundary-free thread — messages
	// present but no !stop/!reset ever — still upgrades and freezes.
	createBatchTestThread(t, ctx, st, "th-tl2")
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-tl2", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "PRIOR",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-tl2", ThreadID: "th-tl2", AgentID: "executor",
		Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.MarkRunOutcomeOnline(ctx, "run-tl2", "ambiguous"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup 2: %v", err)
	}
	if r, _ := st.GetRun(ctx, "run-tl2"); r.Status != "outcome_unknown" {
		t.Fatalf("run-tl2 = %s, want outcome_unknown (no boundary)", r.Status)
	}
	if th, _ := st.GetThread(ctx, "th-tl2"); th.Status != "outcome_unknown" {
		t.Fatalf("th-tl2 = %s, want outcome_unknown", th.Status)
	}
}

// TestGraphsFreezeIgnoresDecidedForeignRun proves the decided-run
// exemption applies to 'graphs'-scoped freezes as well: a stop-covered
// serial unknown run — still holding a LIVE verdict record on disk —
// neither needs the freeze's DAG scope nor blocks it, and the verdict
// guard never even consults its evidence because the guard is scoped
// to exactly the runs this transition flips.
func TestGraphsFreezeIgnoresDecidedForeignRun(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)
	createBatchTestThread(t, ctx, st, "th-gs")

	// Decided foreign work: a serial turn whose trigger the !stop
	// boundary covers, already outcome_unknown (the stale row an
	// older build left behind), still carrying a live verdict record.
	oldTrig, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-gs", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "OLD",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-old", ThreadID: "th-gs", AgentID: "executor",
		TriggerMsgID: oldTrig.ID, Status: "outcome_unknown", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID: "run-old", ThreadID: "th-gs", Status: "outcome_unknown",
		OutcomeCause: OutcomeCauseOnline, OutcomeExplicit: true,
		EndedAt: 1, DurationMs: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.recordOnlineVerdict("run-old"); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadStopBoundary(ctx, "th-gs"); err != nil {
		t.Fatal(err)
	}

	// The freeze's own work: a DAG task run carrying disconnect proof.
	g, tasks := dagTestGraph("g-gs", "th-gs",
		DagTask{ID: "t1", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "write", Deps: "[]", Status: "outcome_unknown", RunID: "run-dag"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-dag", ThreadID: "th-gs", AgentID: "executor",
		Status: "outcome_unknown", StartedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID: "run-dag", ThreadID: "th-gs", Status: "outcome_unknown",
		OutcomeCause: "node", OutcomeNode: "node-a", OutcomeLostConn: "conn-1",
		EndedAt: 2, DurationMs: 1,
	}); err != nil {
		t.Fatal(err)
	}
	// Post-boundary message so the freeze head exceeds cancel_seq.
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-gs", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "NEXT",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-gs", "node", "node-a", "conn-1", "graphs", "g-gs"); err != nil {
		t.Fatal(err)
	}

	res, err := autoResumeOutcome(t, ctx, st, "th-gs", "note", "executor", "notice", true)
	if err != nil {
		t.Fatalf("auto resume = %v, want success", err)
	}
	if res.Run.ID != "run-dag" {
		t.Fatalf("resume run = %s, want run-dag", res.Run.ID)
	}
	if r, _ := st.GetRun(ctx, "run-dag"); r.Status != "auto_resumed" {
		t.Fatalf("run-dag = %s, want auto_resumed", r.Status)
	}
	// The decided foreign run is never flipped — and its verdict
	// evidence was never this transition's business, so it stays on
	// disk for the human path exactly as before.
	if r, _ := st.GetRun(ctx, "run-old"); r.Status != "outcome_unknown" {
		t.Fatalf("run-old = %s, want outcome_unknown (decided, untouched)", r.Status)
	}
	if !verdictFileExists(dbPath, "run-old") {
		t.Fatal("run-old verdict record consumed by unrelated resume")
	}
	if th, _ := st.GetThread(ctx, "th-gs"); th.Status != "open" {
		t.Fatalf("th-gs = %s, want open", th.Status)
	}
}

// TestPostBoundaryVerdictRunStillProtects pins the other side of the
// boundary: an online anomaly whose trigger lands AFTER the stop is
// new, undecided work — it must keep its full freeze protection and
// veto the auto-resume exactly like before.
func TestPostBoundaryVerdictRunStillProtects(t *testing.T) {
	ctx := context.Background()
	st, _ := openVerdictStore(t)

	// Old stopped turn (covered) + new turn triggered AFTER the stop.
	seedRunningVerdictRun(t, ctx, st, "th-pb", "run-old")
	if err := st.MarkThreadStopBoundary(ctx, "th-pb"); err != nil {
		t.Fatal(err)
	}
	trigger, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-pb", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "NEW-WORK",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-new-anomaly", ThreadID: "th-pb", AgentID: "executor",
		TriggerMsgID: trigger.ID, Status: "outcome_unknown", StartedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID: "run-new-anomaly", ThreadID: "th-pb", Status: "outcome_unknown",
		OutcomeCause: OutcomeCauseOnline, OutcomeExplicit: true,
		EndedAt: 3, DurationMs: 1,
	}); err != nil {
		t.Fatal(err)
	}
	// Its verdict evidence is still pending on disk.
	if err := st.recordOnlineVerdict("run-new-anomaly"); err != nil {
		t.Fatal(err)
	}
	// A disconnect freeze scoped to a DIFFERENT run must still refuse:
	// the post-boundary anomaly is foreign, live work.
	freezeNewDisconnectRun(t, ctx, st, "th-pb", "run-disc")
	if _, err := autoResumeOutcome(t, ctx, st, "th-pb", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume = %v, want ErrNoUnknownOutcome (post-boundary anomaly)", err)
	}
	if r, _ := st.GetRun(ctx, "run-new-anomaly"); r.Status != "outcome_unknown" {
		t.Fatalf("run-new-anomaly = %s, want outcome_unknown", r.Status)
	}
}

// TestInScopeDecidedRunKeepsAttributionCheck proves the exclusion never
// relaxes the CURRENT freeze's own per-run proof: a freeze scoped to a
// boundary-covered run still requires that run's persisted
// node/startup attribution — an 'online' verdict on it stays manual.
func TestInScopeDecidedRunKeepsAttributionCheck(t *testing.T) {
	ctx := context.Background()
	st, _ := openVerdictStore(t)

	triggerID := seedRunningVerdictRun(t, ctx, st, "th-in", "run-old")
	if err := st.MarkThreadStopBoundary(ctx, "th-in"); err != nil {
		t.Fatal(err)
	}
	// Post-boundary message so the freeze head exceeds cancel_seq.
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-in", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "LATER",
	}); err != nil {
		t.Fatal(err)
	}
	// The freeze claims run-old itself — its trigger IS boundary-
	// covered, but it is this freeze's scoped work.
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID: "run-old", ThreadID: "th-in", Status: "outcome_unknown",
		OutcomeCause: OutcomeCauseOnline, OutcomeExplicit: true,
		EndedAt: 2, DurationMs: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-in", "node", "node-a", "conn-1", "run", "run-old"); err != nil {
		t.Fatal(err)
	}
	if triggerID == 0 {
		t.Fatal("no trigger")
	}
	// In-scope + 'online' cause → still refuses: per-run attribution
	// for the current freeze is never relaxed.
	if _, err := autoResumeOutcome(t, ctx, st, "th-in", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume = %v, want ErrNoUnknownOutcome", err)
	}
}

// boundaryCoveredMark reads the explicit coverage mark for assertions:
// valid=false mirrors the NULL legacy rows predating the column.
func boundaryCoveredMark(t *testing.T, st *Store, runID string) (int64, bool) {
	t.Helper()
	var v sql.NullInt64
	if err := st.db.QueryRowContext(context.Background(),
		`SELECT boundary_covered FROM runs WHERE id = ?`, runID).Scan(&v); err != nil {
		t.Fatalf("boundary_covered %s: %v", runID, err)
	}
	return v.Int64, v.Valid
}

// seedTriggerlessRun inserts a run with NO message trigger on an
// existing thread — internal/scheduled turns (DAG tasks, wake chains)
// carry trigger_msg_id = 0, the shape the historical-boundary bug
// exempted.
func seedTriggerlessRun(t *testing.T, ctx context.Context, st *Store, threadID, runID string) {
	t.Helper()
	if err := st.CreateRun(ctx, Run{
		ID: runID, ThreadID: threadID, AgentID: "executor",
		Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
}

// TestHumanBoundaryCoveredRunEvidence pins the coverage precedence the
// three audits share: the explicit stop/reset mark is authoritative,
// and only NULL (pre-mechanism) rows fall back to message-id evidence.
func TestHumanBoundaryCoveredRunEvidence(t *testing.T) {
	cases := []struct {
		name                                  string
		trigger, resetSeq, cancelSeq, covered int64
		want                                  bool
	}{
		{"explicit mark covered", 5, 0, 0, 1, true},
		// A run written under the mechanism that no boundary has
		// covered stays live even when its trigger predates a
		// historical boundary — the retried-turn shape.
		{"explicit uncovered ignores trigger evidence", 5, 9, 9, 0, false},
		{"explicit uncovered triggerless ignores boundaries", 0, 9, 9, 0, false},
		{"legacy triggered covered by reset", 5, 5, 0, boundaryCoveredLegacy, true},
		{"legacy triggered covered by cancel", 5, 0, 5, boundaryCoveredLegacy, true},
		{"legacy triggered uncovered", 5, 4, 4, boundaryCoveredLegacy, false},
		// The bug being fixed: a legacy triggerless row has no
		// ordering proof, so ANY historical boundary must not exempt it.
		{"legacy triggerless never covered by history", 0, 9, 9, boundaryCoveredLegacy, false},
		{"legacy triggerless no boundary", 0, 0, 0, boundaryCoveredLegacy, false},
	}
	for _, tc := range cases {
		if got := humanBoundaryCoveredRun(tc.trigger, tc.resetSeq, tc.cancelSeq, tc.covered); got != tc.want {
			t.Fatalf("%s: humanBoundaryCoveredRun = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestBoundaryCoveredMarkLifecycle pins the persisted mechanism
// itself: new runs start uncovered, a stop or reset marks exactly the
// runs existing at that instant, and later runs stay live.
func TestBoundaryCoveredMarkLifecycle(t *testing.T) {
	ctx := context.Background()
	st, _ := openVerdictStore(t)
	createBatchTestThread(t, ctx, st, "th-mk")

	if err := st.CreateRun(ctx, Run{
		ID: "run-mk1", ThreadID: "th-mk", AgentID: "executor",
		Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if got, valid := boundaryCoveredMark(t, st, "run-mk1"); !valid || got != 0 {
		t.Fatalf("run-mk1 mark = (%d, valid %v), want (0, true)", got, valid)
	}

	if err := st.MarkThreadStopBoundary(ctx, "th-mk"); err != nil {
		t.Fatal(err)
	}
	if got, _ := boundaryCoveredMark(t, st, "run-mk1"); got != 1 {
		t.Fatalf("run-mk1 mark after stop = %d, want 1", got)
	}

	// A run created after the stop is NOT covered — even on a thread
	// whose cancel_seq/reset_seq are now non-zero forever.
	if err := st.CreateRun(ctx, Run{
		ID: "run-mk2", ThreadID: "th-mk", AgentID: "executor",
		Status: "running", StartedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if got, _ := boundaryCoveredMark(t, st, "run-mk2"); got != 0 {
		t.Fatalf("run-mk2 mark = %d, want 0 (post-boundary run)", got)
	}

	// !reset is the same kind of boundary: it covers run-mk2 too.
	if _, err := st.ResetThreadSeq(ctx, "th-mk"); err != nil {
		t.Fatal(err)
	}
	if got, _ := boundaryCoveredMark(t, st, "run-mk2"); got != 1 {
		t.Fatalf("run-mk2 mark after reset = %d, want 1", got)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-mk3", ThreadID: "th-mk", AgentID: "executor",
		Status: "running", StartedAt: 3,
	}); err != nil {
		t.Fatal(err)
	}
	if got, _ := boundaryCoveredMark(t, st, "run-mk3"); got != 0 {
		t.Fatalf("run-mk3 mark = %d, want 0 (post-reset run)", got)
	}
}

// TestStopCoveredTriggerlessRunKeepsInterruptedAndOnline is the
// triggerless counterpart of the headline regression: a turn with no
// message trigger that a !stop explicitly covered keeps its
// 'interrupted' + 'online' attribution across restarts and never
// blocks a later disconnect freeze's auto-resume.
func TestStopCoveredTriggerlessRunKeepsInterruptedAndOnline(t *testing.T) {
	ctx := context.Background()
	st, _ := openVerdictStore(t)
	createBatchTestThread(t, ctx, st, "th-tc")

	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-tc", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "PRIOR",
	}); err != nil {
		t.Fatal(err)
	}
	seedTriggerlessRun(t, ctx, st, "th-tc", "run-tc")
	if _, err := st.MarkRunOutcomeOnline(ctx, "run-tc", "ambiguous worker outcome"); err != nil {
		t.Fatal(err)
	}
	// The stop lands AFTER the run exists: explicit coverage.
	if err := st.MarkThreadStopBoundary(ctx, "th-tc"); err != nil {
		t.Fatal(err)
	}

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	r, _ := st.GetRun(ctx, "run-tc")
	if r.Status != "interrupted" {
		t.Fatalf("run-tc = %s, want interrupted (stop-covered)", r.Status)
	}
	if got := outcomeCauseOf(t, st, "run-tc"); got != OutcomeCauseOnline {
		t.Fatalf("run-tc outcome_cause = %q, want online", got)
	}
	if th, _ := st.GetThread(ctx, "th-tc"); th.Status == "outcome_unknown" {
		t.Fatal("th-tc frozen by covered triggerless run")
	}

	// A NEW disconnect freeze on the same thread auto-resumes; the
	// covered triggerless run is decided foreign work and is never
	// flipped to auto_resumed.
	freezeNewDisconnectRun(t, ctx, st, "th-tc", "run-new")
	res, err := autoResumeOutcome(t, ctx, st, "th-tc", "note", "executor", "notice", false)
	if err != nil {
		t.Fatalf("auto resume = %v, want success", err)
	}
	if res.Run.ID != "run-new" {
		t.Fatalf("resume run = %s, want run-new", res.Run.ID)
	}
	if r, _ := st.GetRun(ctx, "run-new"); r.Status != "auto_resumed" {
		t.Fatalf("run-new = %s, want auto_resumed", r.Status)
	}
	if r, _ := st.GetRun(ctx, "run-tc"); r.Status != "interrupted" {
		t.Fatalf("run-tc = %s, want interrupted (never auto_resumed)", r.Status)
	}

	// Repeated recovery stays idempotent.
	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("second RecoverOnStartup: %v", err)
	}
	if r, _ := st.GetRun(ctx, "run-tc"); r.Status != "interrupted" {
		t.Fatalf("run-tc = %s after second recovery, want interrupted", r.Status)
	}
	assertNoPendingVerdicts(t, st)
}

// TestResetCoveredTriggerlessRunKeepsInterrupted covers the !reset
// variant for triggerless work: ResetThreadSeq marks existing runs in
// the same transaction, so the covered turn keeps its attribution.
func TestResetCoveredTriggerlessRunKeepsInterrupted(t *testing.T) {
	ctx := context.Background()
	st, _ := openVerdictStore(t)
	createBatchTestThread(t, ctx, st, "th-rt")

	seedTriggerlessRun(t, ctx, st, "th-rt", "run-rt")
	if _, err := st.MarkRunOutcomeOnline(ctx, "run-rt", "ambiguous"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ResetThreadSeq(ctx, "th-rt"); err != nil {
		t.Fatal(err)
	}
	if got, _ := boundaryCoveredMark(t, st, "run-rt"); got != 1 {
		t.Fatalf("run-rt mark = %d, want 1 after reset", got)
	}
	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	if r, _ := st.GetRun(ctx, "run-rt"); r.Status != "interrupted" {
		t.Fatalf("run-rt = %s, want interrupted (reset-covered)", r.Status)
	}
	if got := outcomeCauseOf(t, st, "run-rt"); got != OutcomeCauseOnline {
		t.Fatalf("run-rt outcome_cause = %q, want online", got)
	}
	if th, _ := st.GetThread(ctx, "th-rt"); th.Status == "outcome_unknown" {
		t.Fatal("th-rt frozen by reset-covered run")
	}
}

// TestPostBoundaryTriggerlessVerdictStillProtects is the headline
// regression for the reported bug: a NEW triggerless turn created
// AFTER a historical !stop must NOT inherit that boundary's coverage.
// Its online anomaly — here surviving only as quarantined forensic
// evidence — upgrades to outcome_unknown and freezes the thread on
// every restart cycle.
func TestPostBoundaryTriggerlessVerdictStillProtects(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)
	createBatchTestThread(t, ctx, st, "th-pb2")

	// Historical boundary first: a real message makes cancel_seq > 0,
	// the only signal the old inference had.
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-pb2", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "PRIOR",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadStopBoundary(ctx, "th-pb2"); err != nil {
		t.Fatal(err)
	}

	// The NEW triggerless turn: no message trigger, created after the
	// boundary — under the old rule "any boundary ever landed" exempted
	// it forever.
	seedTriggerlessRun(t, ctx, st, "th-pb2", "run-pb2")
	if got, _ := boundaryCoveredMark(t, st, "run-pb2"); got != 0 {
		t.Fatalf("run-pb2 mark = %d, want 0 (post-boundary run)", got)
	}
	// Quarantined verdict evidence: the anomaly's SQLite attribution
	// never committed — only the .corrupt-* remnant survives.
	writeQuarantinedVerdictFile(t, dbPath, "run-pb2", []byte("{not json"))

	// Repeated restart cycles: protection must hold every time.
	for i := 0; i < 2; i++ {
		if i > 0 {
			if err := st.CheckpointAndClose(); err != nil {
				t.Fatal(err)
			}
			var err error
			st, err = Open(dbPath)
			if err != nil {
				t.Fatalf("reopen (cycle %d): %v", i, err)
			}
			stCur := st
			t.Cleanup(func() { _ = stCur.CheckpointAndClose() })
		}
		if _, err := st.RecoverOnStartup(ctx); err != nil {
			t.Fatalf("RecoverOnStartup (cycle %d): %v", i, err)
		}
		if r, _ := st.GetRun(ctx, "run-pb2"); r.Status != "outcome_unknown" {
			t.Fatalf("cycle %d: run-pb2 = %s, want outcome_unknown", i, r.Status)
		}
		if got := outcomeCauseOf(t, st, "run-pb2"); got != OutcomeCauseOnline {
			t.Fatalf("cycle %d: run-pb2 cause = %q, want online", i, got)
		}
		if th, _ := st.GetThread(ctx, "th-pb2"); th.Status != "outcome_unknown" {
			t.Fatalf("cycle %d: th-pb2 = %s, want outcome_unknown", i, th.Status)
		}
	}
	if got := quarantinedVerdictFiles(t, dbPath); len(got) == 0 {
		t.Fatal("quarantine evidence vanished")
	}
	// An 'online' freeze never auto-resumes — human path only.
	if _, err := autoResumeOutcome(t, ctx, st, "th-pb2", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume = %v, want ErrNoUnknownOutcome", err)
	}
}

// TestPostBoundaryTriggerlessAnomalyVetoesDisconnectResume pins the
// coexistence case: after a historical boundary, a NEW triggerless
// online anomaly (outcome_unknown, verdict evidence still pending)
// shares the thread with a DIFFERENT run's disconnect freeze. The
// anomaly is live undecided work — the old boundary must not exempt
// it — so the freeze's auto-resume refuses and nothing is flipped.
func TestPostBoundaryTriggerlessAnomalyVetoesDisconnectResume(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)
	createBatchTestThread(t, ctx, st, "th-mix")

	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-mix", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "PRIOR",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadStopBoundary(ctx, "th-mix"); err != nil {
		t.Fatal(err)
	}

	// New triggerless anomaly turn, finalized outcome_unknown with the
	// explicit online verdict; its durable record is still pending.
	if err := st.CreateRun(ctx, Run{
		ID: "run-anom", ThreadID: "th-mix", AgentID: "executor",
		Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID: "run-anom", ThreadID: "th-mix", Status: "outcome_unknown",
		OutcomeCause: OutcomeCauseOnline, OutcomeExplicit: true,
		EndedAt: 2, DurationMs: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.recordOnlineVerdict("run-anom"); err != nil {
		t.Fatal(err)
	}

	// A separate disconnect freeze scoped to run-disc on the same
	// thread — its own work is cleanly auto-resumable.
	freezeNewDisconnectRun(t, ctx, st, "th-mix", "run-disc")

	if _, err := autoResumeOutcome(t, ctx, st, "th-mix", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume = %v, want ErrNoUnknownOutcome (live triggerless anomaly)", err)
	}
	for _, id := range []string{"run-anom", "run-disc"} {
		if r, _ := st.GetRun(ctx, id); r.Status != "outcome_unknown" {
			t.Fatalf("%s = %s, want outcome_unknown (resume refused)", id, r.Status)
		}
	}
	if th, _ := st.GetThread(ctx, "th-mix"); th.Status != "outcome_unknown" {
		t.Fatalf("th-mix = %s, want outcome_unknown", th.Status)
	}
	// The anomaly's pending verdict evidence is untouched — the refused
	// resume never consumed it.
	if !verdictFileExists(dbPath, "run-anom") {
		t.Fatal("run-anom pending verdict record lost")
	}
}

// TestLegacyBoundaryCoverageFallback pins historical-data compatibility:
// run rows written before boundary_covered existed (NULL) keep the
// message-id evidence for TRIGGERED runs, while triggerless legacy rows
// — which carry no ordering proof — stay conservatively protected
// rather than inheriting any historical non-zero boundary.
func TestLegacyBoundaryCoverageFallback(t *testing.T) {
	ctx := context.Background()
	st, _ := openVerdictStore(t)

	// th-leg-t: legacy triggered run whose trigger a pre-mechanism
	// !stop covered — still decided work, keeps interrupted+online.
	createBatchTestThread(t, ctx, st, "th-leg-t")
	trig, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-leg-t", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-leg-t", ThreadID: "th-leg-t", AgentID: "executor",
		TriggerMsgID: trig.ID, Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	// Rewrite history: NULL coverage (pre-mechanism row) and a
	// cancel_seq advanced WITHOUT the run marking new code performs.
	if _, err := st.db.ExecContext(ctx,
		`UPDATE runs SET boundary_covered = NULL WHERE id = 'run-leg-t'`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.ExecContext(ctx,
		`UPDATE threads SET cancel_seq = ? WHERE id = 'th-leg-t'`, trig.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := st.MarkRunOutcomeOnline(ctx, "run-leg-t", "ambiguous"); err != nil {
		t.Fatal(err)
	}

	// th-leg-u: legacy triggerless run on a boundary-touched thread —
	// no ordering evidence exists, so it must be conservatively
	// protected (upgraded + frozen), NOT exempted by history.
	createBatchTestThread(t, ctx, st, "th-leg-u")
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-leg-u", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "PRIOR",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-leg-u", ThreadID: "th-leg-u", AgentID: "executor",
		Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.ExecContext(ctx,
		`UPDATE runs SET boundary_covered = NULL WHERE id = 'run-leg-u'`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.ExecContext(ctx,
		`UPDATE threads SET cancel_seq = (SELECT COALESCE(MAX(id),0) FROM messages WHERE thread_id = 'th-leg-u') WHERE id = 'th-leg-u'`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.MarkRunOutcomeOnline(ctx, "run-leg-u", "ambiguous"); err != nil {
		t.Fatal(err)
	}

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}

	// Triggered legacy row: trigger <= cancel_seq → covered → keeps
	// interrupted + online, thread stays open.
	if r, _ := st.GetRun(ctx, "run-leg-t"); r.Status != "interrupted" {
		t.Fatalf("run-leg-t = %s, want interrupted (legacy covered)", r.Status)
	}
	if got := outcomeCauseOf(t, st, "run-leg-t"); got != OutcomeCauseOnline {
		t.Fatalf("run-leg-t cause = %q, want online", got)
	}
	if th, _ := st.GetThread(ctx, "th-leg-t"); th.Status == "outcome_unknown" {
		t.Fatal("th-leg-t frozen by legacy covered run")
	}

	// Triggerless legacy row: no ordering proof → upgraded and frozen.
	if r, _ := st.GetRun(ctx, "run-leg-u"); r.Status != "outcome_unknown" {
		t.Fatalf("run-leg-u = %s, want outcome_unknown (conservative)", r.Status)
	}
	if got := outcomeCauseOf(t, st, "run-leg-u"); got != OutcomeCauseOnline {
		t.Fatalf("run-leg-u cause = %q, want online", got)
	}
	if th, _ := st.GetThread(ctx, "th-leg-u"); th.Status != "outcome_unknown" {
		t.Fatalf("th-leg-u = %s, want outcome_unknown", th.Status)
	}
	assertNoPendingVerdicts(t, st)
}

// TestLegacyOutcomeUnknownRowExemptButNotFlipped covers databases an
// older build left with a boundary-covered outcome_unknown row whose
// coverage column is still NULL: the message-id fallback still exempts
// it as decided foreign work for a NEW freeze's auto-resume, and it is
// never flipped to auto_resumed.
func TestLegacyOutcomeUnknownRowExemptButNotFlipped(t *testing.T) {
	ctx := context.Background()
	st, _ := openVerdictStore(t)

	triggerID := seedRunningVerdictRun(t, ctx, st, "th-lu", "run-old")
	// Pre-mechanism boundary evidence only: NULL coverage + cancel_seq
	// at the trigger — exactly what a migrated old database carries.
	if _, err := st.db.ExecContext(ctx,
		`UPDATE runs SET boundary_covered = NULL WHERE id = 'run-old'`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.ExecContext(ctx,
		`UPDATE threads SET cancel_seq = ? WHERE id = 'th-lu'`, triggerID); err != nil {
		t.Fatal(err)
	}
	// The stale outcome_unknown row an older build produced.
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID: "run-old", ThreadID: "th-lu", Status: "outcome_unknown",
		OutcomeCause: OutcomeCauseOnline, OutcomeExplicit: true,
		EndedAt: 2, DurationMs: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if triggerID == 0 {
		t.Fatal("no trigger")
	}

	freezeNewDisconnectRun(t, ctx, st, "th-lu", "run-new")
	if _, err := autoResumeOutcome(t, ctx, st, "th-lu", "note", "executor", "notice", false); err != nil {
		t.Fatalf("auto resume = %v, want success", err)
	}
	if r, _ := st.GetRun(ctx, "run-new"); r.Status != "auto_resumed" {
		t.Fatalf("run-new = %s, want auto_resumed", r.Status)
	}
	// The legacy decided row keeps its honest status — never flipped.
	if r, _ := st.GetRun(ctx, "run-old"); r.Status != "outcome_unknown" {
		t.Fatalf("run-old = %s, want outcome_unknown (decided, untouched)", r.Status)
	}
	if th, _ := st.GetThread(ctx, "th-lu"); th.Status != "open" {
		t.Fatalf("th-lu = %s, want open", th.Status)
	}
}
