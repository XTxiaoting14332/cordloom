package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// verdict_isolation_test.go — deterministic concurrency regressions for
// the per-run verdict isolation behind AutoResumeUnknownOutcome. The
// retired global verdictMu made a resume parked on the SQLite
// connection or write lock hold the side-log write lock for EVERY run,
// silently stalling unrelated anomaly verdicts — the exact evidence
// the durable record exists to preserve. These tests pin both halves
// of the contract: unrelated turns persist independently while a
// resume waits, and the same turn's verdict publish stays atomic with
// the resume's admission check and commit.

// markOnlineOutcome is the async result of MarkRunOutcomeOnline.
type markOnlineOutcome struct {
	applied bool
	err     error
}

// waitForStoreConnWaiter polls until the store's connection pool shows
// at least want callers parked waiting for the single SQLite
// connection — deterministic proof a store call is blocked behind a
// held conn rather than merely slow.
func waitForStoreConnWaiter(t *testing.T, st *Store, want int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if st.db.Stats().WaitCount >= int64(want) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("store conn waiters = %d, want >= %d (%+v)",
		st.db.Stats().WaitCount, want, st.db.Stats())
}

// verdictRunOffStripe picks a run id whose verdict stripe differs from
// avoidRun's, so tests can prove per-run isolation deterministically
// rather than relying on hash luck.
func verdictRunOffStripe(t *testing.T, avoidRun string) string {
	t.Helper()
	for i := 0; ; i++ {
		id := fmt.Sprintf("run-other-%d", i)
		if verdictStripeIndex(id) != verdictStripeIndex(avoidRun) {
			return id
		}
	}
}

// autoResumeAsync runs AutoResumeUnknownOutcome on a goroutine with a
// PRECOMPUTED freeze identity — FreezeIdentity itself needs the SQLite
// connection, so callers must scan it before parking the conn or the
// goroutine would block there instead of inside the resume. Reports
// the error on the returned channel.
func autoResumeAsync(ctx context.Context, st *Store, threadID string, idn OutcomeFreezeIdentity) <-chan error {
	done := make(chan error, 1)
	go func() {
		_, err := st.AutoResumeUnknownOutcome(ctx, threadID, idn, "note", "executor", "notice", false)
		done <- err
	}()
	return done
}

// expectChan waits for a channel result with a hard timeout so a
// regression surfaces as a test failure, never a hung suite.
func expectChan[T any](t *testing.T, ch <-chan T, d time.Duration, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(d):
		t.Fatalf("%s did not complete within %s", what, d)
		var zero T
		return zero
	}
}

// TestAutoResumeConnWaitDoesNotBlockUnrelatedVerdict is the
// single-connection regression: with the store's ONLY SQLite
// connection held by another transaction, an auto-resume parks inside
// BeginTx — and an unrelated turn's online verdict must still persist
// its durable record. Under the retired global verdictMu the parked
// resume held the side-log write lock too, stalling exactly the
// anomaly evidence the log exists to preserve.
func TestAutoResumeConnWaitDoesNotBlockUnrelatedVerdict(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	seedOutcomeThread(t, ctx, st, "th-wait")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-wait", "node", "node-a", "conn-1", "run", "run-th-wait"); err != nil {
		t.Fatal(err)
	}
	otherRun := verdictRunOffStripe(t, "run-th-wait")
	seedRunningVerdictRun(t, ctx, st, "th-other", otherRun)

	// Scan the freeze identity BEFORE occupying the connection —
	// FreezeIdentity itself queries SQLite and would otherwise park
	// here instead of inside AutoResumeUnknownOutcome.
	idn, err := st.FreezeIdentity(ctx, "th-wait")
	if err != nil {
		t.Fatal(err)
	}

	// Occupy the only connection: the resume's BeginTx must wait,
	// exactly like a long write transaction in production.
	holdTx, err := st.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holdTx.Rollback() }()

	resumeDone := autoResumeAsync(ctx, st, "th-wait", idn)
	waitForStoreConnWaiter(t, st, 1)

	// The unrelated verdict's durable record must land NOW — while the
	// resume is still parked and its SQLite half still queued.
	markDone := make(chan markOnlineOutcome, 1)
	go func() {
		applied, err := st.MarkRunOutcomeOnline(ctx, otherRun, "ambiguous")
		markDone <- markOnlineOutcome{applied, err}
	}()
	waitForVerdictFile(t, dbPath, otherRun)

	// Its SQLite attribution stays parked on the held connection —
	// deterministic: no conn is available until the release below.
	select {
	case r := <-markDone:
		t.Fatalf("verdict SQLite write finished while conn held: %+v", r)
	case <-time.After(200 * time.Millisecond):
	}

	if err := holdTx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := expectChan(t, resumeDone, 10*time.Second, "auto resume"); err != nil {
		t.Fatalf("auto resume = %v, want success", err)
	}
	if r := expectChan(t, markDone, 10*time.Second, "verdict SQLite write"); r.err != nil || !r.applied {
		t.Fatalf("verdict after conn release = %+v, want applied", r)
	}
	if r, _ := st.GetRun(ctx, "run-th-wait"); r.Status != "auto_resumed" {
		t.Fatalf("run-th-wait = %s, want auto_resumed", r.Status)
	}
	assertOnlineVerdict(t, st, otherRun)
	if _, err := st.ApplyOnlineVerdicts(ctx); err != nil {
		t.Fatalf("ApplyOnlineVerdicts: %v", err)
	}
	assertNoPendingVerdicts(t, st)
}

// TestAutoResumeWriteLockWaitDoesNotBlockUnrelatedVerdict is the
// SQLite-write-lock regression: the store's only connection is held
// by an in-flight WRITE transaction, so the SQLite write lock itself
// is spoken for and the resume parks inside BeginTx. An unrelated
// turn's verdict record must still land — per-run isolation means the
// resume's wait can never reach across to it.
func TestAutoResumeWriteLockWaitDoesNotBlockUnrelatedVerdict(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	seedOutcomeThread(t, ctx, st, "th-wait")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-wait", "node", "node-a", "conn-1", "run", "run-th-wait"); err != nil {
		t.Fatal(err)
	}
	otherRun := verdictRunOffStripe(t, "run-th-wait")
	seedRunningVerdictRun(t, ctx, st, "th-other", otherRun)

	idn, err := st.FreezeIdentity(ctx, "th-wait")
	if err != nil {
		t.Fatal(err)
	}

	// A write transaction on the only connection holds the SQLite
	// write lock for as long as it stays open.
	holdTx, err := st.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holdTx.Rollback() }()
	if _, err := holdTx.ExecContext(ctx,
		"UPDATE runs SET status = status WHERE id = 'run-th-wait'"); err != nil {
		t.Fatalf("hold write tx: %v", err)
	}

	resumeDone := autoResumeAsync(ctx, st, "th-wait", idn)
	waitForStoreConnWaiter(t, st, 1)

	markDone := make(chan markOnlineOutcome, 1)
	go func() {
		applied, err := st.MarkRunOutcomeOnline(ctx, otherRun, "ambiguous")
		markDone <- markOnlineOutcome{applied, err}
	}()
	waitForVerdictFile(t, dbPath, otherRun)

	// The verdict's SQLite half queues behind the write tx on the
	// single connection — the durable record itself already landed.
	select {
	case r := <-markDone:
		t.Fatalf("verdict SQLite write finished while write lock held: %+v", r)
	case <-time.After(200 * time.Millisecond):
	}

	if err := holdTx.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := expectChan(t, resumeDone, 10*time.Second, "auto resume"); err != nil {
		t.Fatalf("auto resume = %v, want success", err)
	}
	if r := expectChan(t, markDone, 10*time.Second, "verdict SQLite write"); r.err != nil || !r.applied {
		t.Fatalf("verdict after lock release = %+v, want applied", r)
	}
	if r, _ := st.GetRun(ctx, "run-th-wait"); r.Status != "auto_resumed" {
		t.Fatalf("run-th-wait = %s, want auto_resumed", r.Status)
	}
	assertOnlineVerdict(t, st, otherRun)
}

// TestAutoResumeRefusesVerdictPublishedWhileResumeWaitsForConn pins
// the same-turn linearization from the verdict side: the anomaly
// record for the frozen run publishes while the resume is parked on
// the connection — before admission ever runs — so the side-log check
// must see it and refuse. This is the "verdict wins" order of the
// check/commit race.
func TestAutoResumeRefusesVerdictPublishedWhileResumeWaitsForConn(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	seedOutcomeThread(t, ctx, st, "th-same")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-same", "node", "node-a", "conn-1", "run", "run-th-same"); err != nil {
		t.Fatal(err)
	}
	idn, err := st.FreezeIdentity(ctx, "th-same")
	if err != nil {
		t.Fatal(err)
	}

	holdTx, err := st.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holdTx.Rollback() }()

	resumeDone := autoResumeAsync(ctx, st, "th-same", idn)
	waitForStoreConnWaiter(t, st, 1)

	// The same-run verdict publishes while the resume holds NO verdict
	// stripe yet — it is still parked on the connection — so the
	// record must land immediately.
	recDone := make(chan error, 1)
	go func() { recDone <- st.recordOnlineVerdict("run-th-same") }()
	if err := expectChan(t, recDone, 5*time.Second, "same-run verdict record"); err != nil {
		t.Fatalf("record verdict: %v", err)
	}
	if !verdictFileExists(dbPath, "run-th-same") {
		t.Fatal("verdict record missing")
	}

	if err := holdTx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := expectChan(t, resumeDone, 10*time.Second, "auto resume"); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume = %v, want ErrNoUnknownOutcome", err)
	}

	// The freeze stays protected: run unknown, thread frozen, no wake.
	if r, _ := st.GetRun(ctx, "run-th-same"); r.Status != "outcome_unknown" {
		t.Fatalf("run-th-same = %s, want outcome_unknown", r.Status)
	}
	if th, _ := st.GetThread(ctx, "th-same"); th.Status != "outcome_unknown" {
		t.Fatalf("th-same = %s, want outcome_unknown", th.Status)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-same"); w.WakePending {
		t.Fatal("refused resume left a pending wake")
	}

	// The live merge lands 'online' on the still-unknown run — the
	// resume keeps refusing, now on committed attribution.
	if _, err := st.ApplyOnlineVerdicts(ctx); err != nil {
		t.Fatalf("ApplyOnlineVerdicts: %v", err)
	}
	assertOnlineVerdict(t, st, "run-th-same")
	assertNoPendingVerdicts(t, st)
	if _, err := autoResumeOutcome(t, ctx, st, "th-same", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume after merge = %v, want ErrNoUnknownOutcome", err)
	}
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-same", "open"); err != nil {
		t.Fatalf("confirm: %v", err)
	}
}

// TestAutoResumeSameRunVerdictRaceStaysConsistent pins the same-turn
// check/commit atomicity deterministically: the run's verdict stripe
// is pre-held so the resume (inside its transaction) and the verdict
// record write contend for it at the same instant. Exactly one
// linearization may win — the record verifiably exists before
// admission (resume refuses, protection preserved) or lands only
// after the auto_resumed commit (run resolved, record obsolete) —
// never a record slipping between the check and the commit.
func TestAutoResumeSameRunVerdictRaceStaysConsistent(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	seedOutcomeThread(t, ctx, st, "th-race2")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-race2", "node", "node-a", "conn-1", "run", "run-th-race2"); err != nil {
		t.Fatal(err)
	}
	idn, err := st.FreezeIdentity(ctx, "th-race2")
	if err != nil {
		t.Fatal(err)
	}

	// Park BOTH contenders on the run's verdict stripe, then release:
	// whoever acquires it first decides the linearization.
	stripe := &st.verdictLocks[verdictStripeIndex("run-th-race2")]
	stripe.Lock()
	resumeDone := autoResumeAsync(ctx, st, "th-race2", idn)
	recDone := make(chan error, 1)
	go func() { recDone <- st.recordOnlineVerdict("run-th-race2") }()
	// Let both reach the contended lock — the resume must first pass
	// BeginTx and its guards, the record write is immediate. The sleep
	// only orders the START of the race; the outcome is asserted below.
	time.Sleep(300 * time.Millisecond)
	stripe.Unlock()

	resumeErr := expectChan(t, resumeDone, 10*time.Second, "auto resume")
	recErr := expectChan(t, recDone, 10*time.Second, "same-run verdict record")
	if recErr != nil {
		t.Fatalf("record verdict: %v", recErr)
	}

	run, _ := st.GetRun(ctx, "run-th-race2")
	th, _ := st.GetThread(ctx, "th-race2")
	switch {
	case resumeErr == nil:
		// The resume won the stripe: it checked (no record visible),
		// committed auto_resumed, and only then did the verdict
		// publish — legitimately too late to matter.
		if run.Status != "auto_resumed" || th.Status != "open" {
			t.Fatalf("resumed but run=%s thread=%s", run.Status, th.Status)
		}
		applied, err := st.MarkRunOutcomeOnline(ctx, "run-th-race2", "late anomaly")
		if err != nil || applied {
			t.Fatalf("late verdict = applied %v err %v, want (false, nil)", applied, err)
		}
	case errors.Is(resumeErr, ErrNoUnknownOutcome):
		// The verdict won the stripe: its record was durable before the
		// resume's check, so admission refused and protection holds.
		if run.Status != "outcome_unknown" || th.Status != "outcome_unknown" {
			t.Fatalf("refused but run=%s thread=%s", run.Status, th.Status)
		}
		if !verdictFileExists(dbPath, "run-th-race2") {
			t.Fatal("verdict record missing after refused resume")
		}
	default:
		t.Fatalf("auto resume = %v, want nil or ErrNoUnknownOutcome", resumeErr)
	}

	// Either way the end state must settle consistently: committed
	// 'online' protection merges and keeps refusing, or the resolved
	// run's record cleans as obsolete — never a pending record left
	// claiming protection on a resolved run.
	if _, err := st.ApplyOnlineVerdicts(ctx); err != nil {
		t.Fatalf("ApplyOnlineVerdicts: %v", err)
	}
	assertNoPendingVerdicts(t, st)
	if resumeErr == nil {
		if r, _ := st.GetRun(ctx, "run-th-race2"); r.Status != "auto_resumed" {
			t.Fatalf("run = %s, want auto_resumed", r.Status)
		}
	} else {
		assertOnlineVerdict(t, st, "run-th-race2")
		if _, err := autoResumeOutcome(t, ctx, st, "th-race2", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
			t.Fatalf("auto resume after verdict commit = %v, want ErrNoUnknownOutcome", err)
		}
		if _, err := st.ConfirmUnknownOutcome(ctx, "th-race2", "open"); err != nil {
			t.Fatalf("confirm: %v", err)
		}
	}
}

// TestAutoResumeVerdictEvidenceSurvivesRepeatedRestarts hammers the
// durable-record path across reopen cycles: a verdict whose SQLite
// attribution never committed must keep vetoing auto-resume on EVERY
// startup recovery — the freeze is re-admitted each time ('node'
// re-attributed 'startup', fresh identity scanned) yet the merged
// 'online' cause on the run keeps refusing until a human resolves it.
func TestAutoResumeVerdictEvidenceSurvivesRepeatedRestarts(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	seedOutcomeThread(t, ctx, st, "th-multi")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-multi", "node", "node-a", "conn-1", "run", "run-th-multi"); err != nil {
		t.Fatal(err)
	}
	// Durable verdict only: the SQLite attribution write never lands —
	// the crash window the side log exists for.
	if err := st.recordOnlineVerdict("run-th-multi"); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 3; i++ {
		if err := st.CheckpointAndClose(); err != nil {
			t.Fatal(err)
		}
		var err error
		st, err = Open(dbPath)
		if err != nil {
			t.Fatalf("reopen store (cycle %d): %v", i, err)
		}
		stCur := st
		t.Cleanup(func() { _ = stCur.CheckpointAndClose() })

		rec, err := st.RecoverOnStartup(ctx)
		if err != nil {
			t.Fatalf("RecoverOnStartup (cycle %d): %v", i, err)
		}
		if i == 0 {
			if rec.MergedOnlineVerdicts != 1 {
				t.Fatalf("cycle %d MergedOnlineVerdicts = %d, want 1", i, rec.MergedOnlineVerdicts)
			}
		} else if rec.MergedOnlineVerdicts != 0 {
			t.Fatalf("cycle %d MergedOnlineVerdicts = %d, want 0 (idempotent)", i, rec.MergedOnlineVerdicts)
		}
		// Fresh identity each cycle — the resume must still refuse on
		// the committed 'online' cause.
		if _, err := autoResumeOutcome(t, ctx, st, "th-multi", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
			t.Fatalf("auto resume (cycle %d) = %v, want ErrNoUnknownOutcome", i, err)
		}
		if r, _ := st.GetRun(ctx, "run-th-multi"); r.Status != "outcome_unknown" {
			t.Fatalf("run-th-multi = %s, want outcome_unknown", r.Status)
		}
		assertOnlineVerdict(t, st, "run-th-multi")
		if th, _ := st.GetThread(ctx, "th-multi"); th.Status != "outcome_unknown" {
			t.Fatalf("th-multi = %s, want outcome_unknown", th.Status)
		}
	}
	assertNoPendingVerdicts(t, st)

	// The manual boundary still resolves the freeze.
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-multi", "open"); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	if r, _ := st.GetRun(ctx, "run-th-multi"); r.Status != "confirmed_done" {
		t.Fatalf("run-th-multi = %s, want confirmed_done", r.Status)
	}
}
