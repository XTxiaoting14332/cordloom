package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// quarantine_recover_test.go — RecoverOnStartup must honor QUARANTINED
// verdict evidence. readOnlineVerdictRecords only reads live *.json
// records: once a corrupt record is moved aside to <name>.corrupt-*,
// later startups see nothing — and without the filename audit a serial
// turn still 'running' (or already flipped to 'interrupted') would keep
// only startup/node attribution and could auto-resume possibly-executed
// work. The audit matches the remnant's canonical record file name
// against started, still-pending run ids — never the corrupt payload —
// and stamps 'online' inside the same recovery transaction so the
// ordinary upgrade and freeze audits park the turn for human
// confirmation.

// writeQuarantinedVerdictFile drops a "<name>.corrupt-<ts>-<ns>"
// remnant into the verdict dir, named exactly as quarantineOnlineVerdict
// leaves it. The payload is never read by the audit — tests may put
// anything there to prove the binding is by file name alone.
func writeQuarantinedVerdictFile(t *testing.T, dbPath, runID string, content []byte) {
	t.Helper()
	name, err := onlineVerdictFileName(runID)
	if err != nil {
		t.Fatalf("verdict file name for %q: %v", runID, err)
	}
	vdir := verdictDirOf(dbPath)
	if err := os.MkdirAll(vdir, 0o700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(vdir, name+".corrupt-20270101-120000-1")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
}

// quarantinedVerdictFiles lists the .corrupt-* remnants in the verdict
// dir — the forensic evidence recovery must never silently drop.
func quarantinedVerdictFiles(t *testing.T, dbPath string) []string {
	t.Helper()
	entries, err := os.ReadDir(verdictDirOf(dbPath))
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		if strings.Contains(e.Name(), ".corrupt-") {
			out = append(out, e.Name())
		}
	}
	return out
}

// assertQuarantineProtectedRun verifies the full human-confirmation
// protection a quarantined verdict must leave behind: the run is
// outcome_unknown with 'online' attribution (never startup/node proof),
// the thread is frozen with an 'online' marker auto-resume refuses, and
// the thread does not surface as unconsumed resumable work.
func assertQuarantineProtectedRun(t *testing.T, ctx context.Context, st *Store, threadID, runID string) {
	t.Helper()
	if r, _ := st.GetRun(ctx, runID); r.Status != "outcome_unknown" {
		t.Fatalf("run %s = %s, want outcome_unknown", runID, r.Status)
	}
	if got := outcomeCauseOf(t, st, runID); got != OutcomeCauseOnline {
		t.Fatalf("run %s outcome_cause = %q, want %q", runID, got, OutcomeCauseOnline)
	}
	if th, _ := st.GetThread(ctx, threadID); th.Status != "outcome_unknown" {
		t.Fatalf("thread %s = %s, want outcome_unknown", threadID, th.Status)
	}
	idn, err := st.FreezeIdentity(ctx, threadID)
	if err != nil {
		t.Fatal(err)
	}
	if idn.Cause != OutcomeCauseOnline {
		t.Fatalf("freeze cause = %q, want %q (no startup/node auto-resume proof)", idn.Cause, OutcomeCauseOnline)
	}
	if idn.CauseKind != "run" || idn.CauseRef != runID {
		t.Fatalf("freeze scope = %q/%q, want run/%s", idn.CauseKind, idn.CauseRef, runID)
	}
	if _, err := autoResumeOutcome(t, ctx, st, threadID, "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume over quarantined verdict = %v, want ErrNoUnknownOutcome", err)
	}
}

// TestRecoverOnStartupQuarantinedVerdictProtectsRunningRun is the
// headline regression: an open thread with a serial RUNNING turn whose
// verdict record was corrupted and quarantined by an earlier failed
// recovery pass. Every later startup must keep the turn on the human
// path — repeated recoveries are idempotent — until a human resolves
// it, and the follow-up human message must never resurface as
// unconsumed work while the thread is frozen.
func TestRecoverOnStartupQuarantinedVerdictProtectsRunningRun(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	// Initial open thread, serial running turn, plus a later human
	// message that would look unconsumed if the thread were not frozen.
	seedRunningVerdictRun(t, ctx, st, "th-qr", "run-qr")
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-qr", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "follow-up",
	}); err != nil {
		t.Fatal(err)
	}

	// The verdict record is damaged on disk.
	vdir := verdictDirOf(dbPath)
	if err := os.MkdirAll(vdir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(vdir, "run-qr.json"), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}

	// First pass reports the corruption and quarantines the record —
	// and aborts before touching run state.
	if _, err := st.RecoverOnStartup(ctx); err == nil {
		t.Fatal("RecoverOnStartup over corrupt record returned nil error")
	}
	if verdictFileExists(dbPath, "run-qr") {
		t.Fatal("corrupt record was not quarantined")
	}
	if r, _ := st.GetRun(ctx, "run-qr"); r.Status != "running" {
		t.Fatalf("run-qr = %s after failed recovery, want running", r.Status)
	}
	if th, _ := st.GetThread(ctx, "th-qr"); th.Status != "open" {
		t.Fatalf("th-qr = %s after failed recovery, want open", th.Status)
	}

	// Restart cycles: the quarantined remnant is the only evidence left.
	// Every pass must protect the started serial turn — never downgrade
	// it to auto-resumable 'interrupted'/'startup' work.
	for i := 0; i < 2; i++ {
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
			t.Fatalf("RecoverOnStartup after quarantine (cycle %d): %v", i, err)
		}
		wantMerged := 1
		if i > 0 {
			// Idempotent: the run already carries 'online', so the
			// audit reports no NEW protection on later passes.
			wantMerged = 0
		}
		if rec.MergedQuarantinedVerdicts != wantMerged {
			t.Fatalf("cycle %d MergedQuarantinedVerdicts = %d, want %d", i, rec.MergedQuarantinedVerdicts, wantMerged)
		}
		for _, th := range rec.UnconsumedThreads {
			if th.ID == "th-qr" {
				t.Fatalf("cycle %d: frozen thread listed as unconsumed", i)
			}
		}
		assertQuarantineProtectedRun(t, ctx, st, "th-qr", "run-qr")
	}

	// The quarantined evidence stays on disk — the forensic record of
	// the anomaly is never silently dropped.
	if got := quarantinedVerdictFiles(t, dbPath); len(got) == 0 {
		t.Fatal("quarantine evidence vanished across restarts")
	}

	// The human path still resolves the freeze.
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-qr", "open"); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	if r, _ := st.GetRun(ctx, "run-qr"); r.Status != "confirmed_done" {
		t.Fatalf("run-qr = %s, want confirmed_done", r.Status)
	}
	if th, _ := st.GetThread(ctx, "th-qr"); th.Status != "open" {
		t.Fatalf("th-qr = %s, want open", th.Status)
	}
}

// TestRecoverOnStartupQuarantinedVerdictProtectsInterruptedRun covers a
// serial turn a PREVIOUS recovery already downgraded to 'interrupted'
// before the filename audit existed (or while the evidence was still a
// live .json): the .corrupt-* remnant must still upgrade it to
// outcome_unknown and freeze the thread — 'interrupted' is an admittable
// unresolved status, not a resolved terminal.
func TestRecoverOnStartupQuarantinedVerdictProtectsInterruptedRun(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	createBatchTestThread(t, ctx, st, "th-qi")
	trigger, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-qi", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-qi", ThreadID: "th-qi", AgentID: "executor",
		TriggerMsgID: trigger.ID, Status: "interrupted", StartedAt: 1, EndedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	writeQuarantinedVerdictFile(t, dbPath, "run-qi", []byte("{not json"))

	rec, err := st.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	if rec.MergedQuarantinedVerdicts != 1 {
		t.Fatalf("MergedQuarantinedVerdicts = %d, want 1", rec.MergedQuarantinedVerdicts)
	}
	assertQuarantineProtectedRun(t, ctx, st, "th-qi", "run-qi")
}

// TestRecoverOnStartupQuarantineEvidenceScopedToRun pins the audit's
// precision: only STARTED, still-pending runs whose CANONICAL record
// file name has a .corrupt-* remnant are protected. Unrelated running
// turns keep the plain interrupted attribution, resolved terminals are
// never rewritten, never-started queued turns stay interrupted, and a
// remnant's payload — even valid JSON naming another run — is never
// read or trusted.
func TestRecoverOnStartupQuarantineEvidenceScopedToRun(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	// th-hit: running turn WITH quarantine evidence → protected.
	seedRunningVerdictRun(t, ctx, st, "th-hit", "run-hit")
	writeQuarantinedVerdictFile(t, dbPath, "run-hit", []byte("{not json"))

	// th-miss: running turn WITHOUT evidence → normal interrupted.
	seedRunningVerdictRun(t, ctx, st, "th-miss", "run-miss")

	// th-done: resolved terminal — a remnant naming it must never
	// rewrite the resolved state.
	createBatchTestThread(t, ctx, st, "th-done")
	if err := st.CreateRun(ctx, Run{
		ID: "run-done", ThreadID: "th-done", AgentID: "executor",
		Status: "done", StartedAt: 1, EndedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	writeQuarantinedVerdictFile(t, dbPath, "run-done", []byte("{not json"))

	// th-q0: queued turn that never started — evidence exists but the
	// turn never began, so it keeps the plain interrupted attribution.
	createBatchTestThread(t, ctx, st, "th-q0")
	if err := st.CreateRun(ctx, Run{
		ID: "run-q0", ThreadID: "th-q0", AgentID: "executor",
		Status: "queued", StartedAt: 0,
	}); err != nil {
		t.Fatal(err)
	}
	writeQuarantinedVerdictFile(t, dbPath, "run-q0", []byte("{not json"))

	// Content is never trusted: this remnant's payload CLAIMS run-miss,
	// but its file name binds run-ghost (no such run) — run-miss must
	// stay unprotected.
	writeQuarantinedVerdictFile(t, dbPath, "run-ghost",
		[]byte(`{"v":1,"run_id":"run-miss","recorded_at":1}`))

	rec, err := st.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	if rec.MergedQuarantinedVerdicts != 1 {
		t.Fatalf("MergedQuarantinedVerdicts = %d, want 1 (only run-hit)", rec.MergedQuarantinedVerdicts)
	}

	// Protected: started + pending + name-bound evidence.
	assertQuarantineProtectedRun(t, ctx, st, "th-hit", "run-hit")

	// Unprotected controls keep ordinary recovery semantics.
	if r, _ := st.GetRun(ctx, "run-miss"); r.Status != "interrupted" {
		t.Fatalf("run-miss = %s, want interrupted (no evidence, content untrusted)", r.Status)
	}
	if th, _ := st.GetThread(ctx, "th-miss"); th.Status != "open" {
		t.Fatalf("th-miss = %s, want open (not frozen)", th.Status)
	}
	if r, _ := st.GetRun(ctx, "run-done"); r.Status != "done" {
		t.Fatalf("run-done = %s, want done (resolved terminal untouched)", r.Status)
	}
	if got := outcomeCauseOf(t, st, "run-done"); got != "" {
		t.Fatalf("run-done outcome_cause = %q, want empty", got)
	}
	if r, _ := st.GetRun(ctx, "run-q0"); r.Status != "interrupted" {
		t.Fatalf("run-q0 = %s, want interrupted (never started)", r.Status)
	}
	if got := outcomeCauseOf(t, st, "run-q0"); got != "" {
		t.Fatalf("run-q0 outcome_cause = %q, want empty", got)
	}

	// All quarantine remnants remain for forensics.
	if got := len(quarantinedVerdictFiles(t, dbPath)); got != 4 {
		t.Fatalf("quarantined files = %d, want 4", got)
	}
}
