package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// openVerdictStore returns a file-backed store plus its db path so tests
// can inspect the <db>.online-verdicts side directory.
func openVerdictStore(t *testing.T) (*Store, string) {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	return st, dbPath
}

func verdictDirOf(dbPath string) string { return dbPath + onlineVerdictDirSuffix }

func verdictRecordPath(t *testing.T, dbPath, runID string) string {
	t.Helper()
	name, err := onlineVerdictFileName(runID)
	if err != nil {
		t.Fatalf("verdict file name for %q: %v", runID, err)
	}
	return filepath.Join(verdictDirOf(dbPath), name)
}

func verdictFileExists(dbPath, runID string) bool {
	name, err := onlineVerdictFileName(runID)
	if err != nil {
		return false
	}
	_, err = os.Stat(filepath.Join(verdictDirOf(dbPath), name))
	return err == nil
}

// waitForVerdictFile polls until the durable record for runID exists —
// proof the verdict was persisted while the SQLite write was still
// blocked.
func waitForVerdictFile(t *testing.T, dbPath, runID string) {
	t.Helper()
	path := verdictRecordPath(t, dbPath, runID)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("durable verdict record %s never appeared", path)
}

func pendingVerdicts(t *testing.T, st *Store) []OnlineOutcomeVerdict {
	t.Helper()
	out, err := st.PendingOnlineVerdicts()
	if err != nil {
		t.Fatalf("PendingOnlineVerdicts: %v", err)
	}
	return out
}

func assertNoPendingVerdicts(t *testing.T, st *Store) {
	t.Helper()
	if got := pendingVerdicts(t, st); len(got) != 0 {
		t.Fatalf("pending verdicts = %+v, want none", got)
	}
}

func seedRunningVerdictRun(t *testing.T, ctx context.Context, st *Store, threadID, runID string) int64 {
	t.Helper()
	createBatchTestThread(t, ctx, st, threadID)
	trigger, _, err := st.InsertMessage(ctx, Message{
		ThreadID: threadID, AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: runID, ThreadID: threadID, AgentID: "executor",
		TriggerMsgID: trigger.ID, Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	return trigger.ID
}

// TestOnlineVerdictDurableRecordSurvivesReopen is the file-database
// reopen path: the anomaly verdict's SQLite write is blocked by a
// trigger (the "main DB transaction never committed" window), the daemon
// dies, and a brand-new Store on the same file must recover the 'online'
// protection purely from the side log — merge, freeze and cleanup all
// included.
func TestOnlineVerdictDurableRecordSurvivesReopen(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)
	seedRunningVerdictRun(t, ctx, st, "th-re", "run-re")

	// Block every runs UPDATE that would stamp the online verdict —
	// the DB write fails while the durable record must still land.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	if _, err := rawDB.Exec("PRAGMA busy_timeout=5000"); err != nil {
		t.Fatal(err)
	}
	const trig = "block_online_verdict"
	if _, err := rawDB.Exec(`CREATE TRIGGER ` + trig + ` BEFORE UPDATE ON runs
		WHEN NEW.outcome_cause = 'online'
		BEGIN SELECT RAISE(ABORT, 'injected verdict block'); END`); err != nil {
		t.Fatal(err)
	}

	applied, err := st.MarkRunOutcomeOnline(ctx, "run-re", "ambiguous worker outcome")
	if err == nil {
		t.Fatal("verdict DB write should have been blocked by the trigger")
	}
	if applied {
		t.Fatal("blocked verdict reported applied")
	}
	// The durable record landed even though the SQLite write failed.
	if !verdictFileExists(dbPath, "run-re") {
		t.Fatal("durable verdict record missing after blocked DB write")
	}
	if got := pendingVerdicts(t, st); len(got) != 1 || got[0].RunID != "run-re" {
		t.Fatalf("pending verdicts = %+v, want run-re", got)
	}
	// The run row itself carries no protection yet.
	if cause := outcomeCauseOf(t, st, "run-re"); cause != "" {
		t.Fatalf("precondition outcome_cause = %q, want empty", cause)
	}
	if _, err := rawDB.Exec(`DROP TRIGGER IF EXISTS ` + trig); err != nil {
		t.Fatal(err)
	}

	// Simulate the crash: close with the verdict uncommitted in the DB.
	_ = st.CheckpointAndClose()

	st2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })
	rec, err := st2.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	if rec.MergedOnlineVerdicts < 1 {
		t.Fatalf("MergedOnlineVerdicts = %d, want >= 1", rec.MergedOnlineVerdicts)
	}

	// The run upgraded to outcome_unknown carrying the 'online' verdict
	// merged purely from the side log; the thread froze for humans.
	run, _ := st2.GetRun(ctx, "run-re")
	if run.Status != "outcome_unknown" {
		t.Fatalf("run-re = %s, want outcome_unknown", run.Status)
	}
	assertOnlineVerdict(t, st2, "run-re")
	th, _ := st2.GetThread(ctx, "th-re")
	if th.Status != "outcome_unknown" {
		t.Fatalf("th-re = %s, want outcome_unknown", th.Status)
	}
	idn, err := st2.FreezeIdentity(ctx, "th-re")
	if err != nil {
		t.Fatal(err)
	}
	if idn.Cause != OutcomeCauseOnline {
		t.Fatalf("freeze cause = %q, want %q", idn.Cause, OutcomeCauseOnline)
	}
	if _, err := st2.AutoResumeUnknownOutcome(ctx, "th-re", idn, "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume over durable verdict = %v, want ErrNoUnknownOutcome", err)
	}
	// The record was cleaned only after the protection committed.
	assertNoPendingVerdicts(t, st2)
	if verdictFileExists(dbPath, "run-re") {
		t.Fatal("verdict record file left behind after committed protection")
	}
}

// TestOnlineVerdictRecordedWhileWriteLockHeld proves the durable record
// lands FIRST: with the main SQLite write lock held by another
// connection, MarkRunOutcomeOnline still persists the verdict file
// before its UPDATE can proceed — and once the lock releases the normal
// DB write applies on top.
func TestOnlineVerdictRecordedWhileWriteLockHeld(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)
	seedRunningVerdictRun(t, ctx, st, "th-lock", "run-lock")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatal(err)
	}
	defer rawDB.Close()
	rawDB.SetMaxOpenConns(1)
	if _, err := rawDB.Exec("PRAGMA busy_timeout=30000"); err != nil {
		t.Fatal(err)
	}
	if _, err := rawDB.Exec("BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}

	type markResult struct {
		applied bool
		err     error
	}
	done := make(chan markResult, 1)
	go func() {
		applied, err := st.MarkRunOutcomeOnline(ctx, "run-lock", "ambiguous")
		done <- markResult{applied, err}
	}()

	// The verdict file must appear while the DB write is still parked
	// on the held lock — durable persistence independent of SQLite.
	// PendingOnlineVerdicts reads only the side log (the store's single
	// SQLite connection is busy-waiting on the lock, so no DB check can
	// run here anyway).
	waitForVerdictFile(t, dbPath, "run-lock")
	if got := pendingVerdicts(t, st); len(got) != 1 || got[0].RunID != "run-lock" {
		t.Fatalf("pending verdicts while lock held = %+v, want run-lock", got)
	}

	if _, err := rawDB.Exec("ROLLBACK"); err != nil {
		t.Fatalf("release store lock: %v", err)
	}
	select {
	case res := <-done:
		if res.err != nil || !res.applied {
			t.Fatalf("verdict after lock release = %v err=%v, want applied", res.applied, res.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("MarkRunOutcomeOnline did not finish after lock release")
	}
	assertOnlineVerdict(t, st, "run-lock")

	// The record stays until recovery verifies the committed protection.
	if !verdictFileExists(dbPath, "run-lock") {
		t.Fatal("verdict record vanished before recovery verified it")
	}
	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	assertNoPendingVerdicts(t, st)
}

// TestOnlineVerdictRecoveryIdempotent runs startup recovery twice over
// the same durable record: the first merges and cleans it, the second
// must be a clean no-op — never re-freeze, never error, never resurrect.
func TestOnlineVerdictRecoveryIdempotent(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)
	seedRunningVerdictRun(t, ctx, st, "th-idem", "run-idem")

	// Durable record only — the SQLite verdict write never landed.
	if err := st.recordOnlineVerdict("run-idem"); err != nil {
		t.Fatal(err)
	}

	rec1, err := st.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("first RecoverOnStartup: %v", err)
	}
	if rec1.MergedOnlineVerdicts != 1 {
		t.Fatalf("first merge count = %d, want 1", rec1.MergedOnlineVerdicts)
	}
	assertOnlineVerdict(t, st, "run-idem")
	th1, _ := st.GetThread(ctx, "th-idem")
	if th1.Status != "outcome_unknown" {
		t.Fatalf("thread after first recovery = %s", th1.Status)
	}
	assertNoPendingVerdicts(t, st)

	rec2, err := st.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("second RecoverOnStartup: %v", err)
	}
	if rec2.MergedOnlineVerdicts != 0 {
		t.Fatalf("second merge count = %d, want 0", rec2.MergedOnlineVerdicts)
	}
	run, _ := st.GetRun(ctx, "run-idem")
	if run.Status != "outcome_unknown" {
		t.Fatalf("run after second recovery = %s, want outcome_unknown", run.Status)
	}
	assertOnlineVerdict(t, st, "run-idem")
	th2, _ := st.GetThread(ctx, "th-idem")
	if th2.Status != "outcome_unknown" {
		t.Fatalf("thread after second recovery = %s, want outcome_unknown", th2.Status)
	}
	if verdictFileExists(dbPath, "run-idem") {
		t.Fatal("verdict record reappeared")
	}

	// Simulate a cleanup interrupted after the merge commit: the record
	// file outlives the recovery that protected the run. The next pass
	// must verify the committed protection and delete it without
	// re-classifying anything.
	if err := st.recordOnlineVerdict("run-idem"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("third RecoverOnStartup: %v", err)
	}
	assertNoPendingVerdicts(t, st)
	run, _ = st.GetRun(ctx, "run-idem")
	if run.Status != "outcome_unknown" {
		t.Fatalf("run after interrupted-cleanup recovery = %s, want outcome_unknown", run.Status)
	}
	assertOnlineVerdict(t, st, "run-idem")
	th3, _ := st.GetThread(ctx, "th-idem")
	if th3.Status != "outcome_unknown" {
		t.Fatalf("thread after interrupted-cleanup recovery = %s, want outcome_unknown", th3.Status)
	}
}

// TestOnlineVerdictCleanupFailureNotSilent covers an interrupted
// cleanup: the merge commits but deleting the record fails. Recovery
// must report the failure (not silently pass), keep the record, and a
// later recovery must finish the cleanup idempotently.
func TestOnlineVerdictCleanupFailureNotSilent(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)
	seedRunningVerdictRun(t, ctx, st, "th-clean", "run-clean")
	if err := st.recordOnlineVerdict("run-clean"); err != nil {
		t.Fatal(err)
	}

	// Read+execute allowed, delete denied: cleanup's os.Remove fails.
	vdir := verdictDirOf(dbPath)
	if err := os.Chmod(vdir, 0o500); err != nil {
		t.Fatal(err)
	}
	_, err := st.RecoverOnStartup(ctx)
	if err == nil {
		t.Fatal("RecoverOnStartup with failing cleanup returned nil error")
	}
	// The merge itself committed before cleanup ran.
	assertOnlineVerdict(t, st, "run-clean")
	run, _ := st.GetRun(ctx, "run-clean")
	if run.Status != "outcome_unknown" {
		t.Fatalf("run after committed recovery = %s, want outcome_unknown", run.Status)
	}
	if !verdictFileExists(dbPath, "run-clean") {
		t.Fatal("record deleted despite cleanup failure")
	}

	if err := os.Chmod(vdir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("second RecoverOnStartup: %v", err)
	}
	assertNoPendingVerdicts(t, st)
	if verdictFileExists(dbPath, "run-clean") {
		t.Fatal("record left after successful cleanup")
	}
}

// TestOnlineVerdictPureDisconnectControl is the disconnect control: a
// run interrupted with NO durable verdict must keep the plain
// startup/node attribution and auto-resume exactly as before — the side
// log must not perturb non-anomaly recovery, and it is never even
// created.
func TestOnlineVerdictPureDisconnectControl(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)
	createBatchTestThread(t, ctx, st, "th-ctl")
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-ctl", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK-CTL",
	}); err != nil {
		t.Fatal(err)
	}
	g, tasks := dagTestGraph("g-ctl", "th-ctl",
		DagTask{ID: "t1", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "write", Deps: "[]", Status: "running", RunID: "run-ctl"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-ctl", ThreadID: "th-ctl", AgentID: "executor",
		Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}

	rec, err := st.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	if rec.MergedOnlineVerdicts != 0 {
		t.Fatalf("MergedOnlineVerdicts = %d, want 0", rec.MergedOnlineVerdicts)
	}
	run, _ := st.GetRun(ctx, "run-ctl")
	if run.Status != "outcome_unknown" {
		t.Fatalf("run-ctl = %s, want outcome_unknown", run.Status)
	}
	if got := outcomeCauseOf(t, st, "run-ctl"); got != "startup" {
		t.Fatalf("run-ctl outcome_cause = %q, want startup", got)
	}
	th, _ := st.GetThread(ctx, "th-ctl")
	if th.Status != "outcome_unknown" {
		t.Fatalf("th-ctl = %s, want outcome_unknown", th.Status)
	}
	idn, err := st.FreezeIdentity(ctx, "th-ctl")
	if err != nil {
		t.Fatal(err)
	}
	if idn.Cause != "startup" {
		t.Fatalf("freeze cause = %q, want startup", idn.Cause)
	}
	// Pure startup interruption still auto-resumes.
	if _, err := autoResumeOutcome(t, ctx, st, "th-ctl", "note", "executor", "notice", false); err != nil {
		t.Fatalf("control auto resume = %v, want success", err)
	}
	// No verdict record was ever created for this store.
	assertNoPendingVerdicts(t, st)
	if _, err := os.Stat(verdictDirOf(dbPath)); !os.IsNotExist(err) {
		t.Fatalf("verdict dir exists without any verdict: %v", err)
	}
}

// TestOnlineVerdictCorruptRecordFailsRecovery proves a damaged record is
// never silently passed: recovery fails loudly, the file is quarantined
// aside, and the next recovery proceeds cleanly.
func TestOnlineVerdictCorruptRecordFailsRecovery(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)
	vdir := verdictDirOf(dbPath)
	if err := os.MkdirAll(vdir, 0o700); err != nil {
		t.Fatal(err)
	}

	// Garbage bytes.
	bad := filepath.Join(vdir, "garbage.json")
	if err := os.WriteFile(bad, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := st.RecoverOnStartup(ctx); err == nil {
		t.Fatal("RecoverOnStartup over corrupt record returned nil error")
	}
	if _, err := os.Stat(bad); !os.IsNotExist(err) {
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

	// A well-formed record whose run id does not match its file name is
	// equally corrupt.
	mis := filepath.Join(vdir, "run-other.json")
	if err := os.WriteFile(mis, []byte(`{"v":1,"run_id":"run-real","recorded_at":1}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := st.RecoverOnStartup(ctx); err == nil {
		t.Fatal("RecoverOnStartup over mismatched record returned nil error")
	}

	// With both bad records quarantined, recovery succeeds.
	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup after quarantine: %v", err)
	}
}

// TestOnlineVerdictResolvedRunRecordCleaned proves human/system
// boundaries win: a durable verdict for a run that is already resolved
// (or never existed) must not resurrect it — recovery leaves the row
// untouched and deletes the obsolete record.
func TestOnlineVerdictResolvedRunRecordCleaned(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)

	// Resolved run: human already confirmed the outcome.
	createBatchTestThread(t, ctx, st, "th-res")
	if err := st.CreateRun(ctx, Run{
		ID: "run-res", ThreadID: "th-res", AgentID: "executor",
		Status: "confirmed_done", StartedAt: 1, EndedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	// Missing run: the row was rolled back / deleted before recovery.
	for _, runID := range []string{"run-res", "run-ghost"} {
		if err := st.recordOnlineVerdict(runID); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	run, _ := st.GetRun(ctx, "run-res")
	if run.Status != "confirmed_done" {
		t.Fatalf("resolved run resurrected to %s", run.Status)
	}
	if cause := outcomeCauseOf(t, st, "run-res"); cause != "" {
		t.Fatalf("resolved run outcome_cause = %q, want untouched", cause)
	}
	th, _ := st.GetThread(ctx, "th-res")
	if th.Status == "outcome_unknown" {
		t.Fatal("resolved run froze its thread")
	}
	assertNoPendingVerdicts(t, st)
	for _, runID := range []string{"run-res", "run-ghost"} {
		if verdictFileExists(dbPath, runID) {
			t.Fatalf("obsolete record for %s not cleaned", runID)
		}
	}
}

// TestOnlineVerdictRecordOmitsResponseBody proves the side log carries
// only the judgment fields: the worker's response text stays out of the
// durable record even though MarkRunOutcomeOnline receives it.
func TestOnlineVerdictRecordOmitsResponseBody(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)
	seedRunningVerdictRun(t, ctx, st, "th-body", "run-body")

	const secret = "RESPONSE-BODY-SECRET-9f8e7d6c"
	if _, err := st.MarkRunOutcomeOnline(ctx, "run-body", secret); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(verdictRecordPath(t, dbPath, "run-body"))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), secret) {
		t.Fatalf("verdict record leaks response body: %s", raw)
	}
	if !strings.Contains(string(raw), "run-body") {
		t.Fatalf("verdict record missing run id: %s", raw)
	}
}

// TestApplyOnlineVerdictsLiveMerge exercises the live-process recover
// interface: pending records merge onto still-running rows without any
// restart, committed protections are cleaned, and repeats are no-ops.
func TestApplyOnlineVerdictsLiveMerge(t *testing.T) {
	ctx := context.Background()
	st, dbPath := openVerdictStore(t)
	seedRunningVerdictRun(t, ctx, st, "th-live", "run-live")
	if err := st.recordOnlineVerdict("run-live"); err != nil {
		t.Fatal(err)
	}

	merged, err := st.ApplyOnlineVerdicts(ctx)
	if err != nil {
		t.Fatalf("ApplyOnlineVerdicts: %v", err)
	}
	if merged != 1 {
		t.Fatalf("merged = %d, want 1", merged)
	}
	// The outcome triple is stamped; the run is NOT reclassified —
	// status flips remain startup recovery's job.
	assertOnlineVerdict(t, st, "run-live")
	if r, _ := st.GetRun(ctx, "run-live"); r.Status != "running" {
		t.Fatalf("live merge changed run status to %s", r.Status)
	}
	assertNoPendingVerdicts(t, st)
	if verdictFileExists(dbPath, "run-live") {
		t.Fatal("record left after live merge cleanup")
	}

	merged, err = st.ApplyOnlineVerdicts(ctx)
	if err != nil || merged != 0 {
		t.Fatalf("repeat ApplyOnlineVerdicts = %d err=%v, want (0, nil)", merged, err)
	}
}

// TestOnlineVerdictFileName covers record-name isolation: safe ids stay
// readable, hostile-but-encodable ids fall back to base64url (never a
// path separator), and unusable ids are rejected before any file is
// touched.
func TestOnlineVerdictFileName(t *testing.T) {
	for _, id := range []string{"run-1-2", "a.b_c-d", strings.Repeat("x", 200)} {
		name, err := onlineVerdictFileName(id)
		if err != nil {
			t.Fatalf("safe id %q rejected: %v", id, err)
		}
		if name != id+".json" {
			t.Fatalf("safe id %q produced unexpected name %q", id, name)
		}
	}
	for _, id := range []string{"a/b", "a\\b", "id with spaces", "id\x00nul"} {
		name, err := onlineVerdictFileName(id)
		if err != nil {
			t.Fatalf("encodable id %q rejected: %v", id, err)
		}
		if strings.ContainsAny(name, `/\\`) || !strings.HasSuffix(name, ".json") {
			t.Fatalf("unsafe id %q produced unsafe file name %q", id, name)
		}
		if strings.HasPrefix(name, ".") {
			t.Fatalf("unsafe id %q produced hidden file name %q", id, name)
		}
	}
	for _, id := range []string{"", ".", "..", ".hidden", strings.Repeat("x", 201)} {
		if _, err := onlineVerdictFileName(id); err == nil {
			t.Fatalf("unusable id %q produced a file name", id)
		}
	}
}
