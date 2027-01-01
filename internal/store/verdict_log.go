package store

// verdict_log.go — durable online-anomaly verdict records that live
// OUTSIDE the main SQLite database.
//
// MarkRunOutcomeOnline's runs.outcome_cause='online' write needs the
// SQLite write lock: a held write transaction, a backed-up WAL, or a
// daemon dying between the worker's verdict response and the UPDATE
// commit can lose the verdict — and startup recovery would then
// mis-classify the interruption as 'startup'/'node' and auto-resume a
// possibly-executed turn.
//
// To close that window every verdict is first persisted to a per-run
// atomic file under <dbPath>.online-verdicts/, a sibling directory that
// shares the database's filesystem but never touches its write lock.
// Each record is one small JSON document keyed by run id and carries
// ONLY the judgment fields (run id + receive time) — never the worker's
// response body. Records are written temp-file + fsync + rename, so a
// crash can only ever leave a whole record or none.
//
// Lifecycle:
//   - record:   MarkRunOutcomeOnline (and the raw recordOnlineVerdict
//     helper) appends/overwrites <runID>.json before attempting the
//     SQLite write, so the verdict is durable even while the main write
//     lock is occupied.
//   - recover:  RecoverOnStartup reads and validates every record and
//     merges the trusted ones into runs.outcome_cause INSIDE its
//     recovery transaction BEFORE the interrupted/startup attribution
//     sweeps — an online anomaly can therefore never be flattened into
//     auto-resumable 'node'/'startup' proof. ApplyOnlineVerdicts is the
//     same merge+cleanup exposed for the live process.
//   - cleanup:  a record file is deleted only after the merge commit is
//     durable AND the run row verifiably carries the protection (or the
//     run reached a resolved status the verdict may never rewrite).
//     Corrupt records are quarantined and reported as errors — never
//     silently passed — and a record whose protection did not commit
//     keeps its file and fails the call.
//
// Human/system boundaries are respected by construction: the merge only
// touches runs still in an in-flight/unresolved status, resolved runs
// ('done', 'failed', 'cancelled', 'confirmed_done', 'auto_resumed',
// 'retried', ...) refuse the verdict exactly like MarkRunOutcomeOnline,
// and every downstream freeze/resume audit keeps its existing
// reset_seq/cancel_seq/thread-status guards.

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// onlineVerdictDirSuffix names the per-store verdict directory next to
// the database file: <dbPath>.online-verdicts/.
const onlineVerdictDirSuffix = ".online-verdicts"

// onlineVerdictSchemaVersion is the record format version; unknown
// versions are treated as corrupt.
const onlineVerdictSchemaVersion = 1

// onlineVerdictRecord is the on-disk verdict document. It deliberately
// stores no error text: the worker's response body stays in the
// database's error_msg (when the finalize commits) and is never copied
// into the side log.
type onlineVerdictRecord struct {
	V          int    `json:"v"`
	RunID      string `json:"run_id"`
	RecordedAt int64  `json:"recorded_at"`
}

// OnlineOutcomeVerdict is the scheduler-facing view of one durable
// verdict record: which run it protects and when the anomaly was
// received. The worker's response body is intentionally absent.
type OnlineOutcomeVerdict struct {
	RunID      string
	RecordedAt int64
}

// pendingOnlineVerdict pairs a validated record with its file path and
// exact bytes so cleanup can detect a record rewritten while recovery
// was in flight.
type pendingOnlineVerdict struct {
	rec  onlineVerdictRecord
	path string
	raw  string
}

var onlineVerdictTmpSeq atomic.Uint64

// verdictLockStripes is the number of per-run stripes serializing
// durable verdict record writes against auto-resume admission. Runs
// mapping to the same stripe merely serialize briefly — the critical
// sections are pure file I/O, never a SQLite wait — so a collision
// costs a little latency, never correctness or head-of-line blocking.
const verdictLockStripes = 64

// verdictStripeIndex maps a run id to its verdict lock stripe. FNV-1a
// keeps the mapping cheap and stable; run ids are server-generated so
// no adversarial distribution concerns apply.
func verdictStripeIndex(runID string) int {
	var h uint32 = 2166136261
	for i := 0; i < len(runID); i++ {
		h ^= uint32(runID[i])
		h *= 16777619
	}
	return int(h % verdictLockStripes)
}

// lockOnlineVerdictStripes acquires the verdict stripes of every run
// in runIDs in ascending index order and returns the release func.
// The caller must hold the result until its guarded transition commits
// or rolls back: that is what collapses "record visible at check time"
// and "record committed before the transition" into the only two
// outcomes a racing verdict can have for those runs. Stripe collisions
// between DIFFERENT runs only serialize unrelated work briefly.
func (s *Store) lockOnlineVerdictStripes(runIDs []string) func() {
	if s.verdictDir == "" {
		return func() {}
	}
	seen := make(map[int]struct{}, len(runIDs))
	idx := make([]int, 0, len(runIDs))
	for _, id := range runIDs {
		i := verdictStripeIndex(id)
		if _, ok := seen[i]; ok {
			continue
		}
		seen[i] = struct{}{}
		idx = append(idx, i)
	}
	sort.Ints(idx)
	for _, i := range idx {
		s.verdictLocks[i].Lock()
	}
	return func() {
		for i := len(idx) - 1; i >= 0; i-- {
			s.verdictLocks[idx[i]].Unlock()
		}
	}
}

// lockAllOnlineVerdictStripes serializes a whole side-log scan against
// every verdict record write. readOnlineVerdictRecords uses it so a
// recordOnlineVerdict rename landing mid-scan can never hand
// quarantineOnlineVerdict a fresh VALID payload to move aside as
// "corrupt". The scan is pure file I/O — it never waits on SQLite —
// so holding every stripe here cannot re-create the head-of-line
// blocking the per-run isolation removed.
func (s *Store) lockAllOnlineVerdictStripes() func() {
	for i := range s.verdictLocks {
		s.verdictLocks[i].Lock()
	}
	return func() {
		for i := len(s.verdictLocks) - 1; i >= 0; i-- {
			s.verdictLocks[i].Unlock()
		}
	}
}

// onlineVerdictFileName maps a run id to its record file name. Safe ids
// (the production format run-<unixnano>-<seq>) are used verbatim;
// anything else falls back to base64url so the name can never escape
// the verdict directory. The record's run_id is re-validated against
// the file name on read, so a mismatched file is corrupt, not a
// different run's verdict.
func onlineVerdictFileName(runID string) (string, error) {
	if runID == "" || len(runID) > 200 || runID == "." || runID == ".." ||
		strings.HasPrefix(runID, ".") {
		return "", fmt.Errorf("run id %q is not usable as a verdict record name", runID)
	}
	safe := true
	for i := 0; i < len(runID); i++ {
		c := runID[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' ||
			c == '.' || c == '_' || c == '-') {
			safe = false
			break
		}
	}
	if safe {
		return runID + ".json", nil
	}
	return base64.RawURLEncoding.EncodeToString([]byte(runID)) + ".json", nil
}

// onlineVerdictMergeStatus reports whether a run status still admits the
// durable verdict — the recovery-merge counterpart of the live
// MarkRunOutcomeOnline guard plus 'interrupted': a run a previous
// recovery already flipped still carries a possibly-received anomaly
// that must not lose its 'online' classification. Terminal and
// human/system-resolved statuses are absent on purpose.
func onlineVerdictMergeStatus(status string) bool {
	switch status {
	case "queued", "running", "waiting_approval", "outcome_unknown", "interrupted":
		return true
	}
	return false
}

// recordOnlineVerdict atomically persists the online-anomaly verdict
// for runID, independent of the SQLite write lock. It is idempotent:
// repeating it for the same run rewrites the same per-run file. The
// record carries no response body. A ":memory:" store has no durable
// side channel and is a no-op — its only persistence is the database
// itself.
func (s *Store) recordOnlineVerdict(runID string) error {
	if s.verdictDir == "" {
		return nil
	}
	// The rename below is the durable commit point. Holding only THIS
	// run's stripe across it lets AutoResumeUnknownOutcome's admission
	// scan treat "record visible" and "record committed" as one
	// linearization for this run: a verdict either verifiably exists
	// before the resume's side-log check (resume refuses) or lands only
	// after the auto_resumed commit (the run is resolved and the verdict
	// legitimately loses the race). Verdicts for unrelated runs — and
	// an auto-resume parked on the SQLite connection or write lock —
	// are never blocked by this write.
	stripe := &s.verdictLocks[verdictStripeIndex(runID)]
	stripe.Lock()
	defer stripe.Unlock()
	name, err := onlineVerdictFileName(runID)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(s.verdictDir, 0o700); err != nil {
		return fmt.Errorf("create online verdict dir: %w", err)
	}
	_ = os.Chmod(s.verdictDir, 0o700)
	payload, err := json.Marshal(onlineVerdictRecord{
		V:          onlineVerdictSchemaVersion,
		RunID:      runID,
		RecordedAt: time.Now().Unix(),
	})
	if err != nil {
		return err
	}
	final := filepath.Join(s.verdictDir, name)
	tmp := filepath.Join(s.verdictDir,
		"."+name+".tmp-"+strconv.FormatInt(time.Now().UnixNano(), 10)+
			"-"+strconv.FormatUint(onlineVerdictTmpSeq.Add(1), 10))
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("create online verdict tmp file: %w", err)
	}
	if _, err := f.Write(payload); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("write online verdict: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("sync online verdict: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("close online verdict: %w", err)
	}
	if err := os.Rename(tmp, final); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("commit online verdict: %w", err)
	}
	syncDirBestEffort(s.verdictDir)
	return nil
}

// syncDirBestEffort fsyncs a directory so a just-renamed record survives
// a crash; filesystems that refuse directory syncs still get the atomic
// rename, so failures are ignored.
func syncDirBestEffort(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}

// readOnlineVerdictRecords loads and validates every committed verdict
// record. A record that fails validation is corrupt: it is renamed aside
// to <name>.corrupt-<ts> (preserved for forensics, matching the
// failed-database convention) and the call fails — a damaged verdict log
// must never be silently passed over.
func (s *Store) readOnlineVerdictRecords() ([]pendingOnlineVerdict, error) {
	if s.verdictDir == "" {
		return nil, nil
	}
	// Hold every stripe for the scan: a recordOnlineVerdict rename
	// landing between ReadDir and quarantineOnlineVerdict could
	// otherwise move a fresh VALID payload aside as "corrupt". The
	// scan is pure file I/O and never waits on SQLite, so this
	// all-stripe hold is bounded and cannot starve verdict writers the
	// way a lock held across a database wait would.
	unlock := s.lockAllOnlineVerdictStripes()
	defer unlock()
	entries, err := os.ReadDir(s.verdictDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("list online verdicts: %w", err)
	}
	var out []pendingOnlineVerdict
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".json") {
			continue
		}
		path := filepath.Join(s.verdictDir, name)
		raw, err := os.ReadFile(path)
		if err != nil {
			s.quarantineOnlineVerdict(path)
			return nil, fmt.Errorf("read online verdict %s: %w", name, err)
		}
		rec, err := parseOnlineVerdictRecord(raw, name)
		if err != nil {
			s.quarantineOnlineVerdict(path)
			return nil, err
		}
		out = append(out, pendingOnlineVerdict{rec: rec, path: path, raw: string(raw)})
	}
	return out, nil
}

// parseOnlineVerdictRecord decodes one record file and binds it to its
// file name: the embedded run id must re-encode to exactly this name, so
// a record can never claim a run it was not isolated under.
func parseOnlineVerdictRecord(raw []byte, fileName string) (onlineVerdictRecord, error) {
	var rec onlineVerdictRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		return rec, fmt.Errorf("corrupt online verdict record %s: %w", fileName, err)
	}
	if rec.V != onlineVerdictSchemaVersion || rec.RunID == "" {
		return rec, fmt.Errorf("corrupt online verdict record %s: unsupported content", fileName)
	}
	want, err := onlineVerdictFileName(rec.RunID)
	if err != nil || want != fileName {
		return rec, fmt.Errorf("corrupt online verdict record %s: run id does not match file name", fileName)
	}
	return rec, nil
}

// quarantineOnlineVerdict moves a corrupt record aside. Best effort: the
// caller already reports the corruption, and a failed rename just means
// the file is retried (and re-reported) next pass.
func (s *Store) quarantineOnlineVerdict(path string) {
	ts := time.Now().UTC().Format("20060102-150405")
	dst := fmt.Sprintf("%s.corrupt-%s-%d", path, ts, time.Now().UnixNano())
	_ = os.Rename(path, dst)
}

// stampOnlineOutcomeTx writes the 'online' outcome triple onto one run
// still in an admittable status — the shared guarded write behind both
// the durable-record merge and the quarantine-evidence audit. Returns
// whether the run row was updated.
func stampOnlineOutcomeTx(ctx context.Context, tx sqlTx, runID string) (bool, error) {
	res, err := tx.ExecContext(ctx, `
		UPDATE runs
		SET outcome_cause = ?, outcome_node = '', outcome_lost_conn = ''
		WHERE id = ?
		  AND status IN ('queued', 'running', 'waiting_approval', 'outcome_unknown', 'interrupted')
	`, OutcomeCauseOnline, runID)
	if err != nil {
		return false, err
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// mergeOnlineVerdictsTx writes the 'online' outcome triple onto every
// run a pending verdict still admits, inside tx. It runs BEFORE the
// interrupted/startup attribution sweeps so the verdict is already on
// the row when those classify the interruption — the online upgrade,
// the claimed-wake audit and the orphan audit then all see 'online'
// instead of flattening it to 'startup'/'node'. Returns the number of
// run rows the merge updated (informational; the per-statement guard
// makes repeats idempotent).
func mergeOnlineVerdictsTx(ctx context.Context, tx sqlTx, records []pendingOnlineVerdict) (int, error) {
	merged := 0
	for _, p := range records {
		ok, err := stampOnlineOutcomeTx(ctx, tx, p.rec.RunID)
		if err != nil {
			return merged, err
		}
		if ok {
			merged++
		}
	}
	return merged, nil
}

// quarantinedVerdictRunIDs returns the subset of runIDs carrying
// durable quarantine evidence: a "<name>.corrupt-<ts>-<ns>" remnant of
// the run's canonical verdict record file, named exactly as
// quarantineOnlineVerdict leaves it. Only file NAMES are consulted —
// the corrupt payload is never read or trusted — so the evidence binds
// a run id with the same precision runsHavePendingOnlineVerdict
// applies, but per run so startup recovery can protect each one.
// Runs whose id cannot name a record file simply have no evidence.
func (s *Store) quarantinedVerdictRunIDs(runIDs []string) (map[string]bool, error) {
	matched := make(map[string]bool)
	if s.verdictDir == "" || len(runIDs) == 0 {
		return matched, nil
	}
	entries, err := os.ReadDir(s.verdictDir)
	if err != nil {
		if os.IsNotExist(err) {
			return matched, nil
		}
		return nil, fmt.Errorf("list online verdicts: %w", err)
	}
	for _, id := range runIDs {
		name, err := onlineVerdictFileName(id)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if isQuarantinedVerdictFile(e.Name(), name) {
				matched[id] = true
				break
			}
		}
	}
	return matched, nil
}

// mergeQuarantinedVerdictsTx stamps the 'online' outcome triple onto
// every STARTED, still-pending run whose canonical verdict record has
// a quarantined .corrupt-* remnant. An earlier recovery pass already
// moved the damaged record aside for forensics, so
// readOnlineVerdictRecords no longer sees it — but the remnant's file
// name is still durable proof an online-anomaly verdict existed for
// that run, and its corrupt payload is never read or trusted. Without
// this audit a serial turn still 'running' — or already flipped to
// 'interrupted' by a previous pass — keeps only startup/node
// attribution and could auto-resume possibly-executed work; stamping
// 'online' BEFORE the interrupted sweep lets the same upgrade and
// freeze audits that handle merged records park the turn on the human
// path instead. 'started_at > 0' keeps never-dispatched rows out (they
// cannot carry a received anomaly) and the status guard keeps resolved
// terminals untouched — a human or system resolution always wins.
// Returns the number of run rows newly stamped.
func (s *Store) mergeQuarantinedVerdictsTx(ctx context.Context, tx sqlTx) (int, error) {
	if s.verdictDir == "" {
		return 0, nil
	}
	rows, err := tx.QueryContext(ctx, `
		SELECT id FROM runs
		WHERE started_at > 0
		  AND status IN ('queued', 'running', 'waiting_approval', 'outcome_unknown', 'interrupted')
		  AND outcome_cause != 'online'
	`)
	if err != nil {
		return 0, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return 0, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return 0, err
	}
	_ = rows.Close()
	matched, err := s.quarantinedVerdictRunIDs(ids)
	if err != nil {
		return 0, err
	}
	stamped := 0
	for id := range matched {
		ok, err := stampOnlineOutcomeTx(ctx, tx, id)
		if err != nil {
			return stamped, err
		}
		if ok {
			stamped++
		}
	}
	return stamped, nil
}

// cleanupOnlineVerdicts deletes each record whose protection is
// verifiably committed in the main database. A record is removed only
// when the run row carries outcome_cause='online' (the merge or the
// original MarkRunOutcomeOnline write committed) or the run sits in a
// status the verdict may never rewrite (resolved/missing — the human or
// system boundary wins and the record is obsolete). Anything else —
// still in an admittable status without the 'online' cause — means the
// protection did NOT commit: the file stays and the call fails loudly.
// A file rewritten while recovery ran (bytes differ from the merged
// snapshot) is left for the next pass.
func (s *Store) cleanupOnlineVerdicts(ctx context.Context, records []pendingOnlineVerdict) error {
	for _, p := range records {
		raw, err := os.ReadFile(p.path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return fmt.Errorf("re-read online verdict %s: %w", p.path, err)
		}
		if string(raw) != p.raw {
			continue
		}
		var status, cause string
		err = s.db.QueryRowContext(ctx,
			`SELECT status, COALESCE(outcome_cause, '') FROM runs WHERE id = ?`,
			p.rec.RunID).Scan(&status, &cause)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("verify online verdict for run %s: %w", p.rec.RunID, err)
		}
		if cause != OutcomeCauseOnline && onlineVerdictMergeStatus(status) {
			return fmt.Errorf("online verdict for run %s has no committed protection; keeping record", p.rec.RunID)
		}
		if err := os.Remove(p.path); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove online verdict %s: %w", p.path, err)
		}
	}
	return nil
}

// outcomeUnknownRunIDs lists every run an auto-resume transition would
// flip: all 'outcome_unknown' runs on the thread, read inside the
// caller's transaction so the set matches the guarded UPDATE's
// snapshot exactly.
func outcomeUnknownRunIDs(ctx context.Context, tx sqlTx, threadID string) ([]string, error) {
	rows, err := tx.QueryContext(ctx,
		`SELECT id FROM runs WHERE thread_id = ? AND status = 'outcome_unknown'`, threadID)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			_ = rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, err
	}
	_ = rows.Close()
	return ids, nil
}

// runsHavePendingOnlineVerdict reports whether any run in runIDs still
// has durable verdict evidence on disk. Existence is the test, not
// validity: a live record proves a verdict was recorded whose SQLite
// attribution may never have committed, and a QUARANTINED corrupt
// record (<name>.corrupt-<ts>-<ns>) proves the same — recovery moved it
// aside for forensics, but the anomaly's protection must keep failing
// closed for exactly its run until a human resolves it, across any
// number of restarts. Only the exact per-run file names count, so
// records belonging to other runs never block this resume. The caller
// must hold every listed run's verdict stripe across both this check
// and the guarded commit.
func (s *Store) runsHavePendingOnlineVerdict(runIDs []string) (bool, error) {
	if s.verdictDir == "" || len(runIDs) == 0 {
		return false, nil
	}
	names := make([]string, 0, len(runIDs))
	for _, id := range runIDs {
		name, err := onlineVerdictFileName(id)
		if err != nil {
			// An id that can never name a record file cannot have evidence.
			continue
		}
		names = append(names, name)
	}
	if len(names) == 0 {
		return false, nil
	}
	entries, err := os.ReadDir(s.verdictDir)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, fmt.Errorf("list online verdicts: %w", err)
	}
	for _, name := range names {
		for _, e := range entries {
			if e.Name() == name || isQuarantinedVerdictFile(e.Name(), name) {
				return true, nil
			}
		}
	}
	return false, nil
}

// isQuarantinedVerdictFile reports whether entry is the quarantine
// remnant of record file name — "<name>.corrupt-<yyyymmdd-hhmmss>-
// <unixnano>" exactly as quarantineOnlineVerdict names it. The strict
// suffix keeps a DIFFERENT run's record whose own file name merely
// shares the prefix (a run id may itself contain ".corrupt-") from
// counting as this run's evidence.
func isQuarantinedVerdictFile(entry, name string) bool {
	rest, ok := strings.CutPrefix(entry, name+".corrupt-")
	if !ok {
		return false
	}
	i := strings.LastIndexByte(rest, '-')
	if i <= 0 || i == len(rest)-1 {
		return false
	}
	ts, ns := rest[:i], rest[i+1:]
	if len(ts) != len("20060102-150405") || ts[8] != '-' {
		return false
	}
	for j := 0; j < len(ts); j++ {
		if j != 8 && (ts[j] < '0' || ts[j] > '9') {
			return false
		}
	}
	for j := 0; j < len(ns); j++ {
		if ns[j] < '0' || ns[j] > '9' {
			return false
		}
	}
	return true
}

// PendingOnlineVerdicts lists the durable verdict records still waiting
// for their protection to be merged/verified — the scheduler-facing
// inspection interface. Corrupt records are quarantined and reported via
// the returned error, never silently skipped.
func (s *Store) PendingOnlineVerdicts() ([]OnlineOutcomeVerdict, error) {
	records, err := s.readOnlineVerdictRecords()
	if err != nil {
		return nil, err
	}
	out := make([]OnlineOutcomeVerdict, 0, len(records))
	for _, p := range records {
		out = append(out, OnlineOutcomeVerdict{RunID: p.rec.RunID, RecordedAt: p.rec.RecordedAt})
	}
	return out, nil
}

// ApplyOnlineVerdicts merges every pending durable verdict into the runs
// table — the same guarded write RecoverOnStartup performs before its
// interrupted/startup attribution — commits it, then deletes each record
// whose protection verifiably committed. It is the live-process retry
// for verdicts whose SQLite write failed or never ran; callers may run
// it periodically or after a store error. Returns the number of run rows
// updated. A corrupt record or protection that did not commit fails the
// call loudly — records are never silently dropped. Note the merge only
// stamps the outcome triple: run/thread classification (outcome_unknown,
// freeze markers, wake audits) remains RecoverOnStartup's job.
func (s *Store) ApplyOnlineVerdicts(ctx context.Context) (int, error) {
	records, err := s.readOnlineVerdictRecords()
	if err != nil {
		return 0, err
	}
	if len(records) == 0 {
		return 0, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	merged, err := mergeOnlineVerdictsTx(ctx, tx, records)
	if err != nil {
		_ = tx.Rollback()
		return merged, err
	}
	if err := tx.Commit(); err != nil {
		return merged, err
	}
	if err := s.cleanupOnlineVerdicts(ctx, records); err != nil {
		return merged, err
	}
	return merged, nil
}
