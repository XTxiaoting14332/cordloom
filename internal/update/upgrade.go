package update

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// upgrade.go — P1-3: persisted upgrade transaction, consistent DB backup,
// post-restart health confirmation, automatic rollback and crash recovery.
//
// The journal is a single JSON record at <root>/upgrade.json, rewritten
// atomically at every transition. It is the source of truth for "an upgrade
// is in flight" across process restarts: whichever version boots next reads
// it and either confirms health, rolls back, or aborts a half-finished
// install. Business writes stay frozen (update draining) until the new
// version commits the record — install success is only "confirmed" after
// the health window elapses without a crash.

// Upgrade states.
const (
	UpgradePrepared      = "prepared"       // backup done; install not finished
	UpgradeInstalled     = "installed"      // launch entry swapped; awaiting target boot
	UpgradeHealthPending = "health_pending" // target booted; inside health window
	UpgradeCommitted     = "committed"      // health window elapsed — success
	UpgradeRolledBack    = "rolled_back"    // target failed; previous version restored
	UpgradeAborted       = "aborted"        // install never completed; nothing changed
)

// UpgradeRecord is the persisted transaction.
type UpgradeRecord struct {
	ID         string `json:"id"`
	From       string `json:"from"`
	To         string `json:"to"`
	State      string `json:"state"`
	BackupPath string `json:"backup_path,omitempty"`
	BackupSHA  string `json:"backup_sha256,omitempty"`
	// PrevBin/PrevVer point at the pre-upgrade binary so rollback can
	// re-link the stable entry without re-downloading anything.
	PrevBin string `json:"prev_bin,omitempty"`
	PrevVer string `json:"prev_ver,omitempty"`
	Created int64  `json:"created_at"`
	Updated int64  `json:"updated_at"`
	// Boots counts target-version boots observed while health was pending;
	// exceeding MaxHealthBoots means the new version cannot stay up.
	Boots      int   `json:"boots"`
	DeadlineAt int64 `json:"deadline_at"` // unix; health window end
}

// Journal persists the active upgrade record under the install root.
type Journal struct {
	Root string
	Now  func() time.Time
}

func (j *Journal) now() time.Time {
	if j.Now != nil {
		return j.Now()
	}
	return time.Now()
}

func (j *Journal) path() string { return filepath.Join(j.Root, "upgrade.json") }

// Load returns the active record, or nil when none exists / it is terminal.
func (j *Journal) Load() (*UpgradeRecord, error) {
	b, err := os.ReadFile(j.path())
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var rec UpgradeRecord
	if err := json.Unmarshal(b, &rec); err != nil {
		return nil, fmt.Errorf("corrupt upgrade journal: %w", err)
	}
	switch rec.State {
	case UpgradeCommitted, UpgradeRolledBack, UpgradeAborted:
		return nil, nil
	}
	return &rec, nil
}

// Save writes the record atomically (tmp + rename).
func (j *Journal) Save(rec *UpgradeRecord) error {
	rec.Updated = j.now().Unix()
	b, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(j.Root, 0o755); err != nil {
		return err
	}
	tmp := j.path() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, j.path())
}

// Begin records a prepared upgrade: consistent DB backup already exists at
// backupPath and the previous binary pointer is known for rollback.
func (j *Journal) Begin(id, from, to, backupPath, backupSHA, prevBin, prevVer string) (*UpgradeRecord, error) {
	rec := &UpgradeRecord{
		ID:         id,
		From:       from,
		To:         to,
		State:      UpgradePrepared,
		BackupPath: backupPath,
		BackupSHA:  backupSHA,
		PrevBin:    prevBin,
		PrevVer:    prevVer,
		Created:    j.now().Unix(),
	}
	return rec, j.Save(rec)
}

// Transition moves the record to a new state.
func (j *Journal) Transition(rec *UpgradeRecord, state string) error {
	rec.State = state
	return j.Save(rec)
}

// Clear removes the journal once the transaction is fully resolved.
func (j *Journal) Clear() error {
	for _, p := range []string{j.path(), j.path() + ".tmp"} {
		if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

// hashFileHex hashes a file for journal bookkeeping.
func hashFileHex(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// BackupDatabasePath returns the conventional backup location for an
// upgrade id under <root>/backups/.
func (j *Journal) BackupDatabasePath(id string) string {
	return filepath.Join(j.Root, "backups", id+".db")
}

// MaxHealthBoots bounds how many times the target version may boot while
// health is pending before the journal declares it failed and rolls back.
// Crashed-then-respawned boots each count; a version that cannot stay up
// for the window trips this long before the deadline.
const MaxHealthBoots = 3

// HealthWindow is how long the new version must stay up before the upgrade
// is committed. Generous enough for migrations + warm-up, short enough that
// a crash loop trips MaxHealthBoots first.
const HealthWindow = 45 * time.Second

// BootOutcome tells the caller what RecoverOnBoot decided.
type BootOutcome int

const (
	// BootClear: no pending upgrade — proceed normally.
	BootClear BootOutcome = iota
	// BootCommit is unused: commit happens via the live holder's deadline
	// timer (Journal.Commit), never at boot — a boot past the deadline
	// implies the holder died uncommitted.
	BootCommit
	// BootHold: inside the health window — keep writes frozen/draining.
	BootHold
	// BootRollback: target failed repeatedly — caller must restore PrevBin.
	BootRollback
	// BootAbort: install never completed — mark aborted, proceed normally.
	BootAbort
)

// RecoverOnBoot is the crash-recovery + health-confirmation entry point,
// called once early in main before serving traffic. currentVersion is the
// running binary's version; inst resolves binary paths for rollback.
//
// Semantics:
//   - no journal / terminal state          → BootClear
//   - prepared/installed but running From  → install never took effect → BootAbort
//   - installed, running To                → enter health_pending → BootHold
//   - health_pending, running To, boots<=N → BootHold (a live holder commits
//     via its own deadline timer; a boot past the deadline means that holder
//     died uncommitted → BootRollback)
//   - health_pending, running From         → someone already reverted → BootAbort
func (j *Journal) RecoverOnBoot(currentVersion string, healthWindow time.Duration, maxBoots int) (BootOutcome, *UpgradeRecord, error) {
	rec, err := j.Load()
	if err != nil || rec == nil {
		return BootClear, nil, err
	}
	if maxBoots <= 0 {
		maxBoots = MaxHealthBoots
	}
	if healthWindow <= 0 {
		healthWindow = HealthWindow
	}
	now := j.now()

	// The previous version is running while a transition was expected:
	// the swap never took effect (or was already reverted). Nothing on disk
	// needs undoing beyond marking the record — the stable entry is whatever
	// it is; if it still points at To the NEXT restart would loop, so only
	// abort when the link actually resolves to From is the caller's check;
	// here we conservatively abort only from 'prepared'.
	if rec.To != currentVersion {
		if rec.State == UpgradePrepared {
			_ = j.Transition(rec, UpgradeAborted)
			return BootAbort, rec, nil
		}
		// installed/health_pending but old binary running: the restart went
		// to the wrong binary or was reverted externally — treat as abort so
		// the pending payload can be retried cleanly.
		_ = j.Transition(rec, UpgradeAborted)
		return BootAbort, rec, nil
	}

	// Target version is running.
	switch rec.State {
	case UpgradeInstalled:
		rec.State = UpgradeHealthPending
		rec.Boots = 1
		rec.DeadlineAt = now.Add(healthWindow).Unix()
		if err := j.Save(rec); err != nil {
			return BootClear, rec, err
		}
		return BootHold, rec, nil
	case UpgradeHealthPending:
		rec.Boots++
		// A boot arriving after the deadline means the previous holder died
		// before its commit timer fired — the target failed to stay healthy
		// for the full window, so roll back rather than trust it. (A live
		// holder commits via its own timer; it never reaches this branch.)
		if rec.Boots > maxBoots || now.Unix() >= rec.DeadlineAt {
			if err := j.Save(rec); err != nil {
				return BootClear, rec, err
			}
			return BootRollback, rec, nil
		}
		if err := j.Save(rec); err != nil {
			return BootClear, rec, err
		}
		return BootHold, rec, nil
	case UpgradePrepared:
		// Target binary is somehow running while the record says install
		// never finished — adopt it into the health flow.
		rec.State = UpgradeHealthPending
		rec.Boots = 1
		rec.DeadlineAt = now.Add(healthWindow).Unix()
		_ = j.Save(rec)
		return BootHold, rec, nil
	}
	return BootClear, rec, nil
}

// Commit finalizes a healthy upgrade and removes the journal.
func (j *Journal) Commit(rec *UpgradeRecord) error {
	if rec != nil {
		rec.State = UpgradeCommitted
		_ = j.Save(rec)
	}
	return j.Clear()
}

// MarkRolledBack records the rollback outcome then clears the journal —
// the suppression record lives in the manager state, not here. A one-shot
// rolled-back.json marker is left under the install root so the next
// Manager boot can write the rollback into the audit log (the process
// performing the rollback exits or restarts before it could record it).
func (j *Journal) MarkRolledBack(rec *UpgradeRecord) error {
	if rec != nil {
		rec.State = UpgradeRolledBack
		_ = j.Save(rec)
		if b, err := json.Marshal(RolledBackMarker{
			To:         rec.To,
			PrevVer:    rec.PrevVer,
			BackupPath: rec.BackupPath,
			BackupSHA:  rec.BackupSHA,
			At:         time.Now().Unix(),
		}); err == nil {
			_ = os.WriteFile(RolledBackMarkerPath(j.Root), b, 0o600)
		}
	}
	return j.Clear()
}

// RolledBackMarker is the one-shot audit and backup-restore hint left by
// MarkRolledBack.
type RolledBackMarker struct {
	To         string `json:"to"`
	PrevVer    string `json:"prev_ver"`
	BackupPath string `json:"backup_path,omitempty"`
	BackupSHA  string `json:"backup_sha256,omitempty"`
	At         int64  `json:"at"`
}

// RolledBackMarkerPath returns the marker location under an install root.
func RolledBackMarkerPath(root string) string {
	return filepath.Join(root, "rolled-back.json")
}

// LoadRolledBackMarker reads the rollback marker without deleting it so
// store startup can still access BackupPath/BackupSHA before Manager boots.
// Returns (nil, nil) when no marker exists.
func LoadRolledBackMarker(root string) (*RolledBackMarker, error) {
	b, err := os.ReadFile(RolledBackMarkerPath(root))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var mk RolledBackMarker
	if err := json.Unmarshal(b, &mk); err != nil {
		return nil, err
	}
	return &mk, nil
}

// RollbackUpgrade restores the launch entry to the journal's previous
// version and suppresses the failed target. It is the supervisor-side
// counterpart of the in-child BootRollback path — used when the target
// crashed too early to run recovery itself.
//
// Failure semantics: the failed version is ALWAYS suppressed first (it is
// bad regardless of link outcome); if RollbackTo fails the journal is
// KEPT so the next supervisor iteration retries — the record is never
// cleared on an unperformed rollback and success is never faked.
func RollbackUpgrade(inst *Installer, rec *UpgradeRecord) error {
	if rec == nil {
		return errors.New("no upgrade record to roll back")
	}
	if supp, err := LoadSuppression(inst.Root); err == nil {
		supp.Suppress(rec.To, time.Now())
		_ = supp.Save()
	}
	j := &Journal{Root: inst.Root}
	if rec.PrevBin == "" || rec.PrevVer == "" {
		// No previous binary to restore — the entry already points
		// wherever it points; just close the transaction.
		return j.MarkRolledBack(rec)
	}
	if err := inst.RollbackTo(rec.PrevBin, rec.PrevVer, ""); err != nil {
		return fmt.Errorf("rollback launch entry: %w", err)
	}
	return j.MarkRolledBack(rec)
}

// Suppression persists versions that already failed an upgrade, so a
// crash-looping release is never retried automatically. Keyed by exact
// version; a NEWER release is unaffected. Root is the install root the
// suppressed.json file lives under.
type Suppression struct {
	Root   string           `json:"-"`
	Failed map[string]int64 `json:"failed,omitempty"`
}

// Path returns the suppression file location under root.
func SuppressionPath(root string) string {
	return filepath.Join(root, "suppressed.json")
}

// LoadSuppression reads the suppression list; missing file = empty.
func LoadSuppression(root string) (*Suppression, error) {
	b, err := os.ReadFile(SuppressionPath(root))
	if errors.Is(err, os.ErrNotExist) {
		return &Suppression{Root: root, Failed: map[string]int64{}}, nil
	}
	if err != nil {
		return nil, err
	}
	var s Suppression
	if err := json.Unmarshal(b, &s); err != nil {
		return nil, fmt.Errorf("corrupt suppression file: %w", err)
	}
	s.Root = root
	if s.Failed == nil {
		s.Failed = map[string]int64{}
	}
	return &s, nil
}

// Save persists the suppression list atomically under s.Root.
func (s *Suppression) Save() error {
	if s.Failed == nil {
		s.Failed = map[string]int64{}
	}
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	root := s.Root
	if root == "" {
		return errors.New("suppression root not set")
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return err
	}
	tmp := SuppressionPath(root) + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, SuppressionPath(root))
}

// IsSuppressed reports whether version failed recently. suppressFor bounds
// how long a failure suppresses retries; 0 means forever (until a human
// clears the file or a different version ships).
func (s *Suppression) IsSuppressed(version string, now time.Time, suppressFor time.Duration) bool {
	ts, ok := s.Failed[strings.TrimSpace(version)]
	if !ok {
		return false
	}
	if suppressFor <= 0 {
		return true
	}
	return now.Sub(time.Unix(ts, 0)) < suppressFor
}

// Suppress records a failed version.
func (s *Suppression) Suppress(version string, now time.Time) {
	s.Failed[strings.TrimSpace(version)] = now.Unix()
}

// SanitizeUpgradeID makes a filesystem-safe transaction id.
func SanitizeUpgradeID(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return "upgrade"
	}
	var b strings.Builder
	for _, r := range v {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '.' || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	out := b.String()
	if out == "" || out == "." || out == ".." {
		return "upgrade"
	}
	return out
}
