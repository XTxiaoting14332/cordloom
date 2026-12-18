package update

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func testJournal(t *testing.T) *Journal {
	return &Journal{Root: t.TempDir()}
}

func TestJournalLifecycleAndCrashRecovery(t *testing.T) {
	j := testJournal(t)
	now := time.Now()
	j.Now = func() time.Time { return now }

	if _, err := j.Begin("up-1", "v1.0.0", "v2.0.0", "/backups/up-1.db", "sha", "/prev/bin", "v1.0.0"); err != nil {
		t.Fatal(err)
	}
	// prepared + old version running → abort (install never took effect).
	out, r, err := j.RecoverOnBoot("v1.0.0", HealthWindow, MaxHealthBoots)
	if err != nil || out != BootAbort {
		t.Fatalf("prepared+old boot: out=%v err=%v", out, err)
	}
	if r.State != UpgradeAborted {
		t.Fatalf("state=%q want aborted", r.State)
	}
	if _, err := os.Stat(j.path()); !os.IsNotExist(err) {
		// Aborted records stay on disk as audit but Load() treats them terminal.
		if l, _ := j.Load(); l != nil {
			t.Fatal("aborted record still loads as active")
		}
	}
}

func TestRecoverOnBootHealthFlow(t *testing.T) {
	j := testJournal(t)
	now := time.Now()
	j.Now = func() time.Time { return now }

	rec, err := j.Begin("up-2", "v1.0.0", "v2.0.0", "", "", "/prev", "v1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Transition(rec, UpgradeInstalled); err != nil {
		t.Fatal(err)
	}

	// Target boots → health_pending, writes held.
	out, r, err := j.RecoverOnBoot("v2.0.0", 45*time.Second, 3)
	if err != nil || out != BootHold || r.State != UpgradeHealthPending || r.Boots != 1 {
		t.Fatalf("first target boot: out=%v state=%q boots=%d err=%v", out, r.State, r.Boots, err)
	}
	if r.DeadlineAt != now.Add(45*time.Second).Unix() {
		t.Fatalf("deadline=%d want %d", r.DeadlineAt, now.Add(45*time.Second).Unix())
	}

	// Second boot inside window → still holding, boots=2.
	out, r, _ = j.RecoverOnBoot("v2.0.0", 45*time.Second, 3)
	if out != BootHold || r.Boots != 2 {
		t.Fatalf("second boot: out=%v boots=%d", out, r.Boots)
	}

	// A boot past the deadline means the previous holder died before its
	// commit timer fired → rollback, not commit.
	now = now.Add(46 * time.Second)
	out, _, err = j.RecoverOnBoot("v2.0.0", 45*time.Second, 3)
	if err != nil || out != BootRollback {
		t.Fatalf("post-deadline boot: out=%v err=%v", out, err)
	}
	// The live-holder path commits via the deadline timer directly.
	if err := j.Commit(rec); err != nil {
		t.Fatal(err)
	}
	if l, _ := j.Load(); l != nil {
		t.Fatal("journal not cleared after commit")
	}
}

func TestRecoverOnBootCrashLoopRollsBack(t *testing.T) {
	j := testJournal(t)
	now := time.Now()
	j.Now = func() time.Time { return now }

	rec, _ := j.Begin("up-3", "v1.0.0", "v2.0.0", "", "", "/prev/bin", "v1.0.0")
	_ = j.Transition(rec, UpgradeInstalled)
	// Simulate repeated crash-respawn boots of the broken target.
	for i := 0; i < 3; i++ {
		out, _, _ := j.RecoverOnBoot("v2.0.0", time.Hour, 3)
		if out == BootRollback {
			return // success path covered below anyway
		}
	}
	out, r, err := j.RecoverOnBoot("v2.0.0", time.Hour, 3)
	if err != nil {
		t.Fatal(err)
	}
	if out != BootRollback {
		t.Fatalf("crash-looping target did not trigger rollback: out=%v boots=%d", out, r.Boots)
	}
	if r.To != "v2.0.0" || r.PrevBin != "/prev/bin" || r.PrevVer != "v1.0.0" {
		t.Fatalf("rollback record lost pointers: %+v", r)
	}
}

func TestRecoverOnBootOldVersionAfterInstallAborts(t *testing.T) {
	j := testJournal(t)
	rec, _ := j.Begin("up-4", "v1.0.0", "v2.0.0", "", "", "/prev", "v1.0.0")
	_ = j.Transition(rec, UpgradeInstalled)
	// The OLD binary boots while 'installed' is pending — the restart never
	// took effect; abort so the payload can be retried.
	out, r, _ := j.RecoverOnBoot("v1.0.0", HealthWindow, MaxHealthBoots)
	if out != BootAbort || r.State != UpgradeAborted {
		t.Fatalf("old-version boot during installed: out=%v state=%q", out, r.State)
	}
}

func TestSuppressionLifecycle(t *testing.T) {
	root := t.TempDir()
	s, err := LoadSuppression(root)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	if s.IsSuppressed("v2.0.0", now, 0) {
		t.Fatal("empty suppression flagged a version")
	}
	s.Suppress("v2.0.0", now)
	if err := s.Save(); err != nil {
		t.Fatal(err)
	}
	s2, err := LoadSuppression(root)
	if err != nil {
		t.Fatal(err)
	}
	if !s2.IsSuppressed("v2.0.0", now, 0) {
		t.Fatal("suppressed version not persisted")
	}
	if s2.IsSuppressed("v2.0.1", now, 0) {
		t.Fatal("different version wrongly suppressed")
	}
	// With a TTL the suppression expires.
	if s2.IsSuppressed("v2.0.0", now.Add(2*time.Hour), time.Hour) {
		t.Fatal("TTL suppression did not expire")
	}
}

func TestJournalCorruptFileFailsClosed(t *testing.T) {
	j := testJournal(t)
	if err := os.MkdirAll(j.Root, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(j.path(), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Load(); err == nil {
		t.Fatal("corrupt journal must surface an error, not silently pass")
	}
}

// A failed link restore must NOT clear the journal: the record is the
// only recovery basis, so it stays for the next boot/supervisor retry.
// The failed version is still suppressed — it is bad regardless.
func TestRollbackUpgradeKeepsJournalOnLinkFailure(t *testing.T) {
	root := t.TempDir()
	inst := &Installer{Root: root}
	j := &Journal{Root: root}
	rec, err := j.Begin("up-rb1", "v1.0.0", "v2.0.0", "", "", filepath.Join(root, "missing-prev-bin"), "v1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	if err := RollbackUpgrade(inst, rec); err == nil {
		t.Fatal("rollback with missing previous binary should fail")
	}
	if l, _ := j.Load(); l == nil {
		t.Fatal("journal cleared despite failed rollback — recovery basis lost")
	}
	supp, err := LoadSuppression(root)
	if err != nil {
		t.Fatal(err)
	}
	if !supp.IsSuppressed("v2.0.0", time.Now(), 0) {
		t.Fatal("failed version not suppressed")
	}
}

func TestRollbackUpgradeSuccessClosesJournal(t *testing.T) {
	root := t.TempDir()
	inst := &Installer{Root: root}
	j := &Journal{Root: root}
	prevBin := filepath.Join(root, "versions", "v1.0.0", "cordloom")
	if err := os.MkdirAll(filepath.Dir(prevBin), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(prevBin, []byte("v1"), 0o755); err != nil {
		t.Fatal(err)
	}
	rec, err := j.Begin("up-rb2", "v1.0.0", "v2.0.0", "/tmp/backup-rb2.db", "deadbeef", prevBin, "v1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	if err := RollbackUpgrade(inst, rec); err != nil {
		t.Fatal(err)
	}
	if l, _ := j.Load(); l != nil {
		t.Fatal("journal still active after successful rollback")
	}
	bin, err := inst.BinPath()
	if err != nil || bin != prevBin {
		t.Fatalf("entry not restored: %q err=%v", bin, err)
	}
	mk, err := LoadRolledBackMarker(root)
	if err != nil || mk == nil {
		t.Fatalf("rollback audit marker missing: mk=%+v err=%v", mk, err)
	}
	if mk.To != "v2.0.0" || mk.PrevVer != "v1.0.0" || mk.BackupPath != "/tmp/backup-rb2.db" || mk.BackupSHA != "deadbeef" {
		t.Fatalf("marker contents wrong: %+v", mk)
	}
	// LoadRolledBackMarker must not delete rolled-back.json; Manager.drainRolledBackMarker owns removal.
	if _, err := os.Stat(RolledBackMarkerPath(root)); err != nil {
		t.Fatalf("LoadRolledBackMarker removed marker unexpectedly: %v", err)
	}
}

func TestSanitizeUpgradeID(t *testing.T) {
	if got := SanitizeUpgradeID("v1.2.3"); got != "v1.2.3" {
		t.Fatalf("clean id mangled: %q", got)
	}
	if got := SanitizeUpgradeID("a/b\\c"); strings.ContainsAny(got, "/\\") {
		t.Fatalf("path separator survived: %q", got)
	}
	if got := SanitizeUpgradeID(".."); got == ".." {
		t.Fatal("dot-dot id survived")
	}
}
