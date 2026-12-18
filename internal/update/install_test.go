package update

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"cordloom/internal/version"
)

func writePayload(t *testing.T, trustedDir, content string) (path, sum string) {
	t.Helper()
	// Each payload gets its own subdirectory inside the trusted tree,
	// mirroring the manager's per-release staging directories.
	dir := filepath.Join(trustedDir, "dl-"+strings.ReplaceAll(t.Name(), "/", "-")+"-"+content[:1]+hex.EncodeToString([]byte(content))[:4])
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, version.AssetName())
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	sum = fileSHA256(t, p)
	return p, sum
}

func fileSHA256(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func testInstaller(t *testing.T) (*Installer, string) {
	t.Helper()
	root := t.TempDir()
	trusted := t.TempDir()
	return &Installer{Root: root, TrustedDir: trusted}, trusted
}

func TestInstallSwapsLaunchEntryAtomically(t *testing.T) {
	inst, trusted := testInstaller(t)
	payload, sum := writePayload(t, trusted, "#!/bin/sh\necho v2\n")

	bin, err := inst.Install(context.Background(), PendingInfo{
		Version: "v2.0.0", Path: payload, SHA256: sum,
	}, "v1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	if want := inst.versionBinary("v2.0.0"); bin != want {
		t.Fatalf("installed bin=%q want %q", bin, want)
	}
	// Stable entry resolves to the staged versioned binary.
	got, err := inst.BinPath()
	if err != nil {
		t.Fatal(err)
	}
	if got != bin {
		t.Fatalf("BinPath=%q want %q", got, bin)
	}
	b, err := os.ReadFile(got)
	if err != nil || string(b) != "#!/bin/sh\necho v2\n" {
		t.Fatalf("resolved binary content wrong: %q err=%v", b, err)
	}
	rec := inst.Current()
	if rec.Version != "v2.0.0" || rec.SHA256 != sum {
		t.Fatalf("current record wrong: %+v", rec)
	}
}

func TestInstallRefusesUntrustedAndUnverified(t *testing.T) {
	inst, trusted := testInstaller(t)
	payload, sum := writePayload(t, trusted, "bin")

	cases := []struct {
		name string
		pend PendingInfo
		cur  string
	}{
		{"outside trusted dir", PendingInfo{Version: "v2.0.0", Path: filepath.Join(t.TempDir(), version.AssetName()), SHA256: sum}, "v1.0.0"},
		{"missing hash", PendingInfo{Version: "v2.0.0", Path: payload}, "v1.0.0"},
		{"downgrade", PendingInfo{Version: "v1.0.0", Path: payload, SHA256: sum}, "v2.0.0"},
		{"equal version", PendingInfo{Version: "v1.0.0", Path: payload, SHA256: sum}, "v1.0.0"},
		{"bad version", PendingInfo{Version: "../escape", Path: payload, SHA256: sum}, "v1.0.0"},
		{"prerelease", PendingInfo{Version: "v2.0.0-rc1", Path: payload, SHA256: sum}, "v1.0.0"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := inst.Install(context.Background(), tc.pend, tc.cur); err == nil {
				t.Fatal("install should have been refused")
			}
		})
	}
	// Nothing may have been staged.
	if _, err := os.Stat(inst.versionDir("v2.0.0")); !os.IsNotExist(err) {
		t.Fatal("refused install left staged files")
	}
}

func TestInstallRefusesTamperedPayload(t *testing.T) {
	inst, trusted := testInstaller(t)
	payload, _ := writePayload(t, trusted, "original")
	// Record a hash for DIFFERENT bytes than what is on disk.
	other := sha256.Sum256([]byte("tampered"))
	_, err := inst.Install(context.Background(), PendingInfo{
		Version: "v2.0.0", Path: payload, SHA256: hex.EncodeToString(other[:]),
	}, "v1.0.0")
	if err == nil || !strings.Contains(err.Error(), "hash mismatch") {
		t.Fatalf("tampered payload not refused: %v", err)
	}
}

func TestInstallRejectsWrongPlatformAsset(t *testing.T) {
	inst, trusted := testInstaller(t)
	// A payload named for another platform must never install here.
	p := filepath.Join(trusted, "cordloom-plan9-mips")
	if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	sum := fileSHA256(t, p)
	_, err := inst.Install(context.Background(), PendingInfo{
		Version: "v2.0.0", Path: p, SHA256: sum,
	}, "v1.0.0")
	if err == nil || !strings.Contains(err.Error(), "not the") {
		t.Fatalf("foreign-platform asset not refused: %v", err)
	}
}

func TestInstallSameVersionIsIdempotent(t *testing.T) {
	inst, trusted := testInstaller(t)
	payload, sum := writePayload(t, trusted, "bin")
	pend := PendingInfo{Version: "v2.0.0", Path: payload, SHA256: sum}
	if _, err := inst.Install(context.Background(), pend, ""); err != nil {
		t.Fatal(err)
	}
	// Same version again with identical bytes: idempotent success — this is
	// what lets a retried Switch proceed after a partial earlier attempt.
	if _, err := inst.Install(context.Background(), pend, ""); err != nil {
		t.Fatalf("idempotent reinstall failed: %v", err)
	}
	// Corrupt the staged copy: reinstall must now refuse.
	if err := os.WriteFile(inst.versionBinary("v2.0.0"), []byte("corrupt"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := inst.Install(context.Background(), pend, ""); err == nil {
		t.Fatal("reinstall accepted a corrupted staged copy")
	}
}

func TestDetectInstallRootFromVersionedPath(t *testing.T) {
	root := t.TempDir()
	exe := filepath.Join(root, "versions", "v1.2.3", "cordloom")
	if got := DetectInstallRoot(exe); got != root {
		t.Fatalf("DetectInstallRoot=%q want %q", got, root)
	}
	// Plain binary dir falls back to the executable's directory.
	plain := filepath.Join(t.TempDir(), "cordloom")
	if got := DetectInstallRoot(plain); got != filepath.Dir(plain) {
		t.Fatalf("DetectInstallRoot=%q want %q", got, filepath.Dir(plain))
	}
	// Env override wins.
	t.Setenv("CORDLOOM_INSTALL_ROOT", "/custom/root")
	if got := DetectInstallRoot(plain); got != "/custom/root" {
		t.Fatalf("env override ignored: %q", got)
	}
}

func TestRollbackToRestoresPreviousEntry(t *testing.T) {
	inst, trusted := testInstaller(t)
	p1, s1 := writePayload(t, trusted, "v1")
	p2, s2 := writePayload(t, trusted, "v2")
	if _, err := inst.Install(context.Background(), PendingInfo{Version: "v1.0.0", Path: p1, SHA256: s1}, ""); err != nil {
		t.Fatal(err)
	}
	prevBin, _ := inst.BinPath()
	if _, err := inst.Install(context.Background(), PendingInfo{Version: "v2.0.0", Path: p2, SHA256: s2}, "v1.0.0"); err != nil {
		t.Fatal(err)
	}
	if err := inst.RollbackTo(prevBin, "v1.0.0", s1); err != nil {
		t.Fatal(err)
	}
	got, err := inst.BinPath()
	if err != nil {
		t.Fatal(err)
	}
	if got != inst.versionBinary("v1.0.0") {
		t.Fatalf("after rollback BinPath=%q want v1 binary", got)
	}
	if rec := inst.Current(); rec.Version != "v1.0.0" {
		t.Fatalf("current record=%q want v1.0.0", rec.Version)
	}
}

func TestBinPathMissingEntry(t *testing.T) {
	inst, _ := testInstaller(t)
	if _, err := inst.BinPath(); err == nil {
		t.Fatal("BinPath should fail before any install")
	}
}

// First upgrade from an install.sh-style plain binary: the launch entry
// IS the running binary. PreserveCurrentBinary must snapshot it into
// versions/ so rollback has a real file — and RollbackTo must refuse to
// point the entry at itself.
func TestPreserveCurrentBinaryPlainEntry(t *testing.T) {
	inst, _ := testInstaller(t)
	// Plain binary at the launch entry (no versions/ layout yet).
	entry := filepath.Join(inst.Root, "cordloom")
	content := []byte("old-binary-bytes")
	if err := os.WriteFile(entry, content, 0o755); err != nil {
		t.Fatal(err)
	}
	if !inst.LaunchEntryIsBinary() {
		t.Fatal("plain entry not detected as self-contained binary")
	}
	preserved, err := inst.PreserveCurrentBinary("v1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(inst.Root, "versions", "v1.0.0", "cordloom")
	got, _ := filepath.Abs(want)
	if preserved != got {
		t.Fatalf("preserved=%q want %q", preserved, got)
	}
	b, err := os.ReadFile(preserved)
	if err != nil || string(b) != string(content) {
		t.Fatalf("preserved bytes mismatch: %q err=%v", b, err)
	}
	// Entry untouched; idempotent second call returns same path.
	if b, _ := os.ReadFile(entry); string(b) != string(content) {
		t.Fatal("preserve modified the launch entry")
	}
	again, err := inst.PreserveCurrentBinary("v1.0.0")
	if err != nil || again != preserved {
		t.Fatalf("second preserve = %q, %v; want %q", again, err, preserved)
	}
}

func TestPreserveCurrentBinarySkipsLinkedEntry(t *testing.T) {
	inst, trusted := testInstaller(t)
	p, s := writePayload(t, trusted, "v1")
	if _, err := inst.Install(context.Background(), PendingInfo{Version: "v1.0.0", Path: p, SHA256: s}, ""); err != nil {
		t.Fatal(err)
	}
	if inst.LaunchEntryIsBinary() {
		t.Fatal("linked entry misdetected as plain binary")
	}
	if got, err := inst.PreserveCurrentBinary("v1.0.0"); err != nil || got != "" {
		t.Fatalf("preserve on linked entry = %q, %v; want empty", got, err)
	}
}

func TestPreserveCurrentBinaryHashCollisionDisambiguates(t *testing.T) {
	inst, _ := testInstaller(t)
	entry := filepath.Join(inst.Root, "cordloom")
	if err := os.WriteFile(entry, []byte("running-binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	// A DIFFERENT binary already owns versions/v1.0.0 — immutability means
	// the preserved copy must not overwrite it.
	other := filepath.Join(inst.Root, "versions", "v1.0.0")
	if err := os.MkdirAll(other, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(other, "cordloom"), []byte("staged-other"), 0o755); err != nil {
		t.Fatal(err)
	}
	preserved, err := inst.PreserveCurrentBinary("v1.0.0")
	if err != nil {
		t.Fatal(err)
	}
	if preserved == filepath.Join(other, "cordloom") {
		t.Fatal("preserve overwrote an existing different version dir")
	}
	b, _ := os.ReadFile(filepath.Join(other, "cordloom"))
	if string(b) != "staged-other" {
		t.Fatal("existing version dir was overwritten")
	}
}

func TestRollbackToRefusesLaunchEntryItself(t *testing.T) {
	inst, _ := testInstaller(t)
	entry := filepath.Join(inst.Root, "cordloom")
	if err := os.WriteFile(entry, []byte("only-binary"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Pointing the entry at itself must be refused — this is the
	// self-referential symlink that destroyed first-upgrade rollbacks.
	if err := inst.RollbackTo(entry, "v1.0.0", ""); err == nil {
		t.Fatal("RollbackTo accepted the launch entry as its own target")
	}
	// The entry must still be the plain file it was.
	fi, err := os.Lstat(entry)
	if err != nil || fi.Mode()&os.ModeSymlink != 0 {
		t.Fatal("refused rollback still mutated the launch entry")
	}
}
