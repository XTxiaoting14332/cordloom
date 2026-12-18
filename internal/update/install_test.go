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
	}, "v1.0.0", false)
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
			if _, err := inst.Install(context.Background(), tc.pend, tc.cur, false); err == nil {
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
	}, "v1.0.0", false)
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
	}, "v1.0.0", false)
	if err == nil || !strings.Contains(err.Error(), "not the") {
		t.Fatalf("foreign-platform asset not refused: %v", err)
	}
}

func TestInstallSameVersionRequiresForceAndReverifies(t *testing.T) {
	inst, trusted := testInstaller(t)
	payload, sum := writePayload(t, trusted, "bin")
	pend := PendingInfo{Version: "v2.0.0", Path: payload, SHA256: sum}
	if _, err := inst.Install(context.Background(), pend, "", false); err != nil {
		t.Fatal(err)
	}
	// Same version again: refused without force.
	if _, err := inst.Install(context.Background(), pend, "", false); err == nil {
		t.Fatal("duplicate install should be refused")
	}
	// With force the existing copy is re-verified and reused.
	if _, err := inst.Install(context.Background(), pend, "", true); err != nil {
		t.Fatalf("forced reinstall of identical payload failed: %v", err)
	}
	// Corrupt the staged copy: force must now refuse.
	if err := os.WriteFile(inst.versionBinary("v2.0.0"), []byte("corrupt"), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := inst.Install(context.Background(), pend, "", true); err == nil {
		t.Fatal("force reinstall accepted a corrupted staged copy")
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
	if _, err := inst.Install(context.Background(), PendingInfo{Version: "v1.0.0", Path: p1, SHA256: s1}, "", false); err != nil {
		t.Fatal(err)
	}
	prevBin, _ := inst.BinPath()
	if _, err := inst.Install(context.Background(), PendingInfo{Version: "v2.0.0", Path: p2, SHA256: s2}, "v1.0.0", false); err != nil {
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
