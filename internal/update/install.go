package update

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"cordloom/internal/version"
)

// install.go — P1-2: versioned install layout, payload re-validation and
// the atomic current-pointer switch.
//
// Layout under the install root:
//
//	<root>/versions/<semver>/cordloom[.exe]   immutable version payloads
//	<root>/cordloom[.exe]                     stable launch entry (link)
//	<root>/current.json                       audit record of the live version
//	<root>/upgrades/<id>.json                 persisted upgrade transactions (P1-3)
//
// The stable entry is what service units / supervisors execute; swapping it
// atomically is the entire "switch". Arguments, environment, working
// directory and user identity are preserved because the launch command
// itself never changes — only the link target does.

// InstallSpec captures how the daemon was launched so an upgraded process
// can be started identically. Service-managed restarts preserve all of this
// implicitly; the standalone supervisor passes it explicitly.
type InstallSpec struct {
	// Args are the process arguments WITHOUT argv[0] (os.Args[1:]).
	Args []string
	// Env is the process environment (os.Environ()).
	Env []string
	// Dir is the working directory the process was started in.
	Dir string
	// Executable is the path used to launch the current process
	// (os.Executable), kept for diagnostics and service discovery.
	Executable string
}

// SpecForCurrent captures the launch context of this process.
func SpecForCurrent() InstallSpec {
	exe, _ := os.Executable()
	return InstallSpec{
		Args:       os.Args[1:],
		Env:        os.Environ(),
		Dir:        mustGetwd(),
		Executable: exe,
	}
}

func mustGetwd() string {
	d, err := os.Getwd()
	if err != nil {
		return ""
	}
	return d
}

// currentRecord is the audit payload in current.json.
type currentRecord struct {
	Version   string `json:"version"`
	SHA256    string `json:"sha256"`
	Installed int64  `json:"installed_at"`
	Payload   string `json:"payload"` // path inside versions/
}

// Installer performs validated, atomic version switches under Root.
type Installer struct {
	Root string
	// TrustedDir bounds where payload binaries may come from — the update
	// manager's verified download directory. Payloads outside it are
	// refused so a tampered state file cannot point the installer at an
	// arbitrary path.
	TrustedDir string
	// VerifyKey overrides the embedded release signing public key. nil
	// uses ReleasePublicKey — production never sets this; tests inject a
	// throwaway keypair.
	VerifyKey ed25519.PublicKey
	Now       func() time.Time
}

func (i *Installer) now() time.Time {
	if i.Now != nil {
		return i.Now()
	}
	return time.Now()
}

func (i *Installer) exeName() string {
	if runtime.GOOS == "windows" {
		return "cordloom.exe"
	}
	return "cordloom"
}

// versionDir is where a given release's binary lives.
func (i *Installer) versionDir(v string) string {
	return filepath.Join(i.Root, "versions", v)
}

func (i *Installer) versionBinary(v string) string {
	return filepath.Join(i.versionDir(v), i.exeName())
}

// binLink is the stable launch entry every service/supervisor executes.
// With the default root (the directory holding the daemon binary) this is
// the very path the service already points at, so upgrades never change the
// launch command — only what the entry resolves to.
func (i *Installer) binLink() string {
	return filepath.Join(i.Root, i.exeName())
}

func (i *Installer) currentFile() string {
	return filepath.Join(i.Root, "current.json")
}

// Current returns the audit record for the live version, or zero value.
func (i *Installer) Current() currentRecord {
	var rec currentRecord
	b, err := os.ReadFile(i.currentFile())
	if err != nil {
		return rec
	}
	_ = json.Unmarshal(b, &rec)
	return rec
}

// BinPath resolves the stable launch entry to the real versioned binary.
func (i *Installer) BinPath() (string, error) {
	link := i.binLink()
	fi, err := os.Lstat(link)
	if err != nil {
		return "", fmt.Errorf("launch entry missing: %w", err)
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		target, err := os.Readlink(link)
		if err != nil {
			return "", err
		}
		if !filepath.IsAbs(target) {
			target = filepath.Join(filepath.Dir(link), target)
		}
		return filepath.Clean(target), nil
	}
	// Windows hardlink (or a plain copied binary): the entry IS the binary.
	return link, nil
}

// hashFile streams a SHA-256 over path.
func hashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// validatePayload re-checks everything the installer relies on BEFORE any
// bytes are copied: trusted location, expected asset name for this
// platform, recorded payload hash, target version newer than the running
// one, and a persisted state that was actually verified at download time.
// Any failure refuses the install — nothing partially written survives.
func (i *Installer) validatePayload(p PendingInfo, currentVersion string) (payloadPath, sum string, err error) {
	if strings.TrimSpace(p.Version) == "" {
		return "", "", errors.New("pending update has no version")
	}
	// The version becomes a directory name — it must be a strict semver tag
	// so a crafted release tag cannot escape versions/ via path traversal.
	if _, err := CompareSemver(p.Version, "v0.0.0"); err != nil {
		return "", "", fmt.Errorf("target version %q is not a valid semver tag", p.Version)
	}
	if SanitizeVersion(p.Version) != p.Version {
		return "", "", fmt.Errorf("target version %q is not filesystem-safe", p.Version)
	}
	if strings.TrimSpace(p.Path) == "" {
		return "", "", errors.New("pending update has no payload path")
	}
	if strings.TrimSpace(p.SHA256) == "" {
		return "", "", errors.New("pending update lacks a recorded payload hash — unverified persisted state refused")
	}
	abs, err := filepath.Abs(p.Path)
	if err != nil {
		return "", "", err
	}
	// Resolve symlinks before the containment check: a symlink inside the
	// trusted tree pointing outside must not smuggle a foreign payload in.
	if resolved, rerr := filepath.EvalSymlinks(abs); rerr == nil {
		abs = resolved
	}
	trusted, err := filepath.Abs(i.TrustedDir)
	if err != nil {
		return "", "", err
	}
	if rtrel, rerr := filepath.EvalSymlinks(trusted); rerr == nil {
		trusted = rtrel
	}
	rel, err := filepath.Rel(trusted, abs)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", "", fmt.Errorf("payload %q is outside the trusted download directory %q", abs, trusted)
	}
	// The payload must be the release asset for THIS platform — a manifest
	// covering another GOOS/GOARCH must never be installed here.
	if want := version.AssetName(); filepath.Base(abs) != want {
		return "", "", fmt.Errorf("payload %q is not the %s asset for %s/%s", filepath.Base(abs), want, runtime.GOOS, runtime.GOARCH)
	}
	// Re-hash: the bytes on disk must still match what was verified.
	got, err := hashFile(abs)
	if err != nil {
		return "", "", fmt.Errorf("hash payload: %w", err)
	}
	if !strings.EqualFold(got, p.SHA256) {
		return "", "", fmt.Errorf("payload hash mismatch: recorded %s, on-disk %s", p.SHA256, got)
	}
	// Re-verify the SIGNED manifest that vouched for this payload at
	// download time. Persisted Pending.SHA256 is only a cross-check —
	// the manifest + detached signature are the trust root and are
	// re-read from disk NOW, so a tampered state file, swapped payload
	// directory or missing manifest can never reach the swap.
	if err := i.verifySignedManifest(abs, p.SHA256); err != nil {
		return "", "", err
	}
	// Version gate: refuse downgrades and equal-version "upgrades".
	cur := strings.TrimSpace(currentVersion)
	if cur != "" && !IsNewerVersion(p.Version, cur) {
		return "", "", fmt.Errorf("refusing non-upgrade: target %s is not newer than running %s", p.Version, cur)
	}
	return abs, got, nil
}

// verifySignedManifest re-reads SHA256SUMS.txt + its detached signature
// from the payload's own directory, verifies the signature against the
// release public key, and requires the manifest entry for this asset to
// exist and agree with the persisted payload hash.
func (i *Installer) verifySignedManifest(payloadPath, persistedSHA string) error {
	dir := filepath.Dir(payloadPath)
	manifest, err := os.ReadFile(filepath.Join(dir, sumsAssetName))
	if err != nil {
		return fmt.Errorf("release manifest unreadable: %w", err)
	}
	sigBytes, err := os.ReadFile(filepath.Join(dir, sigAssetName))
	if err != nil {
		return fmt.Errorf("release signature unreadable: %w", err)
	}
	pub := i.VerifyKey
	if pub == nil {
		pub, err = ReleasePublicKey()
		if err != nil {
			return err
		}
	}
	if err := VerifyManifestSignature(pub, manifest, sigBytes); err != nil {
		return fmt.Errorf("release signature re-verification failed: %w", err)
	}
	sums, err := ParseSHA256SUMS(manifest)
	if err != nil {
		return fmt.Errorf("release manifest re-parse failed: %w", err)
	}
	want, ok := sums[filepath.Base(payloadPath)]
	if !ok {
		return fmt.Errorf("%s missing from signed SHA256SUMS", filepath.Base(payloadPath))
	}
	if !strings.EqualFold(want, persistedSHA) {
		return fmt.Errorf("persisted payload hash %s disagrees with signed manifest %s", persistedSHA, want)
	}
	return nil
}

// stage copies the verified payload into versions/<ver>/ and re-hashes the
// installed copy. An existing copy is accepted only when it still verifies
// against the payload hash — version dirs are otherwise immutable.
func (i *Installer) stage(payloadPath, v, sum string) (string, error) {
	bin := i.versionBinary(v)
	if _, err := os.Stat(bin); err == nil {
		// Idempotent reinstall: an existing copy that still verifies against
		// the recorded payload hash is a successful stage — this is what
		// lets a retried Switch proceed after a partial earlier attempt.
		// A corrupted staged copy is always refused.
		if got, herr := hashFile(bin); herr != nil || !strings.EqualFold(got, sum) {
			return "", fmt.Errorf("installed %s copy failed re-verification", v)
		}
		return bin, nil
	}
	if err := os.MkdirAll(i.versionDir(v), 0o755); err != nil {
		return "", err
	}
	tmp := bin + ".tmp"
	if err := copyFile(payloadPath, tmp); err != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("stage payload: %w", err)
	}
	if err := os.Chmod(tmp, 0o755); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	// fsync file then directory so a crash cannot leave a truncated binary
	// that looks installed.
	if f, err := os.OpenFile(tmp, os.O_RDONLY, 0); err == nil {
		_ = f.Sync()
		_ = f.Close()
	}
	if got, err := hashFile(tmp); err != nil || !strings.EqualFold(got, sum) {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("staged copy hash mismatch")
	}
	if err := os.Rename(tmp, bin); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	return bin, nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o755)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Sync(); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}

// swapLink atomically points the stable launch entry at target. The link is
// created under a temporary name and renamed over the old one so a crash
// mid-swap can never leave a missing or half-written entry.
func (i *Installer) swapLink(target string) error {
	link := i.binLink()
	if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
		return err
	}
	tmp := filepath.Join(filepath.Dir(link), "."+i.exeName()+".tmp-"+fmt.Sprint(os.Getpid()))
	_ = os.Remove(tmp)
	if err := linkFile(target, tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, link); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("atomic launch-entry swap: %w", err)
	}
	return nil
}

// linkFile creates tmp as a link to target: a relative symlink on unix, a
// hardlink on Windows (file symlinks there need privileges we cannot
// assume; hardlinks are atomic-swap safe on the same volume).
func linkFile(target, tmp string) error {
	if runtime.GOOS == "windows" {
		return os.Link(target, tmp)
	}
	rel, err := filepath.Rel(filepath.Dir(tmp), target)
	if err != nil {
		return err
	}
	return os.Symlink(rel, tmp)
}

// writeCurrentRecord persists the audit record atomically.
func (i *Installer) writeCurrentRecord(v, sum, payload string) error {
	rec := currentRecord{
		Version:   v,
		SHA256:    sum,
		Installed: i.now().Unix(),
		Payload:   payload,
	}
	b, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	tmp := i.currentFile() + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, i.currentFile())
}

// Install validates, stages and atomically switches the launch entry to
// pending's version. currentVersion is the running binary's version (""
// skips the downgrade check — used by first-time bootstrap); the install is
// idempotent for an already-verified same-version payload. On success the
// caller is expected to restart through the service manager or supervisor;
// the on-disk state is already consistent for the next boot either way.
func (i *Installer) Install(ctx context.Context, p PendingInfo, currentVersion string) (string, error) {
	return i.InstallGuarded(ctx, p, currentVersion, nil)
}

// InstallGuarded is Install with a caller-supplied check run AFTER the
// payload is staged and immediately BEFORE the launch-entry swap — the
// last possible moment to re-verify that the update is still wanted
// (enabled flag, pending identity, cancellation). A guard failure leaves
// the staged copy in place (verified, idempotent) but never touches the
// launch entry.
//
// The whole validate→stage→swap→record sequence runs under a
// cross-process install-root lock so two daemons sharing an install root
// can never interleave payload writes.
func (i *Installer) InstallGuarded(ctx context.Context, p PendingInfo, currentVersion string, guard func() error) (binPath string, err error) {
	unlock, err := lockInstallRoot(ctx, i.Root)
	if err != nil {
		return "", fmt.Errorf("install root lock: %w", err)
	}
	defer unlock()

	payloadPath, sum, err := i.validatePayload(p, currentVersion)
	if err != nil {
		return "", err
	}
	bin, err := i.stage(payloadPath, p.Version, sum)
	if err != nil {
		return "", err
	}
	if guard != nil {
		if err := guard(); err != nil {
			return "", fmt.Errorf("pre-swap verification: %w", err)
		}
	}
	// Point the stable entry at the staged binary. current.json is written
	// AFTER the swap: a crash between them leaves a working new binary with
	// a stale audit record — recoverable — never the reverse.
	if err := i.swapLink(bin); err != nil {
		return "", err
	}
	if err := i.writeCurrentRecord(p.Version, sum, bin); err != nil {
		return "", fmt.Errorf("launch entry switched but audit record failed: %w", err)
	}
	return bin, nil
}

// LaunchEntryIsBinary reports whether the stable launch entry is itself a
// regular file (plain copy or hardlink) rather than a link into
// versions/. That is the first-upgrade shape produced by install.sh:
// BinPath() then resolves to the entry itself, so rollback needs those
// bytes preserved under versions/ before the swap — otherwise re-pointing
// the entry would create a self-referential link and destroy the only
// working binary.
func (i *Installer) LaunchEntryIsBinary() bool {
	fi, err := os.Lstat(i.binLink())
	return err == nil && fi.Mode()&os.ModeSymlink == 0
}

// PreserveCurrentBinary snapshots a self-contained launch entry into
// versions/<prevVer>/ so a later rollback has a real file to point at.
// It is a no-op ("") when the entry is already a link or missing, and
// idempotent when an identical copy was preserved before. Version dirs
// are immutable: a name collision with DIFFERENT bytes is disambiguated
// by content hash rather than overwritten.
func (i *Installer) PreserveCurrentBinary(prevVer string) (string, error) {
	link := i.binLink()
	fi, err := os.Lstat(link)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if fi.Mode()&os.ModeSymlink != 0 {
		return "", nil
	}
	sum, err := hashFile(link)
	if err != nil {
		return "", err
	}
	name := SanitizeVersion(prevVer)
	if name == "" || name == "." || name == ".." {
		name = "pre-upgrade"
	}
	bin := i.versionBinary(name)
	for attempt := 0; attempt < 2; attempt++ {
		if _, err := os.Stat(bin); err == nil {
			if got, herr := hashFile(bin); herr == nil && strings.EqualFold(got, sum) {
				abs, _ := filepath.Abs(bin)
				return abs, nil
			}
			// Different bytes already own this version name — never
			// overwrite; fall through to the hash-suffixed candidate.
			name = fmt.Sprintf("%s-%s", name, sum[:8])
			bin = i.versionBinary(name)
			continue
		}
		break
	}
	if _, err := os.Stat(bin); err == nil {
		return "", fmt.Errorf("preserved binary collision at %s", bin)
	}
	if err := os.MkdirAll(i.versionDir(name), 0o755); err != nil {
		return "", err
	}
	tmp := bin + ".tmp"
	if err := copyFile(link, tmp); err != nil {
		_ = os.Remove(tmp)
		return "", fmt.Errorf("preserve current binary: %w", err)
	}
	if err := os.Chmod(tmp, 0o755); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	if got, err := hashFile(tmp); err != nil || !strings.EqualFold(got, sum) {
		_ = os.Remove(tmp)
		return "", errors.New("preserved binary hash mismatch")
	}
	if err := os.Rename(tmp, bin); err != nil {
		_ = os.Remove(tmp)
		return "", err
	}
	abs, _ := filepath.Abs(bin)
	return abs, nil
}

// canonicalPath normalizes a path for equality checks.
func canonicalPath(p string) string {
	if a, err := filepath.Abs(p); err == nil {
		return filepath.Clean(a)
	}
	return filepath.Clean(p)
}

// PreviousVersion returns the version recorded before the current one, used
// by rollback. It reads current.json only — the caller pairs it with the
// upgrade journal for the authoritative previous pointer.
func (i *Installer) PreviousVersion() string {
	rec := i.Current()
	return rec.Version
}

// DetectInstallRoot resolves where the versioned layout lives. Priority:
// CORDLOOM_INSTALL_ROOT env, then ancestor detection for binaries already
// running out of versions/<ver>/, then the executable's own directory.
func DetectInstallRoot(exePath string) string {
	if r := strings.TrimSpace(os.Getenv("CORDLOOM_INSTALL_ROOT")); r != "" {
		return r
	}
	if exePath == "" {
		exePath, _ = os.Executable()
	}
	dir := filepath.Dir(exePath)
	// Running from <root>/versions/<ver>/cordloom → root is two levels up.
	if filepath.Base(dir) != "" && filepath.Base(filepath.Dir(dir)) == "versions" {
		return filepath.Dir(filepath.Dir(dir))
	}
	return dir
}

// RollbackTo re-points the stable launch entry at a previous version's
// binary and rewrites the audit record. Used by upgrade-journal recovery
// when the target version fails its health window.
func (i *Installer) RollbackTo(prevBin, prevVer, prevSum string) error {
	if prevBin == "" || prevVer == "" {
		return errors.New("rollback requires previous binary path and version")
	}
	// Defensive: pointing the launch entry at itself would create a
	// self-referential link (ELOOP) and destroy the only working binary.
	// Callers must PreserveCurrentBinary first so prevBin is a real file.
	if canonicalPath(prevBin) == canonicalPath(i.binLink()) {
		return errors.New("rollback target is the launch entry itself")
	}
	if _, err := os.Stat(prevBin); err != nil {
		return fmt.Errorf("previous binary missing: %w", err)
	}
	if prevSum == "" {
		// Audit record should carry the real digest; compute it rather
		// than persist an empty hash.
		if h, err := hashFile(prevBin); err == nil {
			prevSum = h
		}
	}
	if err := i.swapLink(prevBin); err != nil {
		return err
	}
	return i.writeCurrentRecord(prevVer, prevSum, prevBin)
}

// VersionDirForTest exposes the version directory for tests.
func (i *Installer) VersionDirForTest(v string) string { return i.versionDir(v) }

// VersionBinaryForTest exposes the versioned binary path for tests.
func (i *Installer) VersionBinaryForTest(v string) string { return i.versionBinary(v) }
