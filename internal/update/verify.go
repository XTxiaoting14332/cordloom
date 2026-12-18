package update

import (
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"strings"
)

// verify.go — integrity + authenticity checks for downloaded release assets.
// Every auto-install candidate MUST pass both:
//  1. SHA256 listed in the release's SHA256SUMS.txt manifest, and
//  2. an ed25519 signature over that manifest made by the project's
//     release-signing key (public half embedded below).
// A release without a valid signature is never auto-installed.

// releasePublicKeyHex is the ed25519 public key whose private half lives
// only in the CI secret CORDLOOM_UPDATE_SIGNING_KEY. It is safe to commit:
// it can verify but never produce signatures.
const releasePublicKeyHex = "4bb412e6955ae9fe38230e53341198d8f81160e3ae4d598e6caba41c18be21cd"

// ReleasePublicKey decodes the embedded release signing public key.
func ReleasePublicKey() (ed25519.PublicKey, error) {
	raw, err := hex.DecodeString(releasePublicKeyHex)
	if err != nil || len(raw) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("bad embedded release public key")
	}
	return ed25519.PublicKey(raw), nil
}

// ParseSHA256SUMS parses `sha256sum` output ("<hex>  <name>" per line,
// optionally a leading "\\" marker for binary mode) into name→hex.
func ParseSHA256SUMS(data []byte) (map[string]string, error) {
	out := make(map[string]string)
	for i, line := range strings.Split(string(data), "\n") {
		line = strings.TrimRight(line, "\r")
		if strings.TrimSpace(line) == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return nil, fmt.Errorf("malformed SHA256SUMS line %d", i+1)
		}
		sum := strings.TrimPrefix(fields[0], "\\")
		if len(sum) != 64 {
			return nil, fmt.Errorf("malformed SHA256SUMS line %d: bad hash", i+1)
		}
		name := strings.TrimLeft(fields[1], "*")
		if _, err := hex.DecodeString(sum); err != nil {
			return nil, fmt.Errorf("malformed SHA256SUMS line %d: %w", i+1, err)
		}
		out[name] = strings.ToLower(sum)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("SHA256SUMS is empty")
	}
	return out, nil
}

// VerifyAssetSHA256 checks fileBytes against the manifest entry for name.
func VerifyAssetSHA256(sums map[string]string, name string, fileBytes []byte) error {
	want, ok := sums[name]
	if !ok {
		return fmt.Errorf("%s not listed in SHA256SUMS", name)
	}
	sum := sha256Sum(fileBytes)
	if sum != want {
		return fmt.Errorf("%s sha256 mismatch: got %s want %s", name, sum, want)
	}
	return nil
}

// VerifyManifestSignature checks that sigBytes is a valid ed25519 signature
// over the raw SHA256SUMS.txt manifest bytes. sigBytes may be raw 64-byte
// (optionally surrounded by whitespace) or base64-encoded; the raw form is
// tried first so a 64-byte signature is never misrouted through base64.
func VerifyManifestSignature(pub ed25519.PublicKey, manifest, sigBytes []byte) error {
	if len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("bad public key size")
	}
	sig := sigBytes
	trimmed := []byte(strings.TrimSpace(string(sigBytes)))
	switch {
	case len(sigBytes) == ed25519.SignatureSize:
		// raw signature, exact length
	case len(trimmed) == ed25519.SignatureSize:
		sig = trimmed // raw signature with surrounding whitespace
	default:
		if decoded, err := base64.StdEncoding.DecodeString(string(trimmed)); err == nil {
			sig = decoded
		}
	}
	if len(sig) != ed25519.SignatureSize {
		return fmt.Errorf("bad signature size %d", len(sig))
	}
	if !ed25519.Verify(pub, manifest, sig) {
		return fmt.Errorf("manifest signature verification failed")
	}
	return nil
}

func sha256Sum(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
