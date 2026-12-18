package update

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"strings"
	"testing"
)

func testManifest(t *testing.T, sums map[string]string) []byte {
	t.Helper()
	var b strings.Builder
	for name, sum := range sums {
		b.WriteString(sum + "  " + name + "\n")
	}
	return []byte(b.String())
}

func TestParseSHA256SUMS(t *testing.T) {
	m, err := ParseSHA256SUMS([]byte("abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789  cordloom-linux-amd64\n"))
	if err != nil {
		t.Fatal(err)
	}
	if m["cordloom-linux-amd64"] != "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789" {
		t.Fatalf("bad parse: %v", m)
	}
	for _, bad := range []string{"", "nothex  file\n", "abc  file\n", "zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz  file\n"} {
		if _, err := ParseSHA256SUMS([]byte(bad)); err == nil {
			t.Errorf("ParseSHA256SUMS(%q) should fail", bad)
		}
	}
}

func TestVerifyAssetSHA256(t *testing.T) {
	content := []byte("fake-binary-bytes")
	sum := sha256Sum(content)
	sums := map[string]string{"cordloom-linux-amd64": sum}
	if err := VerifyAssetSHA256(sums, "cordloom-linux-amd64", content); err != nil {
		t.Fatalf("valid asset rejected: %v", err)
	}
	if err := VerifyAssetSHA256(sums, "cordloom-linux-amd64", []byte("tampered")); err == nil {
		t.Fatal("tampered asset accepted")
	}
	if err := VerifyAssetSHA256(sums, "cordloom-darwin-arm64", content); err == nil {
		t.Fatal("unlisted asset accepted")
	}
}

func TestVerifyManifestSignature(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	manifest := []byte("deadbeef  cordloom-linux-amd64\n")
	sig := ed25519.Sign(priv, manifest)

	if err := VerifyManifestSignature(pub, manifest, sig); err != nil {
		t.Fatalf("valid signature rejected: %v", err)
	}
	// base64-encoded signature also accepted
	if err := VerifyManifestSignature(pub, manifest, []byte(base64.StdEncoding.EncodeToString(sig))); err != nil {
		t.Fatalf("base64 signature rejected: %v", err)
	}
	// wrong key
	_, otherPriv, _ := ed25519.GenerateKey(rand.Reader)
	badSig := ed25519.Sign(otherPriv, manifest)
	if err := VerifyManifestSignature(pub, manifest, badSig); err == nil {
		t.Fatal("signature from wrong key accepted")
	}
	// tampered manifest
	if err := VerifyManifestSignature(pub, []byte("cafe  cordloom-linux-amd64\n"), sig); err == nil {
		t.Fatal("signature over different manifest accepted")
	}
	// truncated signature
	if err := VerifyManifestSignature(pub, manifest, sig[:32]); err == nil {
		t.Fatal("truncated signature accepted")
	}
}

func TestSignManifestRoundTrip(t *testing.T) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pub := priv.Public().(ed25519.PublicKey)
	manifest := testManifest(t, map[string]string{
		"cordloom-linux-amd64": strings.Repeat("a", 64),
	})
	sig := SignManifest(priv, manifest)
	if err := VerifyManifestSignature(pub, manifest, sig); err != nil {
		t.Fatalf("SignManifest output does not verify: %v", err)
	}
}
