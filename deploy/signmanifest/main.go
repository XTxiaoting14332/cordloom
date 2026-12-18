// Command signmanifest produces the ed25519 signature file that accompanies
// a Cordloom release's SHA256SUMS.txt manifest.
//
// Usage:
//
//	# Generate a new release keypair (one-time setup; private half goes to
//	# the CORDLOOM_UPDATE_SIGNING_KEY repo secret, public half replaces the
//	# embedded constant in internal/update/verify.go):
//	go run ./deploy/signmanifest -genkey
//
//	# Sign a manifest in CI (verifies the key matches the embedded public
//	# key unless -pubkey overrides the expectation, e.g. for rehearsals
//	# with temporary keys):
//	CORDLOOM_UPDATE_SIGNING_KEY=<base64 ed25519 private key> \
//	  go run ./deploy/signmanifest [-pubkey <hex>] <SHA256SUMS.txt>
//
// Writes <manifest>.sig containing the raw 64-byte signature. Daemons
// refuse to auto-install any release whose manifest signature does not
// verify against the embedded public key.
package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"flag"
	"fmt"
	"os"

	"cordloom/internal/update"
)

func main() {
	genKey := flag.Bool("genkey", false, "generate a new ed25519 release keypair and exit")
	pubHex := flag.String("pubkey", "", "expected ed25519 public key hex (default: embedded release key)")
	flag.Parse()

	if *genKey {
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			fmt.Fprintln(os.Stderr, "generate key:", err)
			os.Exit(1)
		}
		fmt.Println("CORDLOOM_UPDATE_SIGNING_KEY (GitHub secret, base64):")
		fmt.Println(base64.StdEncoding.EncodeToString(priv))
		fmt.Println("public key hex (embed as releasePublicKeyHex in internal/update/verify.go):")
		fmt.Println(hex.EncodeToString(pub))
		return
	}

	if flag.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: signmanifest [-pubkey <hex>] <SHA256SUMS.txt>")
		os.Exit(2)
	}
	keyB64 := os.Getenv("CORDLOOM_UPDATE_SIGNING_KEY")
	if keyB64 == "" {
		fmt.Fprintln(os.Stderr, "CORDLOOM_UPDATE_SIGNING_KEY is not set")
		os.Exit(1)
	}
	raw, err := base64.StdEncoding.DecodeString(keyB64)
	if err != nil {
		fmt.Fprintln(os.Stderr, "CORDLOOM_UPDATE_SIGNING_KEY is not valid base64:", err)
		os.Exit(1)
	}
	if len(raw) != ed25519.PrivateKeySize {
		fmt.Fprintf(os.Stderr, "CORDLOOM_UPDATE_SIGNING_KEY must decode to %d bytes, got %d\n", ed25519.PrivateKeySize, len(raw))
		os.Exit(1)
	}
	priv := ed25519.PrivateKey(raw)

	// The signing key MUST correspond to the public key daemons trust.
	// Default expectation is the embedded release key; -pubkey allows
	// offline rehearsals with temporary keys.
	var wantPub ed25519.PublicKey
	if *pubHex != "" {
		b, err := hex.DecodeString(*pubHex)
		if err != nil || len(b) != ed25519.PublicKeySize {
			fmt.Fprintln(os.Stderr, "-pubkey must be a 64-hex-char ed25519 public key")
			os.Exit(2)
		}
		wantPub = ed25519.PublicKey(b)
	} else {
		wantPub, err = update.ReleasePublicKey()
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	gotPub := priv.Public().(ed25519.PublicKey)
	if string(gotPub) != string(wantPub) {
		fmt.Fprintf(os.Stderr, "signing key does not match trusted public key %x (derived %x)\n", wantPub, gotPub)
		os.Exit(1)
	}

	manifest, err := os.ReadFile(flag.Arg(0))
	if err != nil {
		fmt.Fprintln(os.Stderr, "read manifest:", err)
		os.Exit(1)
	}
	sig := ed25519.Sign(priv, manifest)
	out := flag.Arg(0) + ".sig"
	if err := os.WriteFile(out, sig, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, "write signature:", err)
		os.Exit(1)
	}
	fmt.Println("wrote", out)
}
