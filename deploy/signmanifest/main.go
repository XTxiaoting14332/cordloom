// Command signmanifest produces the ed25519 signature file that accompanies
// a Cordloom release's SHA256SUMS.txt manifest.
//
// Usage:
//
//	CORDLOOM_UPDATE_SIGNING_KEY=<base64 ed25519 private key> \
//	  go run ./deploy/signmanifest dist-release/SHA256SUMS.txt
//
// Writes <manifest>.sig containing the raw 64-byte signature. The matching
// public key is embedded in internal/update/verify.go; daemons refuse to
// auto-install any release whose manifest signature does not verify.
package main

import (
	"crypto/ed25519"
	"encoding/base64"
	"fmt"
	"os"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: signmanifest <SHA256SUMS.txt>")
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
	manifest, err := os.ReadFile(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, "read manifest:", err)
		os.Exit(1)
	}
	sig := ed25519.Sign(ed25519.PrivateKey(raw), manifest)
	out := os.Args[1] + ".sig"
	if err := os.WriteFile(out, sig, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, "write signature:", err)
		os.Exit(1)
	}
	fmt.Println("wrote", out)
}
