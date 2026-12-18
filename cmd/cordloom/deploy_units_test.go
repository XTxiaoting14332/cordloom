package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The shipped systemd units must run the respawn supervisor as the
// service's main process — never the daemon directly — so version swaps,
// startup-crash rollback and health commits work without systemctl
// privileges. Restart=always lets a clean child-initiated exit hand off
// to the swapped version.
func TestDeployUnitsUseSupervisedEntry(t *testing.T) {
	deploy := filepath.Join("..", "..", "deploy")

	svcBytes, err := os.ReadFile(filepath.Join(deploy, "cordloom.service"))
	if err != nil {
		t.Fatal(err)
	}
	svc := string(svcBytes)
	if !strings.Contains(svc, "__supervise --root=") {
		t.Fatal("cordloom.service does not launch via __supervise")
	}
	if !strings.Contains(svc, "Restart=always") {
		t.Fatal("cordloom.service missing Restart=always respawn policy")
	}
	// The daemon must not be the direct ExecStart target anymore.
	for _, line := range strings.Split(svc, "\n") {
		if strings.HasPrefix(strings.TrimSpace(line), "ExecStart=") &&
			!strings.Contains(line, "__supervise") {
			t.Fatalf("direct daemon ExecStart remains: %s", line)
		}
	}

	// install.sh generates BOTH the user and system units — each must use
	// the supervised entry.
	shBytes, err := os.ReadFile(filepath.Join(deploy, "install.sh"))
	if err != nil {
		t.Fatal(err)
	}
	sh := string(shBytes)
	if n := strings.Count(sh, "__supervise --root="); n != 2 {
		t.Fatalf("install.sh supervised ExecStart count=%d want 2 (user+system)", n)
	}
	if n := strings.Count(sh, "Restart=always"); n < 2 {
		t.Fatalf("install.sh Restart=always count=%d want >=2", n)
	}
	if strings.Contains(sh, "Restart=on-failure") {
		t.Fatal("install.sh still ships Restart=on-failure units")
	}
}
