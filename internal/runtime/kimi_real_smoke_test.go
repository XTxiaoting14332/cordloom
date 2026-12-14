package runtime

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"
)

// Real-CLI smoke: skipped unless KIMI_REAL=1 and a kimi binary is on PATH.
// Run: KIMI_REAL=1 go test ./internal/runtime -run TestKimiReal -v
func TestKimiRealModelDiscovery(t *testing.T) {
	if os.Getenv("KIMI_REAL") != "1" {
		t.Skip("set KIMI_REAL=1")
	}
	kimi, err := exec.LookPath("kimi")
	if err != nil {
		t.Skip("kimi CLI not on PATH")
	}
	d := NewModelDiscoverer(ModelDiscovererOptions{
		KimiCommand:  kimi,
		KimiArgs:     []string{"acp"},
		TTL:          time.Minute,
		ProbeTimeout: 30 * time.Second,
	})
	res, err := d.Discover(context.Background(), "kimi", true)
	if err != nil {
		t.Fatalf("discover kimi: %v", err)
	}
	t.Logf("default=%s models=%d", res.DefaultModel, len(res.Models))
	for _, m := range res.Models[:min(5, len(res.Models))] {
		t.Logf("  %s default=%v efforts=%v", m.ID, m.IsDefault, m.Efforts)
	}
	if len(res.Models) == 0 {
		t.Fatal("no models")
	}
}
