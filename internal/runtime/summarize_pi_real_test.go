package runtime

import (
	"context"
	"os"
	"os/exec"
	"testing"
)

// Real-CLI smoke for the pi summarizer: skipped unless
// SUMMARIZE_CLI_REAL=1. The default run only evaluates SummaryAvailable() —
// a cached `pi --help` probe that never reaches the model and costs
// nothing. An actual Summarize call is a paid model invocation and
// additionally requires SUMMARIZE_CLI_REAL_CALL=1.
//
//	SUMMARIZE_CLI_REAL=1 go test ./internal/runtime -run TestPiSummaryReal -v
func TestPiSummaryRealAvailability(t *testing.T) {
	if !cliSummaryReal(t) {
		t.Skip("set SUMMARIZE_CLI_REAL=1")
	}
	pi, err := exec.LookPath("pi")
	if err != nil {
		t.Skip("pi CLI not on PATH")
	}
	rt := NewPiRuntime(PiOptions{Command: pi})
	t.Logf("pi %s SummaryAvailable=%v budget=%d", pi, rt.SummaryAvailable(), rt.SummarizeInputBudget())
}

// TestPiSummaryRealCall performs one real (paid) summarization call.
// Requires SUMMARIZE_CLI_REAL=1 AND SUMMARIZE_CLI_REAL_CALL=1 — never run
// this without authorization.
func TestPiSummaryRealCall(t *testing.T) {
	if !cliSummaryReal(t) || os.Getenv("SUMMARIZE_CLI_REAL_CALL") != "1" {
		t.Skip("set SUMMARIZE_CLI_REAL=1 and SUMMARIZE_CLI_REAL_CALL=1")
	}
	pi, err := exec.LookPath("pi")
	if err != nil {
		t.Skip("pi CLI not on PATH")
	}
	rt := NewPiRuntime(PiOptions{Command: pi})
	if !rt.SummaryAvailable() {
		t.Skip("pi CLI lacks required isolation flags")
	}
	out, err := rt.Summarize(context.Background(), "", "真实冒烟：用户要求实现X，已完成A，待办B。", 500)
	if err != nil {
		t.Logf("pi Summarize error: %v", err)
	} else {
		t.Logf("pi summary: %q", out)
	}
}
