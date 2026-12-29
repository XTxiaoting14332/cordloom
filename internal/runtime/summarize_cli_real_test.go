package runtime

import (
	"context"
	"os"
	"os/exec"
	"testing"
)

// Real-CLI smoke: skipped unless SUMMARIZE_CLI_REAL=1. The default run only
// evaluates SummaryAvailable() — a cached `<cli> --help` probe that never
// reaches the model and costs nothing. An actual Summarize call is a paid
// model invocation and additionally requires SUMMARIZE_CLI_REAL_CALL=1.
//
//	SUMMARIZE_CLI_REAL=1 go test ./internal/runtime -run TestCLISummaryReal -v
func cliSummaryReal(t *testing.T) bool {
	t.Helper()
	return os.Getenv("SUMMARIZE_CLI_REAL") == "1"
}

func TestCLISummaryRealAvailability(t *testing.T) {
	if !cliSummaryReal(t) {
		t.Skip("set SUMMARIZE_CLI_REAL=1")
	}

	if claude, err := exec.LookPath("claude"); err == nil {
		cr := NewClaudeRuntime(ClaudeOptions{Command: claude})
		t.Logf("claude SummaryAvailable=%v budget=%d", cr.SummaryAvailable(), cr.SummarizeInputBudget())
	} else {
		t.Log("claude not on PATH")
	}

	if codex, err := exec.LookPath("codex"); err == nil {
		cr := NewCodexRuntime(codex)
		t.Logf("codex SummaryAvailable=%v budget=%d", cr.SummaryAvailable(), cr.SummarizeInputBudget())
	} else {
		t.Log("codex not on PATH")
	}
}

// TestCLISummaryRealCall performs one real (paid) summarization call per
// available CLI. Requires SUMMARIZE_CLI_REAL=1 AND
// SUMMARIZE_CLI_REAL_CALL=1 — never run this without authorization.
func TestCLISummaryRealCall(t *testing.T) {
	if !cliSummaryReal(t) || os.Getenv("SUMMARIZE_CLI_REAL_CALL") != "1" {
		t.Skip("set SUMMARIZE_CLI_REAL=1 and SUMMARIZE_CLI_REAL_CALL=1")
	}

	if claude, err := exec.LookPath("claude"); err == nil {
		cr := NewClaudeRuntime(ClaudeOptions{Command: claude})
		if cr.SummaryAvailable() {
			out, err := cr.Summarize(context.Background(), "", "真实冒烟：用户要求实现X，已完成A，待办B。", 500)
			if err != nil {
				t.Logf("claude Summarize error: %v", err)
			} else {
				t.Logf("claude summary: %q", out)
			}
		}
	}
	if codex, err := exec.LookPath("codex"); err == nil {
		cr := NewCodexRuntime(codex)
		if cr.SummaryAvailable() {
			out, err := cr.Summarize(context.Background(), "", "真实冒烟：用户要求实现X，已完成A，待办B。", 500)
			if err != nil {
				t.Logf("codex Summarize error: %v", err)
			} else {
				t.Logf("codex summary: %q", out)
			}
		}
	}
}
