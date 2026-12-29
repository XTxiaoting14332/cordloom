package runtime

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// SummaryCapable is the optional capability a runtime exposes when it can
// produce a stateless plain-text summary through a locally installed CLI
// (reusing that CLI's own login state) instead of a direct provider API
// call. SummarizeInputBudget reports the maximum rune count of input
// Summarize accepts so callers can batch history without silent truncation.
// SummaryAvailable reports whether the installed CLI version supports the
// isolation flags the adapter requires; when it returns false the runtime
// must not attempt Summarize — a read-only sandbox or a prompt instruction
// is not a substitute for disabling tools, MCP, and side-effecting init.
type SummaryCapable interface {
	Summarizer
	SummarizeInputBudget() int
	SummaryAvailable() bool
}

const (
	// summarizeCLIProbeTimeout bounds the one-shot `--help` capability
	// probe run by SummaryAvailable.
	summarizeCLIProbeTimeout = 10 * time.Second
	// summarizeCLIMaxStdout caps bytes read from a summary CLI's stdout so
	// a runaway process cannot exhaust memory before the rune bound applies.
	summarizeCLIMaxStdout = 8 << 20
)

// cliCapabilityProbe caches the result of a one-shot CLI capability check.
// The probe is deliberately cheap (`<cli> --help`-style invocations only,
// never a model call) and runs at most once per runtime instance.
type cliCapabilityProbe struct {
	once sync.Once
	ok   bool
}

// check runs `command probeArgs...` once and reports whether every
// required substring appears in its combined output. Any spawn failure,
// timeout, or missing flag yields false — callers must treat false as
// "this CLI version cannot guarantee the required isolation".
func (p *cliCapabilityProbe) check(command string, probeArgs, required []string) bool {
	p.once.Do(func() {
		p.ok = cliOutputHasAll(command, probeArgs, required)
	})
	return p.ok
}

func cliOutputHasAll(command string, probeArgs, required []string) bool {
	if _, err := exec.LookPath(command); err != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), summarizeCLIProbeTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, command, probeArgs...)
	cmd.Env = os.Environ()
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	if err := cmd.Run(); err != nil {
		return false
	}
	text := out.String()
	for _, flag := range required {
		if !strings.Contains(text, flag) {
			return false
		}
	}
	return true
}

// checkCLISummaryInput applies the shared Summarize input contract: trim,
// reject empty input, and reject payloads beyond SummarizeMaxInputRunes
// instead of silently truncating history the caller believes was sent.
func checkCLISummaryInput(input string) (string, error) {
	input = strings.TrimSpace(input)
	if input == "" {
		return "", errors.New("summarize: empty input")
	}
	if utf8.RuneCountInString(input) > SummarizeMaxInputRunes {
		return "", fmt.Errorf("summarize: input exceeds %d runes", SummarizeMaxInputRunes)
	}
	return input, nil
}

// runCLISummaryCmd executes one short-lived CLI process for summarization:
// prompt material goes through stdin (never argv, so large histories and
// secrets-in-history stay out of the process list), stdout is capped,
// stderr is bounded, the child runs in its own process group, and context
// cancellation or timeout kills the whole group. The caller's cmd must
// already carry its args, Dir, and Env; Stdin/Stdout/Stderr are wired here.
func runCLISummaryCmd(ctx context.Context, cmd *exec.Cmd, stdinText string, maxStdout int64) ([]byte, string, error) {
	if maxStdout <= 0 {
		maxStdout = summarizeCLIMaxStdout
	}
	cmd.Stdin = strings.NewReader(stdinText)
	setProcGroup(cmd)
	// Route stdout through a bounded writer instead of StdoutPipe: exec
	// drains the pipe on its own goroutine and Wait only returns after
	// that copy finishes, so there is no read/Wait race and the cap still
	// bounds memory while the child can always write.
	stdoutBuf := &lockedBuffer{max: int(maxStdout)}
	cmd.Stdout = stdoutBuf
	stderrBuf := &lockedBuffer{max: 64 * 1024}
	cmd.Stderr = stderrBuf

	if err := cmd.Start(); err != nil {
		return nil, "", fmt.Errorf("start %s: %w", cmd.Path, err)
	}
	pgid := cmd.Process.Pid
	tuneChildOOMScore(pgid, 500)

	waitCh := make(chan error, 1)
	doneCh := make(chan struct{})
	go func() {
		waitCh <- cmd.Wait()
		close(doneCh)
	}()
	go func() {
		select {
		case <-ctx.Done():
			killProcessGroup(pgid, doneCh)
		case <-doneCh:
		}
	}()

	waitErr := <-waitCh
	stdout := []byte(stdoutBuf.String())
	stderr := strings.TrimSpace(stderrBuf.String())

	if ctx.Err() != nil {
		return stdout, stderr, ctx.Err()
	}
	if waitErr != nil {
		return stdout, stderr, fmt.Errorf("%s exited: %w", cmd.Path, waitErr)
	}
	return stdout, stderr, nil
}
