package runtime

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"

	"cordloom/internal/store"
)

// ClaudeRuntime drives `claude -p --output-format stream-json --verbose` non-interactively.
type ClaudeRuntime struct {
	command string
	seq     atomic.Int64

	mu       sync.Mutex
	sessions map[string]*claudeSess
}

type claudeSess struct {
	localID    string
	claudeID   string
	agent      store.Agent
	thread     store.Thread
	initPrompt string

	pgid int
	done chan struct{}
}

func NewClaudeRuntime(command string) *ClaudeRuntime {
	if command == "" {
		command = "claude"
	}
	return &ClaudeRuntime{
		command:  command,
		sessions: make(map[string]*claudeSess),
	}
}

func (c *ClaudeRuntime) EnsureSession(_ context.Context, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	id := fmt.Sprintf("claude-pending-%d", c.seq.Add(1))
	c.mu.Lock()
	c.sessions[id] = &claudeSess{
		localID:    id,
		agent:      agent,
		thread:     thread,
		initPrompt: initPrompt,
	}
	c.mu.Unlock()
	return id, nil
}

func (c *ClaudeRuntime) ResumeSession(_ context.Context, sessionID string, agent store.Agent, thread store.Thread, initPrompt string) (string, error) {
	c.mu.Lock()
	c.sessions[sessionID] = &claudeSess{
		localID:    sessionID,
		claudeID:   sessionID,
		agent:      agent,
		thread:     thread,
		initPrompt: initPrompt,
	}
	c.mu.Unlock()
	return sessionID, nil
}

func (c *ClaudeRuntime) BuildArgs(agent store.Agent, resumeID, initPrompt string) []string {
	args := []string{"-p", "--output-format", "stream-json", "--verbose"}

	switch agent.Mode {
	case "plan":
		args = append(args, "--permission-mode", "plan")
	case "auto":
		args = append(args, "--permission-mode", "bypassPermissions", "--allow-dangerously-skip-permissions")
	default: // accept-edits or fallback
		args = append(args, "--permission-mode", "acceptEdits")
	}

	if agent.Model != "" {
		args = append(args, "--model", agent.Model)
	}
	if agent.Effort != "" {
		args = append(args, "--effort", agent.Effort)
	}
	if resumeID != "" {
		args = append(args, "--resume", resumeID)
	} else if strings.TrimSpace(initPrompt) != "" {
		args = append(args, "--append-system-prompt", initPrompt)
	}
	return args
}

func (c *ClaudeRuntime) RunTurn(ctx context.Context, sessionID, prompt string, onEvent func(Event)) (string, error) {
	c.mu.Lock()
	sess, ok := c.sessions[sessionID]
	c.mu.Unlock()
	if !ok {
		return "", fmt.Errorf("claude session %s not found", sessionID)
	}

	agent := sess.agent
	if agent.Mode != "plan" {
		if meta := TurnMetaFromContext(ctx); meta.IsBypass != nil && meta.IsBypass() {
			agent.Mode = "auto"
		}
	}
	args := c.BuildArgs(agent, sess.claudeID, sess.initPrompt)
	cmd := exec.Command(c.command, args...)
	if sess.thread.WorkspacePath != "" {
		cmd.Dir = sess.thread.WorkspacePath
	}
	cmd.Stdin = strings.NewReader(prompt)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

	if err := cmd.Start(); err != nil {
		return "", fmt.Errorf("start claude: %w", err)
	}
	pgid := cmd.Process.Pid
	tuneChildOOMScore(cmd.Process.Pid, 500)
	doneCh := make(chan struct{})

	c.mu.Lock()
	sess.pgid = pgid
	sess.done = doneCh
	c.mu.Unlock()

	cancelWatcher := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			killProcessGroup(pgid, doneCh)
		case <-cancelWatcher:
		}
	}()

	var finalText string
	var resolvedID string
	var usageJSON string
	var turnErrMsg string
	var authErrMsg string

	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		sid, events, usage, errText, isAuth := parseClaudeStreamLineAll(line)
		if sid != "" && resolvedID == "" {
			resolvedID = sid
			c.mu.Lock()
			sess.claudeID = sid
			c.sessions[sid] = sess
			c.mu.Unlock()
			if onEvent != nil {
				onEvent(Event{Kind: "session_id", Text: sid})
			}
		}
		if errText != "" {
			turnErrMsg = errText
			if isAuth {
				authErrMsg = errText
			}
		}
		for _, ev := range events {
			if ev.Kind == "text" && ev.Text != "" {
				finalText = ev.Text
			}
			if onEvent != nil {
				onEvent(ev)
			}
		}
		if usage != "" {
			usageJSON = usage
		}
	}

	waitErr := cmd.Wait()
	close(doneCh)
	close(cancelWatcher)

	if authErrMsg != "" || isAuthErrorText(stderrBuf.String()) {
		msg := authErrMsg
		if msg == "" {
			msg = strings.TrimSpace(stderrBuf.String())
		}
		return "", fmt.Errorf("%w: %s", ErrAuthRequired, msg)
	}
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if turnErrMsg != "" {
		return "", fmt.Errorf("claude error: %s", turnErrMsg)
	}
	if waitErr != nil {
		return "", fmt.Errorf("claude exec failed: %w (%s)", waitErr, strings.TrimSpace(stderrBuf.String()))
	}
	if usageJSON != "" && onEvent != nil {
		onEvent(Event{Kind: "usage", Text: usageJSON})
	}
	return strings.TrimSpace(finalText), nil
}

func (c *ClaudeRuntime) Cancel(sessionID string) error {
	c.mu.Lock()
	sess := c.sessions[sessionID]
	c.mu.Unlock()
	if sess != nil && sess.pgid > 0 {
		killProcessGroup(sess.pgid, sess.done)
	}
	return nil
}

// ParseClaudeStreamJSONLine parses one `claude -p --output-format stream-json --verbose` JSONL line.
func ParseClaudeStreamJSONLine(line string) (sessionID, kind, text, usageJSON, errText string, isAuth bool) {
	sid, events, usage, errTxt, auth := parseClaudeStreamLineAll(line)
	if len(events) > 0 {
		kind = events[0].Kind
		text = events[0].Text
	}
	return sid, kind, text, usage, errTxt, auth
}

func parseClaudeStreamLineAll(line string) (sessionID string, events []Event, usageJSON, errText string, isAuth bool) {
	var raw map[string]any
	if err := json.Unmarshal([]byte(line), &raw); err != nil {
		return "", nil, "", "", false
	}
	if sid, ok := raw["session_id"].(string); ok {
		sessionID = strings.TrimSpace(sid)
	}
	typ, _ := raw["type"].(string)

	switch typ {
	case "assistant":
		msg, _ := raw["message"].(map[string]any)
		if msg == nil {
			break
		}
		content, _ := msg["content"].([]any)
		for _, item := range content {
			blk, _ := item.(map[string]any)
			if blk == nil {
				continue
			}
			bType, _ := blk["type"].(string)
			switch bType {
			case "text":
				if txt, ok := blk["text"].(string); ok && txt != "" {
					events = append(events, Event{Kind: "text", Text: txt})
				}
			case "tool_use":
				name, _ := blk["name"].(string)
				summary := summarizeToolInput(blk["input"])
				if summary != "" {
					events = append(events, Event{Kind: "tool", Text: fmt.Sprintf("%s(%s)", name, summary)})
				} else if name != "" {
					events = append(events, Event{Kind: "tool", Text: name})
				}
			}
		}
	case "result":
		isErr, _ := raw["is_error"].(bool)
		resTxt, _ := raw["result"].(string)
		if u, ok := raw["usage"]; ok && u != nil {
			if b, err := json.Marshal(u); err == nil {
				usageJSON = string(b)
			}
		}
		if isErr {
			errText = resTxt
			if errText == "" {
				if errs, ok := raw["errors"].([]any); ok && len(errs) > 0 {
					errText = fmt.Sprint(errs[0])
				}
			}
			isAuth = isAuthErrorText(errText)
		} else if strings.TrimSpace(resTxt) != "" {
			events = append(events, Event{Kind: "text", Text: resTxt})
		}
	}
	return sessionID, events, usageJSON, errText, isAuth
}

func summarizeToolInput(v any) string {
	m, _ := v.(map[string]any)
	if len(m) == 0 {
		return ""
	}
	for _, k := range []string{"command", "file_path", "path", "pattern", "query"} {
		if val, ok := m[k].(string); ok && val != "" {
			val = strings.TrimSpace(val)
			if len(val) > 60 {
				val = val[:60] + "..."
			}
			return val
		}
	}
	return ""
}
