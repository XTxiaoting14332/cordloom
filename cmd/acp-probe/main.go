package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

type rpcMsg struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   json.RawMessage `json:"error,omitempty"`
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	tmpDir, err := os.MkdirTemp("", "acp-probe-*")
	if err != nil {
		panic(err)
	}
	defer os.RemoveAll(tmpDir)

	cmd := exec.CommandContext(ctx, "agy", "acp")
	cmd.Dir = tmpDir
	stdin, err := cmd.StdinPipe()
	if err != nil {
		panic(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		panic(err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		panic(err)
	}

	if err := cmd.Start(); err != nil {
		fmt.Fprintf(os.Stderr, "failed to start agy acp: %v\n", err)
		os.Exit(1)
	}
	defer func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	}()

	go func() {
		sc := bufio.NewScanner(stderr)
		for sc.Scan() {
			fmt.Printf("[STDERR] %s\n", sc.Text())
		}
	}()

	send := func(v any) {
		b, _ := json.Marshal(v)
		fmt.Printf("[SEND] %s\n", string(b))
		_, _ = stdin.Write(append(b, '\n'))
	}

	lines := make(chan string, 64)
	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for sc.Scan() {
			lines <- sc.Text()
		}
		close(lines)
	}()

	// 1. initialize
	send(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": 1,
			"clientCapabilities": map[string]any{
				"fs": map[string]any{
					"readTextFile":  true,
					"writeTextFile": true,
				},
			},
			"clientInfo": map[string]any{
				"name":    "agent-channel-probe",
				"version": "0.1.0",
			},
		},
	})

	var nextID = 2
	waitForID := func(targetID int) (rpcMsg, error) {
		idStr := fmt.Sprintf("%d", targetID)
		for {
			select {
			case <-ctx.Done():
				return rpcMsg{}, ctx.Err()
			case line, ok := <-lines:
				if !ok {
					return rpcMsg{}, fmt.Errorf("stdout closed")
				}
				fmt.Printf("[RECV] %s\n", line)
				var m rpcMsg
				if err := json.Unmarshal([]byte(line), &m); err != nil {
					continue
				}
				// Handle reverse requests from agent while waiting
				if m.Method != "" && len(m.ID) > 0 && string(m.ID) != "null" {
					switch m.Method {
					case "fs/write_text_file":
						var p struct {
							Path    string `json:"path"`
							Content string `json:"content"`
						}
						_ = json.Unmarshal(m.Params, &p)
						target := p.Path
						if !filepath.IsAbs(target) {
							target = filepath.Join(tmpDir, target)
						}
						_ = os.WriteFile(target, []byte(p.Content), 0o644)
						send(map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(m.ID), "result": map[string]any{}})
					case "fs/read_text_file":
						var p struct {
							Path string `json:"path"`
						}
						_ = json.Unmarshal(m.Params, &p)
						b, _ := os.ReadFile(p.Path)
						send(map[string]any{"jsonrpc": "2.0", "id": json.RawMessage(m.ID), "result": map[string]any{"content": string(b)}})
					case "session/request_permission":
						var p struct {
							Options []struct {
								OptionID string `json:"optionId"`
								Kind     string `json:"kind"`
							} `json:"options"`
						}
						_ = json.Unmarshal(m.Params, &p)
						optID := "allow_once"
						for _, o := range p.Options {
							if strings.Contains(o.Kind, "allow") {
								optID = o.OptionID
								break
							}
						}
						send(map[string]any{
							"jsonrpc": "2.0",
							"id":      json.RawMessage(m.ID),
							"result": map[string]any{
								"outcome": map[string]any{
									"outcome":  "selected",
									"optionId": optID,
								},
							},
						})
					default:
						send(map[string]any{
							"jsonrpc": "2.0",
							"id":      json.RawMessage(m.ID),
							"error":   map[string]any{"code": -32601, "message": "method not found: " + m.Method},
						})
					}
					continue
				}
				if strings.TrimSpace(string(m.ID)) == idStr {
					return m, nil
				}
			}
		}
	}

	initResp, err := waitForID(1)
	if err != nil {
		fmt.Fprintf(os.Stderr, "init wait error: %v\n", err)
		os.Exit(1)
	}
	if len(initResp.Error) > 0 {
		fmt.Printf("initialize error: %s\n", string(initResp.Error))
		return
	}

	// 2. session/new
	newID := nextID
	nextID++
	send(map[string]any{
		"jsonrpc": "2.0",
		"id":      newID,
		"method":  "session/new",
		"params": map[string]any{
			"cwd":        tmpDir,
			"mcpServers": []any{},
			"_meta": map[string]any{
				"systemPrompt": map[string]any{
					"append": "You are a concise probe assistant.",
				},
			},
		},
	})
	newResp, err := waitForID(newID)
	if err != nil {
		fmt.Fprintf(os.Stderr, "session/new wait error: %v\n", err)
		return
	}
	if len(newResp.Error) > 0 {
		fmt.Printf("session/new error: %s\n", string(newResp.Error))
		return
	}
	var newRes struct {
		SessionID string `json:"sessionId"`
	}
	_ = json.Unmarshal(newResp.Result, &newRes)
	if newRes.SessionID == "" {
		fmt.Println("empty sessionId")
		return
	}

	// 3. session/prompt triggering file write and shell command
	promptID := nextID
	nextID++
	send(map[string]any{
		"jsonrpc": "2.0",
		"id":      promptID,
		"method":  "session/prompt",
		"params": map[string]any{
			"sessionId": newRes.SessionID,
			"prompt": []map[string]any{
				{
					"type": "text",
					"text": "Create a file named probe.txt containing 'ok', run `pwd`, and reply with just 'done'.",
				},
			},
		},
	})
	promptResp, err := waitForID(promptID)
	if err != nil {
		fmt.Fprintf(os.Stderr, "session/prompt wait error: %v\n", err)
		return
	}
	fmt.Printf("prompt completed: result=%s error=%s\n", string(promptResp.Result), string(promptResp.Error))
}
