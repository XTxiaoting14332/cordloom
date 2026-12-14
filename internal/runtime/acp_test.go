package runtime

import (
	"encoding/json"
	"testing"

	"cordloom/internal/approval"
)

func TestInferACPClassifyInputsAndToolLabel(t *testing.T) {
	// 1. Missing kind with command in rawInput -> inferred as shell, not "未知敏感操作 (): ()"
	cmdInfo := acpToolCallInfo{
		Title:    "[tool]",
		RawInput: json.RawMessage(`{"command":"go test ./internal/scheduler/..."}`),
	}
	kind, target, isPath := inferACPClassifyInputs(cmdInfo)
	if kind != "shell" || target != "go test ./internal/scheduler/..." || isPath {
		t.Fatalf("unexpected shell inference: kind=%q target=%q isPath=%v", kind, target, isPath)
	}
	if dec, _ := approval.Classify("accept-edits", kind, target, true); dec != approval.Allow {
		t.Fatalf("expected safe go test command to be allowed, got %s", dec)
	}
	if got := formatACPToolLabel(cmdInfo, "/tmp/ws"); got != "go test ./internal/scheduler/..." {
		t.Fatalf("unexpected label for [tool] placeholder: %q", got)
	}

	// 2. Missing kind with file_path + replacement -> inferred as write, inside workspace allowed
	editInfo := acpToolCallInfo{
		Name:     "edit_file",
		RawInput: json.RawMessage(`{"file_path":"/tmp/ws/internal/scheduler/progress.go","replacement":"ok"}`),
	}
	kind, target, isPath = inferACPClassifyInputs(editInfo)
	if kind != "write" || target != "/tmp/ws/internal/scheduler/progress.go" || !isPath {
		t.Fatalf("unexpected write inference: kind=%q target=%q isPath=%v", kind, target, isPath)
	}
	if got := formatACPToolLabel(editInfo, "/tmp/ws"); got != "edit_file: internal/scheduler/progress.go" {
		t.Fatalf("unexpected edit label: %q", got)
	}

	// 3. Read-only search tool
	searchInfo := acpToolCallInfo{
		Kind:     "other",
		Title:    "grep_search",
		RawInput: json.RawMessage(`{"pattern":"turnProgress"}`),
	}
	kind, target, isPath = inferACPClassifyInputs(searchInfo)
	if kind != "search" || target != "turnProgress" || isPath {
		t.Fatalf("unexpected search inference: kind=%q target=%q isPath=%v", kind, target, isPath)
	}
	if dec, _ := approval.Classify("accept-edits", kind, target, true); dec != approval.Allow {
		t.Fatalf("expected search tool to be allowed, got %s", dec)
	}
}

func TestACPNotificationToolCallCache(t *testing.T) {
	a := &ACPRuntime{}
	p := &acpProc{activeWS: "/tmp/ws"}
	var events []Event
	p.activeOnEvent = func(ev Event) {
		events = append(events, ev)
	}

	// Initial tool_call has details; subsequent tool_call_update only has toolCallId + status
	p1, _ := json.Marshal(map[string]any{
		"update": map[string]any{
			"sessionUpdate": "tool_call",
			"toolCallId":    "tc-1",
			"title":         "run_command",
			"kind":          "execute",
			"rawInput":      map[string]any{"command": "go test ./..."},
			"status":        "pending",
		},
	})
	a.handleNotification(p, rpcEnvelope{Method: "session/update", Params: p1})

	p2, _ := json.Marshal(map[string]any{
		"update": map[string]any{
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "tc-1",
			"title":         "[tool]",
			"status":        "in_progress",
		},
	})
	a.handleNotification(p, rpcEnvelope{Method: "session/update", Params: p2})

	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
	if events[1].Text != "run_command: go test ./... (in_progress)" {
		t.Fatalf("expected cached tool details preserved, got %q", events[1].Text)
	}
}

func TestSliceTextLinesPagination(t *testing.T) {
	src := "L1\nL2\nL3\nL4\nL5"
	if got := sliceTextLines(src, 0, 0); got != src {
		t.Fatalf("expected full content, got %q", got)
	}
	if got := sliceTextLines(src, 1, 2); got != "L1\nL2" {
		t.Fatalf("expected first 2 lines, got %q", got)
	}
	if got := sliceTextLines(src, 3, 2); got != "L3\nL4" {
		t.Fatalf("expected lines 3..4, got %q", got)
	}
	if got := sliceTextLines(src, 10, 5); got != "" {
		t.Fatalf("expected empty past EOF, got %q", got)
	}
}

func TestACPToolOutputAndFallbackSummary(t *testing.T) {
	a := NewACPRuntime(ACPOptions{Command: "fake"})
	p := &acpProc{}
	var events []Event
	p.activeOnEvent = func(ev Event) {
		events = append(events, ev)
	}

	p1, _ := json.Marshal(map[string]any{
		"update": map[string]any{
			"sessionUpdate": "tool_call_update",
			"toolCallId":    "tc-shell",
			"title":         "Read shell",
			"rawInput":      map[string]any{"shell_id": "sh-1"},
			"status":        "in_progress",
			"rawOutput":     map[string]any{"stdout": "line1\nPASS"},
		},
	})
	a.handleNotification(p, rpcEnvelope{Method: "session/update", Params: p1})

	if len(events) != 2 {
		t.Fatalf("expected tool + tool_output events, got %d: %+v", len(events), events)
	}
	if events[0].Kind != "tool" || events[0].Text != "Read shell: sh-1 (in_progress)" {
		t.Fatalf("unexpected tool event: %+v", events[0])
	}
	if events[1].Kind != "tool_output" || events[1].Text != "line1\nPASS" {
		t.Fatalf("unexpected tool_output event: %+v", events[1])
	}
}
