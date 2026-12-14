package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// runLogRecords runs one human message through the scheduler with a JSON
// logger captured in buf, then returns all parsed log records.
func runLogRecords(t *testing.T, handler runtime.MockHandler, msg string) []map[string]any {
	t.Helper()
	ctx := context.Background()
	var buf bytes.Buffer
	_, sched, _, _ := setupSchedulerTest(t, handler)
	sched.SetLogger(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))

	if err := sched.HandleHumanMessage(ctx, "th-1", msg, "m-log-"+msg); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-1")

	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("non-json log line: %q", line)
		}
		out = append(out, rec)
	}
	return out
}

func findRecords(recs []map[string]any, msg string) []map[string]any {
	var out []map[string]any
	for _, r := range recs {
		if r["msg"] == msg {
			out = append(out, r)
		}
	}
	return out
}

func assertRunFields(t *testing.T, rec map[string]any) {
	t.Helper()
	for _, k := range []string{"component", "thread_id", "run_id", "agent_id", "runtime"} {
		if rec[k] == nil || rec[k] == "" {
			t.Fatalf("log record missing field %q: %v", k, rec)
		}
	}
	if rec["component"] != "scheduler" || rec["thread_id"] != "th-1" || rec["runtime"] != "mock" {
		t.Fatalf("unexpected correlation fields: %v", rec)
	}
}

func TestRunLifecycleLogFields(t *testing.T) {
	recs := runLogRecords(t, func(runCtx context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		meta := runtime.TurnMetaFromContext(runCtx)
		if meta.OnApprovalWait != nil {
			meta.OnApprovalWait(true)
			time.Sleep(20 * time.Millisecond)
			meta.OnApprovalWait(false)
		}
		return "完成\n```action\n{\"action\":\"report\",\"summary\":\"ok\"}\n```", nil
	}, "跑一个任务")

	started := findRecords(recs, "run started")
	if len(started) != 1 {
		t.Fatalf("expected one run started record, got %d", len(started))
	}
	assertRunFields(t, started[0])

	waiting := findRecords(recs, "run waiting for approval")
	resolved := findRecords(recs, "run approval resolved")
	if len(waiting) != 1 || len(resolved) != 1 {
		t.Fatalf("expected approval wait+resolve records, got %d/%d", len(waiting), len(resolved))
	}
	for _, r := range append(waiting, resolved...) {
		assertRunFields(t, r)
		if r["run_id"] != started[0]["run_id"] {
			t.Fatalf("approval records not bound to same run_id: %v vs %v", r, started[0])
		}
	}

	finished := findRecords(recs, "run finished")
	if len(finished) != 1 {
		t.Fatalf("expected exactly one final run finished record, got %d", len(finished))
	}
	f := finished[0]
	assertRunFields(t, f)
	if f["status"] != "done" || f["duration_ms"] == nil {
		t.Fatalf("expected status=done with duration_ms, got %v", f)
	}
}

func TestRunFinishedLogClassifications(t *testing.T) {
	cases := []struct {
		name       string
		handler    runtime.MockHandler
		act        func(t *testing.T, sched *Scheduler)
		wantStatus string
	}{
		{
			name: "failed",
			handler: func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
				return "", fmt.Errorf("dial failed token=abcdef123456")
			},
			wantStatus: "failed",
		},
		{
			name: "cancelled",
			handler: func(tCtx context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
				<-tCtx.Done()
				return "", tCtx.Err()
			},
			act: func(t *testing.T, sched *Scheduler) {
				t.Helper()
				// Stop the in-flight turn; runCtx cancellation maps to cancelled.
				deadline := time.Now().Add(5 * time.Second)
				for {
					sched.mu.Lock()
					tc := sched.threads["th-1"]
					running := tc != nil && tc.running && tc.activeRunID != ""
					sched.mu.Unlock()
					if running || time.Now().After(deadline) {
						break
					}
					time.Sleep(10 * time.Millisecond)
				}
				if !sched.StopThread(context.Background(), "th-1") {
					t.Fatal("expected StopThread to stop the active run")
				}
			},
			wantStatus: "cancelled",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			var buf bytes.Buffer
			_, sched, _, _ := setupSchedulerTest(t, tc.handler)
			sched.SetLogger(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))

			if err := sched.HandleHumanMessage(ctx, "th-1", "触发"+tc.name, "m-"+tc.name); err != nil {
				t.Fatal(err)
			}
			if tc.act != nil {
				tc.act(t, sched)
			}
			waitIdle(t, sched, "th-1")

			var finished []map[string]any
			for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
				if line == "" {
					continue
				}
				var rec map[string]any
				if err := json.Unmarshal([]byte(line), &rec); err != nil {
					t.Fatalf("non-json log line: %q", line)
				}
				if rec["msg"] == "run finished" {
					finished = append(finished, rec)
				}
			}
			if len(finished) != 1 {
				t.Fatalf("expected one run finished record, got %d: %s", len(finished), buf.String())
			}
			f := finished[0]
			assertRunFields(t, f)
			if f["status"] != tc.wantStatus {
				t.Fatalf("expected status=%s, got %v", tc.wantStatus, f)
			}
			if tc.name == "failed" {
				errStr, _ := f["error"].(string)
				if strings.Contains(errStr, "abcdef123456") {
					t.Fatalf("credential survived in error field: %v", f)
				}
				if !strings.Contains(errStr, "dial failed") {
					t.Fatalf("expected error context preserved, got %q", errStr)
				}
			}
		})
	}
}
