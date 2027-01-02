package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"cordloom/internal/config"
)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	info, err := os.Stat(filepath.Dir(dbPath))
	if err != nil {
		t.Fatalf("stat db dir: %v", err)
	}
	if info.Mode().Perm() != 0o700 {
		t.Fatalf("expected db dir mode 0700, got %04o", info.Mode().Perm())
	}
	return st
}

func TestSeedIdempotentDedupeAndRecovery(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	cfg := &config.Config{
		Defaults: config.Defaults{
			MaxConcurrentRuns:  1,
			MaxIdleACPProcs:    1,
			TurnBudget:         12,
			TurnTimeoutMin:     15,
			ApprovalTimeoutMin: 5,
			ACPIdleTimeoutMin:  10,
		},
		SeedChannels: []config.SeedChannel{
			{DiscordChannelID: "dc-1", Name: "proj-a"},
		},
	}

	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	agents, err := st.ListAgents(ctx, true)
	if err != nil || len(agents) != 3 {
		t.Fatalf("expected 3 seeded agents, got %d err=%v", len(agents), err)
	}

	// Referenced agent cannot be deleted.
	if err := st.DeleteAgent(ctx, "planner"); !errors.Is(err, ErrAgentInUse) {
		t.Fatalf("expected ErrAgentInUse, got %v", err)
	}

	// Create thread & test message deduplication.
	th := Thread{
		ID:              "th-1",
		ChannelID:       "ch-1",
		DiscordThreadID: "dth-1",
		Title:           "hello",
		WorkspacePath:   "/tmp/ws-1",
		WorkspaceType:   "empty",
		Status:          "open",
		TurnBudget:      12,
	}
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatalf("create thread: %v", err)
	}

	m1, inserted, err := st.InsertMessage(ctx, Message{
		ThreadID:     "th-1",
		AuthorType:   "human",
		AuthorID:     "u-1",
		Kind:         "speech",
		Content:      "do work",
		DiscordMsgID: "dmsg-100",
	})
	if err != nil || !inserted || m1.ID == 0 {
		t.Fatalf("first insert failed: inserted=%v err=%v", inserted, err)
	}
	_, inserted2, err := st.InsertMessage(ctx, Message{
		ThreadID:     "th-1",
		AuthorType:   "human",
		AuthorID:     "u-1",
		Kind:         "speech",
		Content:      "do work",
		DiscordMsgID: "dmsg-100",
	})
	if err != nil || inserted2 {
		t.Fatalf("expected duplicate discord_msg_id to be ignored, inserted=%v err=%v", inserted2, err)
	}

	// Messages without discord_msg_id should not collide.
	_, insA, err := st.InsertMessage(ctx, Message{ThreadID: "th-1", AuthorType: "agent", AuthorID: "planner", Kind: "speech", Content: "a"})
	_, insB, err := st.InsertMessage(ctx, Message{ThreadID: "th-1", AuthorType: "agent", AuthorID: "executor", Kind: "speech", Content: "b"})
	if err != nil || !insA || !insB {
		t.Fatalf("expected empty discord_msg_id inserts to succeed: %v %v %v", insA, insB, err)
	}

	// Create a running run and pending approval, then test recovery.
	if err := st.CreateRun(ctx, Run{
		ID:           "run-1",
		ThreadID:     "th-1",
		AgentID:      "planner",
		TriggerMsgID: 0, // older than m1.ID so m1 counts as unconsumed
		Status:       "running",
	}); err != nil {
		t.Fatalf("create run: %v", err)
	}
	if err := st.CreateApproval(ctx, Approval{
		ID:         "app-1",
		RunID:      "run-1",
		ThreadID:   "th-1",
		ActionDesc: "git push",
		RiskLevel:  "high",
		Status:     "pending",
	}); err != nil {
		t.Fatalf("create approval: %v", err)
	}

	rec, err := st.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	if rec.InterruptedRuns != 1 || len(rec.CancelledApprovals) != 1 || len(rec.UnconsumedThreads) != 1 {
		t.Fatalf("unexpected recovery result: %+v", rec)
	}

	// Atomic approval decision race: second decision must return ErrAlreadyDecided.
	if err := st.CreateApproval(ctx, Approval{
		ID:         "app-2",
		RunID:      "run-1",
		ThreadID:   "th-1",
		ActionDesc: "rm file",
		RiskLevel:  "high",
		Status:     "pending",
	}); err != nil {
		t.Fatalf("create app-2: %v", err)
	}
	if _, err := st.DecideApproval(ctx, "app-2", "approved"); err != nil {
		t.Fatalf("first decide: %v", err)
	}
	if _, err := st.DecideApproval(ctx, "app-2", "rejected"); !errors.Is(err, ErrAlreadyDecided) {
		t.Fatalf("expected ErrAlreadyDecided, got %v", err)
	}

	// Verify GetPendingApprovalByThread and BaseRef/CopyFiles/SetupCmd fields
	_ = st.CreateApproval(ctx, Approval{
		ID:         "app-3",
		RunID:      "run-1",
		ThreadID:   "th-1",
		ActionDesc: "push branch",
		RiskLevel:  "high",
		Status:     "pending",
	})
	pend, err := st.GetPendingApprovalByThread(ctx, "th-1")
	if err != nil || pend == nil || pend.ID != "app-3" {
		t.Fatalf("expected app-3 pending, got %+v err=%v", pend, err)
	}

	// Verify Agent.Effort create, get, list, and update
	if err := st.CreateAgent(ctx, Agent{
		ID:         "eff-agent",
		Name:       "强思考角色",
		RolePrompt: "test effort",
		Runtime:    "codex",
		Model:      "gpt-6.3-astra",
		Effort:     "xhigh",
		Mode:       "plan",
		APIBaseURL: "https://proxy.example.com/v1",
		APIKey:     "sk-test-secret",
		Enabled:    true,
	}); err != nil {
		t.Fatalf("create eff-agent: %v", err)
	}
	gotAg, err := st.GetAgent(ctx, "eff-agent")
	if err != nil || gotAg.Effort != "xhigh" || gotAg.APIBaseURL != "https://proxy.example.com/v1" || gotAg.APIKey != "sk-test-secret" {
		t.Fatalf("expected effort and api creds, got %+v err=%v", gotAg, err)
	}
	gotAg.Effort = "high"
	gotAg.APIBaseURL = "https://proxy2.example.com/v1"
	if err := st.UpdateAgent(ctx, gotAg); err != nil {
		t.Fatalf("update eff-agent: %v", err)
	}
	gotByName, err := st.GetAgentByName(ctx, "强思考角色")
	if err != nil || gotByName.Effort != "high" || gotByName.APIBaseURL != "https://proxy2.example.com/v1" {
		t.Fatalf("expected updated effort/base_url, got %+v err=%v", gotByName, err)
	}
}

func TestPaginationAndBatchSettings(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	// Threads with explicit updated_at to control ordering, incl. a timestamp tie.
	base := int64(1_700_000_000)
	for i := 0; i < 5; i++ {
		th := Thread{
			ID:              fmt.Sprintf("th-%d", i+1),
			ChannelID:       "ch-1",
			DiscordThreadID: fmt.Sprintf("dth-%d", i+1),
			Title:           fmt.Sprintf("t%d", i+1),
			WorkspacePath:   "/tmp/ws",
			WorkspaceType:   "empty",
			Status:          "open",
			TurnBudget:      12,
			UpdatedAt:       base + int64(i),
			CreatedAt:       base,
		}
		if err := st.CreateThread(ctx, th); err != nil {
			t.Fatalf("create thread %d: %v", i, err)
		}
	}
	// Force a tie: th-1 and th-2 share updated_at; id DESC must break the tie.
	if _, err := st.db.ExecContext(ctx, "UPDATE threads SET updated_at = ? WHERE id IN ('th-1','th-2')", base+10); err != nil {
		t.Fatal(err)
	}

	page1, more, err := st.ListThreadsPage(ctx, nil, 2)
	if err != nil || !more || len(page1) != 2 {
		t.Fatalf("threads page1: len=%d more=%v err=%v", len(page1), more, err)
	}
	if page1[0].ID != "th-2" || page1[1].ID != "th-1" {
		t.Fatalf("expected id DESC tie-break th-2,th-1 got %s,%s", page1[0].ID, page1[1].ID)
	}
	last := page1[len(page1)-1]
	page2, more2, err := st.ListThreadsPage(ctx, &ThreadCursor{UpdatedAt: last.UpdatedAt, ID: last.ID}, 2)
	if err != nil || !more2 || len(page2) != 2 {
		t.Fatalf("threads page2: len=%d more=%v err=%v", len(page2), more2, err)
	}
	page3, more3, err := st.ListThreadsPage(ctx, &ThreadCursor{UpdatedAt: page2[1].UpdatedAt, ID: page2[1].ID}, 2)
	if err != nil || more3 || len(page3) != 1 {
		t.Fatalf("threads page3: len=%d more=%v err=%v", len(page3), more3, err)
	}

	// Runs: thread filter + started_at ordering with queued (0) runs last.
	for i := 0; i < 3; i++ {
		if err := st.CreateRun(ctx, Run{ID: fmt.Sprintf("run-a-%d", i), ThreadID: "th-1", AgentID: "planner", Status: "done", StartedAt: base + int64(i)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.CreateRun(ctx, Run{ID: "run-a-q", ThreadID: "th-1", AgentID: "planner", Status: "queued"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{ID: "run-b-1", ThreadID: "th-2", AgentID: "planner", Status: "done", StartedAt: base + 100}); err != nil {
		t.Fatal(err)
	}
	runs, more, err := st.ListRunsPage(ctx, "th-1", nil, 2)
	if err != nil || !more || len(runs) != 2 {
		t.Fatalf("runs th-1 page1: len=%d more=%v err=%v", len(runs), more, err)
	}
	if runs[0].ID != "run-a-2" {
		t.Fatalf("expected newest run-a-2 first, got %s", runs[0].ID)
	}
	// Cursor continues strictly older; queued run (started_at=0) lands on last page.
	cur := &RunCursor{StartedAt: runs[1].StartedAt, ID: runs[1].ID}
	runs2, more2, err := st.ListRunsPage(ctx, "th-1", cur, 2)
	if err != nil || more2 || len(runs2) != 2 {
		t.Fatalf("runs page2: len=%d more=%v err=%v", len(runs2), more2, err)
	}
	if runs2[0].ID != "run-a-0" || runs2[1].ID != "run-a-q" {
		t.Fatalf("expected page2 [run-a-0 run-a-q] (started_at DESC, queued last), got %s,%s", runs2[0].ID, runs2[1].ID)
	}
	all := append(append([]Run{}, runs...), runs2...)
	seen := map[string]bool{}
	for _, r := range all {
		seen[r.ID] = true
	}
	for _, want := range []string{"run-a-0", "run-a-1", "run-a-2", "run-a-q"} {
		if !seen[want] {
			t.Fatalf("missing run %s in paged results: %+v", want, all)
		}
	}
	// Global (no thread filter) includes th-2 run.
	global, _, err := st.ListRunsPage(ctx, "", nil, 100)
	if err != nil {
		t.Fatal(err)
	}
	foundB := false
	for _, r := range global {
		if r.ID == "run-b-1" {
			foundB = true
		}
	}
	if !foundB {
		t.Fatal("expected run-b-1 in unfiltered runs")
	}

	// Messages: before_id paging returns ASC pages ending below cursor.
	for i := 0; i < 5; i++ {
		if _, _, err := st.InsertMessage(ctx, Message{ThreadID: "th-1", AuthorType: "human", AuthorID: "u", Kind: "speech", Content: fmt.Sprintf("m%d", i)}); err != nil {
			t.Fatal(err)
		}
	}
	// 5 messages m0..m4 (ids 1..5): page1 limit 3 -> newest three ASC
	// [m2,m3,m4]; page2 before first id of page1 -> remaining [m0,m1].
	mPage1, mMore, err := st.ListThreadMessagesBefore(ctx, "th-1", 0, 3)
	if err != nil || !mMore || len(mPage1) != 3 {
		t.Fatalf("messages page1: len=%d more=%v err=%v", len(mPage1), mMore, err)
	}
	for i, want := range []string{"m2", "m3", "m4"} {
		if mPage1[i].Content != want || mPage1[i].ID != int64(i+3) {
			t.Fatalf("messages page1[%d] = %+v, want content %s id %d", i, mPage1[i], want, i+3)
		}
	}
	mPage2, mMore2, err := st.ListThreadMessagesBefore(ctx, "th-1", mPage1[0].ID, 3)
	if err != nil || mMore2 || len(mPage2) != 2 {
		t.Fatalf("messages page2: len=%d more=%v err=%v", len(mPage2), mMore2, err)
	}
	for i, want := range []string{"m0", "m1"} {
		if mPage2[i].Content != want {
			t.Fatalf("messages page2[%d] = %+v, want content %s", i, mPage2[i], want)
		}
	}

	// Approvals: status + thread_id filter combinations.
	mkApp := func(id, th, status string, created int64) {
		if err := st.CreateApproval(ctx, Approval{ID: id, RunID: "r", ThreadID: th, ActionDesc: "x", RiskLevel: "low", Status: status, CreatedAt: created}); err != nil {
			t.Fatal(err)
		}
	}
	mkApp("app-p1", "th-1", "pending", base+1)
	mkApp("app-p2", "th-1", "pending", base+2)
	mkApp("app-a1", "th-1", "approved", base+3)
	mkApp("app-p3", "th-2", "pending", base+4)

	pendTh1, more, err := st.ListApprovalsPage(ctx, "pending", "th-1", nil, 10)
	if err != nil || more || len(pendTh1) != 2 {
		t.Fatalf("approvals pending+th-1: len=%d more=%v err=%v", len(pendTh1), more, err)
	}
	if pendTh1[0].ID != "app-p2" {
		t.Fatalf("expected newest pending app-p2 first, got %s", pendTh1[0].ID)
	}
	allPend, _, _ := st.ListApprovalsPage(ctx, "pending", "", nil, 10)
	if len(allPend) != 3 {
		t.Fatalf("expected 3 pending across threads, got %d", len(allPend))
	}
	th1All, _, _ := st.ListApprovalsPage(ctx, "", "th-1", nil, 10)
	if len(th1All) != 3 {
		t.Fatalf("expected 3 approvals for th-1, got %d", len(th1All))
	}

	// SetSettings batch write is atomic and sorted; canceled ctx fails cleanly.
	if err := st.SetSettings(ctx, map[string]string{"turn_budget": "30", "max_concurrent_runs": "2"}); err != nil {
		t.Fatal(err)
	}
	all2, _ := st.GetAllSettings(ctx)
	if all2["turn_budget"] != "30" || all2["max_concurrent_runs"] != "2" {
		t.Fatalf("settings not persisted: %v", all2)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := st.SetSettings(cancelCtx, map[string]string{"turn_budget": "99"}); err == nil {
		t.Fatal("expected error for canceled ctx")
	}
	all3, _ := st.GetAllSettings(ctx)
	if all3["turn_budget"] != "30" {
		t.Fatalf("canceled batch must not write, got %q", all3["turn_budget"])
	}
}

func TestApprovalListQueriesUseIndexes(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	// Seed enough rows that the planner prefers indexes.
	for i := 0; i < 50; i++ {
		if err := st.CreateApproval(ctx, Approval{
			ID: fmt.Sprintf("ai-%d", i), RunID: "r", ThreadID: fmt.Sprintf("th-%d", i%4),
			ActionDesc: "x", RiskLevel: "low", Status: "pending", CreatedAt: int64(1700000000 + i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	cols := "id, run_id, thread_id, action_desc, risk_level, status, discord_msg_id, created_at, decided_at"
	cases := []struct {
		name  string
		where string
		args  []any
	}{
		{"unfiltered", "", nil},
		{"status only", "status = ?", []any{"pending"}},
		{"thread only", "thread_id = ?", []any{"th-1"}},
		{"status+thread", "status = ? AND thread_id = ?", []any{"pending", "th-1"}},
		{"cursor position", "status = ? AND thread_id = ? AND (created_at < ? OR (created_at = ? AND id < ?))", []any{"pending", "th-1", 1700000025, 1700000025, "ai-25"}},
	}
	for _, tc := range cases {
		q := "EXPLAIN QUERY PLAN SELECT " + cols + " FROM approvals"
		if tc.where != "" {
			q += " WHERE " + tc.where
		}
		q += " ORDER BY created_at DESC, id DESC LIMIT ?"
		args := append(append([]any{}, tc.args...), 100)
		rows, err := st.db.QueryContext(ctx, q, args...)
		if err != nil {
			t.Fatalf("%s: explain failed: %v", tc.name, err)
		}
		var details []string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				t.Fatal(err)
			}
			details = append(details, detail)
		}
		_ = rows.Close()
		joined := strings.Join(details, " | ")
		usedIndex := false
		for _, d := range details {
			if strings.Contains(d, "SCAN ") && !strings.Contains(d, "USING") {
				t.Fatalf("%s: expected index usage, got %s", tc.name, joined)
			}
			if strings.Contains(d, "INDEX") {
				usedIndex = true
			}
		}
		if !usedIndex {
			t.Fatalf("%s: expected index usage, got %s", tc.name, joined)
		}
	}
}

func TestSetSettingsMidTransactionRollback(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	// A trigger that aborts on one specific key simulates a mid-batch write
	// failure after earlier keys were already applied inside the tx.
	if _, err := st.db.ExecContext(ctx, `
		CREATE TRIGGER fail_settings_zzz BEFORE INSERT ON settings
		WHEN NEW.key = 'zzz_boom' BEGIN SELECT RAISE(ABORT, 'forced failure'); END
	`); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = st.db.ExecContext(ctx, "DROP TRIGGER IF EXISTS fail_settings_zzz") }()

	err := st.SetSettings(ctx, map[string]string{"aaa_first": "1", "zzz_boom": "2"})
	if err == nil {
		t.Fatal("expected SetSettings to fail on zzz_boom")
	}
	all, _ := st.GetAllSettings(ctx)
	if _, ok := all["aaa_first"]; ok {
		t.Fatalf("earlier key must be rolled back, got settings %v", all)
	}
	if _, ok := all["zzz_boom"]; ok {
		t.Fatalf("failing key must not be written, got settings %v", all)
	}
}

func TestListQueriesUseIndexes(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	base := int64(1_700_000_000)

	for i := 0; i < 60; i++ {
		if err := st.CreateThread(ctx, Thread{
			ID: fmt.Sprintf("ti-%d", i), ChannelID: "ch-1", DiscordThreadID: fmt.Sprintf("dti-%d", i),
			Title: "t", WorkspacePath: "/tmp/ws", WorkspaceType: "empty", Status: "open",
			TurnBudget: 12, CreatedAt: base, UpdatedAt: base + int64(i),
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.CreateRun(ctx, Run{ID: fmt.Sprintf("ri-%d", i), ThreadID: "th-x", AgentID: "planner", Status: "done", StartedAt: base + int64(i)}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := st.InsertMessage(ctx, Message{ThreadID: "th-x", AuthorType: "human", AuthorID: "u", Kind: "speech", Content: "m"}); err != nil {
			t.Fatal(err)
		}
	}

	threadCols := "id, channel_id, discord_thread_id, title, workspace_path, workspace_type, branch_name, base_ref, status, turn_budget, turns_used, reset_seq, created_at, updated_at"
	runCols := "id, thread_id, agent_id, trigger_msg_id, is_repair, status, action, error_msg, started_at, ended_at, duration_ms, token_usage, log_path"
	msgCols := "id, thread_id, author_type, author_id, kind, content, COALESCE(discord_msg_id, ''), created_at"

	cases := []struct {
		name  string
		query string
		args  []any
	}{
		{"threads page", "SELECT " + threadCols + " FROM threads ORDER BY updated_at DESC, id DESC LIMIT ?", []any{50}},
		{"threads cursor", "SELECT " + threadCols + " FROM threads WHERE updated_at < ? OR (updated_at = ? AND id < ?) ORDER BY updated_at DESC, id DESC LIMIT ?", []any{base + 30, base + 30, "ti-30", 50}},
		{"runs global", "SELECT " + runCols + " FROM runs ORDER BY started_at DESC, id DESC LIMIT ?", []any{50}},
		{"runs thread", "SELECT " + runCols + " FROM runs WHERE thread_id = ? ORDER BY started_at DESC, id DESC LIMIT ?", []any{"th-x", 50}},
		{"runs thread+cursor", "SELECT " + runCols + " FROM runs WHERE thread_id = ? AND (started_at < ? OR (started_at = ? AND id < ?)) ORDER BY started_at DESC, id DESC LIMIT ?", []any{"th-x", base + 30, base + 30, "ri-30", 50}},
		{"messages thread+cursor", "SELECT " + msgCols + " FROM messages WHERE thread_id = ? AND id < ? ORDER BY id DESC LIMIT ?", []any{"th-x", 50, 50}},
	}
	for _, tc := range cases {
		rows, err := st.db.QueryContext(ctx, "EXPLAIN QUERY PLAN "+tc.query, tc.args...)
		if err != nil {
			t.Fatalf("%s: explain failed: %v", tc.name, err)
		}
		var details []string
		for rows.Next() {
			var id, parent, notused int
			var detail string
			if err := rows.Scan(&id, &parent, &notused, &detail); err != nil {
				t.Fatal(err)
			}
			details = append(details, detail)
		}
		_ = rows.Close()
		joined := strings.Join(details, " | ")
		usedIndex := false
		for _, d := range details {
			if strings.Contains(d, "SCAN ") && !strings.Contains(d, "USING") {
				t.Fatalf("%s: expected index usage, got %s", tc.name, joined)
			}
			if strings.Contains(d, "INDEX") {
				usedIndex = true
			}
		}
		if !usedIndex {
			t.Fatalf("%s: expected index usage, got %s", tc.name, joined)
		}
	}
}

func TestAgentRoleBindings(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	cfg := &config.Config{
		Defaults: config.Defaults{
			MaxConcurrentRuns:  1,
			MaxIdleACPProcs:    1,
			TurnBudget:         12,
			TurnTimeoutMin:     15,
			ApprovalTimeoutMin: 5,
			ACPIdleTimeoutMin:  10,
		},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatalf("seed: %v", err)
	}

	if err := st.UpsertAgentRole(ctx, AgentRole{RoleID: "111", AgentID: "executor", GuildID: "g-1"}); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	if err := st.UpsertAgentRole(ctx, AgentRole{RoleID: "222", AgentID: "reviewer", GuildID: "g-1"}); err != nil {
		t.Fatalf("upsert: %v", err)
	}

	agentID, err := st.GetAgentIDByRole(ctx, "111")
	if err != nil || agentID != "executor" {
		t.Fatalf("GetAgentIDByRole = %q, %v", agentID, err)
	}
	if _, err := st.GetAgentIDByRole(ctx, "999"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for unmapped role, got %v", err)
	}

	// Rebind same role to a different agent (manual binding override).
	if err := st.UpsertAgentRole(ctx, AgentRole{RoleID: "111", AgentID: "planner", GuildID: "g-2"}); err != nil {
		t.Fatalf("rebind: %v", err)
	}
	agentID, err = st.GetAgentIDByRole(ctx, "111")
	if err != nil || agentID != "planner" {
		t.Fatalf("after rebind GetAgentIDByRole = %q, %v", agentID, err)
	}

	roles, err := st.ListAgentRoles(ctx)
	if err != nil || len(roles) != 2 {
		t.Fatalf("ListAgentRoles = %d, %v", len(roles), err)
	}

	if err := st.DeleteAgentRole(ctx, "222"); err != nil {
		t.Fatalf("delete role: %v", err)
	}
	if _, err := st.GetAgentIDByRole(ctx, "222"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}

	// Deleting an agent unbinds its roles but keeps other bindings.
	if err := st.UpsertAgentRole(ctx, AgentRole{RoleID: "333", AgentID: "planner", GuildID: "g-1"}); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	if err := st.DeleteAgent(ctx, "planner"); err != nil {
		t.Fatalf("delete agent: %v", err)
	}
	roles, err = st.ListAgentRoles(ctx)
	if err != nil {
		t.Fatalf("list after delete: %v", err)
	}
	for _, r := range roles {
		if r.AgentID == "planner" {
			t.Fatalf("expected planner bindings removed, got %+v", r)
		}
	}
	agentID, err = st.GetAgentIDByRole(ctx, "111")
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("role 111 should be unbound after planner delete, got %q %v", agentID, err)
	}
}

func TestRunMetricsRoundTrip(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.CreateRun(ctx, Run{
		ID: "run-m0", ThreadID: "th-1", AgentID: "executor", Status: "done",
		StartedAt: 100, EndedAt: 200, DurationMs: 100000,
	}); err != nil {
		t.Fatal(err)
	}

	// Runs without metrics deserialize with Metrics == nil (historical rows).
	got, err := st.GetRun(ctx, "run-m0")
	if err != nil {
		t.Fatal(err)
	}
	if got.Metrics != nil {
		t.Fatalf("expected nil metrics for uninstrumented run, got %+v", got.Metrics)
	}

	want := RunMetrics{QueueMs: 5, PrepareMs: 40, FirstEventMs: 800, FirstEventSeen: true, RuntimeMs: 100000, ApprovalWaitMs: 3000, HandoffMs: 120}
	if err := st.SetRunMetrics(ctx, "run-m0", want); err != nil {
		t.Fatal(err)
	}
	for _, fetch := range []func() (Run, error){
		func() (Run, error) { return st.GetRun(ctx, "run-m0") },
		func() (Run, error) {
			runs, _, err := st.ListRunsPage(ctx, "th-1", nil, 10)
			if err != nil || len(runs) != 1 {
				return Run{}, fmt.Errorf("list: %v", err)
			}
			return runs[0], nil
		},
	} {
		r, err := fetch()
		if err != nil {
			t.Fatal(err)
		}
		if r.Metrics == nil || *r.Metrics != want {
			t.Fatalf("metrics mismatch: %+v", r.Metrics)
		}
	}

	// A collected all-zero breakdown persists as real metrics: it must stay
	// distinguishable from historical rows whose metrics_json is empty.
	if err := st.SetRunMetrics(ctx, "run-m0", RunMetrics{}); err != nil {
		t.Fatal(err)
	}
	got, err = st.GetRun(ctx, "run-m0")
	if err != nil {
		t.Fatal(err)
	}
	if got.Metrics == nil {
		t.Fatal("expected collected zero metrics to persist, got nil")
	}
	if *got.Metrics != (RunMetrics{}) {
		t.Fatalf("expected all-zero metrics, got %+v", got.Metrics)
	}
	// Historical compatibility is unchanged: a run that never had SetRunMetrics
	// called still scans back with Metrics == nil.
	if err := st.CreateRun(ctx, Run{ID: "run-m1", ThreadID: "th-1", AgentID: "executor", Status: "done", StartedAt: 300}); err != nil {
		t.Fatal(err)
	}
	legacy, err := st.GetRun(ctx, "run-m1")
	if err != nil {
		t.Fatal(err)
	}
	if legacy.Metrics != nil {
		t.Fatalf("expected nil metrics for uninstrumented run, got %+v", legacy.Metrics)
	}

	if err := st.SetRunMetrics(ctx, "run-missing", want); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
}

func TestBatchRunStats(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.CreateThreadBatch(ctx, ThreadBatch{
		ID: "batch-1", ThreadID: "th-1", Goal: "g", OwnerAgentID: "executor",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThreadBatch(ctx, ThreadBatch{
		ID: "batch-2", ThreadID: "th-1", Goal: "g2", OwnerAgentID: "planner",
	}); err != nil {
		t.Fatal(err)
	}

	// batch-1: two runs with metrics + one legacy run without metrics.
	mkRun := func(id, batchID, status string, isRepair bool, started, ended, dur int64) {
		if err := st.CreateRun(ctx, Run{
			ID: id, ThreadID: "th-1", AgentID: "executor", Status: status,
			IsRepair: isRepair, StartedAt: started, EndedAt: ended,
			DurationMs: dur, BatchID: batchID,
		}); err != nil {
			t.Fatal(err)
		}
	}
	mkRun("b1-r1", "batch-1", "done", false, 1000, 1100, 90000)
	mkRun("b1-r2", "batch-1", "done", true, 1200, 1250, 40000)
	mkRun("b1-r3", "batch-1", "failed", false, 1300, 1350, 30000)
	// b1-r1: first event measured at 2000ms; b1-r2: first event measured at a
	// real 0ms (seen flag set, latency rounds down) — both must count toward
	// the first-event average. b1-r3 keeps metrics_json empty.
	if err := st.SetRunMetrics(ctx, "b1-r1", RunMetrics{QueueMs: 100, PrepareMs: 500, FirstEventMs: 2000, FirstEventSeen: true, RuntimeMs: 90000, HandoffMs: 300, ActionParse: "local"}); err != nil {
		t.Fatal(err)
	}
	if err := st.SetRunMetrics(ctx, "b1-r2", RunMetrics{QueueMs: 50, PrepareMs: 200, FirstEventMs: 0, FirstEventSeen: true, RuntimeMs: 40000, ApprovalWaitMs: 10000}); err != nil {
		t.Fatal(err)
	}

	// batch-2: single run, still "running" (ended_at=0) -> wall clock to now.
	mkRun("b2-r1", "batch-2", "running", false, 2000, 0, 0)

	st1, err := st.BatchRunStats(ctx, "batch-1")
	if err != nil {
		t.Fatal(err)
	}
	if st1.RunCount != 3 || st1.MetricsCount != 2 || st1.RepairCount != 1 || st1.LocalRepairs != 1 {
		t.Fatalf("run/metrics/repair/local counts: %+v", st1)
	}
	if st1.StatusCounts["done"] != 2 || st1.StatusCounts["failed"] != 1 {
		t.Fatalf("status counts: %+v", st1.StatusCounts)
	}
	if st1.RuntimeMs != 160000 {
		t.Fatalf("runtime_ms = %d, want 160000", st1.RuntimeMs)
	}
	if st1.QueueMs != 150 || st1.PrepareMs != 700 || st1.ApprovalWaitMs != 10000 || st1.HandoffMs != 300 {
		t.Fatalf("stage sums: %+v", st1)
	}
	// First-event average covers both seen samples including the measured 0ms:
	// (2000 + 0) / 2 = 1000. Runs without a text event must not dilute it.
	if st1.FirstEventCount != 2 || st1.AvgFirstEventMs != 1000 {
		t.Fatalf("first event stats: %+v", st1)
	}
	if st1.WallMs != 350000 || st1.LastActivityAt != 1350 {
		t.Fatalf("wall stats: %+v", st1)
	}

	st2, err := st.BatchRunStats(ctx, "batch-2")
	if err != nil {
		t.Fatal(err)
	}
	if st2.RunCount != 1 || st2.MetricsCount != 0 || st2.WallMs <= 0 || st2.LastActivityAt <= 2000 {
		t.Fatalf("running batch stats: %+v", st2)
	}

	// ListThreadBatches returns both batches newest-first with stats available.
	batches, err := st.ListThreadBatches(ctx, "th-1", 10)
	if err != nil || len(batches) != 2 {
		t.Fatalf("ListThreadBatches: len=%d err=%v", len(batches), err)
	}

	empty, err := st.BatchRunStats(ctx, "batch-none")
	if err != nil || empty.RunCount != 0 {
		t.Fatalf("empty stats: %+v err=%v", empty, err)
	}
}

func TestReserveThreadTurnAtomic(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	th := Thread{ID: "th-r", ChannelID: "ch-1", Title: "reserve", Status: "open"}
	if err := st.CreateThread(ctx, th); err != nil {
		t.Fatal(err)
	}

	// 32 concurrent reservations against budget 5: exactly 5 succeed,
	// turns_used ends at 5 — never above budget.
	const racers, budget = 32, 5
	var wg sync.WaitGroup
	var okCount atomic.Int32
	start := make(chan struct{})
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if _, ok, err := st.ReserveThreadTurn(ctx, "th-r", budget); err == nil && ok {
				okCount.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got := okCount.Load(); got != budget {
		t.Fatalf("successful reservations = %d, want %d", got, budget)
	}
	got, err := st.GetThread(ctx, "th-r")
	if err != nil {
		t.Fatal(err)
	}
	if got.TurnsUsed != budget {
		t.Fatalf("TurnsUsed = %d, want %d", got.TurnsUsed, budget)
	}

	// Unlimited budget (<=0) always succeeds.
	if _, ok, err := st.ReserveThreadTurn(ctx, "th-r", 0); err != nil || !ok {
		t.Fatalf("unlimited reserve: ok=%v err=%v", ok, err)
	}
}

func TestUpdateEventsBounded(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	for i := 0; i < 250; i++ {
		if err := st.AddUpdateEvent(ctx, "ok", "", "tick"); err != nil {
			t.Fatal(err)
		}
	}
	var n int
	if err := st.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM update_events").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n > 200 {
		t.Fatalf("update_events not bounded: %d rows", n)
	}
	if n == 0 {
		t.Fatal("update_events empty after inserts")
	}
	// Newest rows retained.
	evs, err := st.ListUpdateEvents(ctx, 5)
	if err != nil || len(evs) == 0 {
		t.Fatalf("list events: %v %v", evs, err)
	}
}

func TestActivityCountsAndUnconsumedListing(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-act")

	// Empty store: everything zero.
	c, err := st.ActivityCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if c.Busy() {
		t.Fatalf("empty store reported busy: %+v", c)
	}

	// Unconsumed human message -> busy via UnconsumedThreads.
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-act", AuthorType: "human", AuthorID: "u", Kind: "speech", Content: "hi",
	}); err != nil {
		t.Fatal(err)
	}
	c, err = st.ActivityCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if c.UnconsumedThreads != 1 || !c.Busy() {
		t.Fatalf("unconsumed message not counted: %+v", c)
	}
	threads, err := st.ListThreadsWithUnconsumedHuman(ctx)
	if err != nil || len(threads) != 1 || threads[0].ID != "th-act" {
		t.Fatalf("unconsumed listing = %+v err=%v", threads, err)
	}

	// A run consuming that message clears the unconsumed signal but adds a
	// running run -> still busy.
	if err := st.CreateRun(ctx, Run{
		ID: "run-act", ThreadID: "th-act", AgentID: "planner",
		TriggerMsgID: 1, Status: "running",
	}); err != nil {
		t.Fatal(err)
	}
	c, err = st.ActivityCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if c.Runs != 1 || c.UnconsumedThreads != 0 {
		t.Fatalf("counts after consuming run: %+v", c)
	}

	// Pending approval + active DAG graph + queued workflow run all count.
	if err := st.CreateApproval(ctx, Approval{
		ID: "app-act", RunID: "run-act", ThreadID: "th-act",
		ActionDesc: "push", RiskLevel: "high", Status: "pending",
	}); err != nil {
		t.Fatal(err)
	}
	g, tasks := dagTestGraph("g-act", "th-act",
		DagTask{ID: "t1", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "write", Deps: "[]", Status: "ready"})
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateWorkflowRun(ctx, WorkflowRun{
		ID: "wf-act", ThreadID: "th-act", TaskName: "verify", Status: "queued",
	}); err != nil {
		t.Fatal(err)
	}
	c, err = st.ActivityCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if c.PendingApprovals != 1 || c.TaskGraphs != 1 || c.DagTasks != 1 || c.WorkflowRuns != 1 {
		t.Fatalf("counts after adding work: %+v", c)
	}

	// Terminal states stop counting.
	if err := st.UpdateRunStatus(ctx, "run-act", "done", 0); err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.ExecContext(ctx, "UPDATE approvals SET status='approved' WHERE id='app-act'"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.ExecContext(ctx, "UPDATE task_graphs SET status='done' WHERE id='g-act'"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.ExecContext(ctx, "UPDATE workflow_runs SET status='success' WHERE id='wf-act'"); err != nil {
		t.Fatal(err)
	}
	c, err = st.ActivityCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if c.Busy() {
		t.Fatalf("terminal work still counted busy: %+v", c)
	}
}

// The unconsumed-human scan must cover every workable thread status (not
// just open) and must use the durable consumption boundary — run triggers
// plus completed-turn session cursors — so messages already absorbed as
// in-turn context are never flagged for replay.
func TestUnconsumedHumanBoundaryAndStatuses(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	cfg := &config.Config{
		Defaults:     config.Defaults{MaxConcurrentRuns: 1, TurnBudget: 12},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}

	mkThread := func(id, status string) {
		t.Helper()
		if err := st.CreateThread(ctx, Thread{
			ID: id, ChannelID: "ch-1", DiscordThreadID: "dth-" + id,
			Title: id, WorkspacePath: t.TempDir(), WorkspaceType: "empty",
			Status: status, TurnBudget: 12,
		}); err != nil {
			t.Fatal(err)
		}
	}
	insertHuman := func(threadID, content string) int64 {
		t.Helper()
		m, _, err := st.InsertMessage(ctx, Message{
			ThreadID: threadID, AuthorType: "human", AuthorID: "u",
			Kind: "speech", Content: content,
		})
		if err != nil {
			t.Fatal(err)
		}
		return m.ID
	}

	// th-ctx: msg q triggered a run; msg p arrived during that turn and was
	// absorbed as context — the completed session cursor covers it, so the
	// thread must NOT look unconsumed.
	mkThread("th-ctx", "done")
	q := insertHuman("th-ctx", "第一条")
	p := insertHuman("th-ctx", "回合中到达的第二条")
	if err := st.CreateRun(ctx, Run{
		ID: "run-ctx", ThreadID: "th-ctx", AgentID: "planner",
		TriggerMsgID: q, Status: "done", StartedAt: 1, EndedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertSession(ctx, Session{
		AgentID: "planner", ThreadID: "th-ctx",
		RuntimeSessionID: "sess-1", LastSeenMsgID: p,
	}); err != nil {
		t.Fatal(err)
	}

	// th-new: one consumed trigger plus a genuinely newer unconsumed msg.
	mkThread("th-new", "stopped")
	n1 := insertHuman("th-new", "已消费")
	_ = insertHuman("th-new", "未消费的新消息")
	if err := st.CreateRun(ctx, Run{
		ID: "run-new", ThreadID: "th-new", AgentID: "planner",
		TriggerMsgID: n1, Status: "done", StartedAt: 1, EndedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}

	// th-unknown: outcome_unknown stays frozen even with unconsumed msgs.
	mkThread("th-unknown", "outcome_unknown")
	insertHuman("th-unknown", "冻结中的消息")

	threads, err := st.ListThreadsWithUnconsumedHuman(ctx)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, th := range threads {
		got[th.ID] = true
	}
	if got["th-ctx"] {
		t.Fatal("th-ctx flagged: context-consumed message would be replayed")
	}
	if !got["th-new"] {
		t.Fatal("th-new not flagged: unconsumed message on stopped thread missed")
	}
	if got["th-unknown"] {
		t.Fatal("th-unknown flagged: outcome_unknown must stay frozen")
	}

	// Boundary for th-new is the consumed trigger n1 — preemption scans
	// strictly above it and sees only n2.
	b, err := st.HumanConsumptionBoundary(ctx, "th-new")
	if err != nil {
		t.Fatal(err)
	}
	if b != n1 {
		t.Fatalf("boundary=%d want %d (consumed trigger)", b, n1)
	}
	// th-ctx boundary reaches the session cursor p.
	b2, err := st.HumanConsumptionBoundary(ctx, "th-ctx")
	if err != nil {
		t.Fatal(err)
	}
	if b2 != p {
		t.Fatalf("th-ctx boundary=%d want %d (session cursor)", b2, p)
	}
}

// The reconnect reminder scan must match threads frozen because of a
// specific node — via the thread's own node binding OR a DAG task claimed
// by that node — while ignoring unfrozen threads and other nodes.
func TestListOutcomeUnknownThreadsForNode(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	mkThread := func(id, nodeID, status string) {
		t.Helper()
		if err := st.CreateThread(ctx, Thread{
			ID: id, ChannelID: "ch-1", DiscordThreadID: "dth-" + id,
			Title: id, WorkspacePath: t.TempDir(), WorkspaceType: "empty",
			NodeID: nodeID, Status: status, TurnBudget: 12,
		}); err != nil {
			t.Fatal(err)
		}
	}
	mkThread("th-w1", "w1", "outcome_unknown")
	mkThread("th-w2", "w2", "outcome_unknown")
	mkThread("th-open", "w1", "open")
	// th-dag is bound to the local node but lost a DAG task on w2.
	mkThread("th-dag", "local", "outcome_unknown")

	g, tasks := dagTestGraph("g-node", "th-dag",
		DagTask{ID: "t1", Goal: "g", AgentID: "executor", Status: "pending"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkDagTaskReady(ctx, "g-node", "t1"); err != nil {
		t.Fatal(err)
	}
	if err := st.ClaimDagTaskNode(ctx, "g-node", "t1", "w2", "test", "{}"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskNodeOutcome(ctx, "g-node", "t1", "outcome_unknown", "node lost"); err != nil {
		t.Fatal(err)
	}

	ids := func(nodeID string) map[string]bool {
		t.Helper()
		threads, err := st.ListOutcomeUnknownThreadsForNode(ctx, nodeID)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]bool{}
		for _, th := range threads {
			out[th.ID] = true
		}
		return out
	}

	got := ids("w1")
	if !got["th-w1"] || len(got) != 1 {
		t.Fatalf("w1 threads = %v, want only th-w1", got)
	}
	got = ids("w2")
	if !got["th-w2"] || !got["th-dag"] || len(got) != 2 {
		t.Fatalf("w2 threads = %v, want th-w2 + th-dag", got)
	}
	if got := ids("w3"); len(got) != 0 {
		t.Fatalf("w3 threads = %v, want none", got)
	}
}

// An explicit stop must fence off every message stored before it: they are
// cancelled work and must never be resurrected by restart/drain resume,
// while messages arriving after the stop stay resumable. The boundary is
// monotonic across repeated stops.
func TestStopBoundaryExcludesCancelledMessages(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	cfg := &config.Config{
		Defaults:     config.Defaults{MaxConcurrentRuns: 1, TurnBudget: 12},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, Thread{
		ID: "th-stop", ChannelID: "ch-1", DiscordThreadID: "dth-stop",
		Title: "stop", WorkspacePath: t.TempDir(), WorkspaceType: "empty",
		Status: "stopped", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}
	insertHuman := func(content string) int64 {
		t.Helper()
		m, _, err := st.InsertMessage(ctx, Message{
			ThreadID: "th-stop", AuthorType: "human", AuthorID: "u",
			Kind: "speech", Content: content,
		})
		if err != nil {
			t.Fatal(err)
		}
		return m.ID
	}

	trigger := insertHuman("已消费的触发消息")
	cancelled1 := insertHuman("停止前排队的一")
	cancelled2 := insertHuman("停止前排队的二")
	if err := st.CreateRun(ctx, Run{
		ID: "run-stop", ThreadID: "th-stop", AgentID: "planner",
		TriggerMsgID: trigger, Status: "done", StartedAt: 1, EndedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}

	// First stop fences everything stored so far.
	if err := st.MarkThreadStopBoundary(ctx, "th-stop"); err != nil {
		t.Fatal(err)
	}
	th, err := st.GetThread(ctx, "th-stop")
	if err != nil {
		t.Fatal(err)
	}
	if th.CancelSeq != cancelled2 {
		t.Fatalf("cancel_seq=%d want %d (head at stop time)", th.CancelSeq, cancelled2)
	}

	// Only the post-stop message may look unconsumed.
	postStop := insertHuman("停止后到达的新消息")
	threads, err := st.ListThreadsWithUnconsumedHuman(ctx)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, x := range threads {
		if x.ID == "th-stop" {
			found = true
		}
	}
	if !found {
		t.Fatal("post-stop message must keep the thread resumable")
	}
	boundary, err := st.HumanConsumptionBoundary(ctx, "th-stop")
	if err != nil {
		t.Fatal(err)
	}
	if boundary != cancelled2 {
		t.Fatalf("consumption boundary=%d want cancel_seq=%d", boundary, cancelled2)
	}
	_ = cancelled1

	// Consume the post-stop message; cancelled ones must stay fenced even
	// though they sit above reset_seq forever.
	if err := st.CreateRun(ctx, Run{
		ID: "run-post", ThreadID: "th-stop", AgentID: "planner",
		TriggerMsgID: postStop, Status: "done", StartedAt: 3, EndedAt: 4,
	}); err != nil {
		t.Fatal(err)
	}
	threads, err = st.ListThreadsWithUnconsumedHuman(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range threads {
		if x.ID == "th-stop" {
			t.Fatal("cancelled pre-stop messages resurrected the thread")
		}
	}

	// A second stop only advances the boundary; it never rewinds it.
	if err := st.MarkThreadStopBoundary(ctx, "th-stop"); err != nil {
		t.Fatal(err)
	}
	th, _ = st.GetThread(ctx, "th-stop")
	if th.CancelSeq != postStop {
		t.Fatalf("second stop cancel_seq=%d want %d", th.CancelSeq, postStop)
	}
}

// BackupTo must produce a consistent, openable snapshot while the store is
// live — the upgrade path relies on it before swapping binaries.
func TestBackupToProducesConsistentSnapshot(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st, err := Open(filepath.Join(dir, "main.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	cfg := &config.Config{
		Defaults:     config.Defaults{MaxConcurrentRuns: 1, TurnBudget: 12},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	// Write while the source stays open.
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-x", AuthorType: "human", AuthorID: "u",
		Kind: "speech", Content: "backup me",
	}); err != nil {
		// thread may not exist; seed a thread first
		_ = st.CreateThread(ctx, Thread{
			ID: "th-x", ChannelID: "ch-1", Title: "t",
			WorkspacePath: dir, WorkspaceType: "empty", Status: "open", TurnBudget: 12,
		})
		if _, _, err := st.InsertMessage(ctx, Message{
			ThreadID: "th-x", AuthorType: "human", AuthorID: "u",
			Kind: "speech", Content: "backup me",
		}); err != nil {
			t.Fatal(err)
		}
	}

	backup := filepath.Join(dir, "backup.db")
	if err := st.BackupTo(ctx, backup); err != nil {
		t.Fatalf("BackupTo: %v", err)
	}
	bst, err := Open(backup)
	if err != nil {
		t.Fatalf("backup does not open: %v", err)
	}
	defer bst.CheckpointAndClose()
	msgs, err := bst.ListThreadMessages(ctx, "th-x", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) == 0 {
		t.Fatal("backup missing the message written before backup")
	}
}

func TestThreadGitPushHeadLifecycle(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	cfg := &config.Config{
		Defaults:     config.Defaults{MaxConcurrentRuns: 1, TurnBudget: 12},
		SeedChannels: []config.SeedChannel{{DiscordChannelID: "dc-1", Name: "dev"}},
	}
	if err := st.SeedIfEmpty(ctx, cfg, "mock"); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, Thread{
		ID: "th-push", ChannelID: "ch-1", DiscordThreadID: "dth-push", Title: "push",
		WorkspacePath: t.TempDir(), WorkspaceType: "worktree", BranchName: "agent-thread-th-push",
		Status: "open", TurnBudget: 12,
	}); err != nil {
		t.Fatal(err)
	}

	const sha = "0123456789abcdef0123456789abcdef01234567"
	has, err := st.HasThreadGitPushHead(ctx, "th-push", sha)
	if err != nil {
		t.Fatalf("HasThreadGitPushHead initial: %v", err)
	}
	if has {
		t.Fatal("expected pushed head to be false before mark")
	}

	if err := st.MarkThreadGitPushHead(ctx, "th-push", sha); err != nil {
		t.Fatalf("MarkThreadGitPushHead: %v", err)
	}
	if err := st.MarkThreadGitPushHead(ctx, "th-push", sha); err != nil {
		t.Fatalf("MarkThreadGitPushHead idempotent: %v", err)
	}

	has, err = st.HasThreadGitPushHead(ctx, "th-push", sha)
	if err != nil {
		t.Fatalf("HasThreadGitPushHead after mark: %v", err)
	}
	if !has {
		t.Fatal("expected pushed head to be true after mark")
	}

	// ResetThreadSeq clears context/report dedup, but must preserve pushed SHA dedup.
	if _, err := st.ResetThreadSeq(ctx, "th-push"); err != nil {
		t.Fatalf("ResetThreadSeq: %v", err)
	}
	has, err = st.HasThreadGitPushHead(ctx, "th-push", sha)
	if err != nil {
		t.Fatalf("HasThreadGitPushHead after reset: %v", err)
	}
	if !has {
		t.Fatal("expected pushed head to survive ResetThread")
	}

	if err := st.DeleteThread(ctx, "th-push"); err != nil {
		t.Fatalf("DeleteThread: %v", err)
	}
	has, err = st.HasThreadGitPushHead(ctx, "th-push", sha)
	if err != nil {
		t.Fatalf("HasThreadGitPushHead after delete: %v", err)
	}
	if has {
		t.Fatal("expected pushed head to be removed on DeleteThread")
	}
}

func TestSessionTurnsAndUpdatedAtRoundTrip(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.UpsertSession(ctx, Session{
		AgentID:          "planner",
		ThreadID:         "th-1",
		RuntimeSessionID: "rs-1",
		PromptHash:       "ph-1",
		LastSeenMsgID:    42,
		MemHash:          "mh-1",
		BatchStable:      "bs-1",
		BatchProg:        "bp-1",
		Turns:            4,
		UpdatedAt:        1700000123,
	}); err != nil {
		t.Fatalf("UpsertSession: %v", err)
	}

	got, err := st.GetSession(ctx, "planner", "th-1")
	if err != nil {
		t.Fatalf("GetSession: %v", err)
	}
	if got.Turns != 4 || got.UpdatedAt != 1700000123 {
		t.Fatalf("got Turns=%d UpdatedAt=%d, want 4 / 1700000123", got.Turns, got.UpdatedAt)
	}
}

func TestLatestThreadGitPushHead(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	got, err := st.LatestThreadGitPushHead(ctx, "th-none")
	if err != nil {
		t.Fatalf("LatestThreadGitPushHead empty: %v", err)
	}
	if got != "" {
		t.Fatalf("expected empty head for unknown thread, got %q", got)
	}

	sha1 := strings.Repeat("1", 40)
	sha2 := strings.Repeat("2", 40)
	sha3 := strings.Repeat("3", 40)
	for _, sha := range []string{sha1, sha2} {
		if err := st.MarkThreadGitPushHead(ctx, "th-latest", sha); err != nil {
			t.Fatalf("MarkThreadGitPushHead %s: %v", sha, err)
		}
	}
	if err := st.MarkThreadGitPushHead(ctx, "th-other", sha3); err != nil {
		t.Fatalf("MarkThreadGitPushHead other: %v", err)
	}

	// Deterministic ordering regardless of wall-clock second boundaries.
	if _, err := st.db.ExecContext(ctx, "UPDATE thread_git_pushes SET pushed_at = 100 WHERE thread_id = ? AND head_sha = ?", "th-latest", sha1); err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.ExecContext(ctx, "UPDATE thread_git_pushes SET pushed_at = 200 WHERE thread_id = ? AND head_sha = ?", "th-latest", sha2); err != nil {
		t.Fatal(err)
	}

	got, err = st.LatestThreadGitPushHead(ctx, "th-latest")
	if err != nil {
		t.Fatalf("LatestThreadGitPushHead: %v", err)
	}
	if got != sha2 {
		t.Fatalf("expected newest pushed head %s, got %s", sha2, got)
	}

	// Equal pushed_at: the later rowid (newest insert) wins.
	if _, err := st.db.ExecContext(ctx, "UPDATE thread_git_pushes SET pushed_at = 200 WHERE thread_id = ? AND head_sha = ?", "th-latest", sha1); err != nil {
		t.Fatal(err)
	}
	got, err = st.LatestThreadGitPushHead(ctx, "th-latest")
	if err != nil {
		t.Fatalf("LatestThreadGitPushHead tie: %v", err)
	}
	if got != sha2 {
		t.Fatalf("expected rowid tiebreak to keep %s, got %s", sha2, got)
	}

	// Newer pushed_at wins again.
	if _, err := st.db.ExecContext(ctx, "UPDATE thread_git_pushes SET pushed_at = 300 WHERE thread_id = ? AND head_sha = ?", "th-latest", sha1); err != nil {
		t.Fatal(err)
	}
	got, err = st.LatestThreadGitPushHead(ctx, "th-latest")
	if err != nil {
		t.Fatalf("LatestThreadGitPushHead newer: %v", err)
	}
	if got != sha1 {
		t.Fatalf("expected %s after pushed_at bump, got %s", sha1, got)
	}
}

func TestThreadPushRetryLifecycle(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-retry")

	if _, err := st.GetThreadPushRetry(ctx, "th-retry"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing retry, got %v", err)
	}

	sha := strings.Repeat("a", 40)
	if err := st.UpsertThreadPushRetry(ctx, "th-retry", "tok-1", sha, "run-1"); err != nil {
		t.Fatalf("UpsertThreadPushRetry: %v", err)
	}
	rec, err := st.GetThreadPushRetry(ctx, "th-retry")
	if err != nil {
		t.Fatalf("GetThreadPushRetry: %v", err)
	}
	if rec.Token != "tok-1" || rec.HeadSHA != sha || rec.RunID != "run-1" || rec.DiscordMsgID != "" || rec.CreatedAt == 0 {
		t.Fatalf("unexpected retry record: %+v", rec)
	}

	// Upsert replaces the token and clears the stored message id. The msgID
	// backfill is conditional on (thread_id, token).
	updated, err := st.UpdateThreadPushRetryMsgID(ctx, "th-retry", "tok-1", "msg-9")
	if err != nil || !updated {
		t.Fatalf("UpdateThreadPushRetryMsgID: updated=%v err=%v", updated, err)
	}
	// A mismatched token must not stamp the message ID onto the record.
	updated, err = st.UpdateThreadPushRetryMsgID(ctx, "th-retry", "tok-wrong", "msg-x")
	if err != nil || updated {
		t.Fatalf("UpdateThreadPushRetryMsgID wrong token: updated=%v err=%v", updated, err)
	}
	if rec, err := st.GetThreadPushRetry(ctx, "th-retry"); err != nil || rec.DiscordMsgID != "msg-9" {
		t.Fatalf("wrong-token update clobbered record: %+v err=%v", rec, err)
	}
	if err := st.UpsertThreadPushRetry(ctx, "th-retry", "tok-2", sha, "run-2"); err != nil {
		t.Fatalf("UpsertThreadPushRetry replace: %v", err)
	}
	rec, err = st.GetThreadPushRetry(ctx, "th-retry")
	if err != nil {
		t.Fatalf("GetThreadPushRetry after upsert: %v", err)
	}
	if rec.Token != "tok-2" || rec.RunID != "run-2" || rec.DiscordMsgID != "" {
		t.Fatalf("upsert did not replace record: %+v", rec)
	}

	byToken, err := st.GetThreadPushRetryByToken(ctx, "tok-2")
	if err != nil || byToken.ThreadID != "th-retry" {
		t.Fatalf("GetThreadPushRetryByToken: %+v err=%v", byToken, err)
	}
	if _, err := st.GetThreadPushRetryByToken(ctx, "tok-1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected stale token gone, got %v", err)
	}

	// Consume is atomic and single-use.
	consumed, err := st.ConsumeThreadPushRetryByToken(ctx, "tok-2")
	if err != nil || consumed.ThreadID != "th-retry" {
		t.Fatalf("ConsumeThreadPushRetryByToken: %+v err=%v", consumed, err)
	}
	if _, err := st.ConsumeThreadPushRetryByToken(ctx, "tok-2"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected second consume to fail, got %v", err)
	}
	if _, err := st.GetThreadPushRetry(ctx, "th-retry"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected record gone after consume, got %v", err)
	}

	// Delete removes without needing a token.
	if err := st.UpsertThreadPushRetry(ctx, "th-retry", "tok-3", sha, "run-3"); err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteThreadPushRetry(ctx, "th-retry"); err != nil {
		t.Fatalf("DeleteThreadPushRetry: %v", err)
	}
	if _, err := st.GetThreadPushRetry(ctx, "th-retry"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected record gone after delete, got %v", err)
	}

	// DeleteThreadPushRetryByToken only removes on an exact (thread, token)
	// match so a stale cleanup cannot drop a newer attempt's record.
	if err := st.UpsertThreadPushRetry(ctx, "th-retry", "tok-4", sha, "run-4"); err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteThreadPushRetryByToken(ctx, "th-retry", "tok-wrong"); err != nil {
		t.Fatalf("DeleteThreadPushRetryByToken wrong token: %v", err)
	}
	if _, err := st.GetThreadPushRetry(ctx, "th-retry"); err != nil {
		t.Fatalf("wrong-token delete removed record: %v", err)
	}
	if err := st.DeleteThreadPushRetryByToken(ctx, "th-retry", "tok-4"); err != nil {
		t.Fatalf("DeleteThreadPushRetryByToken: %v", err)
	}
	if _, err := st.GetThreadPushRetry(ctx, "th-retry"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected record gone after token delete, got %v", err)
	}
}

func TestThreadPushRetryCleanedOnResetAndDelete(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-rs")
	createBatchTestThread(t, ctx, st, "th-rd")
	sha := strings.Repeat("b", 40)
	for _, id := range []string{"th-rs", "th-rd"} {
		if err := st.UpsertThreadPushRetry(ctx, id, "tok-"+id, sha, "run-x"); err != nil {
			t.Fatal(err)
		}
	}

	if _, err := st.ResetThreadSeq(ctx, "th-rs"); err != nil {
		t.Fatalf("ResetThreadSeq: %v", err)
	}
	if _, err := st.GetThreadPushRetry(ctx, "th-rs"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected retry cleared on ResetThreadSeq, got %v", err)
	}
	if _, err := st.GetThreadPushRetry(ctx, "th-rd"); err != nil {
		t.Fatalf("other thread retry must survive: %v", err)
	}

	if err := st.DeleteThread(ctx, "th-rd"); err != nil {
		t.Fatalf("DeleteThread: %v", err)
	}
	if _, err := st.GetThreadPushRetry(ctx, "th-rd"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected retry cleared on DeleteThread, got %v", err)
	}
}

// autoResumeOutcome resolves the thread's CURRENT freeze — the same
// scan→commit path the scheduler's auto-resume takes: the live marker
// identity is read first and pinned into the transaction.
func autoResumeOutcome(t *testing.T, ctx context.Context, st *Store, id, note, agent, notice string, refusePaused bool) (AutoResumeResult, error) {
	t.Helper()
	idn, err := st.FreezeIdentity(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	return st.AutoResumeUnknownOutcome(ctx, id, idn, note, agent, notice, refusePaused)
}

func seedOutcomeThread(t *testing.T, ctx context.Context, st *Store, id string) (triggerMsg Message) {
	t.Helper()
	createBatchTestThread(t, ctx, st, id)
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: id, AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "earlier",
	}); err != nil {
		t.Fatal(err)
	}
	var err error
	triggerMsg, _, err = st.InsertMessage(ctx, Message{
		ThreadID: id, AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK-LOST",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-" + id, ThreadID: id, AgentID: "executor",
		TriggerMsgID: triggerMsg.ID, Status: "outcome_unknown",
	}); err != nil {
		t.Fatal(err)
	}
	// Persist the same freeze proof a real disconnect finalize writes:
	// the auto-resume scope guard admits only runs carrying
	// 'node'/'startup' outcome attribution.
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID: "run-" + id, ThreadID: id, Status: "outcome_unknown",
		OutcomeCause: "node", OutcomeNode: "node-a", OutcomeLostConn: "conn-1",
		EndedAt: 1, DurationMs: 1,
	}); err != nil {
		t.Fatal(err)
	}
	return triggerMsg
}

func TestOutcomeFreezeMarkerAndAutoResume(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	trigger := seedOutcomeThread(t, ctx, st, "th-ou")

	// A session watermark behind the trigger proves auto-resume advances it.
	if err := st.UpsertSession(ctx, Session{
		AgentID: "executor", ThreadID: "th-ou", RuntimeSessionID: "s-1",
		LastSeenMsgID: trigger.ID - 1,
	}); err != nil {
		t.Fatal(err)
	}

	if err := st.MarkThreadOutcomeUnknown(ctx, "th-ou", "node", "node-a", "conn-1", "run", "run-th-ou"); err != nil {
		t.Fatal(err)
	}
	// Re-freezing an already-frozen thread is a no-op: the FIRST marker
	// (head/frozen_at) must survive.
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-ou", "node", "node-a", "conn-1", "run", "run-th-ou"); err != nil {
		t.Fatal(err)
	}

	frozen, err := st.ListOutcomeUnknownThreads(ctx)
	if err != nil || len(frozen) != 1 {
		t.Fatalf("frozen list = %+v err=%v", frozen, err)
	}
	if frozen[0].OutcomeHead != trigger.ID || frozen[0].OutcomeFrozenAt <= 0 {
		t.Fatalf("marker = head %d frozen_at %d, want head %d frozen_at>0",
			frozen[0].OutcomeHead, frozen[0].OutcomeFrozenAt, trigger.ID)
	}

	res, err := autoResumeOutcome(t, ctx, st, "th-ou", "note", "executor", "notice", false)
	if err != nil {
		t.Fatalf("auto resume: %v", err)
	}
	if res.Run.Status != "outcome_unknown" {
		t.Fatalf("returned run status = %s", res.Run.Status)
	}
	th, _ := st.GetThread(ctx, "th-ou")
	if th.Status != "open" {
		t.Fatalf("thread status = %s, want open", th.Status)
	}
	got, _ := st.GetRun(ctx, "run-th-ou")
	if got.Status != "auto_resumed" {
		t.Fatalf("run status = %s, want auto_resumed (never confirmed_done)", got.Status)
	}
	sess, err := st.GetSession(ctx, "executor", "th-ou")
	if err != nil || sess.LastSeenMsgID < trigger.ID {
		t.Fatalf("session watermark = %+v err=%v, want >= %d", sess, err, trigger.ID)
	}
	// The note and the pending wake committed atomically with the unlock.
	if res.NoteMsgID <= 0 {
		t.Fatal("resolve did not return note message id")
	}
	msgs, err := st.ListMessagesSince(ctx, "th-ou", res.NoteMsgID-1, "")
	if err != nil || len(msgs) == 0 || msgs[0].ID != res.NoteMsgID ||
		msgs[0].Content != "note" || msgs[0].AuthorType != "system" {
		t.Fatalf("recovery note lookup = %+v err=%v", msgs, err)
	}
	w, err := st.GetOutcomeWake(ctx, "th-ou")
	if err != nil || !w.WakePending || w.WakeAgentID != "executor" ||
		w.WakeNoteMsgID != res.NoteMsgID || w.WakeNotice != "notice" {
		t.Fatalf("outcome wake = %+v err=%v", w, err)
	}
	claimed, err := st.ClaimOutcomeWake(ctx, "th-ou")
	if err != nil || !claimed {
		t.Fatalf("claim = %v err=%v", claimed, err)
	}
	if claimed2, _ := st.ClaimOutcomeWake(ctx, "th-ou"); claimed2 {
		t.Fatal("second claim must fail — wake fires exactly once")
	}

	// Second resolve is a no-op guard failure, not a double transition.
	if _, err := autoResumeOutcome(t, ctx, st, "th-ou", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("second auto resume = %v, want ErrNoUnknownOutcome", err)
	}
}

func TestAutoResumeRefusesWithoutMarkerAndBoundaries(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	// Legacy freeze: status flipped without a marker must stay manual.
	seedOutcomeThread(t, ctx, st, "th-legacy")
	if err := st.UpdateThreadStatus(ctx, "th-legacy", "outcome_unknown"); err != nil {
		t.Fatal(err)
	}
	if _, err := autoResumeOutcome(t, ctx, st, "th-legacy", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("markerless freeze = %v, want ErrNoUnknownOutcome", err)
	}

	// !stop boundary at/after the freeze head vetoes auto recovery.
	seedOutcomeThread(t, ctx, st, "th-stop")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-stop", "node", "node-a", "conn-1", "run", ""); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadStopBoundary(ctx, "th-stop"); err != nil {
		t.Fatal(err)
	}
	if _, err := autoResumeOutcome(t, ctx, st, "th-stop", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("post-freeze !stop = %v, want ErrNoUnknownOutcome", err)
	}

	// !reset boundary likewise vetoes (reset keeps outcome_unknown status).
	seedOutcomeThread(t, ctx, st, "th-reset")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-reset", "node", "node-a", "conn-1", "run", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ResetThreadSeq(ctx, "th-reset"); err != nil {
		t.Fatal(err)
	}
	th, _ := st.GetThread(ctx, "th-reset")
	if th.Status != "outcome_unknown" {
		t.Fatalf("reset must preserve outcome_unknown, got %s", th.Status)
	}
	if _, err := autoResumeOutcome(t, ctx, st, "th-reset", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("post-freeze !reset = %v, want ErrNoUnknownOutcome", err)
	}

	// A boundary BEFORE the freeze does not veto: messages after it are
	// exactly what the recovery is allowed to continue from.
	seedOutcomeThread(t, ctx, st, "th-pre")
	if err := st.MarkThreadStopBoundary(ctx, "th-pre"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-pre", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "after-stop",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-pre", "node", "node-a", "conn-1", "run", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := autoResumeOutcome(t, ctx, st, "th-pre", "note", "executor", "notice", false); err != nil {
		t.Fatalf("pre-freeze boundary must not veto: %v", err)
	}
}

// TestAutoResumeRefusesStaleFreezeIdentity reproduces the stale-scan
// timing the review caught: a sweep scans disconnect freeze A, the
// resolve commits, the recovery turn then hits an ONLINE anomaly and
// re-freezes the thread — and a SECOND scan snapshot of A still reaches
// the resolve transaction. The live marker no longer matches the
// scanned identity, so the commit must refuse: freeze B keeps its
// outcome_unknown protection instead of being auto_resumed.
func TestAutoResumeRefusesStaleFreezeIdentity(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	seedOutcomeThread(t, ctx, st, "th-stale")

	// Freeze A: disconnect-attributed serial freeze.
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-stale", "node", "node-a", "conn-1", "run", "run-th-stale"); err != nil {
		t.Fatal(err)
	}
	stale, err := st.FreezeIdentity(ctx, "th-stale")
	if err != nil {
		t.Fatal(err)
	}

	// The first sweep's commit is legitimate — freeze A resolves.
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-stale", stale, "note-A", "executor", "notice-A", false); err != nil {
		t.Fatalf("first auto resume: %v", err)
	}

	// Before a second (stale) scan commits, the thread re-froze: an
	// online anomaly on a live connection — unattributed, different run,
	// new freeze instant.
	if err := st.CreateRun(ctx, Run{
		ID: "run-online-b", ThreadID: "th-stale", AgentID: "executor",
		Status: "outcome_unknown", StartedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-stale", "", "", "", "run", "run-online-b"); err != nil {
		t.Fatal(err)
	}

	// The stale identity must be refused — every marker field moved.
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-stale", stale, "note-stale", "executor", "notice-stale", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("stale auto resume = %v, want ErrNoUnknownOutcome", err)
	}
	th, _ := st.GetThread(ctx, "th-stale")
	if th.Status != "outcome_unknown" {
		t.Fatalf("stale resume lifted freeze B: status=%s", th.Status)
	}
	if r, _ := st.GetRun(ctx, "run-online-b"); r.Status != "outcome_unknown" {
		t.Fatalf("online anomaly run = %s, want outcome_unknown", r.Status)
	}
	// The refused commit wrote nothing: freeze B's marker reset the
	// wake bookkeeping and no new note or wake appeared.
	if w, _ := st.GetOutcomeWake(ctx, "th-stale"); w.WakePending || w.WakeNoteMsgID != 0 {
		t.Fatalf("stale resume wrote wake state: %+v", w)
	}

	// Freeze B's OWN freshly scanned identity is refused too: the
	// resolve transaction enforces cause admission, not just identity —
	// an unattributed freeze (online anomaly, legacy row) always needs
	// human confirmation regardless of how valid the scanned identity
	// is. The scheduler's cause gate is a pre-check, never the only
	// line of defense.
	fresh, err := st.FreezeIdentity(ctx, "th-stale")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-stale", fresh, "note-B", "executor", "notice-B", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("fresh auto resume of unattributed freeze B = %v, want ErrNoUnknownOutcome", err)
	}
	if th, _ := st.GetThread(ctx, "th-stale"); th.Status != "outcome_unknown" {
		t.Fatalf("unattributed freeze lifted: status=%s", th.Status)
	}
	if r, _ := st.GetRun(ctx, "run-online-b"); r.Status != "outcome_unknown" {
		t.Fatalf("anomaly run = %s, want outcome_unknown", r.Status)
	}
}

// TestAutoResumeRefusesForeignUnknownRun covers mixed freeze reasons on
// one thread: freeze A (disconnect) covers only its own run, while a
// second turn on a healthy node reported an ambiguous ONLINE outcome
// while the thread was already frozen. Auto-resume of A must refuse —
// the online anomaly is not A's work and keeps its human-confirmation
// protection: it is neither marked auto_resumed nor left behind on an
// opened thread.
func TestAutoResumeRefusesForeignUnknownRun(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	seedOutcomeThread(t, ctx, st, "th-mix")

	// Freeze A covers ONLY run-th-mix.
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-mix", "node", "node-a", "conn-1", "run", "run-th-mix"); err != nil {
		t.Fatal(err)
	}
	// A second unknown turn lands while the thread sits frozen: the
	// first marker correctly stays, but the run row still freezes.
	if err := st.CreateRun(ctx, Run{
		ID: "run-online-x", ThreadID: "th-mix", AgentID: "executor",
		Status: "outcome_unknown", StartedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := autoResumeOutcome(t, ctx, st, "th-mix", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("mixed auto resume = %v, want ErrNoUnknownOutcome", err)
	}
	th, _ := st.GetThread(ctx, "th-mix")
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread = %s, want outcome_unknown", th.Status)
	}
	for _, id := range []string{"run-th-mix", "run-online-x"} {
		if r, _ := st.GetRun(ctx, id); r.Status != "outcome_unknown" {
			t.Fatalf("run %s = %s, want outcome_unknown", id, r.Status)
		}
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-mix"); w.WakePending {
		t.Fatal("refused resume left a pending wake")
	}

	// The human path still resolves the whole freeze together.
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-mix", "open"); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	if r, _ := st.GetRun(ctx, "run-online-x"); r.Status != "confirmed_done" {
		t.Fatalf("run-online-x = %s, want confirmed_done", r.Status)
	}
}

// TestAutoResumeRefusesAmbiguousSerialScope covers the imprecise
// 'run'+” marker: with no recorded run id the freeze's own work is the
// single serial unknown run — two or more cannot be told apart, so the
// resume refuses rather than guessing which anomaly to forgive.
func TestAutoResumeRefusesAmbiguousSerialScope(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	// Unambiguous: exactly one serial unknown run under a ref-less
	// serial freeze resumes normally.
	seedOutcomeThread(t, ctx, st, "th-one")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-one", "node", "node-a", "conn-1", "run", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := autoResumeOutcome(t, ctx, st, "th-one", "note", "executor", "notice", false); err != nil {
		t.Fatalf("single serial unknown auto resume: %v", err)
	}

	// Ambiguous: two serial unknown runs — the freeze's and a foreign
	// online anomaly's — cannot be scoped, so the resume refuses.
	seedOutcomeThread(t, ctx, st, "th-two")
	if err := st.CreateRun(ctx, Run{
		ID: "run-online-y", ThreadID: "th-two", AgentID: "executor",
		Status: "outcome_unknown", StartedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-two", "node", "node-a", "conn-1", "run", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := autoResumeOutcome(t, ctx, st, "th-two", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("ambiguous serial auto resume = %v, want ErrNoUnknownOutcome", err)
	}
	th, _ := st.GetThread(ctx, "th-two")
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread = %s, want outcome_unknown", th.Status)
	}
	for _, id := range []string{"run-th-two", "run-online-y"} {
		if r, _ := st.GetRun(ctx, id); r.Status != "outcome_unknown" {
			t.Fatalf("run %s = %s, want outcome_unknown", id, r.Status)
		}
	}
}

// TestAutoResumeGraphsFreezeScopesUnknownRuns proves the 'graphs'
// freeze scope: unknown runs referenced by the frozen graphs' tasks are
// the freeze's own work and auto-resume flips them together, while an
// unknown run outside those graphs vetoes the resume entirely.
func TestAutoResumeGraphsFreezeScopesUnknownRuns(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	seedGraphFreeze := func(id string, extraRun bool) {
		t.Helper()
		createBatchTestThread(t, ctx, st, id)
		if _, _, err := st.InsertMessage(ctx, Message{
			ThreadID: id, AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK-GRAPH",
		}); err != nil {
			t.Fatal(err)
		}
		g, tasks := dagTestGraph("g-loss-"+id, id,
			DagTask{ID: "t1", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "write", Deps: "[]", Status: "outcome_unknown", RunID: "run-" + id + "-g1"},
			DagTask{ID: "t2", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "read", Deps: `["t1"]`, Status: "outcome_unknown", RunID: "run-" + id + "-g2"},
		)
		if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
			t.Fatal(err)
		}
		for _, rid := range []string{"run-" + id + "-g1", "run-" + id + "-g2"} {
			if err := st.CreateRun(ctx, Run{
				ID: rid, ThreadID: id, AgentID: "executor", Status: "outcome_unknown", StartedAt: 1,
			}); err != nil {
				t.Fatal(err)
			}
			// Graph task runs interrupted by the disconnect carry the
			// same persisted freeze proof the live finalize writes.
			if err := st.CompleteRunDetailed(ctx, RunCompletion{
				ID: rid, ThreadID: id, Status: "outcome_unknown",
				OutcomeCause: "node", OutcomeNode: "node-a", OutcomeLostConn: "conn-1",
				EndedAt: 1, DurationMs: 1,
			}); err != nil {
				t.Fatal(err)
			}
		}
		if extraRun {
			// A serial turn's ambiguous online outcome landed while the
			// thread was frozen — foreign to the graphs freeze.
			if err := st.CreateRun(ctx, Run{
				ID: "run-" + id + "-foreign", ThreadID: id, AgentID: "executor",
				Status: "outcome_unknown", StartedAt: 2,
			}); err != nil {
				t.Fatal(err)
			}
		}
		if err := st.MarkThreadOutcomeUnknown(ctx, id, "node", "node-a", "conn-1", "graphs", "g-loss-"+id); err != nil {
			t.Fatal(err)
		}
	}

	// Clean graphs freeze: every unknown run belongs to g-loss — the
	// resume commits and flips exactly those runs.
	seedGraphFreeze("th-gok", false)
	if _, err := autoResumeOutcome(t, ctx, st, "th-gok", "note", "executor", "notice", true); err != nil {
		t.Fatalf("graphs auto resume: %v", err)
	}
	for _, rid := range []string{"run-th-gok-g1", "run-th-gok-g2"} {
		if r, _ := st.GetRun(ctx, rid); r.Status != "auto_resumed" {
			t.Fatalf("run %s = %s, want auto_resumed", rid, r.Status)
		}
	}

	// Same freeze plus a foreign unknown run: refuse, nothing flips.
	seedGraphFreeze("th-gbad", true)
	if _, err := autoResumeOutcome(t, ctx, st, "th-gbad", "note", "executor", "notice", true); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("graphs+foreign auto resume = %v, want ErrNoUnknownOutcome", err)
	}
	th, _ := st.GetThread(ctx, "th-gbad")
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread = %s, want outcome_unknown", th.Status)
	}
	for _, rid := range []string{"run-th-gbad-g1", "run-th-gbad-g2", "run-th-gbad-foreign"} {
		if r, _ := st.GetRun(ctx, rid); r.Status != "outcome_unknown" {
			t.Fatalf("run %s = %s, want outcome_unknown", rid, r.Status)
		}
	}
}

// TestAutoResumeRefusesMixedCauseSameGraph reproduces the reviewer's
// restart scenario end to end: task A's run finalized outcome_unknown
// as an ONLINE anomaly (worker-side ambiguous result on a live
// connection — its turn and task rows persisted, but the hub died
// before writing the thread freeze), while task B of the SAME graph was
// still running. The startup audit freezes the whole graph as a
// 'startup' interruption — yet A's run carries no persisted freeze
// proof, so the scope guard must refuse the auto-resume: A keeps its
// human-confirmation protection, the thread stays outcome_unknown, no
// wake arms. A second thread freezes DIRECTLY with the anomaly's own
// attribution: even its fresh freeze identity is refused by the
// transaction's cause admission.
func TestAutoResumeRefusesMixedCauseSameGraph(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	// th-mixed: A already outcome_unknown (anomaly, no attribution),
	// B genuinely in-flight when the daemon died.
	createBatchTestThread(t, ctx, st, "th-mixed")
	g, tasks := dagTestGraph("g-mix", "th-mixed",
		DagTask{ID: "tA", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "write", Deps: "[]", Status: "outcome_unknown", RunID: "run-mix-a"},
		DagTask{ID: "tB", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "read", Deps: `["tA"]`, Status: "running", RunID: "run-mix-b"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-mix-a", ThreadID: "th-mixed", AgentID: "executor",
		Status: "outcome_unknown", StartedAt: 1, EndedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-mix-b", ThreadID: "th-mixed", AgentID: "executor",
		Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}

	// th-anom: the anomaly freeze itself already committed before the
	// restart — unattributed 'graphs' marker over its own graph.
	createBatchTestThread(t, ctx, st, "th-anom")
	g2, tasks2 := dagTestGraph("g-anom", "th-anom",
		DagTask{ID: "tA", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "write", Deps: "[]", Status: "outcome_unknown", RunID: "run-anom-a"},
	)
	if err := st.CreateTaskGraph(ctx, g2, tasks2); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-anom-a", ThreadID: "th-anom", AgentID: "executor",
		Status: "outcome_unknown", StartedAt: 1, EndedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-anom", "", "", "", "graphs", "g-anom"); err != nil {
		t.Fatal(err)
	}

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}

	// The startup audit stamped B's run 'startup' (this restart is what
	// interrupted it) and froze the graph — while A's anomaly run kept
	// its empty attribution.
	b, _ := st.GetRun(ctx, "run-mix-b")
	if b.Status != "outcome_unknown" {
		t.Fatalf("run-mix-b = %s, want outcome_unknown", b.Status)
	}
	if outcomeCauseOf(t, st, "run-mix-b") != "startup" {
		t.Fatalf("run-mix-b outcome_cause = %q, want startup", outcomeCauseOf(t, st, "run-mix-b"))
	}
	if outcomeCauseOf(t, st, "run-mix-a") != "" {
		t.Fatalf("run-mix-a outcome_cause = %q, want empty (anomaly)", outcomeCauseOf(t, st, "run-mix-a"))
	}
	th, _ := st.GetThread(ctx, "th-mixed")
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread = %s, want outcome_unknown", th.Status)
	}
	idn, err := st.FreezeIdentity(ctx, "th-mixed")
	if err != nil {
		t.Fatal(err)
	}
	if idn.Cause != "startup" || idn.CauseKind != "graphs" || idn.CauseRef != "g-mix" {
		t.Fatalf("freeze identity = %+v, want startup/graphs/g-mix", idn)
	}

	// Reconnect auto-resume must refuse: A sits inside the freeze's
	// graph scope but has no disconnect/startup proof — coverage is
	// necessary, never sufficient.
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-mixed", idn, "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("mixed-cause auto resume = %v, want ErrNoUnknownOutcome", err)
	}
	if th, _ := st.GetThread(ctx, "th-mixed"); th.Status != "outcome_unknown" {
		t.Fatalf("thread = %s, want outcome_unknown", th.Status)
	}
	for _, rid := range []string{"run-mix-a", "run-mix-b"} {
		if r, _ := st.GetRun(ctx, rid); r.Status != "outcome_unknown" {
			t.Fatalf("run %s = %s, want outcome_unknown", rid, r.Status)
		}
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-mixed"); w.WakePending {
		t.Fatal("refused resume left a pending wake")
	}

	// The anomaly's own freeze identity is refused by cause admission
	// even though every scanned field matches the live marker.
	idn2, err := st.FreezeIdentity(ctx, "th-anom")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.AutoResumeUnknownOutcome(ctx, "th-anom", idn2, "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("anomaly-identity auto resume = %v, want ErrNoUnknownOutcome", err)
	}
	if th, _ := st.GetThread(ctx, "th-anom"); th.Status != "outcome_unknown" {
		t.Fatalf("anomaly thread = %s, want outcome_unknown", th.Status)
	}
	if r, _ := st.GetRun(ctx, "run-anom-a"); r.Status != "outcome_unknown" {
		t.Fatalf("anomaly run = %s, want outcome_unknown", r.Status)
	}

	// The human path still resolves both freezes — protection is
	// preserved, not removed.
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-mixed", "open"); err != nil {
		t.Fatalf("confirm th-mixed: %v", err)
	}
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-anom", "open"); err != nil {
		t.Fatalf("confirm th-anom: %v", err)
	}
}

// outcomeCauseOf reads a run's persisted freeze attribution — the
// outcome_cause column the finalize/startup paths stamp.
func outcomeCauseOf(t *testing.T, st *Store, runID string) string {
	t.Helper()
	var cause string
	if err := st.db.QueryRowContext(context.Background(),
		`SELECT outcome_cause FROM runs WHERE id = ?`, runID).Scan(&cause); err != nil {
		t.Fatalf("outcome_cause %s: %v", runID, err)
	}
	return cause
}

// TestAutoResumeFreezeIdentitySurvivesReopen proves the freeze identity
// an auto-resume pins is fully persisted: after a close/reopen cycle
// (a hub restart) the post-restart scan's identity still matches the
// live marker and the resume commits exactly once.
func TestAutoResumeFreezeIdentitySurvivesReopen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	seedOutcomeThread(t, ctx, st, "th-reopen")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-reopen", "node", "node-a", "conn-1", "run", "run-th-reopen"); err != nil {
		t.Fatal(err)
	}
	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}

	st2, err := Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })

	frozen, err := st2.ListOutcomeUnknownThreads(ctx)
	if err != nil || len(frozen) != 1 {
		t.Fatalf("frozen list after reopen = %+v err=%v", frozen, err)
	}
	res, err := st2.AutoResumeUnknownOutcome(ctx, "th-reopen", frozen[0].FreezeIdentity(), "note", "executor", "notice", false)
	if err != nil {
		t.Fatalf("auto resume after reopen: %v", err)
	}
	if res.NoteMsgID <= 0 {
		t.Fatal("resolve did not persist note")
	}
	if r, _ := st2.GetRun(ctx, "run-th-reopen"); r.Status != "auto_resumed" {
		t.Fatalf("run = %s, want auto_resumed", r.Status)
	}
	if w, _ := st2.GetOutcomeWake(ctx, "th-reopen"); !w.WakePending {
		t.Fatal("wake not pending after reopen auto-resume")
	}
}

func TestOutcomeMarkerBackfillOnReopen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")

	st, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	trigger := seedOutcomeThread(t, ctx, st, "th-old")
	// Freeze WITHOUT a marker — simulates a pre-upgrade outcome_unknown row.
	if err := st.UpdateThreadStatus(ctx, "th-old", "outcome_unknown"); err != nil {
		t.Fatal(err)
	}
	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}

	st2, err := Open(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st2.CheckpointAndClose() })
	frozen, err := st2.ListOutcomeUnknownThreads(ctx)
	if err != nil || len(frozen) != 1 {
		t.Fatalf("frozen list = %+v err=%v", frozen, err)
	}
	// Backfilled marker: head = current max message id, frozen_at = 0
	// (unbounded DAG scoping for legacy freezes).
	if frozen[0].OutcomeHead != trigger.ID {
		t.Fatalf("backfilled head = %d, want %d", frozen[0].OutcomeHead, trigger.ID)
	}
	if frozen[0].OutcomeFrozenAt != 0 {
		t.Fatalf("backfilled frozen_at = %d, want 0", frozen[0].OutcomeFrozenAt)
	}
}

// TestClaimOutcomeWakeHonorsBoundaries pins the claim-time re-check that
// closes the resolve→register race: a pending wake must be consumed only
// while the thread is still open, no !stop/!reset boundary has reached
// the freeze head, and no task graph is explicitly paused. Each guard is
// exercised independently so a regression in one cannot hide behind
// another.
func TestClaimOutcomeWakeHonorsBoundaries(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	resolve := func(id string) {
		t.Helper()
		seedOutcomeThread(t, ctx, st, id)
		if err := st.MarkThreadOutcomeUnknown(ctx, id, "node", "node-a", "conn-1", "run", ""); err != nil {
			t.Fatal(err)
		}
		if _, err := autoResumeOutcome(t, ctx, st, id, "note", "executor", "notice", false); err != nil {
			t.Fatal(err)
		}
	}

	// Happy path: the claim consumes the wake exactly once.
	resolve("th-claim")
	if ok, err := st.ClaimOutcomeWake(ctx, "th-claim"); err != nil || !ok {
		t.Fatalf("claim = %v err=%v, want claimed", ok, err)
	}
	if ok, _ := st.ClaimOutcomeWake(ctx, "th-claim"); ok {
		t.Fatal("second claim must fail — wake fires exactly once")
	}

	// !stop landing between resolve and claim: cancel_seq jumps past the
	// freeze head, the claim refuses, and the record stays pending for
	// the sweep to re-verify (and eventually clear).
	resolve("th-claim-stop")
	if err := st.MarkThreadStopBoundary(ctx, "th-claim-stop"); err != nil {
		t.Fatal(err)
	}
	if ok, err := st.ClaimOutcomeWake(ctx, "th-claim-stop"); err != nil || ok {
		t.Fatalf("claim after !stop = %v err=%v, want refused", ok, err)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-claim-stop"); !w.WakePending {
		t.Fatal("refused claim must leave wake_pending set for the sweep")
	}

	// !reset boundary likewise vetoes via reset_seq.
	resolve("th-claim-reset")
	if _, err := st.ResetThreadSeq(ctx, "th-claim-reset"); err != nil {
		t.Fatal(err)
	}
	if ok, _ := st.ClaimOutcomeWake(ctx, "th-claim-reset"); ok {
		t.Fatal("claim after !reset must fail")
	}

	// An explicitly paused graph vetoes even with no human boundary —
	// !pause persists graph state before the engine exits, and the wake
	// must wait for a human rather than auto-firing the Planner.
	resolve("th-claim-pause")
	g, tasks := dagTestGraph("g-pause", "th-claim-pause",
		DagTask{ID: "t1", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "read", Deps: "[]", Status: "ready"})
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	if err := st.SetTaskGraphStatus(ctx, "g-pause", []string{"active"}, "paused", ""); err != nil {
		t.Fatal(err)
	}
	if ok, _ := st.ClaimOutcomeWake(ctx, "th-claim-pause"); ok {
		t.Fatal("claim with paused graph must fail")
	}

	// A thread no longer 'open' (e.g. !stop already flipped the status)
	// can never claim its wake.
	resolve("th-claim-status")
	if err := st.UpdateThreadStatus(ctx, "th-claim-status", "stopped"); err != nil {
		t.Fatal(err)
	}
	if ok, _ := st.ClaimOutcomeWake(ctx, "th-claim-status"); ok {
		t.Fatal("claim on stopped thread must fail")
	}
}

// TestRearmOutcomeWakeHonorsBoundaries covers the re-arm half of the
// claim lifecycle: a consumed wake may be restored only while the same
// boundaries that guarded the claim still hold — otherwise a !stop or
// pause landing after the claim would be silently overridden.
func TestRearmOutcomeWakeHonorsBoundaries(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	resolve := func(id string) {
		t.Helper()
		seedOutcomeThread(t, ctx, st, id)
		if err := st.MarkThreadOutcomeUnknown(ctx, id, "node", "node-a", "conn-1", "run", ""); err != nil {
			t.Fatal(err)
		}
		if _, err := autoResumeOutcome(t, ctx, st, id, "note", "executor", "notice", false); err != nil {
			t.Fatal(err)
		}
		if ok, err := st.ClaimOutcomeWake(ctx, id); err != nil || !ok {
			t.Fatalf("setup claim = %v err=%v", ok, err)
		}
	}

	// Happy path: claim → re-arm → claim again, exactly once each.
	resolve("th-rearm")
	if err := st.RearmOutcomeWake(ctx, "th-rearm"); err != nil {
		t.Fatal(err)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-rearm"); !w.WakePending {
		t.Fatal("re-arm did not restore wake_pending")
	}
	if ok, _ := st.ClaimOutcomeWake(ctx, "th-rearm"); !ok {
		t.Fatal("re-armed wake must be claimable")
	}

	// !stop after the claim vetoes the re-arm: the wake stays consumed.
	resolve("th-rearm-stop")
	if err := st.MarkThreadStopBoundary(ctx, "th-rearm-stop"); err != nil {
		t.Fatal(err)
	}
	if err := st.RearmOutcomeWake(ctx, "th-rearm-stop"); err != nil {
		t.Fatal(err)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-rearm-stop"); w.WakePending {
		t.Fatal("re-arm overrode a post-claim !stop boundary")
	}

	// Same for !reset and a non-open status.
	resolve("th-rearm-reset")
	if _, err := st.ResetThreadSeq(ctx, "th-rearm-reset"); err != nil {
		t.Fatal(err)
	}
	_ = st.RearmOutcomeWake(ctx, "th-rearm-reset")
	if w, _ := st.GetOutcomeWake(ctx, "th-rearm-reset"); w.WakePending {
		t.Fatal("re-arm overrode a post-claim !reset boundary")
	}

	resolve("th-rearm-status")
	if err := st.UpdateThreadStatus(ctx, "th-rearm-status", "stopped"); err != nil {
		t.Fatal(err)
	}
	_ = st.RearmOutcomeWake(ctx, "th-rearm-status")
	if w, _ := st.GetOutcomeWake(ctx, "th-rearm-status"); w.WakePending {
		t.Fatal("re-arm fired on a non-open thread")
	}
}

// TestClaimOutcomeWakeAndCreateRunAtomicity proves the wake claim and
// the run insert commit or roll back together: a failed insert can
// never consume the wake without leaving a run behind (or vice versa),
// a boundary refusal writes nothing, and the pending record survives a
// full close/reopen so a crash mid-dispatch still recovers on restart.
func TestClaimOutcomeWakeAndCreateRunAtomicity(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	resolve := func(id string) int64 {
		t.Helper()
		seedOutcomeThread(t, ctx, st, id)
		if err := st.MarkThreadOutcomeUnknown(ctx, id, "node", "node-a", "conn-1", "run", ""); err != nil {
			t.Fatal(err)
		}
		res, err := autoResumeOutcome(t, ctx, st, id, "note", "executor", "notice", false)
		if err != nil {
			t.Fatal(err)
		}
		return res.NoteMsgID
	}
	// wakeRun builds the run a wake chain's first turn would create:
	// TriggerMsgID carries the recovery-note message id the turn was
	// registered for — the claim refuses any other value.
	wakeRun := func(id, runID string, noteMsgID int64) Run {
		return Run{ID: runID, ThreadID: id, AgentID: "executor", TriggerMsgID: noteMsgID, Status: "running", StartedAt: 1}
	}

	// Run-insert failure rolls the whole claim back: the wake stays
	// pending with no partial state — the gap the separate
	// claim-then-create steps used to leave open.
	note := resolve("th-atomic")
	if err := st.CreateRun(ctx, Run{ID: "run-dup", ThreadID: "th-atomic", AgentID: "executor", Status: "done", StartedAt: 1}); err != nil {
		t.Fatal(err)
	}
	if ok, err := st.ClaimOutcomeWakeAndCreateRun(ctx, "th-atomic", wakeRun("th-atomic", "run-dup", note)); err == nil || ok {
		t.Fatalf("claim+create with duplicate run id = %v err=%v, want error", ok, err)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-atomic"); !w.WakePending {
		t.Fatal("failed claim+create consumed the wake — recovery would be lost")
	}

	// The pending record survives a full close/reopen: a crash between
	// claim and dispatch (or anywhere in it) still recovers on restart.
	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	if w, _ := st.GetOutcomeWake(ctx, "th-atomic"); !w.WakePending {
		t.Fatal("wake lost across restart after failed claim+create")
	}

	// A boundary refusal writes nothing either.
	noteStop := resolve("th-atomic-stop")
	if err := st.MarkThreadStopBoundary(ctx, "th-atomic-stop"); err != nil {
		t.Fatal(err)
	}
	if ok, err := st.ClaimOutcomeWakeAndCreateRun(ctx, "th-atomic-stop", wakeRun("th-atomic-stop", "run-new", noteStop)); err != nil || ok {
		t.Fatalf("claim+create after !stop = %v err=%v, want refused", ok, err)
	}
	if _, gerr := st.GetRun(ctx, "run-new"); !errors.Is(gerr, ErrNotFound) {
		t.Fatalf("refused claim still wrote a run row: %v", gerr)
	}

	// Happy path on the reopened DB: claim and run land together,
	// exactly once — then the pre-existing pending wake claims too.
	ok, err := st.ClaimOutcomeWakeAndCreateRun(ctx, "th-atomic", wakeRun("th-atomic", "run-wake", note))
	if err != nil || !ok {
		t.Fatalf("claim+create after restart = %v err=%v", ok, err)
	}
	if run, gerr := st.GetRun(ctx, "run-wake"); gerr != nil || run.Status != "running" {
		t.Fatalf("run row missing after committed claim+create: %+v err=%v", run, gerr)
	}
	// The committed claim persisted its identity: run id, note snapshot,
	// and a zero dispatch mark for startup recovery to audit.
	w, _ := st.GetOutcomeWake(ctx, "th-atomic")
	if w.WakePending || w.WakeClaimRunID != "run-wake" ||
		w.WakeClaimNoteID != note || w.WakeNoteMsgID != note || w.WakeDispatchAt != 0 {
		t.Fatalf("claim identity = %+v, want run-wake/note %d/undispatched", w, note)
	}
	if ok, _ := st.ClaimOutcomeWakeAndCreateRun(ctx, "th-atomic", wakeRun("th-atomic", "run-wake2", note)); ok {
		t.Fatal("second claim+create must fail — wake fires exactly once")
	}
}

// TestClaimOutcomeWakeBindsNoteAndRun pins the claim-time binding that
// keeps a stale wake turn from consuming a newer wake: the claim only
// succeeds when the run's trigger message IS the wake's note message,
// and MarkOutcomeWakeDispatching only marks the exact run that claimed
// the wake, exactly once.
func TestClaimOutcomeWakeBindsNoteAndRun(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	seedOutcomeThread(t, ctx, st, "th-bind")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-bind", "node", "node-a", "conn-1", "run", ""); err != nil {
		t.Fatal(err)
	}
	res, err := autoResumeOutcome(t, ctx, st, "th-bind", "note", "executor", "notice", false)
	if err != nil {
		t.Fatal(err)
	}
	note := res.NoteMsgID

	wakeRun := func(runID string, trigger int64) Run {
		return Run{ID: runID, ThreadID: "th-bind", AgentID: "executor", TriggerMsgID: trigger, Status: "running", StartedAt: 1}
	}

	// A turn registered for a DIFFERENT note (the wake was re-resolved
	// to a newer note after this chain was queued) must not consume it:
	// the claim refuses and the pending wake survives for the sweep.
	if ok, err := st.ClaimOutcomeWakeAndCreateRun(ctx, "th-bind", wakeRun("run-stale", note+999)); err != nil || ok {
		t.Fatalf("claim with mismatched note = %v err=%v, want refused", ok, err)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-bind"); !w.WakePending || w.WakeNoteMsgID != note {
		t.Fatalf("refused claim disturbed the wake: %+v", w)
	}
	if _, gerr := st.GetRun(ctx, "run-stale"); !errors.Is(gerr, ErrNotFound) {
		t.Fatalf("refused claim still wrote a run row: %v", gerr)
	}

	// The correctly-bound turn claims and records its identity.
	if ok, err := st.ClaimOutcomeWakeAndCreateRun(ctx, "th-bind", wakeRun("run-bind", note)); err != nil || !ok {
		t.Fatalf("claim with matching note = %v err=%v", ok, err)
	}
	w, _ := st.GetOutcomeWake(ctx, "th-bind")
	if w.WakeClaimRunID != "run-bind" || w.WakeClaimNoteID != note || w.WakeDispatchAt != 0 {
		t.Fatalf("claim identity = %+v, want run-bind/note %d/undispatched", w, note)
	}

	// Dispatch marking binds to the claiming run: a foreign run id, a
	// repeat mark and a missing claim all refuse; the first matching
	// mark wins.
	if ok, err := st.MarkOutcomeWakeDispatching(ctx, "th-bind", "run-other"); err != nil || ok {
		t.Fatalf("dispatch mark by foreign run = %v err=%v, want refused", ok, err)
	}
	if ok, err := st.MarkOutcomeWakeDispatching(ctx, "th-bind", "run-bind"); err != nil || !ok {
		t.Fatalf("dispatch mark by claiming run = %v err=%v", ok, err)
	}
	if ok, err := st.MarkOutcomeWakeDispatching(ctx, "th-bind", "run-bind"); err != nil || ok {
		t.Fatalf("second dispatch mark = %v err=%v, want refused", ok, err)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-bind"); w.WakeDispatchAt <= 0 {
		t.Fatal("dispatch mark not persisted")
	}

	// A cleared wake loses its claim bookkeeping: nothing may mark or
	// resurrect it afterwards.
	if err := st.ClearOutcomeWake(ctx, "th-bind"); err != nil {
		t.Fatal(err)
	}
	w, _ = st.GetOutcomeWake(ctx, "th-bind")
	if w.WakeClaimRunID != "" || w.WakeClaimNoteID != 0 || w.WakeDispatchAt != 0 {
		t.Fatalf("clear left claim bookkeeping: %+v", w)
	}
	if ok, _ := st.MarkOutcomeWakeDispatching(ctx, "th-bind", "run-bind"); ok {
		t.Fatal("dispatch mark survived ClearOutcomeWake")
	}
}

// TestRecoverOnStartupWakeClaimRecovery exercises the startup-recovery
// half of the wake lifecycle against a REAL committed database: every
// scenario is checkpointed, the store closed and reopened, and only then
// is RecoverOnStartup invoked — exactly what a daemon restart does.
//
// Covered states for a consumed wake whose claiming run was in flight
// at shutdown:
//   - claimed but never dispatched  -> the ORIGINAL wake is re-armed
//   - claimed and dispatch began    -> run + thread become
//     outcome_unknown; the wake bookkeeping is preserved while the
//     freeze marker is re-bound to this run's persisted proof; the
//     wake is never replayed
//   - a !stop boundary landed       -> nothing is re-armed or frozen
//   - the claiming run already done -> untouched
//   - a newer wake is pending       -> the stale claim is ignored
func TestRecoverOnStartupWakeClaimRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	resolveAndClaim := func(id string, dispatch bool) (noteMsgID int64, runID string) {
		t.Helper()
		seedOutcomeThread(t, ctx, st, id)
		if err := st.MarkThreadOutcomeUnknown(ctx, id, "node", "node-a", "conn-1", "run", ""); err != nil {
			t.Fatal(err)
		}
		res, err := autoResumeOutcome(t, ctx, st, id, "note-"+id, "executor", "notice-"+id, false)
		if err != nil {
			t.Fatal(err)
		}
		runID = "run-claim-" + id
		ok, err := st.ClaimOutcomeWakeAndCreateRun(ctx, id, Run{
			ID: runID, ThreadID: id, AgentID: "executor",
			TriggerMsgID: res.NoteMsgID, Status: "running", StartedAt: 1,
		})
		if err != nil || !ok {
			t.Fatalf("claim+create %s = %v err=%v", id, ok, err)
		}
		if dispatch {
			marked, err := st.MarkOutcomeWakeDispatching(ctx, id, runID)
			if err != nil || !marked {
				t.Fatalf("mark dispatching %s = %v err=%v", id, marked, err)
			}
		}
		return res.NoteMsgID, runID
	}

	// Undispatched claim: crash before the dispatch point of no return.
	noteUndispatched, runUndispatched := resolveAndClaim("th-wu", false)
	// Dispatched claim: crash after the point of no return.
	noteDispatched, runDispatched := resolveAndClaim("th-wd", true)
	// Dispatched claim that a !stop then cancelled before shutdown.
	_, runStopped := resolveAndClaim("th-ws", true)
	if err := st.MarkThreadStopBoundary(ctx, "th-ws"); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateThreadStatus(ctx, "th-ws", "stopped"); err != nil {
		t.Fatal(err)
	}
	// Claim whose run completed cleanly before shutdown.
	_, runDone := resolveAndClaim("th-wdone", true)
	if err := st.CompleteRun(ctx, runDone, "done", "", "", "", 2, 1); err != nil {
		t.Fatal(err)
	}
	// Dispatched claim superseded by a NEWER pending wake before shutdown.
	noteSuperseded, runSuperseded := resolveAndClaim("th-wsup", true)
	if _, err := st.db.ExecContext(ctx, `
		UPDATE thread_outcomes SET wake_pending = 1, wake_note_msg_id = wake_note_msg_id + 100000
		WHERE thread_id = 'th-wsup'
	`); err != nil {
		t.Fatal(err)
	}
	// Undispatched claim finalized 'cancelled' in the claim→re-arm gap —
	// a crash there must still re-arm the wake, not strand it consumed.
	noteCancelledUndispatched, runCancelledUndispatched := resolveAndClaim("th-wcu", false)
	if err := st.CompleteRun(ctx, runCancelledUndispatched, "cancelled", "", "vetoed", "", 2, 1); err != nil {
		t.Fatal(err)
	}
	// Dispatched claim cancelled in the same gap: possibly-executed, so
	// it freezes as outcome_unknown like an interrupted claim.
	_, runCancelledDispatched := resolveAndClaim("th-wcd", true)
	if err := st.CompleteRun(ctx, runCancelledDispatched, "cancelled", "", "vetoed", "", 2, 1); err != nil {
		t.Fatal(err)
	}

	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	rec, err := st.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	if rec.InterruptedRuns < 4 {
		t.Fatalf("expected the in-flight claim runs to be interrupted, got %d", rec.InterruptedRuns)
	}
	if rec.RearmedOutcomeWakes != 2 || rec.FrozenWakeRuns != 2 {
		t.Fatalf("wake recovery counts = rearmed %d frozen %d, want 2/2",
			rec.RearmedOutcomeWakes, rec.FrozenWakeRuns)
	}

	// --- undispatched: the original wake is re-hung verbatim ---------
	w, err := st.GetOutcomeWake(ctx, "th-wu")
	if err != nil {
		t.Fatal(err)
	}
	if !w.WakePending || w.WakeNoteMsgID != noteUndispatched ||
		w.WakeAgentID != "executor" || w.WakeNotice != "notice-th-wu" {
		t.Fatalf("undispatched wake not re-armed verbatim: %+v", w)
	}
	th, _ := st.GetThread(ctx, "th-wu")
	if th.Status != "open" {
		t.Fatalf("undispatched thread status = %s, want open", th.Status)
	}
	if run, _ := st.GetRun(ctx, runUndispatched); run.Status != "interrupted" {
		t.Fatalf("undispatched claim run status = %s, want interrupted", run.Status)
	}

	// --- dispatched: unknown result, context preserved, no replay ----
	th, _ = st.GetThread(ctx, "th-wd")
	if th.Status != "outcome_unknown" {
		t.Fatalf("dispatched thread status = %s, want outcome_unknown", th.Status)
	}
	if run, _ := st.GetRun(ctx, runDispatched); run.Status != "outcome_unknown" {
		t.Fatalf("dispatched claim run status = %s, want outcome_unknown", run.Status)
	}
	w, _ = st.GetOutcomeWake(ctx, "th-wd")
	if w.WakePending {
		t.Fatal("dispatched wake must never be re-armed — that would replay possibly-executed work")
	}
	if w.WakeClaimRunID != runDispatched || w.WakeClaimNoteID != noteDispatched ||
		w.WakeNoteMsgID != noteDispatched || w.WakeAgentID != "executor" ||
		w.WakeNotice != "notice-th-wd" || w.WakeDispatchAt <= 0 {
		t.Fatalf("dispatched wake lost its recovery context: %+v", w)
	}
	// The freeze marker is re-bound to THIS freeze: head/frozen_at are
	// refreshed and the run was flipped to 'interrupted' by the startup
	// sweep itself, so attribution is 'startup' — the restart is the
	// proven cause — pinned to the claiming run. The stale pre-restart
	// 'node' marker attribution must not leak through.
	frozen, err := st.ListOutcomeUnknownThreads(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var wd *FrozenOutcomeThread
	for i := range frozen {
		if frozen[i].ID == "th-wd" {
			wd = &frozen[i]
		}
	}
	if wd == nil {
		t.Fatal("dispatched thread missing from outcome_unknown list")
	}
	if wd.OutcomeHead <= 0 || wd.OutcomeFrozenAt <= 0 {
		t.Fatalf("freeze marker not re-bound: %+v", wd)
	}
	if wd.Cause != "startup" || wd.CauseNode != "" || wd.CauseRef != runDispatched {
		t.Fatalf("interrupted claim freeze attribution = %+v, want startup bound to %s", wd, runDispatched)
	}

	// --- !stop boundary: nothing re-armed, nothing frozen -------------
	th, _ = st.GetThread(ctx, "th-ws")
	if th.Status != "stopped" {
		t.Fatalf("stopped thread status = %s, want stopped", th.Status)
	}
	if run, _ := st.GetRun(ctx, runStopped); run.Status != "interrupted" {
		t.Fatalf("stopped claim run status = %s, want interrupted", run.Status)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-ws"); w.WakePending {
		t.Fatal("wake re-armed over a !stop boundary")
	}

	// --- completed run: untouched --------------------------------------
	th, _ = st.GetThread(ctx, "th-wdone")
	if th.Status != "open" {
		t.Fatalf("completed-claim thread status = %s, want open", th.Status)
	}
	if run, _ := st.GetRun(ctx, runDone); run.Status != "done" {
		t.Fatalf("completed claim run status = %s, want done", run.Status)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-wdone"); w.WakePending {
		t.Fatal("wake resurrected for an already-completed run")
	}

	// --- cancelled undispatched claim: re-armed verbatim ---------------
	w, err = st.GetOutcomeWake(ctx, "th-wcu")
	if err != nil {
		t.Fatal(err)
	}
	if !w.WakePending || w.WakeNoteMsgID != noteCancelledUndispatched {
		t.Fatalf("cancelled-undispatched wake not re-armed: %+v", w)
	}
	if run, _ := st.GetRun(ctx, runCancelledUndispatched); run.Status != "cancelled" {
		t.Fatalf("cancelled-undispatched claim run status = %s, want cancelled", run.Status)
	}

	// --- cancelled dispatched claim: frozen, never replayed ------------
	th, _ = st.GetThread(ctx, "th-wcd")
	if th.Status != "outcome_unknown" {
		t.Fatalf("cancelled-dispatched thread status = %s, want outcome_unknown", th.Status)
	}
	if run, _ := st.GetRun(ctx, runCancelledDispatched); run.Status != "outcome_unknown" {
		t.Fatalf("cancelled-dispatched claim run status = %s, want outcome_unknown", run.Status)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-wcd"); w.WakePending {
		t.Fatal("cancelled-dispatched wake re-armed — would replay possibly-executed work")
	}

	// --- superseded by a newer wake: stale claim ignored ---------------
	th, _ = st.GetThread(ctx, "th-wsup")
	if th.Status != "open" {
		t.Fatalf("superseded thread status = %s, want open", th.Status)
	}
	if run, _ := st.GetRun(ctx, runSuperseded); run.Status != "interrupted" {
		t.Fatalf("superseded claim run status = %s, want interrupted", run.Status)
	}
	w, _ = st.GetOutcomeWake(ctx, "th-wsup")
	if !w.WakePending || w.WakeNoteMsgID != noteSuperseded+100000 {
		t.Fatalf("newer pending wake disturbed: %+v", w)
	}
}

// TestOutcomeWakeColumnsMigrateLegacyDB proves databases written before
// the claim/dispatch columns existed upgrade cleanly: Open adds them via
// migrateColumns and the full claim → dispatch-mark → startup-recovery
// lifecycle then works on the migrated row.
func TestOutcomeWakeColumnsMigrateLegacyDB(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db", "legacy.db")
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw: %v", err)
	}
	// Pre-change thread_outcomes: every column except wake_claim_run_id,
	// wake_claim_note_id and wake_dispatch_at.
	if _, err := raw.Exec(`
		CREATE TABLE thread_outcomes (
			thread_id        TEXT PRIMARY KEY,
			head             INTEGER NOT NULL DEFAULT 0,
			frozen_at        INTEGER NOT NULL DEFAULT 0,
			cause            TEXT NOT NULL DEFAULT '',
			cause_node       TEXT NOT NULL DEFAULT '',
			lost_conn        TEXT NOT NULL DEFAULT '',
			cause_kind       TEXT NOT NULL DEFAULT '',
			cause_ref        TEXT NOT NULL DEFAULT '',
			wake_pending     INTEGER NOT NULL DEFAULT 0,
			wake_agent_id    TEXT NOT NULL DEFAULT '',
			wake_note_msg_id INTEGER NOT NULL DEFAULT 0,
			wake_notice      TEXT NOT NULL DEFAULT '',
			created_at       INTEGER NOT NULL,
			updated_at       INTEGER NOT NULL
		);
	`); err != nil {
		t.Fatalf("seed legacy db: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close raw: %v", err)
	}

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open migrated: %v", err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	seedOutcomeThread(t, ctx, st, "th-legacy-wake")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-legacy-wake", "node", "node-a", "conn-1", "run", ""); err != nil {
		t.Fatal(err)
	}
	res, err := autoResumeOutcome(t, ctx, st, "th-legacy-wake", "note", "executor", "notice", false)
	if err != nil {
		t.Fatal(err)
	}
	ok, err := st.ClaimOutcomeWakeAndCreateRun(ctx, "th-legacy-wake", Run{
		ID: "run-legacy-wake", ThreadID: "th-legacy-wake", AgentID: "executor",
		TriggerMsgID: res.NoteMsgID, Status: "running", StartedAt: 1,
	})
	if err != nil || !ok {
		t.Fatalf("claim on migrated db = %v err=%v", ok, err)
	}
	marked, err := st.MarkOutcomeWakeDispatching(ctx, "th-legacy-wake", "run-legacy-wake")
	if err != nil || !marked {
		t.Fatalf("dispatch mark on migrated db = %v err=%v", marked, err)
	}
	w, _ := st.GetOutcomeWake(ctx, "th-legacy-wake")
	if w.WakeClaimRunID != "run-legacy-wake" || w.WakeClaimNoteID != res.NoteMsgID || w.WakeDispatchAt <= 0 {
		t.Fatalf("migrated claim fields = %+v", w)
	}
}

// claimWakeForFinalize seeds an outcome thread, resolves it and lets
// runID claim the wake — optionally marking dispatch — mirroring the
// scheduler's claim path. Returns the recovery-note message id.
func claimWakeForFinalize(t *testing.T, ctx context.Context, st *Store, id, runID string, dispatch bool) int64 {
	t.Helper()
	seedOutcomeThread(t, ctx, st, id)
	if err := st.MarkThreadOutcomeUnknown(ctx, id, "node", "node-a", "conn-1", "run", ""); err != nil {
		t.Fatal(err)
	}
	res, err := autoResumeOutcome(t, ctx, st, id, "note-"+id, "executor", "notice-"+id, false)
	if err != nil {
		t.Fatal(err)
	}
	ok, err := st.ClaimOutcomeWakeAndCreateRun(ctx, id, Run{
		ID: runID, ThreadID: id, AgentID: "executor",
		TriggerMsgID: res.NoteMsgID, Status: "running", StartedAt: 1,
	})
	if err != nil || !ok {
		t.Fatalf("claim+create %s = %v err=%v", id, ok, err)
	}
	if dispatch {
		marked, err := st.MarkOutcomeWakeDispatching(ctx, id, runID)
		if err != nil || !marked {
			t.Fatalf("mark dispatching %s = %v err=%v", id, marked, err)
		}
	}
	return res.NoteMsgID
}

// TestCompleteRunAndRearmWakeAtomic proves the transactional
// finalization interface closes the CompleteRun→RearmOutcomeWake crash
// window: run completion and wake re-arm commit or roll back together,
// the re-arm re-verifies claim run + note identity + every boundary,
// and the whole thing survives a close/reopen.
func TestCompleteRunAndRearmWakeAtomic(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	// Happy path: a dispatched claim finalized 'failed' with the
	// pre-wire node-offline error re-arms the ORIGINAL wake verbatim —
	// run completed, wake_pending restored, dispatch mark reset, claim
	// identity kept as audit.
	note := claimWakeForFinalize(t, ctx, st, "th-rw", "run-rw", true)
	rearmed, err := st.CompleteRunAndRearmWake(ctx, RunCompletion{
		ID: "run-rw", ThreadID: "th-rw", Status: "failed",
		ErrMsg:  "execution node is offline: send runtime.run_turn to node node-a: write failed",
		EndedAt: 10, DurationMs: 5,
	})
	if err != nil || !rearmed {
		t.Fatalf("rearm finalize = %v err=%v, want rearmed", rearmed, err)
	}
	run, _ := st.GetRun(ctx, "run-rw")
	if run.Status != "failed" || run.EndedAt != 10 || run.DurationMs != 5 {
		t.Fatalf("run not completed atomically: %+v", run)
	}
	w, _ := st.GetOutcomeWake(ctx, "th-rw")
	if !w.WakePending || w.WakeNoteMsgID != note || w.WakeAgentID != "executor" ||
		w.WakeNotice != "notice-th-rw" || w.WakeDispatchAt != 0 ||
		w.WakeClaimRunID != "run-rw" || w.WakeClaimNoteID != note {
		t.Fatalf("wake not re-armed verbatim: %+v", w)
	}

	// The committed state survives a full close/reopen.
	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	w, _ = st.GetOutcomeWake(ctx, "th-rw")
	if !w.WakePending || w.WakeClaimRunID != "run-rw" {
		t.Fatalf("re-armed wake lost across restart: %+v", w)
	}

	// A !stop landing after the claim vetoes the re-arm but the run
	// completion still commits — refusal is reported, not an error.
	claimWakeForFinalize(t, ctx, st, "th-rw-stop", "run-rw-stop", false)
	if err := st.MarkThreadStopBoundary(ctx, "th-rw-stop"); err != nil {
		t.Fatal(err)
	}
	rearmed, err = st.CompleteRunAndRearmWake(ctx, RunCompletion{
		ID: "run-rw-stop", ThreadID: "th-rw-stop", Status: "cancelled", EndedAt: 11,
	})
	if err != nil || rearmed {
		t.Fatalf("rearm over !stop = %v err=%v, want refused", rearmed, err)
	}
	if run, _ := st.GetRun(ctx, "run-rw-stop"); run.Status != "cancelled" {
		t.Fatalf("refused rearm must still complete the run, got %+v", run)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-rw-stop"); w.WakePending {
		t.Fatal("rearm resurrected a wake over a !stop boundary")
	}

	// A non-claiming run on the same thread completes normally but can
	// never re-arm a wake it does not own.
	claimWakeForFinalize(t, ctx, st, "th-rw-other", "run-rw-claim", false)
	if err := st.CreateRun(ctx, Run{ID: "run-rw-other", ThreadID: "th-rw-other", AgentID: "executor", Status: "running", StartedAt: 1}); err != nil {
		t.Fatal(err)
	}
	rearmed, err = st.CompleteRunAndRearmWake(ctx, RunCompletion{
		ID: "run-rw-other", ThreadID: "th-rw-other", Status: "failed", EndedAt: 12,
	})
	if err != nil || rearmed {
		t.Fatalf("foreign run rearm = %v err=%v, want refused", rearmed, err)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-rw-other"); w.WakePending || w.WakeClaimRunID != "run-rw-claim" {
		t.Fatalf("foreign run disturbed the claim: %+v", w)
	}

	// Success and ambiguous statuses never re-arm: 'done' consumed the
	// wake legitimately, 'outcome_unknown' must freeze instead.
	claimWakeForFinalize(t, ctx, st, "th-rw-done", "run-rw-done", false)
	rearmed, err = st.CompleteRunAndRearmWake(ctx, RunCompletion{
		ID: "run-rw-done", ThreadID: "th-rw-done", Status: "done", EndedAt: 13,
	})
	if err != nil || rearmed {
		t.Fatalf("done rearm = %v err=%v, want refused", rearmed, err)
	}
	claimWakeForFinalize(t, ctx, st, "th-rw-unk", "run-rw-unk", false)
	rearmed, err = st.CompleteRunAndRearmWake(ctx, RunCompletion{
		ID: "run-rw-unk", ThreadID: "th-rw-unk", Status: "outcome_unknown", EndedAt: 14,
	})
	if err != nil || rearmed {
		t.Fatalf("outcome_unknown rearm = %v err=%v, want refused", rearmed, err)
	}

	// A wake re-resolved to a newer note refuses the stale claim's
	// re-arm — the old claim can never overwrite the new wake.
	claimWakeForFinalize(t, ctx, st, "th-rw-sup", "run-rw-sup", false)
	if _, err := st.db.ExecContext(ctx, `
		UPDATE thread_outcomes SET wake_note_msg_id = wake_note_msg_id + 100000
		WHERE thread_id = 'th-rw-sup'
	`); err != nil {
		t.Fatal(err)
	}
	rearmed, err = st.CompleteRunAndRearmWake(ctx, RunCompletion{
		ID: "run-rw-sup", ThreadID: "th-rw-sup", Status: "failed", EndedAt: 15,
	})
	if err != nil || rearmed {
		t.Fatalf("superseded rearm = %v err=%v, want refused", rearmed, err)
	}

	// A missing run rolls everything back with ErrNotFound.
	if _, err := st.CompleteRunAndRearmWake(ctx, RunCompletion{
		ID: "run-ghost", ThreadID: "th-rw", Status: "failed", EndedAt: 16,
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing run err = %v, want ErrNotFound", err)
	}
}

// TestCompleteRunAndFreezeOutcomeAtomic proves the freeze half of the
// transactional interface: run completion and thread freeze commit
// together, an already-frozen thread keeps its first marker, and a
// missing thread rolls the run completion back entirely.
func TestCompleteRunAndFreezeOutcomeAtomic(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	// Happy path: run + thread freeze + accurate attribution in one tx.
	createBatchTestThread(t, ctx, st, "th-frz")
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-frz", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "work",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{ID: "run-frz", ThreadID: "th-frz", AgentID: "executor", Status: "running", StartedAt: 1}); err != nil {
		t.Fatal(err)
	}
	fr := OutcomeFreezeAttribution{Cause: "node", CauseNode: "node-a", LostConn: "conn-9", CauseKind: "run", CauseRef: "run-frz"}
	if err := st.CompleteRunAndFreezeOutcome(ctx, RunCompletion{
		ID: "run-frz", ThreadID: "th-frz", Status: "outcome_unknown",
		ErrMsg: "turn outcome unknown", EndedAt: 20, DurationMs: 7,
	}, fr); err != nil {
		t.Fatalf("freeze finalize: %v", err)
	}
	run, _ := st.GetRun(ctx, "run-frz")
	if run.Status != "outcome_unknown" || run.EndedAt != 20 {
		t.Fatalf("run not completed: %+v", run)
	}
	th, _ := st.GetThread(ctx, "th-frz")
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread not frozen: %s", th.Status)
	}
	frozen, err := st.ListOutcomeUnknownThreads(ctx)
	if err != nil || len(frozen) != 1 {
		t.Fatalf("frozen list = %+v err=%v", frozen, err)
	}
	ft := frozen[0]
	if ft.Cause != "node" || ft.CauseNode != "node-a" || ft.LostConn != "conn-9" ||
		ft.CauseKind != "run" || ft.CauseRef != "run-frz" || ft.OutcomeHead <= 0 || ft.OutcomeFrozenAt <= 0 {
		t.Fatalf("freeze marker = %+v", ft)
	}

	// Re-freezing an already-frozen thread completes the run but keeps
	// the FIRST marker — head/frozen_at/attribution must not move.
	if err := st.CreateRun(ctx, Run{ID: "run-frz-2", ThreadID: "th-frz", AgentID: "executor", Status: "running", StartedAt: 2}); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteRunAndFreezeOutcome(ctx, RunCompletion{
		ID: "run-frz-2", ThreadID: "th-frz", Status: "outcome_unknown", EndedAt: 21,
	}, OutcomeFreezeAttribution{Cause: "", CauseKind: "run", CauseRef: "run-frz-2"}); err != nil {
		t.Fatalf("re-freeze: %v", err)
	}
	frozen2, _ := st.ListOutcomeUnknownThreads(ctx)
	if len(frozen2) != 1 || frozen2[0].OutcomeHead != ft.OutcomeHead ||
		frozen2[0].OutcomeFrozenAt != ft.OutcomeFrozenAt || frozen2[0].CauseRef != "run-frz" {
		t.Fatalf("first marker overwritten: %+v vs %+v", frozen2[0], ft)
	}

	// A run on a missing thread fails mid-transaction: the run update
	// lands but the freeze cannot, so EVERYTHING rolls back — the run
	// stays 'running' for the next startup sweep instead of stranding
	// a terminal row on a ghost thread.
	if err := st.CreateRun(ctx, Run{ID: "run-ghost", ThreadID: "th-ghost", AgentID: "executor", Status: "running", StartedAt: 3}); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteRunAndFreezeOutcome(ctx, RunCompletion{
		ID: "run-ghost", ThreadID: "th-ghost", Status: "outcome_unknown", EndedAt: 22,
	}, fr); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ghost thread freeze err = %v, want ErrNotFound", err)
	}
	if run, _ := st.GetRun(ctx, "run-ghost"); run.Status != "running" {
		t.Fatalf("rolled-back completion leaked: %+v", run)
	}

	// The committed freeze survives a close/reopen.
	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })
	th, _ = st.GetThread(ctx, "th-frz")
	if th.Status != "outcome_unknown" {
		t.Fatalf("freeze lost across restart: %s", th.Status)
	}
}

// TestCompleteRunOutcomeExplicitOverridesStaleStamp reproduces the
// finalize/offline-callback race the review caught: a DAG task turn
// received the worker's ONLINE outcome_unknown response but had not
// committed its terminal row when the node-offline callback saw the
// run still 'running' and stamped disconnect proof on it. The
// finalize's unattributed verdict must overwrite that stale stamp —
// preserve-on-empty would resurrect 'node' proof and let the anomaly
// auto-resume on reconnect.
func TestCompleteRunOutcomeExplicitOverridesStaleStamp(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-race")
	createBatchTestThread(t, ctx, st, "th-race2")

	// The 'graphs' freeze scope needs the task→run link the node-loss
	// path leaves behind.
	g, tasks := dagTestGraph("g-race", "th-race",
		DagTask{ID: "ta", Goal: "g", AgentID: "executor", AgentName: "执行者", Access: "read", Deps: "[]", Status: "outcome_unknown", RunID: "run-race"})
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-race", ThreadID: "th-race", AgentID: "executor",
		Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}

	// The offline callback wins the race: the run is still 'running',
	// so it flips outcome_unknown AND stamps 'node' disconnect proof.
	if err := st.MarkDagRunOutcomeUnknown(ctx, "run-race", "node lost", "node", "node-a", "conn-1"); err != nil {
		t.Fatal(err)
	}
	if got := outcomeCauseOf(t, st, "run-race"); got != "node" {
		t.Fatalf("pre-finalize outcome_cause = %q, want node", got)
	}

	// The finalize then commits the ONLINE anomaly verdict — empty
	// attribution, explicit write. Without OutcomeExplicit the stale
	// 'node' stamp survives (the bug); with it the verdict is final.
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID: "run-race", ThreadID: "th-race", Status: "outcome_unknown",
		Action: "dag_task", ErrMsg: "turn outcome unknown", EndedAt: 2, DurationMs: 1,
		OutcomeExplicit: true,
	}); err != nil {
		t.Fatal(err)
	}
	if got := outcomeCauseOf(t, st, "run-race"); got != "" {
		t.Fatalf("post-finalize outcome_cause = %q, want empty", got)
	}

	// Contrast on a second thread: the same finalize WITHOUT
	// OutcomeExplicit preserves the stale stamp — documenting why the
	// flag exists.
	if err := st.CreateRun(ctx, Run{
		ID: "run-race2", ThreadID: "th-race2", AgentID: "executor",
		Status: "running", StartedAt: 3,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkDagRunOutcomeUnknown(ctx, "run-race2", "node lost", "node", "node-a", "conn-1"); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID: "run-race2", ThreadID: "th-race2", Status: "outcome_unknown",
		Action: "dag_task", EndedAt: 4, DurationMs: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if got := outcomeCauseOf(t, st, "run-race2"); got != "node" {
		t.Fatalf("non-explicit outcome_cause = %q, want preserved node", got)
	}

	// The node-loss freeze marker ('node', graphs scope) passes cause
	// admission — the cleared run is what must veto the resume: it
	// sits inside the freeze's scope yet carries no disconnect proof.
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-race", "node", "node-a", "conn-1", "graphs", "g-race"); err != nil {
		t.Fatal(err)
	}
	if _, err := autoResumeOutcome(t, ctx, st, "th-race", "note", "executor", "notice", false); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("auto resume over cleared anomaly = %v, want ErrNoUnknownOutcome", err)
	}
	if th, _ := st.GetThread(ctx, "th-race"); th.Status != "outcome_unknown" {
		t.Fatalf("thread = %s, want outcome_unknown", th.Status)
	}
	if r, _ := st.GetRun(ctx, "run-race"); r.Status != "outcome_unknown" {
		t.Fatalf("run-race = %s, want outcome_unknown", r.Status)
	}
	if w, _ := st.GetOutcomeWake(ctx, "th-race"); w.WakePending {
		t.Fatal("refused resume left a pending wake")
	}
}

// TestRecoverOnStartupFinalizedClaimRecovery exercises the startup
// audit's coverage of runs already finalized 'failed'/'outcome_unknown'
// when the daemon died — the states CompleteRun commits BEFORE the
// paired wake re-arm / thread freeze. Every scenario is checkpointed,
// the store closed, reopened, audited, then audited a SECOND time to
// prove idempotency.
func TestRecoverOnStartupFinalizedClaimRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	// finalizeClaim completes the claiming run through the structured
	// finalize interface — simulating a crash after the run completion
	// committed but before the paired wake re-arm or thread freeze
	// did. Startup recovery audits ONLY the persisted dispatch phase
	// and outcome attribution; ErrMsg is along for the ride and must
	// never drive the classification.
	finalizeClaim := func(id, runID string, c RunCompletion) {
		t.Helper()
		c.ID, c.ThreadID = runID, id
		c.EndedAt, c.DurationMs = 2, 1
		if err := st.CompleteRunDetailed(ctx, c); err != nil {
			t.Fatal(err)
		}
	}
	nodeOfflineMsg := "execution node is offline: send runtime.run_turn to node node-a: write failed"

	// Dispatched claim finalized 'failed' with persisted 'pre_wire'
	// proof: provably undelivered → wake re-arms. The error text is a
	// plain business error on purpose — the phase, not the message,
	// carries the proof.
	claimWakeForFinalize(t, ctx, st, "th-fw", "run-fw", true)
	finalizeClaim("th-fw", "run-fw", RunCompletion{
		Status: "failed", ErrMsg: "vetoed before send", DispatchPhase: RunDispatchPreWire,
	})
	// Dispatched claim finalized 'failed' with 'sent' proof and an
	// ordinary business error: determinate outcome → wake stays
	// consumed, nothing frozen.
	claimWakeForFinalize(t, ctx, st, "th-fb", "run-fb", true)
	finalizeClaim("th-fb", "run-fb", RunCompletion{
		Status: "failed", ErrMsg: "agent reported error", DispatchPhase: RunDispatchSent,
	})
	// Dispatched claim finalized 'failed' whose error text LOOKS like
	// the pre-wire node-offline failure but whose persisted phase says
	// the request went out ('sent'): a worker-side failure echoing the
	// offline wording must never be replayed. This is the case the old
	// error-string audit got wrong.
	claimWakeForFinalize(t, ctx, st, "th-fx", "run-fx", true)
	finalizeClaim("th-fx", "run-fx", RunCompletion{
		Status: "failed", ErrMsg: nodeOfflineMsg, DispatchPhase: RunDispatchSent,
	})
	// Undispatched claim finalized 'failed': provably undispatched →
	// re-arms regardless of the recorded phase.
	claimWakeForFinalize(t, ctx, st, "th-fu", "run-fu", false)
	finalizeClaim("th-fu", "run-fu", RunCompletion{Status: "failed", ErrMsg: "vetoed"})
	// Dispatched claim finalized 'outcome_unknown': possibly executed →
	// thread freezes, original marker preserved, wake never replays.
	claimWakeForFinalize(t, ctx, st, "th-uk", "run-uk", true)
	finalizeClaim("th-uk", "run-uk", RunCompletion{
		Status: "outcome_unknown", ErrMsg: "turn outcome unknown after disconnect",
		DispatchPhase: RunDispatchSent,
		OutcomeCause:  "node", OutcomeNode: "node-a", OutcomeLostConn: "conn-3",
	})
	// Undispatched claim finalized 'outcome_unknown': contradictory but
	// freezing is always the safe side — never replays.
	claimWakeForFinalize(t, ctx, st, "th-uk0", "run-uk0", false)
	finalizeClaim("th-uk0", "run-uk0", RunCompletion{Status: "outcome_unknown", ErrMsg: "turn outcome unknown"})

	// Non-claimed outcome_unknown runs on still-open threads: the
	// completion→freeze gap. Attribution comes from the run's persisted
	// outcome_* fields — th-ou-node carries trusted node-disconnect
	// proof (with a stale pre-restart conn generation that must be
	// dropped), th-ou-plain has none and stays unattributed even though
	// its error text mimics a disconnect, a !stop boundary at the
	// trigger vetoes, a DAG task run freezes with 'graphs' attribution,
	// and an ordinary 'failed' run is untouched.
	seedPlainUnknownRun := func(id, runID, errMsg string, oc, on, ol string) int64 {
		t.Helper()
		createBatchTestThread(t, ctx, st, id)
		msg, _, err := st.InsertMessage(ctx, Message{
			ThreadID: id, AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK-" + id,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := st.CreateRun(ctx, Run{
			ID: runID, ThreadID: id, AgentID: "executor",
			TriggerMsgID: msg.ID, Status: "running", StartedAt: 1,
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.CompleteRunDetailed(ctx, RunCompletion{
			ID: runID, ThreadID: id, Status: "outcome_unknown", ErrMsg: errMsg,
			EndedAt: 2, DurationMs: 1,
			OutcomeCause: oc, OutcomeNode: on, OutcomeLostConn: ol,
		}); err != nil {
			t.Fatal(err)
		}
		return msg.ID
	}
	seedPlainUnknownRun("th-ou-node", "run-ou-node",
		"turn outcome unknown after disconnect: node node-b disconnected while runtime.run_turn was in flight: execution node is offline",
		"node", "node-b", "conn-3")
	seedPlainUnknownRun("th-ou-plain", "run-ou-plain",
		"turn outcome unknown after disconnect: node node-b disconnected while runtime.run_turn was in flight: execution node is offline",
		"", "", "")
	seedPlainUnknownRun("th-ou-stop", "run-ou-stop", "turn outcome unknown", "", "", "")
	if err := st.MarkThreadStopBoundary(ctx, "th-ou-stop"); err != nil {
		t.Fatal(err)
	}
	// A plain 'failed' run on an open thread is a determinate outcome —
	// the audit must never replay or freeze it.
	createBatchTestThread(t, ctx, st, "th-plain-fail")
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-plain-fail", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK-FAIL",
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-plain-fail", ThreadID: "th-plain-fail", AgentID: "executor",
		Status: "failed", ErrorMsg: "boom", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	// DAG task run whose thread freeze never committed: graph still
	// active → freeze with 'graphs' attribution.
	createBatchTestThread(t, ctx, st, "th-ou-dag")
	if _, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-ou-dag", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK-DAG",
	}); err != nil {
		t.Fatal(err)
	}
	g, tasks := dagTestGraph("g-ou", "th-ou-dag",
		DagTask{ID: "t1", Goal: "write", AgentID: "executor", Status: "outcome_unknown", RunID: "run-ou-dag"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-ou-dag", ThreadID: "th-ou-dag", AgentID: "executor",
		Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID: "run-ou-dag", ThreadID: "th-ou-dag", Status: "outcome_unknown",
		ErrMsg:  "outcome_unknown: node node-c disconnected while runtime.run_turn was in flight",
		EndedAt: 2, DurationMs: 1,
		OutcomeCause: "node", OutcomeNode: "node-c", OutcomeLostConn: "conn-5",
	}); err != nil {
		t.Fatal(err)
	}

	// Capture th-uk's wake bookkeeping before shutdown: the claimed
	// audit must preserve the consumed claim, its note snapshot and the
	// dispatch mark verbatim — only the freeze fields are re-bound.
	ukWakeBefore, err := st.GetOutcomeWake(ctx, "th-uk")
	if err != nil {
		t.Fatal(err)
	}
	ukNote := ukWakeBefore.WakeNoteMsgID

	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	rec, err := st.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	// Rearmed: th-fw (failed+pre_wire proof), th-fu (undispatched).
	// Frozen: th-uk, th-uk0 (claimed outcome_unknown), th-ou-node,
	// th-ou-plain, th-ou-dag (orphan outcome_unknown). th-fb and th-fx
	// skipped (determinate 'failed'), th-ou-stop vetoed, th-plain-fail
	// untouched.
	if rec.RearmedOutcomeWakes != 2 {
		t.Fatalf("RearmedOutcomeWakes = %d, want 2", rec.RearmedOutcomeWakes)
	}
	if rec.FrozenWakeRuns != 5 {
		t.Fatalf("FrozenWakeRuns = %d, want 5", rec.FrozenWakeRuns)
	}

	// --- dispatched failed+pre_wire: re-armed verbatim ---------------
	w, _ := st.GetOutcomeWake(ctx, "th-fw")
	if !w.WakePending || w.WakeNoteMsgID == 0 || w.WakeDispatchAt != 0 {
		t.Fatalf("prewire-failed wake not re-armed: %+v", w)
	}
	if run, _ := st.GetRun(ctx, "run-fw"); run.Status != "failed" {
		t.Fatalf("prewire-failed run status = %s, want failed", run.Status)
	}
	// --- business-failed claim: untouched ----------------------------
	w, _ = st.GetOutcomeWake(ctx, "th-fb")
	if w.WakePending {
		t.Fatal("business failure re-armed — would replay executed work")
	}
	if th, _ := st.GetThread(ctx, "th-fb"); th.Status != "open" {
		t.Fatalf("business-failed thread status = %s, want open", th.Status)
	}
	if run, _ := st.GetRun(ctx, "run-fb"); run.Status != "failed" {
		t.Fatalf("business-failed run status = %s, want failed", run.Status)
	}
	// --- offline-looking text but 'sent' proof: untouched -------------
	// Identical error wording to th-fw's old shape must not matter —
	// the persisted phase is the only delivery evidence.
	w, _ = st.GetOutcomeWake(ctx, "th-fx")
	if w.WakePending {
		t.Fatal("sent-phase failure re-armed on error text alone — would replay executed work")
	}
	if th, _ := st.GetThread(ctx, "th-fx"); th.Status != "open" {
		t.Fatalf("sent-failed thread status = %s, want open", th.Status)
	}
	if run, _ := st.GetRun(ctx, "run-fx"); run.Status != "failed" {
		t.Fatalf("sent-failed run status = %s, want failed", run.Status)
	}
	// --- undispatched failed claim: re-armed --------------------------
	w, _ = st.GetOutcomeWake(ctx, "th-fu")
	if !w.WakePending {
		t.Fatal("undispatched failed claim not re-armed")
	}
	// --- outcome_unknown claims: frozen, never replayed ---------------
	for _, id := range []string{"th-uk", "th-uk0"} {
		th, _ := st.GetThread(ctx, id)
		if th.Status != "outcome_unknown" {
			t.Fatalf("%s thread status = %s, want outcome_unknown", id, th.Status)
		}
		if w, _ := st.GetOutcomeWake(ctx, id); w.WakePending {
			t.Fatalf("%s outcome_unknown wake re-armed — would replay", id)
		}
	}
	// th-uk's freeze is re-bound to THIS run: attribution comes from the
	// run's persisted outcome_* proof ('node'/'node-a', stale conn
	// generation dropped), cause_ref pins run-uk, and the consumed
	// claim bookkeeping survives untouched. The pre-restart 'node'
	// marker the startup sweep downgraded to 'startup' is overwritten —
	// the fresh proof is newer evidence, not a stale reuse.
	frozen, _ := st.ListOutcomeUnknownThreads(ctx)
	var uk *FrozenOutcomeThread
	for i := range frozen {
		if frozen[i].ID == "th-uk" {
			uk = &frozen[i]
		}
	}
	if uk == nil || uk.Cause != "node" || uk.CauseNode != "node-a" ||
		uk.LostConn != "" || uk.CauseKind != "run" || uk.CauseRef != "run-uk" {
		t.Fatalf("claimed freeze not bound to run proof: %+v", uk)
	}
	if uk.OutcomeHead <= 0 || uk.OutcomeFrozenAt <= 0 {
		t.Fatalf("claimed freeze marker lost head/frozen_at: %+v", uk)
	}
	w, _ = st.GetOutcomeWake(ctx, "th-uk")
	if w.WakePending || w.WakeNoteMsgID != ukNote ||
		w.WakeClaimRunID != ukWakeBefore.WakeClaimRunID ||
		w.WakeClaimNoteID != ukWakeBefore.WakeClaimNoteID ||
		w.WakeDispatchAt != ukWakeBefore.WakeDispatchAt {
		t.Fatalf("claimed wake bookkeeping not preserved: before=%+v after=%+v",
			ukWakeBefore, w)
	}
	// th-uk0's run carries NO outcome proof: the freeze stays
	// unattributed (manual path) and is still bound to its run — the
	// stale 'startup' marker attribution must not leak through.
	var uk0 *FrozenOutcomeThread
	for i := range frozen {
		if frozen[i].ID == "th-uk0" {
			uk0 = &frozen[i]
		}
	}
	if uk0 == nil || uk0.Cause != "" || uk0.CauseNode != "" ||
		uk0.CauseKind != "run" || uk0.CauseRef != "run-uk0" {
		t.Fatalf("unproven claimed freeze invented attribution: %+v", uk0)
	}
	// --- orphan serial run: frozen with persisted node attribution ----
	// outcome_cause/outcome_node come from the run row verbatim;
	// outcome_lost_conn ('conn-3') is a pre-restart generation and is
	// deliberately dropped so any live connection qualifies.
	th, _ := st.GetThread(ctx, "th-ou-node")
	if th.Status != "outcome_unknown" {
		t.Fatalf("orphan thread status = %s, want outcome_unknown", th.Status)
	}
	var ouNode *FrozenOutcomeThread
	for i := range frozen {
		if frozen[i].ID == "th-ou-node" {
			ouNode = &frozen[i]
		}
	}
	if ouNode == nil || ouNode.Cause != "node" || ouNode.CauseNode != "node-b" ||
		ouNode.LostConn != "" ||
		ouNode.CauseKind != "run" || ouNode.CauseRef != "run-ou-node" {
		t.Fatalf("orphan freeze attribution = %+v", ouNode)
	}
	// --- orphan with IDENTICAL disconnect text but no persisted
	// attribution: frozen yet unattributed — error text is never
	// evidence, so this online-anomaly-shaped row keeps the manual path.
	th, _ = st.GetThread(ctx, "th-ou-plain")
	if th.Status != "outcome_unknown" {
		t.Fatalf("unattributed orphan thread status = %s, want outcome_unknown", th.Status)
	}
	var ouPlain *FrozenOutcomeThread
	for i := range frozen {
		if frozen[i].ID == "th-ou-plain" {
			ouPlain = &frozen[i]
		}
	}
	if ouPlain == nil || ouPlain.Cause != "" || ouPlain.CauseNode != "" ||
		ouPlain.CauseKind != "run" || ouPlain.CauseRef != "run-ou-plain" {
		t.Fatalf("unattributed orphan freeze = %+v", ouPlain)
	}
	// --- orphan behind a !stop boundary: not frozen -------------------
	if th, _ := st.GetThread(ctx, "th-ou-stop"); th.Status == "outcome_unknown" {
		t.Fatal("audit froze over a !stop boundary")
	}
	// --- orphan DAG run: frozen with graphs attribution ---------------
	th, _ = st.GetThread(ctx, "th-ou-dag")
	if th.Status != "outcome_unknown" {
		t.Fatalf("dag orphan thread status = %s, want outcome_unknown", th.Status)
	}
	var ouDag *FrozenOutcomeThread
	frozen, _ = st.ListOutcomeUnknownThreads(ctx)
	for i := range frozen {
		if frozen[i].ID == "th-ou-dag" {
			ouDag = &frozen[i]
		}
	}
	if ouDag == nil || ouDag.Cause != "node" || ouDag.CauseNode != "node-c" ||
		ouDag.CauseKind != "graphs" || ouDag.CauseRef != "g-ou" {
		t.Fatalf("dag orphan freeze attribution = %+v", ouDag)
	}
	// --- ordinary failure: untouched ----------------------------------
	if th, _ := st.GetThread(ctx, "th-plain-fail"); th.Status == "outcome_unknown" {
		t.Fatal("audit froze a thread with only a determinate failure")
	}

	// A second audit on the same committed state must be a no-op:
	// re-armed wakes are pending again, frozen threads already carry
	// outcome_unknown, and skipped claims classify identically.
	rec2, err := st.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("second RecoverOnStartup: %v", err)
	}
	if rec2.RearmedOutcomeWakes != 0 || rec2.FrozenWakeRuns != 0 {
		t.Fatalf("second audit not idempotent: rearmed=%d frozen=%d",
			rec2.RearmedOutcomeWakes, rec2.FrozenWakeRuns)
	}
}

// TestRecoverOnStartupFreezeAttributionConflict proves a fresh
// outcome_unknown freeze never inherits a STALE marker's disconnect
// attribution: a thread frozen and resolved with cause='node' that
// later suffers an online anomaly (no persisted outcome_* proof)
// re-freezes unattributed — the old 'node' marker must not let the
// new exception auto-resume on reconnect. The mirror case (stale
// unattributed marker + trusted 'node' proof on the new run) records
// the new attribution. Every step runs against a real closed/reopened
// database.
func TestRecoverOnStartupFreezeAttributionConflict(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "db", "test.db")
	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}

	// th-stale-node: first freeze attributed to a node disconnect,
	// resolved by !confirm — the marker row survives resolution.
	seedOutcomeThread(t, ctx, st, "th-stale-node")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-stale-node", "node", "node-a", "conn-1", "run", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-stale-node", "open"); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	th, _ := st.GetThread(ctx, "th-stale-node")
	if th.Status != "open" {
		t.Fatalf("resolved thread status = %s, want open", th.Status)
	}
	// A NEW turn hits an online anomaly: outcome_unknown with NO
	// persisted attribution (worker-side ambiguous result on a live
	// connection). Its error text even mimics the in-flight disconnect
	// wording — text is never evidence.
	msg, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-stale-node", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "again",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-anomaly", ThreadID: "th-stale-node", AgentID: "executor",
		TriggerMsgID: msg.ID, Status: "running", StartedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID: "run-anomaly", ThreadID: "th-stale-node", Status: "outcome_unknown",
		ErrMsg:  "turn outcome unknown after disconnect: node node-z disconnected while runtime.run_turn was in flight",
		EndedAt: 3, DurationMs: 1,
	}); err != nil {
		t.Fatal(err)
	}

	// th-stale-none: first freeze unattributed, resolved; the new run
	// DOES carry trusted 'node' proof → the fresh freeze must record
	// it, proving the marker tracks the latest freeze's evidence.
	seedOutcomeThread(t, ctx, st, "th-stale-none")
	if err := st.MarkThreadOutcomeUnknown(ctx, "th-stale-none", "", "", "", "run", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-stale-none", "open"); err != nil {
		t.Fatalf("confirm: %v", err)
	}
	msg2, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-stale-none", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "again",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-real-disc", ThreadID: "th-stale-none", AgentID: "executor",
		TriggerMsgID: msg2.ID, Status: "running", StartedAt: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID: "run-real-disc", ThreadID: "th-stale-none", Status: "outcome_unknown",
		ErrMsg: "turn outcome unknown", EndedAt: 3, DurationMs: 1,
		OutcomeCause: "node", OutcomeNode: "node-b", OutcomeLostConn: "conn-8",
	}); err != nil {
		t.Fatal(err)
	}

	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	rec, err := st.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	if rec.FrozenWakeRuns != 2 {
		t.Fatalf("FrozenWakeRuns = %d, want 2", rec.FrozenWakeRuns)
	}

	frozen, err := st.ListOutcomeUnknownThreads(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byID := make(map[string]FrozenOutcomeThread, len(frozen))
	for _, ft := range frozen {
		byID[ft.ID] = ft
	}
	// The stale 'node' attribution must NOT leak into the new freeze:
	// the online anomaly stays unattributed → manual path only.
	stale, ok := byID["th-stale-node"]
	if !ok {
		t.Fatal("th-stale-node not frozen")
	}
	if stale.Cause != "" || stale.CauseNode != "" || stale.LostConn != "" {
		t.Fatalf("stale node attribution leaked into new freeze: %+v", stale)
	}
	if stale.CauseKind != "run" || stale.CauseRef != "run-anomaly" {
		t.Fatalf("new freeze not bound to its run: %+v", stale)
	}
	// The mirror case records the NEW run's trusted attribution.
	fresh, ok := byID["th-stale-none"]
	if !ok {
		t.Fatal("th-stale-none not frozen")
	}
	if fresh.Cause != "node" || fresh.CauseNode != "node-b" || fresh.LostConn != "" {
		t.Fatalf("trusted attribution not recorded: %+v", fresh)
	}
	if fresh.CauseKind != "run" || fresh.CauseRef != "run-real-disc" {
		t.Fatalf("new freeze not bound to its run: %+v", fresh)
	}
}

// TestRecoverOnStartupLegacyRunsColumns proves databases written before
// the structured runs columns existed upgrade cleanly: migrateColumns
// adds them, every pre-existing row reads as "no proof" (empty
// defaults), and the audit stays conservative — a 'failed' claim whose
// error text mimics the pre-wire node-offline failure is NOT re-armed
// (nothing proves non-delivery), while a genuinely undispatched claim
// still re-arms and an unattributed outcome_unknown still freezes.
func TestRecoverOnStartupLegacyRunsColumns(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "db", "legacy.db")
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	raw, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw: %v", err)
	}
	// Pre-change runs schema: every column except dispatch_phase,
	// outcome_cause, outcome_node and outcome_lost_conn.
	if _, err := raw.Exec(`
		CREATE TABLE runs (
			id             TEXT PRIMARY KEY,
			thread_id      TEXT NOT NULL,
			agent_id       TEXT NOT NULL,
			trigger_msg_id INTEGER NOT NULL DEFAULT 0,
			is_repair      INTEGER NOT NULL DEFAULT 0,
			status         TEXT NOT NULL,
			action         TEXT NOT NULL DEFAULT '',
			error_msg      TEXT NOT NULL DEFAULT '',
			started_at     INTEGER NOT NULL DEFAULT 0,
			ended_at       INTEGER NOT NULL DEFAULT 0,
			duration_ms    INTEGER NOT NULL DEFAULT 0,
			token_usage    TEXT NOT NULL DEFAULT '',
			log_path       TEXT NOT NULL DEFAULT '',
			batch_id       TEXT NOT NULL DEFAULT '',
			metrics_json   TEXT NOT NULL DEFAULT ''
		);
	`); err != nil {
		t.Fatalf("seed legacy db: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close raw: %v", err)
	}

	st, err := Open(dbPath)
	if err != nil {
		t.Fatalf("open migrated: %v", err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	// Columns must exist after migration.
	var cols []string
	rows, err := st.db.QueryContext(ctx, `PRAGMA table_info(runs)`)
	if err != nil {
		t.Fatalf("pragma: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var cid int
		var name, ctype string
		var notnull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notnull, &dflt, &pk); err != nil {
			t.Fatal(err)
		}
		cols = append(cols, name)
	}
	for _, want := range []string{"dispatch_phase", "outcome_cause", "outcome_node", "outcome_lost_conn"} {
		found := false
		for _, c := range cols {
			if c == want {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("runs column %q missing after migration (have %v)", want, cols)
		}
	}

	// Legacy-style finalize: plain CompleteRun leaves every structured
	// field at its empty default — exactly what pre-change binaries
	// wrote. Dispatched claim + offline-looking 'failed' text must NOT
	// re-arm: no persisted proof exists.
	claimWakeForFinalize(t, ctx, st, "th-leg-fail", "run-leg-fail", true)
	if err := st.CompleteRun(ctx, "run-leg-fail", "failed",
		"", "execution node is offline: send runtime.run_turn to node node-a: write failed",
		"", 2, 1); err != nil {
		t.Fatal(err)
	}
	// Legacy undispatched claim still re-arms on the dispatch mark
	// alone — that proof never needed the new columns.
	claimWakeForFinalize(t, ctx, st, "th-leg-und", "run-leg-und", false)
	if err := st.CompleteRun(ctx, "run-leg-und", "failed", "", "vetoed", "", 2, 1); err != nil {
		t.Fatal(err)
	}
	// Legacy outcome_unknown run with disconnect-shaped text but no
	// persisted attribution: freezes unattributed (manual path).
	createBatchTestThread(t, ctx, st, "th-leg-unk")
	lmsg, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-leg-unk", AuthorType: "human", AuthorID: "human", Kind: "speech", Content: "TASK-LEG",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-leg-unk", ThreadID: "th-leg-unk", AgentID: "executor",
		TriggerMsgID: lmsg.ID, Status: "outcome_unknown",
		ErrorMsg:  "node node-q disconnected while runtime.run_turn was in flight",
		StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}

	if err := st.CheckpointAndClose(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(dbPath)
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	t.Cleanup(func() { _ = st.CheckpointAndClose() })

	rec, err := st.RecoverOnStartup(ctx)
	if err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	if rec.RearmedOutcomeWakes != 1 {
		t.Fatalf("RearmedOutcomeWakes = %d, want 1 (undispatched only)", rec.RearmedOutcomeWakes)
	}
	if rec.FrozenWakeRuns != 1 {
		t.Fatalf("FrozenWakeRuns = %d, want 1", rec.FrozenWakeRuns)
	}

	// The offline-text 'failed' claim is left consumed: no re-arm, no
	// freeze — insufficient evidence stays conservative.
	if w, _ := st.GetOutcomeWake(ctx, "th-leg-fail"); w.WakePending {
		t.Fatal("legacy failed claim re-armed on error text alone")
	}
	if th, _ := st.GetThread(ctx, "th-leg-fail"); th.Status != "open" {
		t.Fatalf("legacy failed thread status = %s, want open", th.Status)
	}
	// The undispatched claim re-armed verbatim.
	if w, _ := st.GetOutcomeWake(ctx, "th-leg-und"); !w.WakePending {
		t.Fatal("legacy undispatched claim not re-armed")
	}
	// The unattributed unknown froze with empty cause — never 'node'.
	frozen, err := st.ListOutcomeUnknownThreads(ctx)
	if err != nil || len(frozen) != 1 || frozen[0].ID != "th-leg-unk" {
		t.Fatalf("frozen = %+v err=%v", frozen, err)
	}
	if frozen[0].Cause != "" || frozen[0].CauseNode != "" {
		t.Fatalf("legacy freeze invented attribution: %+v", frozen[0])
	}
}

func TestUpdateRunStatusDoesNotResurrectTerminalRun(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	if err := st.CreateChannel(ctx, Channel{ID: "ch-ur", DiscordChannelID: "dc-ur", Name: "ur"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, Thread{ID: "th-ur", ChannelID: "ch-ur", DiscordThreadID: "dt-ur", Title: "ur", Status: "open"}); err != nil {
		t.Fatal(err)
	}
	// Live run transitions still succeed: running -> waiting_approval -> running -> done.
	if err := st.CreateRun(ctx, Run{ID: "run-live", ThreadID: "th-ur", AgentID: "executor", Status: "running", StartedAt: 100}); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"waiting_approval", "running", "done"} {
		if err := st.UpdateRunStatus(ctx, "run-live", want, 0); err != nil {
			t.Fatalf("UpdateRunStatus(%s): %v", want, err)
		}
		got, err := st.GetRun(ctx, "run-live")
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != want {
			t.Fatalf("live run status = %q, want %q", got.Status, want)
		}
	}

	// Terminal run written by CompleteRunDetailed must never be overwritten back to running/waiting_approval.
	if err := st.CreateRun(ctx, Run{ID: "run-term", ThreadID: "th-ur", AgentID: "executor", Status: "running", StartedAt: 200}); err != nil {
		t.Fatal(err)
	}
	if err := st.CompleteRunDetailed(ctx, RunCompletion{
		ID:         "run-term",
		ThreadID:   "th-ur",
		Status:     "outcome_unknown",
		Action:     "dag_task",
		ErrMsg:     "disconnected",
		EndedAt:    300,
		DurationMs: 100000,
	}); err != nil {
		t.Fatal(err)
	}
	for _, stale := range []string{"running", "waiting_approval"} {
		if err := st.UpdateRunStatus(ctx, "run-term", stale, 0); err != nil {
			t.Fatalf("UpdateRunStatus(%s) on terminal run: %v", stale, err)
		}
		got, err := st.GetRun(ctx, "run-term")
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != "outcome_unknown" {
			t.Fatalf("terminal run resurrected to %q by UpdateRunStatus(%s)", got.Status, stale)
		}
	}
	c, err := st.ActivityCounts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if c.Runs != 0 {
		t.Fatalf("ActivityCounts.Runs = %d, want 0", c.Runs)
	}
}
