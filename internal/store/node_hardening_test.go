package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// insertLegacyThread writes a thread row with an explicit node_id (including "")
// to simulate pre-migration rows that the node_id column backfill must handle.
func insertLegacyThread(t *testing.T, st *Store, th Thread) {
	t.Helper()
	ctx := context.Background()
	now := time.Now().Unix()
	if th.CreatedAt == 0 {
		th.CreatedAt = now
	}
	if th.UpdatedAt == 0 {
		th.UpdatedAt = now
	}
	if th.DiscordThreadID == "" {
		th.DiscordThreadID = "dth-" + th.ID
	}
	_, err := st.db.ExecContext(ctx, `
		INSERT INTO threads(id, channel_id, discord_thread_id, title, workspace_path, workspace_type, branch_name, base_ref, node_id, status, turn_budget, turns_used, reset_seq, created_at, updated_at)
		VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, th.ID, th.ChannelID, th.DiscordThreadID, th.Title, th.WorkspacePath, th.WorkspaceType, th.BranchName, th.BaseRef, th.NodeID, th.Status, th.TurnBudget, th.TurnsUsed, th.ResetSeq, th.CreatedAt, th.UpdatedAt)
	if err != nil {
		t.Fatalf("insert legacy thread %s: %v", th.ID, err)
	}
}

func threadNodeID(t *testing.T, st *Store, id string) string {
	t.Helper()
	th, err := st.GetThread(context.Background(), id)
	if err != nil {
		t.Fatalf("get thread %s: %v", id, err)
	}
	return th.NodeID
}

func TestBackfillLegacyThreadNodes(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	wsRoot := t.TempDir()
	provableWS := filepath.Join(wsRoot, "ws-provable")
	if err := os.MkdirAll(provableWS, 0o755); err != nil {
		t.Fatal(err)
	}

	if err := st.CreateChannel(ctx, Channel{ID: "ch-loc", DiscordChannelID: "dc-loc", Name: "local-ch", NodeID: "local"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateChannel(ctx, Channel{ID: "ch-rem", DiscordChannelID: "dc-rem", Name: "remote-ch", NodeID: "gpu-1"}); err != nil {
		t.Fatal(err)
	}

	// Provable local: worktree workspace physically under the Hub workspace root.
	insertLegacyThread(t, st, Thread{ID: "th-provable", ChannelID: "ch-loc", WorkspacePath: provableWS, WorkspaceType: "worktree", NodeID: ""})
	// Remote channel + dir workspace that does not exist locally: ambiguous.
	insertLegacyThread(t, st, Thread{ID: "th-remote", ChannelID: "ch-rem", WorkspacePath: "/nonexistent-agents-channel-test", WorkspaceType: "dir", NodeID: ""})
	// Local channel but workspace missing and remote channels exist: ambiguous.
	insertLegacyThread(t, st, Thread{ID: "th-local-missing", ChannelID: "ch-loc", WorkspacePath: "/nonexistent-agents-channel-test-2", WorkspaceType: "dir", NodeID: ""})
	// Channel row deleted entirely: unknown.
	insertLegacyThread(t, st, Thread{ID: "th-orphan", ChannelID: "ch-gone", WorkspacePath: "", WorkspaceType: "empty", NodeID: ""})
	// Remote channel but workspace under local root still proves Hub locality.
	insertLegacyThread(t, st, Thread{ID: "th-remote-localws", ChannelID: "ch-rem", WorkspacePath: provableWS, WorkspaceType: "empty", NodeID: ""})

	res, err := st.BackfillLegacyThreadNodes(ctx, wsRoot)
	if err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if res.TotalLegacy != 5 || res.AssignedLocal != 2 || res.LeftUnknown != 3 {
		t.Fatalf("unexpected backfill result: %+v", res)
	}

	cases := map[string]string{
		"th-provable":       "local",
		"th-remote-localws": "local",
		"th-remote":         "",
		"th-local-missing":  "",
		"th-orphan":         "",
	}
	for id, want := range cases {
		if got := threadNodeID(t, st, id); got != want {
			t.Fatalf("thread %s node_id = %q, want %q", id, got, want)
		}
	}

	// Second run is a no-op thanks to the done marker.
	res2, err := st.BackfillLegacyThreadNodes(ctx, wsRoot)
	if err != nil {
		t.Fatalf("second backfill: %v", err)
	}
	if res2.TotalLegacy != 0 {
		t.Fatalf("expected idempotent backfill, got %+v", res2)
	}
}

func TestPendingCleanupsRoundTrip(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.CreatePendingCleanup(ctx, PendingCleanup{
		ID:            "cln-1",
		ThreadID:      "th-1",
		NodeID:        "gpu-1",
		WorkspacePath: "/ws/a",
		WorkspaceType: "worktree",
		LastError:     "node offline",
		Attempts:      1,
		CreatedAt:     time.Now().Unix(),
		UpdatedAt:     time.Now().Unix(),
	}); err != nil {
		t.Fatalf("create cleanup: %v", err)
	}
	if err := st.CreatePendingCleanup(ctx, PendingCleanup{
		ID:            "cln-2",
		ThreadID:      "th-2",
		NodeID:        "",
		WorkspacePath: "/ws/b",
		WorkspaceType: "empty",
		CreatedAt:     time.Now().Unix(),
		UpdatedAt:     time.Now().Unix(),
	}); err != nil {
		t.Fatalf("create cleanup 2: %v", err)
	}

	got, err := st.GetPendingCleanup(ctx, "cln-1")
	if err != nil || got.NodeID != "gpu-1" || got.WorkspacePath != "/ws/a" || got.LastError != "node offline" {
		t.Fatalf("unexpected cleanup: %+v err=%v", got, err)
	}

	all, err := st.ListPendingCleanups(ctx)
	if err != nil || len(all) != 2 {
		t.Fatalf("expected 2 cleanups, got %d err=%v", len(all), err)
	}

	byNode, err := st.ListPendingCleanupsByNode(ctx, "gpu-1")
	if err != nil || len(byNode) != 1 || byNode[0].ID != "cln-1" {
		t.Fatalf("expected 1 cleanup for gpu-1, got %+v err=%v", byNode, err)
	}
	if _, err := st.ListPendingCleanupsByNode(ctx, "other"); err != nil {
		t.Fatalf("list by node: %v", err)
	}

	if err := st.MarkPendingCleanupError(ctx, "cln-1", "still failing"); err != nil {
		t.Fatalf("mark error: %v", err)
	}
	got, _ = st.GetPendingCleanup(ctx, "cln-1")
	if got.LastError != "still failing" || got.Attempts != 2 {
		t.Fatalf("expected attempts=2 and updated error, got %+v", got)
	}

	if err := st.DeletePendingCleanup(ctx, "cln-1"); err != nil {
		t.Fatalf("delete cleanup: %v", err)
	}
	if _, err := st.GetPendingCleanup(ctx, "cln-1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
}

func TestConfirmUnknownOutcomeAdvancesWatermarkAndIsIdempotent(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.CreateChannel(ctx, Channel{ID: "ch-1", DiscordChannelID: "dc-1", Name: "dev", NodeID: "local"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, Thread{
		ID: "th-u", ChannelID: "ch-1", DiscordThreadID: "dth-u", Title: "t",
		WorkspacePath: t.TempDir(), WorkspaceType: "empty", Status: "open", TurnBudget: 5,
	}); err != nil {
		t.Fatal(err)
	}
	msg, _, err := st.InsertMessage(ctx, Message{ThreadID: "th-u", AuthorType: "human", AuthorID: "u", Kind: "speech", Content: "do the thing"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{ID: "run-u", ThreadID: "th-u", AgentID: "executor", TriggerMsgID: msg.ID, Status: "outcome_unknown"}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpsertSession(ctx, Session{AgentID: "executor", ThreadID: "th-u", RuntimeSessionID: "s-1", LastSeenMsgID: msg.ID - 1}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateThreadStatus(ctx, "th-u", "outcome_unknown"); err != nil {
		t.Fatal(err)
	}

	// Concurrent confirmations: exactly one may win.
	const n = 8
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, errs[i] = st.ConfirmUnknownOutcome(ctx, "th-u", "open")
		}(i)
	}
	wg.Wait()
	wins := 0
	for _, e := range errs {
		if e == nil {
			wins++
		} else if !errors.Is(e, ErrNoUnknownOutcome) {
			t.Fatalf("unexpected confirm error: %v", e)
		}
	}
	if wins != 1 {
		t.Fatalf("expected exactly 1 concurrent confirm to win, got %d", wins)
	}

	th, _ := st.GetThread(ctx, "th-u")
	if th.Status != "open" {
		t.Fatalf("expected thread open after confirm, got %s", th.Status)
	}
	run, err := st.GetRun(ctx, "run-u")
	if err != nil {
		t.Fatal(err)
	}
	if run.Status != "confirmed_done" {
		t.Fatalf("expected run confirmed_done, got %s", run.Status)
	}
	sess, err := st.GetSession(ctx, "executor", "th-u")
	if err != nil {
		t.Fatal(err)
	}
	if sess.LastSeenMsgID != msg.ID {
		t.Fatalf("expected session watermark advanced to %d, got %d", msg.ID, sess.LastSeenMsgID)
	}

	// A second resolve must fail cleanly.
	if _, err := st.ConfirmUnknownOutcome(ctx, "th-u", "open"); !errors.Is(err, ErrNoUnknownOutcome) {
		t.Fatalf("expected ErrNoUnknownOutcome on second confirm, got %v", err)
	}
}

func TestResolveUnknownOutcomeRetryMarksRunRetried(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.CreateChannel(ctx, Channel{ID: "ch-1", DiscordChannelID: "dc-1", Name: "dev", NodeID: "local"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, Thread{
		ID: "th-r", ChannelID: "ch-1", DiscordThreadID: "dth-r", Title: "t",
		WorkspacePath: t.TempDir(), WorkspaceType: "empty", Status: "outcome_unknown", TurnBudget: 5,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{ID: "run-r", ThreadID: "th-r", AgentID: "executor", TriggerMsgID: 7, Status: "outcome_unknown"}); err != nil {
		t.Fatal(err)
	}

	run, err := st.ResolveUnknownOutcome(ctx, "th-r", "open", "retried")
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	if run.ID != "run-r" || run.TriggerMsgID != 7 {
		t.Fatalf("unexpected returned run: %+v", run)
	}
	th, _ := st.GetThread(ctx, "th-r")
	if th.Status != "open" {
		t.Fatalf("expected open, got %s", th.Status)
	}
	stored, _ := st.GetRun(ctx, "run-r")
	if stored.Status != "retried" {
		t.Fatalf("expected run retried, got %s", stored.Status)
	}
}

func TestResetPreservesOutcomeUnknown(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.CreateChannel(ctx, Channel{ID: "ch-1", DiscordChannelID: "dc-1", Name: "dev", NodeID: "local"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, Thread{
		ID: "th-p", ChannelID: "ch-1", DiscordThreadID: "dth-p", Title: "t",
		WorkspacePath: t.TempDir(), WorkspaceType: "empty", Status: "outcome_unknown", TurnBudget: 5, TurnsUsed: 3,
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := st.ResetThreadSeq(ctx, "th-p"); err != nil {
		t.Fatalf("ResetThreadSeq: %v", err)
	}
	if err := st.ResetThreadTurns(ctx, "th-p"); err != nil {
		t.Fatalf("ResetThreadTurns: %v", err)
	}
	th, _ := st.GetThread(ctx, "th-p")
	if th.Status != "outcome_unknown" {
		t.Fatalf("reset must not clear outcome_unknown, got %s", th.Status)
	}
	if th.TurnsUsed != 0 {
		t.Fatalf("expected turns reset to 0, got %d", th.TurnsUsed)
	}
}

func TestThreadNodeIDSnapshotOnChannelRebind(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.CreateChannel(ctx, Channel{ID: "ch-1", DiscordChannelID: "dc-1", Name: "dev", NodeID: "node-a"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, Thread{
		ID: "th-old", ChannelID: "ch-1", DiscordThreadID: "dth-1", Title: "old",
		WorkspacePath: t.TempDir(), WorkspaceType: "empty", Status: "open", TurnBudget: 5,
	}); err != nil {
		t.Fatal(err)
	}
	if got := threadNodeID(t, st, "th-old"); got != "node-a" {
		t.Fatalf("expected thread bound to node-a at creation, got %q", got)
	}

	// Rebind the channel A -> B: existing thread must keep node-a.
	ch, err := st.GetChannel(ctx, "ch-1")
	if err != nil {
		t.Fatal(err)
	}
	ch.NodeID = "node-b"
	if err := st.UpdateChannel(ctx, ch); err != nil {
		t.Fatal(err)
	}
	if got := threadNodeID(t, st, "th-old"); got != "node-a" {
		t.Fatalf("channel rebind must not move existing thread, got %q", got)
	}

	// New threads snapshot the new node.
	if err := st.CreateThread(ctx, Thread{
		ID: "th-new", ChannelID: "ch-1", DiscordThreadID: "dth-2", Title: "new",
		WorkspacePath: t.TempDir(), WorkspaceType: "empty", Status: "open", TurnBudget: 5,
	}); err != nil {
		t.Fatal(err)
	}
	if got := threadNodeID(t, st, "th-new"); got != "node-b" {
		t.Fatalf("expected new thread on node-b, got %q", got)
	}
}

func TestUpdateThreadNodeIDUnpauses(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	if err := st.CreateChannel(ctx, Channel{ID: "ch-1", DiscordChannelID: "dc-1", Name: "dev", NodeID: "local"}); err != nil {
		t.Fatal(err)
	}
	if err := st.CreateThread(ctx, Thread{
		ID: "th-b", ChannelID: "ch-1", DiscordThreadID: "dth-b", Title: "b",
		WorkspacePath: t.TempDir(), WorkspaceType: "empty", Status: "paused", TurnBudget: 5,
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateThreadNodeID(ctx, "th-b", "gpu-1"); err != nil {
		t.Fatalf("bind node: %v", err)
	}
	th, _ := st.GetThread(ctx, "th-b")
	if th.NodeID != "gpu-1" || th.Status != "open" {
		t.Fatalf("expected node_id=gpu-1 status=open after bind, got %+v", th)
	}
	if err := st.UpdateThreadNodeID(ctx, "th-b", "  "); err == nil {
		t.Fatal("expected error binding empty node_id")
	}
}
