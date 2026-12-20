package scheduler

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workspace"
)

func TestGitReportDoesNotPushManagedLocalSnapshot(t *testing.T) {
	ctx := context.Background()
	src := t.TempDir()
	if err := os.WriteFile(filepath.Join(src, "app.txt"), []byte("v1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	wsMgr := workspace.NewManager(t.TempDir())
	ch := store.Channel{
		ID:                   "ch-1",
		DiscordChannelID:     "dc-1",
		DefaultAgentID:       "exec",
		RepoPath:             src,
		RepoURL:              "https://github.com/example/should-not-push.git",
		AutoPushBranch:       true,
		LocalWorktreeEnabled: true,
	}
	prep, err := wsMgr.Prepare(ctx, "th-local-snap", ch)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	t.Cleanup(func() {
		_ = wsMgr.Cleanup(context.Background(), prep.WorkspacePath, prep.WorkspaceType)
	})
	commitReportFileForSchedulerTest(t, prep.WorkspacePath, "app.txt", "v2\n", "local snapshot edit")

	st, sched, fm, _ := setupSchedulerTest(t, func(_ context.Context, _ store.Agent, _ store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		return reportAction("完成。"), nil
	})
	if err := st.UpdateChannel(ctx, ch); err != nil {
		t.Fatalf("UpdateChannel: %v", err)
	}
	if err := st.CreateThread(ctx, store.Thread{
		ID:              "th-local-snap",
		ChannelID:       ch.ID,
		DiscordThreadID: "dth-local-snap",
		Title:           "local snapshot report",
		WorkspacePath:   prep.WorkspacePath,
		WorkspaceType:   prep.WorkspaceType,
		BranchName:      prep.BranchName,
		BaseRef:         prep.BaseRef,
		NodeID:          "local",
		Status:          "open",
		TurnBudget:      12,
	}); err != nil {
		t.Fatalf("CreateThread: %v", err)
	}

	if err := sched.HandleHumanMessage(ctx, "th-local-snap", "汇报改动", "m-lwt-1"); err != nil {
		t.Fatal(err)
	}
	waitIdle(t, sched, "th-local-snap")

	if !fm.hasSystem("变更统计") {
		t.Fatalf("expected diff summary in system messages")
	}
	if fm.hasSystem("推送") || fm.hasSystem("GitHub Compare") {
		t.Fatalf("managed local snapshot must never attempt push or compare URL")
	}
}
