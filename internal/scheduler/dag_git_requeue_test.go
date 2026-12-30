package scheduler

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// gitRequeueHandler counts executor/reviewer/coordinator deliveries per
// connection generation AND performs the executor's real file write, so
// the isolated worktree actually produces a committable artifact.
func gitRequeueHandler(counts *reviewTurnCounts, writeReply string) runtime.MockHandler {
	return func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			counts.write.Add(1)
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "out.txt"), []byte("git-requeue\n"), 0o644); err != nil {
				return "", err
			}
			return writeReply, nil
		case "reviewer":
			counts.review.Add(1)
			return "审查通过。", nil
		default:
			counts.other.Add(1)
			return "协调完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
		}
	}
}

// seedGitRequeueThread creates a git-backed thread bound to the remote
// worker node so DAG task worktrees are prepared over the node RPC
// against a REAL repository.
func seedGitRequeueThread(t *testing.T, st *store.Store, thID, repo, wsType string) {
	t.Helper()
	if err := st.CreateThread(context.Background(), store.Thread{
		ID:              thID,
		ChannelID:       "ch-1",
		DiscordThreadID: "d" + thID,
		Title:           thID,
		WorkspacePath:   repo,
		WorkspaceType:   wsType,
		NodeID:          "w1",
		Status:          "open",
		TurnBudget:      10,
	}); err != nil {
		t.Fatal(err)
	}
}

// dagTaskBranches lists the generated dag-* task branches in the repo,
// excluding the dag-merge-* integration branch.
func dagTaskBranches(t *testing.T, git func(args ...string) string) []string {
	t.Helper()
	out := git("for-each-ref", "--format=%(refname:short)", "refs/heads/dag-*")
	var branches []string
	for _, line := range strings.Split(out, "\n") {
		b := strings.TrimSpace(line)
		if b == "" || strings.HasPrefix(b, "dag-merge-") {
			continue
		}
		branches = append(branches, b)
	}
	return branches
}

// A write turn whose run_turn request provably never reached the worker
// (connection replaced between entry verification and dispatch) is
// requeued with its retry/pause counters UNCHANGED. On a git-backed
// workspace the first attempt already created a managed worktree whose
// generated branch ReleaseTaskWorktree always keeps — the re-claim must
// therefore prepare under a NEW unique worktree identity instead of
// failing `git worktree add -b` on the surviving branch.
func TestDagGitWriteConnSwapRequeueRepreparesWorktree(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	var connA, connB reviewTurnCounts
	rtOld := runtime.NewMockRuntime(gitRequeueHandler(&connA, "实现完成。"))
	rwA := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	defer f.stop(rwA)
	execA, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	connAID := execA.Info().ConnID
	if connAID == "" {
		t.Fatal("old connection has no conn id")
	}

	seedGitRequeueThread(t, f.st, "th-git-unsent", repo, "dir")
	task := dagTask("t1", "executor", "执行者", "write", "写 out.txt")
	task.NodeHint = "w1"
	// Coordinator is "planner" so its post-graph serial turn never
	// pollutes the executor delivery counters.
	seedDagGraph(t, f.st, "th-git-unsent", "g-git-unsent", "planner", task)

	// preRunTurnEvalHook call 1 is the write turn's RunTurn dispatch:
	// the worktree was already prepared (and its branch kept by the
	// coming release), the swap closes conn-A before the request is
	// written, and RunTurn returns ErrTurnNotSent — provably no remote
	// side effects.
	res, hook := connSwapOnCall(1, func() (string, *rollWorker, error) {
		return replaceWorkerConn(f, rwA, "w1", connAID, 2, gitRequeueHandler(&connB, "实现完成。"))
	}, func() { preRunTurnEvalHook = nil })
	preRunTurnEvalHook = hook
	defer connSwapCleanup(f, res)
	// LIFO: drains the post-aggregate coordinator chain BEFORE the hook
	// cleanup clears the package vars — its runChain still reads them.
	defer waitIdle(t, f.sched, "th-git-unsent")
	f.sched.launchTaskGraph(ctx, "th-git-unsent", "g-git-unsent")

	select {
	case <-res.done:
	case <-time.After(10 * time.Second):
		t.Fatal("preRunTurnEvalHook never fired for the write turn")
	}
	if res.err != nil {
		t.Fatal(res.err)
	}

	finalG := waitDagTerminal(t, f.st, "g-git-unsent")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got := graphTasks(t, f.st, "g-git-unsent")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded (re-prepare must not fail on the kept branch)", got.Status, got.Error)
	}
	if got.RetryCount != 0 || got.PauseCheckpoint != "" {
		t.Fatalf("retry_count=%d checkpoint=%q, want unchanged logical task state", got.RetryCount, got.PauseCheckpoint)
	}

	// The unsent attempt never reached the worker; the re-claimed
	// attempt delivered exactly once on the replacement connection.
	if c := connA.write.Load(); c != 0 {
		t.Fatalf("conn-A write turns = %d, want 0 (request never sent)", c)
	}
	if c := connB.write.Load(); c != 1 {
		t.Fatalf("conn-B write turns = %d, want exactly 1", c)
	}

	// Both physical prepares kept their generated branches: the
	// abandoned first attempt (tip still at the graph base — nothing
	// was ever delivered to write into it) AND the successful second
	// attempt are preserved for audit/recovery, never force-deleted.
	branches := dagTaskBranches(t, git)
	if len(branches) != 2 {
		t.Fatalf("dag task branches = %v, want exactly 2 (one per physical prepare)", branches)
	}
	var sawBaseTip bool
	for _, b := range branches {
		if tip := git("rev-parse", "--verify", b); tip == baseSHA {
			sawBaseTip = true
		}
	}
	if !sawBaseTip {
		t.Fatalf("no dag branch preserved at base %s — old attempt artifact lost: %v", baseSHA, branches)
	}
	if tip := git("rev-parse", "--verify", got.TaskBranch); tip != got.ResultSHA {
		t.Fatalf("task branch %s = %q, want result %q", got.TaskBranch, tip, got.ResultSHA)
	}
	if got.IntegrationStatus != "integrated" {
		t.Fatalf("integration_status = %q", got.IntegrationStatus)
	}
	// The merged result reached the real parent repo.
	if out := git("show", "HEAD:out.txt"); strings.TrimSpace(out) != "git-requeue" {
		t.Fatalf("parent out.txt = %q", out)
	}

	// Budget: the unsent attempt's reservation was refunded, so only
	// the delivered write turn plus the post-graph coordinator turn
	// were charged. The coordinator chain starts after the graph goes
	// terminal — wait for its run before reading the counter.
	waitAgentRunDone(t, f.st, "th-git-unsent", "planner")
	waitIdle(t, f.sched, "th-git-unsent")
	th, err := f.st.GetThread(ctx, "th-git-unsent")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 2 {
		t.Fatalf("turns_used = %d, want exactly 2 (unsent refunded; write + coordinator)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// The same provably-undelivered contract applies to a review task with
// isolated verification: the write turn is swapped before delivery, the
// re-claimed attempt prepares a fresh worktree under a new identity,
// delivers the write exactly once, then runs the review and the
// isolated verify worktree exactly once — nothing is replayed, skipped,
// or charged twice, and every generated branch survives.
func TestDagGitReviewVerifyConnSwapRequeue(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	repo, git := gitRepoForDagTest(t)
	baseSHA := git("rev-parse", "HEAD")

	var connA, connB reviewTurnCounts
	rtOld := runtime.NewMockRuntime(gitRequeueHandler(&connA, "实现完成。"))
	rwA := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rtOld}
	})
	defer f.stop(rwA)
	execA, err := f.mgr.Get("w1")
	if err != nil {
		t.Fatal(err)
	}
	connAID := execA.Info().ConnID
	if connAID == "" {
		t.Fatal("old connection has no conn id")
	}

	seedGitRequeueThread(t, f.st, "th-git-rev", repo, "worktree")
	task := dagTask("t1", "executor", "执行者", "write", "写 out.txt 并接受审查")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	task.VerifyTasks = []store.VerifyTask{
		{Name: "check-file", Command: "test -f out.txt", Enabled: true, Required: true},
	}
	seedDagGraph(t, f.st, "th-git-rev", "g-git-rev", "planner", task)

	res, hook := connSwapOnCall(1, func() (string, *rollWorker, error) {
		return replaceWorkerConn(f, rwA, "w1", connAID, 2, gitRequeueHandler(&connB, "实现完成。"))
	}, func() { preRunTurnEvalHook = nil })
	preRunTurnEvalHook = hook
	defer connSwapCleanup(f, res)
	defer waitIdle(t, f.sched, "th-git-rev")
	f.sched.launchTaskGraph(ctx, "th-git-rev", "g-git-rev")

	select {
	case <-res.done:
	case <-time.After(10 * time.Second):
		t.Fatal("preRunTurnEvalHook never fired for the write turn")
	}
	if res.err != nil {
		t.Fatal(res.err)
	}

	finalG := waitDagTerminal(t, f.st, "g-git-rev")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got := graphTasks(t, f.st, "g-git-rev")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.RetryCount != 0 {
		t.Fatalf("retry_count = %d, want 0 (review+verify passed on first attempt)", got.RetryCount)
	}

	// Write delivered exactly once on conn-B; the review turn and the
	// coordinator each ran exactly once there too — nothing replayed,
	// nothing skipped.
	if c := connA.write.Load(); c != 0 {
		t.Fatalf("conn-A write turns = %d, want 0 (request never sent)", c)
	}
	if c := connB.write.Load(); c != 1 {
		t.Fatalf("conn-B write turns = %d, want exactly 1", c)
	}
	if c := connA.review.Load(); c != 0 {
		t.Fatalf("conn-A review turns = %d, want 0", c)
	}
	if c := connB.review.Load(); c != 1 {
		t.Fatalf("conn-B review turns = %d, want exactly 1", c)
	}
	// The isolated verification actually ran: its report is folded
	// into the succeeded result.
	if !strings.Contains(got.Result, "后台验证") {
		t.Fatalf("task result missing verify report: %q", got.Result)
	}

	// Four physical worktree prepares each kept a generated branch:
	// write attempt 1 (abandoned at base), write attempt 2 (artifacts),
	// verify worktree, review worktree — plus the integration branch.
	branches := dagTaskBranches(t, git)
	if len(branches) != 4 {
		t.Fatalf("dag task branches = %v, want exactly 4 (2 write + verify + review prepares)", branches)
	}
	var sawBaseTip bool
	for _, b := range branches {
		if tip := git("rev-parse", "--verify", b); tip == baseSHA {
			sawBaseTip = true
		}
	}
	if !sawBaseTip {
		t.Fatalf("no dag branch preserved at base %s — old attempt artifact lost: %v", baseSHA, branches)
	}
	if tip := git("rev-parse", "--verify", got.TaskBranch); tip != got.ResultSHA {
		t.Fatalf("task branch %s = %q, want result %q", got.TaskBranch, tip, got.ResultSHA)
	}
	if got.IntegrationStatus != "integrated" {
		t.Fatalf("integration_status = %q", got.IntegrationStatus)
	}
	if out := git("show", "HEAD:out.txt"); strings.TrimSpace(out) != "git-requeue" {
		t.Fatalf("parent out.txt = %q", out)
	}

	// Budget: write + review + coordinator = 3 delivered turns; the
	// unsent write attempt was refunded. The coordinator chain starts
	// after the graph goes terminal — wait for its run first.
	waitAgentRunDone(t, f.st, "th-git-rev", "planner")
	waitIdle(t, f.sched, "th-git-rev")
	th, err := f.st.GetThread(ctx, "th-git-rev")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 3 {
		t.Fatalf("turns_used = %d, want exactly 3 (unsent refunded; write + review + coordinator)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}
