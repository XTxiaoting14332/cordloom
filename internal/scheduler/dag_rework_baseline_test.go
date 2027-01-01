package scheduler

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cordloom/internal/node"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
)

// reworkBaselineProbe is the shared turn handler for the rework-baseline
// regression test: the first executor delivery writes round1.txt, the
// first review rejects with TASK_FAILED (queuing a rework on top of the
// round-1 commit), and every later executor delivery must observe
// round1.txt inside its worktree before writing round2.txt — proof the
// re-claim continued from the round-1 commit instead of the graph base.
type reworkBaselineProbe struct {
	writeCalls  atomic.Int32
	reviewCalls atomic.Int32
	sawRound1   atomic.Bool
}

func (p *reworkBaselineProbe) handler(c *reviewTurnCounts) runtime.MockHandler {
	return func(_ context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		switch agent.ID {
		case "executor":
			c.write.Add(1)
			if p.writeCalls.Add(1) == 1 {
				if err := os.WriteFile(filepath.Join(th.WorkspacePath, "round1.txt"), []byte("round-1\n"), 0o644); err != nil {
					return "", err
				}
				return "第一轮实现完成。", nil
			}
			if _, err := os.Stat(filepath.Join(th.WorkspacePath, "round1.txt")); err == nil {
				p.sawRound1.Store(true)
			}
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "round2.txt"), []byte("round-2\n"), 0o644); err != nil {
				return "", err
			}
			return "返工完成。", nil
		case "reviewer":
			c.review.Add(1)
			if p.reviewCalls.Add(1) == 1 {
				return "TASK_FAILED: 第一轮实现有问题，请返工", nil
			}
			return "审查通过。", nil
		default:
			c.other.Add(1)
			return "协调完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
		}
	}
}

// A review rejection requeues the task for rework on top of the round-1
// commit. When the rework turn is then requeued AGAIN by either
// undelivered-turn path — the slot's connection generation going stale
// before delivery, or run_turn provably never reaching the node — the
// requeue must not wipe the committed ResultSHA/ChangeSummary baseline:
// finishTaskWorktree(false) used to clear both via SetDagTaskArtifacts,
// so the next claim silently rebuilt from the graph base and the merged
// result lost the entire first round. Both paths are exercised here in
// one graph: the slot-entry check swaps conn-A->conn-B, the pre-dispatch
// check swaps conn-B->conn-C, and the third claim must continue from
// the round-1 commit so integration carries BOTH rounds.
func TestDagReworkUndeliveredRequeueKeepsCommitBaseline(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	repo, git := gitRepoForDagTest(t)

	var connA, connB, connC reviewTurnCounts
	probe := &reworkBaselineProbe{}
	rtA := runtime.NewMockRuntime(probe.handler(&connA))
	rwA := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rtA}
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

	seedGitRequeueThread(t, f.st, "th-rework", repo, "worktree")
	task := dagTask("t1", "executor", "执行者", "write", "写 round1.txt，返工后写 round2.txt")
	task.NodeHint = "w1"
	task.ReviewerAgentID = "reviewer"
	task.MaxRetries = 1
	seedDagGraph(t, f.st, "th-rework", "g-rework", "planner", task)

	// stage: 0 = before rework, 1 = slot-entry swap done, 2 = pre-dispatch
	// swap done. Each hook fires only while a rework claim is live
	// (running + retry_count==1) so the round-1 write, both reviews and
	// the coordinator turn never trigger a swap.
	var stage atomic.Int32
	var swapMu sync.Mutex
	var connBID string
	var rwB, rwC *rollWorker
	siteADone := make(chan struct{})
	siteBDone := make(chan struct{})
	siteAErr := make(chan error, 1)
	siteBErr := make(chan error, 1)

	requeueMu := sync.Mutex{}
	var requeueRows []store.DagTask
	dagRequeueEvalHook = func() {
		if cur, err := f.st.GetDagTask(ctx, "g-rework", "t1"); err == nil {
			requeueMu.Lock()
			requeueRows = append(requeueRows, cur)
			requeueMu.Unlock()
		}
	}
	defer func() {
		dagRequeueEvalHook = nil
		turnEntryEvalHook = nil
		preRunTurnEvalHook = nil
		swapMu.Lock()
		rw := rwC
		swapMu.Unlock()
		if rw != nil {
			f.stop(rw)
		}
	}()

	turnEntryEvalHook = func() {
		if stage.Load() != 0 {
			return
		}
		cur, err := f.st.GetDagTask(ctx, "g-rework", "t1")
		if err != nil || cur.Status != "running" || cur.RetryCount != 1 {
			return
		}
		if !stage.CompareAndSwap(0, 1) {
			return
		}
		connID, rw, err := replaceWorkerConn(f, rwA, "w1", connAID, 2, probe.handler(&connB))
		swapMu.Lock()
		connBID, rwB = connID, rw
		swapMu.Unlock()
		if err != nil {
			siteAErr <- err
		}
		close(siteADone)
	}
	preRunTurnEvalHook = func() {
		if stage.Load() != 1 {
			return
		}
		cur, err := f.st.GetDagTask(ctx, "g-rework", "t1")
		if err != nil || cur.Status != "running" || cur.RetryCount != 1 {
			return
		}
		if !stage.CompareAndSwap(1, 2) {
			return
		}
		swapMu.Lock()
		bID, bRw := connBID, rwB
		swapMu.Unlock()
		_, rw, err := replaceWorkerConn(f, bRw, "w1", bID, 2, probe.handler(&connC))
		if err != nil {
			siteBErr <- err
		} else {
			swapMu.Lock()
			rwC = rw
			swapMu.Unlock()
		}
		close(siteBDone)
	}

	// LIFO: drains the post-aggregate coordinator chain BEFORE the hook
	// cleanup clears the package vars — its runChain still reads them.
	defer waitIdle(t, f.sched, "th-rework")
	f.sched.launchTaskGraph(ctx, "th-rework", "g-rework")

	select {
	case <-siteADone:
	case <-time.After(15 * time.Second):
		t.Fatal("slot-entry swap never fired for the rework claim")
	}
	select {
	case err := <-siteAErr:
		t.Fatal(err)
	default:
	}
	select {
	case <-siteBDone:
	case <-time.After(15 * time.Second):
		t.Fatal("pre-dispatch swap never fired for the rework claim")
	}
	select {
	case err := <-siteBErr:
		t.Fatal(err)
	default:
	}

	finalG := waitDagTerminal(t, f.st, "g-rework")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	tasks := graphTasks(t, f.st, "g-rework")
	got := tasks["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}
	if got.RetryCount != 1 {
		t.Fatalf("retry_count = %d, want 1 (one review rework)", got.RetryCount)
	}

	// Round-1 write+review delivered on conn-A; the middle connection
	// never ran a turn (the slot-entry attempt died before delivery and
	// the pre-dispatch attempt's run_turn never reached the wire); the
	// rework write and the round-2 review each delivered once on conn-C.
	if c := connA.write.Load(); c != 1 {
		t.Fatalf("conn-A write turns = %d, want 1 (round-1 only)", c)
	}
	if c := connA.review.Load(); c != 1 {
		t.Fatalf("conn-A review turns = %d, want 1 (round-1 rejection)", c)
	}
	if c := connB.write.Load(); c != 0 {
		t.Fatalf("conn-B write turns = %d, want 0 (nothing delivered on the middle conn)", c)
	}
	if c := connB.review.Load(); c != 0 {
		t.Fatalf("conn-B review turns = %d, want 0", c)
	}
	if c := connC.write.Load(); c != 1 {
		t.Fatalf("conn-C write turns = %d, want 1 (rework delivered once)", c)
	}
	if c := connC.review.Load(); c != 1 {
		t.Fatalf("conn-C review turns = %d, want 1 (round-2 review)", c)
	}

	// Both undelivered requeues must have preserved the committed
	// baseline: result_sha still names the round-1 commit and the
	// artifact status was never flipped to "preserved".
	requeueMu.Lock()
	rows := append([]store.DagTask(nil), requeueRows...)
	requeueMu.Unlock()
	if len(rows) != 2 {
		t.Fatalf("undelivered requeues captured = %d, want 2 (slot-entry + pre-dispatch)", len(rows))
	}
	r1 := rows[0].ResultSHA
	if r1 == "" {
		t.Fatal("undelivered requeue cleared result_sha — committed baseline lost")
	}
	for i, r := range rows {
		if r.ResultSHA != r1 || r.ChangeSummary == "" {
			t.Fatalf("requeue %d artifacts = sha=%q summary=%q, want round-1 baseline %q preserved",
				i, r.ResultSHA, r.ChangeSummary, r1)
		}
		if r.IntegrationStatus == "preserved" {
			t.Fatalf("requeue %d flipped integration_status to preserved — baseline was wiped", i)
		}
	}

	// The rework claim continued from the round-1 commit: its worktree
	// contained round1.txt and the final result descends from it.
	if !probe.sawRound1.Load() {
		t.Fatal("rework worktree did not contain round1.txt — claim restarted from graph base")
	}
	ancestor := exec.Command("git", "merge-base", "--is-ancestor", r1, got.ResultSHA)
	ancestor.Dir = repo
	if err := ancestor.Run(); err != nil {
		t.Fatalf("round-1 commit %s is not an ancestor of result %s — rework restarted from graph base",
			r1, got.ResultSHA)
	}

	// Integration carries BOTH rounds into the parent repo.
	if out := git("show", "HEAD:round1.txt"); strings.TrimSpace(out) != "round-1" {
		t.Fatalf("parent round1.txt = %q, want round-1 (first round lost)", out)
	}
	if out := git("show", "HEAD:round2.txt"); strings.TrimSpace(out) != "round-2" {
		t.Fatalf("parent round2.txt = %q, want round-2", out)
	}
	if got.IntegrationStatus != "integrated" {
		t.Fatalf("integration_status = %q", got.IntegrationStatus)
	}

	// Every physical prepare kept its generated branch: 4 write prepares
	// (round-1 + three rework claims) and 2 review worktrees.
	branches := dagTaskBranches(t, git)
	if len(branches) != 6 {
		t.Fatalf("dag task branches = %v, want exactly 6 (4 write + 2 review prepares)", branches)
	}
	if tip := git("rev-parse", "--verify", got.TaskBranch); tip != got.ResultSHA {
		t.Fatalf("task branch %s = %q, want result %q", got.TaskBranch, tip, got.ResultSHA)
	}

	// Budget: write + review (round-1), rework write + review (round-2)
	// and the coordinator = 5 delivered turns. The slot-entry attempt
	// never reserved a turn and the pre-dispatch attempt refunded its
	// reservation — undelivered work is never charged.
	waitAgentRunDone(t, f.st, "th-rework", "planner")
	th, err := f.st.GetThread(ctx, "th-rework")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 5 {
		t.Fatalf("turns_used = %d, want exactly 5 (undelivered attempts uncharged)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}

// The same undelivered-requeue baseline loss hits pause-resume: a hard
// pause commits the in-flight write as a checkpoint artifact
// (result_sha = pause commit), and when the resumed turn is requeued by
// the slot connection-change path the requeue must keep that baseline —
// otherwise the next claim rebuilds from the graph base and the paused
// commit's files silently vanish from the integrated result.
func TestDagPauseResumeUndeliveredRequeueKeepsCommitBaseline(t *testing.T) {
	ctx := context.Background()
	f := newRollFixture(t)

	repo, git := gitRepoForDagTest(t)

	started := make(chan struct{})
	var once sync.Once
	var writeCalls atomic.Int32
	var sawPaused atomic.Bool
	handler := func(tctx context.Context, agent store.Agent, th store.Thread, _, _ string, _ func(runtime.Event)) (string, error) {
		if agent.ID != "executor" {
			return "协调完成。\n\n```action\n{\"action\":\"report\",\"summary\":\"done\"}\n```", nil
		}
		if writeCalls.Add(1) == 1 {
			if err := os.WriteFile(filepath.Join(th.WorkspacePath, "paused.txt"), []byte("paused-work\n"), 0o644); err != nil {
				return "", err
			}
			once.Do(func() { close(started) })
			<-tctx.Done()
			return "", fmt.Errorf("%w: %w", runtime.ErrTurnStoppedByCancel, tctx.Err())
		}
		if _, err := os.Stat(filepath.Join(th.WorkspacePath, "paused.txt")); err == nil {
			sawPaused.Store(true)
		}
		if err := os.WriteFile(filepath.Join(th.WorkspacePath, "final.txt"), []byte("final\n"), 0o644); err != nil {
			return "", err
		}
		return "恢复后完成。", nil
	}

	rtA := runtime.NewMockRuntime(handler)
	rwA := f.spawnConfig("w1", "1.0.0", func(c *node.WorkerConfig) {
		c.MaxConcurrent = 2
		c.Runtimes = map[string]runtime.Runtime{"mock": rtA}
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

	seedGitRequeueThread(t, f.st, "th-pause", repo, "dir")
	task := dagTask("t1", "executor", "执行者", "write", "写 paused.txt，中断后恢复写 final.txt")
	task.NodeHint = "w1"
	seedDagGraph(t, f.st, "th-pause", "g-pause", "planner", task)

	f.sched.launchTaskGraph(ctx, "th-pause", "g-pause")

	// The first write turn delivers paused.txt then blocks until the
	// hard pause cancels it; the pause path commits that work as the
	// task's artifact baseline.
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("write turn never reached the worker")
	}
	if _, err := f.sched.PauseTaskGraph(ctx, "th-pause", "checkpoint"); err != nil {
		t.Fatalf("PauseTaskGraph: %v", err)
	}
	paused := graphTasks(t, f.st, "g-pause")["t1"]
	if paused.Status != "pending" {
		t.Fatalf("paused task status = %s, want pending", paused.Status)
	}
	p1 := paused.ResultSHA
	if p1 == "" {
		t.Fatal("pause checkpoint commit was not recorded as result_sha")
	}
	if cp := parseDagTaskCheckpoint(paused.PauseCheckpoint); cp.Phase != "running" || cp.PauseCount != 1 {
		t.Fatalf("unexpected pause checkpoint: %+v", cp)
	}

	// On resume the first re-claim prepares at the pause commit, then
	// the slot connection change requeues it undelivered — exactly once.
	var swapOnce atomic.Bool
	var swapMu sync.Mutex
	var rwB *rollWorker
	siteDone := make(chan struct{})
	siteErr := make(chan error, 1)
	requeueMu := sync.Mutex{}
	var requeueRows []store.DagTask
	dagRequeueEvalHook = func() {
		if cur, err := f.st.GetDagTask(ctx, "g-pause", "t1"); err == nil {
			requeueMu.Lock()
			requeueRows = append(requeueRows, cur)
			requeueMu.Unlock()
		}
	}
	defer func() {
		dagRequeueEvalHook = nil
		turnEntryEvalHook = nil
		swapMu.Lock()
		rw := rwB
		swapMu.Unlock()
		if rw != nil {
			f.stop(rw)
		}
	}()
	// LIFO: drains the post-aggregate coordinator chain BEFORE the hook
	// cleanup clears the package vars — its runChain still reads them.
	defer waitIdle(t, f.sched, "th-pause")
	turnEntryEvalHook = func() {
		cur, err := f.st.GetDagTask(ctx, "g-pause", "t1")
		if err != nil || cur.Status != "running" ||
			parseDagTaskCheckpoint(cur.PauseCheckpoint).PauseCount < 1 {
			// Only the resumed claim carries a pause checkpoint; the
			// first attempt and post-requeue claims are excluded by
			// the one-shot CAS below.
			return
		}
		if !swapOnce.CompareAndSwap(false, true) {
			return
		}
		_, rw, err := replaceWorkerConn(f, rwA, "w1", connAID, 2, handler)
		swapMu.Lock()
		rwB = rw
		swapMu.Unlock()
		if err != nil {
			siteErr <- err
		}
		close(siteDone)
	}

	if _, err := f.sched.ResumeTaskGraph(ctx, "th-pause"); err != nil {
		t.Fatalf("ResumeTaskGraph: %v", err)
	}
	select {
	case <-siteDone:
	case <-time.After(15 * time.Second):
		t.Fatal("slot-entry swap never fired for the resumed claim")
	}
	select {
	case err := <-siteErr:
		t.Fatal(err)
	default:
	}

	finalG := waitDagTerminal(t, f.st, "g-pause")
	if finalG.Status != "done" {
		t.Fatalf("graph = %+v, want done", finalG)
	}
	got := graphTasks(t, f.st, "g-pause")["t1"]
	if got.Status != "succeeded" {
		t.Fatalf("task = %s err=%s, want succeeded", got.Status, got.Error)
	}

	// Exactly one undelivered requeue fired, and it must still name the
	// pause commit as the artifact baseline.
	requeueMu.Lock()
	rows := append([]store.DagTask(nil), requeueRows...)
	requeueMu.Unlock()
	if len(rows) != 1 {
		t.Fatalf("undelivered requeues captured = %d, want 1", len(rows))
	}
	if rows[0].ResultSHA != p1 {
		t.Fatalf("requeue result_sha = %q, want pause commit %q preserved", rows[0].ResultSHA, p1)
	}

	// The post-requeue claim continued from the pause commit: its
	// worktree contained paused.txt and the result descends from it.
	if !sawPaused.Load() {
		t.Fatal("resumed worktree did not contain paused.txt — claim restarted from graph base")
	}
	ancestor := exec.Command("git", "merge-base", "--is-ancestor", p1, got.ResultSHA)
	ancestor.Dir = repo
	if err := ancestor.Run(); err != nil {
		t.Fatalf("pause commit %s is not an ancestor of result %s — resume restarted from graph base",
			p1, got.ResultSHA)
	}
	if out := git("show", "HEAD:paused.txt"); strings.TrimSpace(out) != "paused-work" {
		t.Fatalf("parent paused.txt = %q, want paused-work (pause commit lost)", out)
	}
	if out := git("show", "HEAD:final.txt"); strings.TrimSpace(out) != "final" {
		t.Fatalf("parent final.txt = %q, want final", out)
	}
	if got.IntegrationStatus != "integrated" {
		t.Fatalf("integration_status = %q", got.IntegrationStatus)
	}

	// Three physical write prepares kept their branches: the interrupted
	// first attempt (tip = pause commit), the requeued resumed attempt
	// (same tip, never delivered) and the successful final attempt.
	branches := dagTaskBranches(t, git)
	if len(branches) != 3 {
		t.Fatalf("dag task branches = %v, want exactly 3 (one per physical prepare)", branches)
	}
	if tip := git("rev-parse", "--verify", got.TaskBranch); tip != got.ResultSHA {
		t.Fatalf("task branch %s = %q, want result %q", got.TaskBranch, tip, got.ResultSHA)
	}

	// Budget: the interrupted first turn WAS delivered (charged), the
	// undelivered requeue reserved nothing, and the resumed delivery plus
	// the coordinator account for the rest — exactly 3.
	waitAgentRunDone(t, f.st, "th-pause", "planner")
	th, err := f.st.GetThread(ctx, "th-pause")
	if err != nil {
		t.Fatal(err)
	}
	if th.TurnsUsed != 3 {
		t.Fatalf("turns_used = %d, want exactly 3 (interrupted + resumed + coordinator)", th.TurnsUsed)
	}
	waitSlotCount(t, f.sched, "w1", 0)
}
