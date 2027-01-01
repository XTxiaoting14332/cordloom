package store

import (
	"context"
	"testing"
)

// seedMixedCoverageDag builds one ACTIVE graph whose lost work splits
// across a human !stop boundary, per task rather than per thread or
// graph:
//   - "cov"   running, linked to a run created BEFORE the stop (covered)
//   - "unc"   in_review, linked to a run created AFTER the stop
//   - "dang"  running, linked to a run id that does not exist
//   - "pd"    pending, never started
//
// The covered run also carries an 'online' outcome verdict so tests can
// prove recovery preserves 'interrupted' + 'online' instead of
// upgrading it. A post-stop human message keeps the freeze head above
// cancel_seq so the auto-resume path stays exercisable.
func seedMixedCoverageDag(t *testing.T, ctx context.Context, st *Store, threadID, graphID string) (covRun, uncRun string) {
	t.Helper()
	createBatchTestThread(t, ctx, st, threadID)
	covRun = "run-cov-" + graphID
	uncRun = "run-unc-" + graphID
	insertHuman := func(content string) {
		t.Helper()
		if _, _, err := st.InsertMessage(ctx, Message{
			ThreadID: threadID, AuthorType: "human", AuthorID: "human",
			Kind: "speech", Content: content,
		}); err != nil {
			t.Fatal(err)
		}
	}
	insertHuman("start the graph")
	seedTriggerlessRun(t, ctx, st, threadID, covRun)
	if _, err := st.db.ExecContext(ctx,
		`UPDATE runs SET outcome_cause = 'online' WHERE id = ?`, covRun); err != nil {
		t.Fatal(err)
	}
	g, tasks := dagTestGraph(graphID, threadID,
		DagTask{ID: "cov", Goal: "covered exec", AgentID: "executor", Status: "running",
			RunID: covRun, AssignedNode: "local", LeaseOwner: "lease-cov", LeaseExpireAt: 4242},
		DagTask{ID: "unc", Goal: "uncovered review", AgentID: "reviewer", Status: "in_review",
			AssignedNode: "local", LeaseOwner: "lease-unc", LeaseExpireAt: 4242},
		DagTask{ID: "dang", Goal: "dangling run link", AgentID: "executor", Status: "running",
			RunID: "run-ghost-" + graphID, AssignedNode: "local", LeaseOwner: "lease-dang", LeaseExpireAt: 4242},
		DagTask{ID: "pd", Goal: "pending", AgentID: "executor", Status: "pending"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadStopBoundary(ctx, threadID); err != nil {
		t.Fatal(err)
	}
	// Post-boundary work: a fresh uncovered run claimed by the review.
	seedTriggerlessRun(t, ctx, st, threadID, uncRun)
	if err := st.SetDagTaskRunID(ctx, graphID, "unc", uncRun); err != nil {
		t.Fatal(err)
	}
	insertHuman("after the stop")
	return covRun, uncRun
}

// assertMixedCoverageEndState verifies the post-recovery state shared by
// the mixed-coverage scenarios: the covered task is human-cancelled with
// its lease released, every uncovered lost task is outcome_unknown, the
// covered run keeps 'interrupted' + 'online', the uncovered run upgrades
// with 'startup' proof, and the thread freezes scoped to the graph.
func assertMixedCoverageEndState(t *testing.T, ctx context.Context, st *Store, threadID, graphID, covRun, uncRun string) {
	t.Helper()

	cov, err := st.GetDagTask(ctx, graphID, "cov")
	if err != nil {
		t.Fatal(err)
	}
	if cov.Status != "cancelled" || cov.LeaseOwner != "" || cov.LeaseExpireAt != 0 || cov.FinishedAt == 0 {
		t.Fatalf("covered task = %+v, want cancelled with lease released", cov)
	}
	for _, id := range []string{"unc", "dang"} {
		tk, err := st.GetDagTask(ctx, graphID, id)
		if err != nil {
			t.Fatal(err)
		}
		if tk.Status != "outcome_unknown" || tk.LeaseOwner != "" || tk.LeaseExpireAt != 0 {
			t.Fatalf("uncovered task %s = %+v, want outcome_unknown with lease released", id, tk)
		}
	}
	pd, err := st.GetDagTask(ctx, graphID, "pd")
	if err != nil {
		t.Fatal(err)
	}
	if pd.Status != "cancelled" {
		t.Fatalf("pending task = %q, want cancelled (active graph sweep)", pd.Status)
	}
	g, err := st.GetTaskGraph(ctx, graphID)
	if err != nil {
		t.Fatal(err)
	}
	if g.Status != "cancelled" {
		t.Fatalf("graph = %q, want cancelled", g.Status)
	}

	rc, err := st.GetRun(ctx, covRun)
	if err != nil {
		t.Fatal(err)
	}
	if rc.Status != "interrupted" {
		t.Fatalf("covered run = %q, want interrupted", rc.Status)
	}
	if cause, _, _, err := st.RunOutcomeAttribution(ctx, covRun); err != nil || cause != "online" {
		t.Fatalf("covered run outcome_cause = %q err=%v, want 'online' preserved", cause, err)
	}
	ru, err := st.GetRun(ctx, uncRun)
	if err != nil {
		t.Fatal(err)
	}
	if ru.Status != "outcome_unknown" {
		t.Fatalf("uncovered run = %q, want outcome_unknown", ru.Status)
	}
	if cause, _, _, err := st.RunOutcomeAttribution(ctx, uncRun); err != nil || cause != "startup" {
		t.Fatalf("uncovered run outcome_cause = %q err=%v, want 'startup'", cause, err)
	}

	th, err := st.GetThread(ctx, threadID)
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread = %q, want outcome_unknown", th.Status)
	}
	idn, err := st.FreezeIdentity(ctx, threadID)
	if err != nil {
		t.Fatal(err)
	}
	if idn.Cause != "startup" || idn.CauseKind != "graphs" || idn.CauseRef != graphID {
		t.Fatalf("freeze identity = %+v, want startup/graphs/%s", idn, graphID)
	}
	w, err := st.GetOutcomeWake(ctx, threadID)
	if err != nil {
		t.Fatal(err)
	}
	if w.WakePending {
		t.Fatal("recovery armed a wake for boundary-covered work")
	}
}

// TestRecoverOnStartupDagBoundaryMixedCoverage is the headline case:
// one graph, one thread, per-task boundary coverage across running and
// in_review work plus a dangling run link — no whole-thread or
// whole-graph shortcut.
func TestRecoverOnStartupDagBoundaryMixedCoverage(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	covRun, uncRun := seedMixedCoverageDag(t, ctx, st, "th-dag-mix", "g-mix")

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	assertMixedCoverageEndState(t, ctx, st, "th-dag-mix", "g-mix", covRun, uncRun)
}

// TestRecoverOnStartupDagBoundaryFullyCovered proves a thread whose
// entire lost DAG work was human-decided gains NO unknown outcome,
// freeze or wake: tasks finalize as human cancels, runs keep
// 'interrupted', and the thread stays schedulable.
func TestRecoverOnStartupDagBoundaryFullyCovered(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-dag-full")

	seedTriggerlessRun(t, ctx, st, "th-dag-full", "run-full-exec")
	seedTriggerlessRun(t, ctx, st, "th-dag-full", "run-full-rev")
	g, tasks := dagTestGraph("g-full", "th-dag-full",
		DagTask{ID: "ex", Goal: "exec", AgentID: "executor", Status: "running",
			RunID: "run-full-exec", AssignedNode: "local", LeaseOwner: "l1", LeaseExpireAt: 9},
		DagTask{ID: "rv", Goal: "review", AgentID: "reviewer", Status: "in_review",
			AssignedNode: "local", LeaseOwner: "l2", LeaseExpireAt: 9},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	if err := st.SetDagTaskRunID(ctx, "g-full", "rv", "run-full-rev"); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadStopBoundary(ctx, "th-dag-full"); err != nil {
		t.Fatal(err)
	}

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}

	for _, id := range []string{"ex", "rv"} {
		tk, err := st.GetDagTask(ctx, "g-full", id)
		if err != nil {
			t.Fatal(err)
		}
		if tk.Status != "cancelled" || tk.LeaseOwner != "" || tk.LeaseExpireAt != 0 || tk.FinishedAt == 0 {
			t.Fatalf("covered task %s = %+v, want cancelled with lease released", id, tk)
		}
	}
	for _, rid := range []string{"run-full-exec", "run-full-rev"} {
		r, err := st.GetRun(ctx, rid)
		if err != nil {
			t.Fatal(err)
		}
		if r.Status != "interrupted" {
			t.Fatalf("covered run %s = %q, want interrupted", rid, r.Status)
		}
	}
	th, err := st.GetThread(ctx, "th-dag-full")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "open" {
		t.Fatalf("thread = %q, want open (no uncovered work, no freeze)", th.Status)
	}
	idn, err := st.FreezeIdentity(ctx, "th-dag-full")
	if err != nil {
		t.Fatal(err)
	}
	if idn != (OutcomeFreezeIdentity{}) {
		t.Fatalf("freeze identity = %+v, want zero (no freeze marker)", idn)
	}
	w, err := st.GetOutcomeWake(ctx, "th-dag-full")
	if err != nil {
		t.Fatal(err)
	}
	if w.WakePending {
		t.Fatal("fully covered recovery armed a wake")
	}
	gg, err := st.GetTaskGraph(ctx, "g-full")
	if err != nil {
		t.Fatal(err)
	}
	if gg.Status != "cancelled" {
		t.Fatalf("graph = %q, want cancelled", gg.Status)
	}
}

// TestRecoverOnStartupDagBoundaryPausedGraph covers the paused-graph
// half of the audit: the graph survives restart, the covered in_review
// task is human-cancelled, the uncovered running task still freezes the
// thread, and never-started work stays pending.
func TestRecoverOnStartupDagBoundaryPausedGraph(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-dag-pb")

	seedTriggerlessRun(t, ctx, st, "th-dag-pb", "run-pb-cov")
	g, tasks := dagTestGraph("g-pb", "th-dag-pb",
		DagTask{ID: "cov", Goal: "covered review", AgentID: "reviewer", Status: "in_review",
			RunID: "run-pb-cov", AssignedNode: "local", LeaseOwner: "l1", LeaseExpireAt: 9},
		DagTask{ID: "unc", Goal: "uncovered exec", AgentID: "executor", Status: "running",
			AssignedNode: "local", LeaseOwner: "l2", LeaseExpireAt: 9},
		DagTask{ID: "pd", Goal: "pending", AgentID: "executor", Status: "pending"},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkThreadStopBoundary(ctx, "th-dag-pb"); err != nil {
		t.Fatal(err)
	}
	seedTriggerlessRun(t, ctx, st, "th-dag-pb", "run-pb-unc")
	if err := st.SetDagTaskRunID(ctx, "g-pb", "unc", "run-pb-unc"); err != nil {
		t.Fatal(err)
	}
	if err := st.SetTaskGraphStatus(ctx, "g-pb", []string{"active"}, "paused", "paused"); err != nil {
		t.Fatal(err)
	}

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}

	cov, err := st.GetDagTask(ctx, "g-pb", "cov")
	if err != nil {
		t.Fatal(err)
	}
	if cov.Status != "cancelled" || cov.LeaseOwner != "" || cov.LeaseExpireAt != 0 {
		t.Fatalf("covered in_review task = %+v, want cancelled with lease released", cov)
	}
	unc, err := st.GetDagTask(ctx, "g-pb", "unc")
	if err != nil {
		t.Fatal(err)
	}
	if unc.Status != "outcome_unknown" || unc.LeaseOwner != "" || unc.LeaseExpireAt != 0 {
		t.Fatalf("uncovered running task = %+v, want outcome_unknown with lease released", unc)
	}
	pd, err := st.GetDagTask(ctx, "g-pb", "pd")
	if err != nil {
		t.Fatal(err)
	}
	if pd.Status != "pending" {
		t.Fatalf("paused-graph pending task = %q, want pending", pd.Status)
	}
	gg, err := st.GetTaskGraph(ctx, "g-pb")
	if err != nil {
		t.Fatal(err)
	}
	if gg.Status != "paused" {
		t.Fatalf("paused graph = %q, want paused (survives restart)", gg.Status)
	}
	th, err := st.GetThread(ctx, "th-dag-pb")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread = %q, want outcome_unknown", th.Status)
	}
	idn, err := st.FreezeIdentity(ctx, "th-dag-pb")
	if err != nil {
		t.Fatal(err)
	}
	if idn.Cause != "startup" || idn.CauseKind != "graphs" || idn.CauseRef != "g-pb" {
		t.Fatalf("freeze identity = %+v, want startup/graphs/g-pb", idn)
	}
	rc, err := st.GetRun(ctx, "run-pb-cov")
	if err != nil {
		t.Fatal(err)
	}
	if rc.Status != "interrupted" {
		t.Fatalf("covered run = %q, want interrupted", rc.Status)
	}
	ru, err := st.GetRun(ctx, "run-pb-unc")
	if err != nil {
		t.Fatal(err)
	}
	if ru.Status != "outcome_unknown" {
		t.Fatalf("uncovered run = %q, want outcome_unknown", ru.Status)
	}
}

// TestRecoverOnStartupDagBoundaryLegacyNullMark pins the pre-marking
// fallback: rows with NULL boundary_covered are judged by the legacy
// trigger/message evidence only — a triggered run the boundary reached
// is covered, a triggerless one has no ordering proof and stays
// conservatively protected.
func TestRecoverOnStartupDagBoundaryLegacyNullMark(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	createBatchTestThread(t, ctx, st, "th-dag-leg")

	msg, _, err := st.InsertMessage(ctx, Message{
		ThreadID: "th-dag-leg", AuthorType: "human", AuthorID: "human",
		Kind: "speech", Content: "legacy work",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CreateRun(ctx, Run{
		ID: "run-leg-cov", ThreadID: "th-dag-leg", AgentID: "executor",
		TriggerMsgID: msg.ID, Status: "running", StartedAt: 1,
	}); err != nil {
		t.Fatal(err)
	}
	seedTriggerlessRun(t, ctx, st, "th-dag-leg", "run-leg-tl")
	g, tasks := dagTestGraph("g-leg", "th-dag-leg",
		DagTask{ID: "cov", Goal: "legacy covered", AgentID: "executor", Status: "running",
			RunID: "run-leg-cov", AssignedNode: "local", LeaseOwner: "l1", LeaseExpireAt: 9},
		DagTask{ID: "tl", Goal: "legacy triggerless", AgentID: "executor", Status: "running",
			RunID: "run-leg-tl", AssignedNode: "local", LeaseOwner: "l2", LeaseExpireAt: 9},
	)
	if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
		t.Fatal(err)
	}
	// Simulate a pre-marking database: NULL coverage marks plus the
	// historical cancel boundary a stop would have left behind.
	if _, err := st.db.ExecContext(ctx,
		`UPDATE runs SET boundary_covered = NULL WHERE thread_id = ?`, "th-dag-leg"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.db.ExecContext(ctx,
		`UPDATE threads SET cancel_seq = ? WHERE id = ?`, msg.ID, "th-dag-leg"); err != nil {
		t.Fatal(err)
	}

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}

	cov, err := st.GetDagTask(ctx, "g-leg", "cov")
	if err != nil {
		t.Fatal(err)
	}
	if cov.Status != "cancelled" {
		t.Fatalf("legacy covered task = %q, want cancelled", cov.Status)
	}
	tl, err := st.GetDagTask(ctx, "g-leg", "tl")
	if err != nil {
		t.Fatal(err)
	}
	if tl.Status != "outcome_unknown" {
		t.Fatalf("legacy triggerless task = %q, want outcome_unknown", tl.Status)
	}
	rc, err := st.GetRun(ctx, "run-leg-cov")
	if err != nil {
		t.Fatal(err)
	}
	if rc.Status != "interrupted" {
		t.Fatalf("legacy covered run = %q, want interrupted", rc.Status)
	}
	rt, err := st.GetRun(ctx, "run-leg-tl")
	if err != nil {
		t.Fatal(err)
	}
	if rt.Status != "outcome_unknown" {
		t.Fatalf("legacy triggerless run = %q, want outcome_unknown", rt.Status)
	}
	th, err := st.GetThread(ctx, "th-dag-leg")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "outcome_unknown" {
		t.Fatalf("thread = %q, want outcome_unknown", th.Status)
	}
}

// TestRecoverOnStartupDagBoundaryRepeatRestart proves the audit is
// idempotent: a second recovery over the same rows changes nothing —
// covered work stays cancelled/interrupted, uncovered work stays
// unknown, and the FIRST freeze marker is preserved verbatim.
func TestRecoverOnStartupDagBoundaryRepeatRestart(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	covRun, uncRun := seedMixedCoverageDag(t, ctx, st, "th-dag-rep", "g-rep")

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("first RecoverOnStartup: %v", err)
	}
	idn1, err := st.FreezeIdentity(ctx, "th-dag-rep")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("second RecoverOnStartup: %v", err)
	}
	idn2, err := st.FreezeIdentity(ctx, "th-dag-rep")
	if err != nil {
		t.Fatal(err)
	}
	if idn1 != idn2 {
		t.Fatalf("freeze identity changed across restarts: %+v -> %+v", idn1, idn2)
	}
	assertMixedCoverageEndState(t, ctx, st, "th-dag-rep", "g-rep", covRun, uncRun)
}

// TestRecoverOnStartupDagBoundaryAutoResume is the follow-up recovery
// half: once the uncovered freeze exists, the ordinary
// disconnect/startup auto-resume path resolves exactly the uncovered
// run — the covered run and task are never touched.
func TestRecoverOnStartupDagBoundaryAutoResume(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)
	covRun, uncRun := seedMixedCoverageDag(t, ctx, st, "th-dag-res", "g-res")

	if _, err := st.RecoverOnStartup(ctx); err != nil {
		t.Fatalf("RecoverOnStartup: %v", err)
	}
	res, err := autoResumeOutcome(t, ctx, st, "th-dag-res", "resume note", "executor", "notice", false)
	if err != nil {
		t.Fatalf("auto resume = %v, want success", err)
	}
	if res.Run.ID != uncRun {
		t.Fatalf("resume run = %s, want %s", res.Run.ID, uncRun)
	}
	if r, _ := st.GetRun(ctx, uncRun); r.Status != "auto_resumed" {
		t.Fatalf("uncovered run = %s, want auto_resumed", r.Status)
	}
	th, err := st.GetThread(ctx, "th-dag-res")
	if err != nil {
		t.Fatal(err)
	}
	if th.Status != "open" {
		t.Fatalf("thread = %q, want open after auto-resume", th.Status)
	}
	w, err := st.GetOutcomeWake(ctx, "th-dag-res")
	if err != nil {
		t.Fatal(err)
	}
	if !w.WakePending || w.WakeNoteMsgID != res.NoteMsgID {
		t.Fatalf("wake = %+v, want pending note %d", w, res.NoteMsgID)
	}
	// The human-decided work is untouched by the resume: covered run
	// stays 'interrupted' + 'online', covered task stays 'cancelled'.
	rc, err := st.GetRun(ctx, covRun)
	if err != nil {
		t.Fatal(err)
	}
	if rc.Status != "interrupted" {
		t.Fatalf("covered run = %q, want interrupted", rc.Status)
	}
	if cause, _, _, err := st.RunOutcomeAttribution(ctx, covRun); err != nil || cause != "online" {
		t.Fatalf("covered run outcome_cause = %q err=%v, want 'online'", cause, err)
	}
	cov, err := st.GetDagTask(ctx, "g-res", "cov")
	if err != nil {
		t.Fatal(err)
	}
	if cov.Status != "cancelled" {
		t.Fatalf("covered task = %q, want cancelled", cov.Status)
	}
}

// TestRecoverOnStartupDagBoundaryHistoricalUnknownTaskRun pins the
// interrupted-run upgrade for tasks frozen BEFORE this restart: an
// outcome_unknown task on an already-terminal graph still upgrades its
// in-flight run — but only when the run's own boundary coverage says
// the work was never human-decided.
func TestRecoverOnStartupDagBoundaryHistoricalUnknownTaskRun(t *testing.T) {
	ctx := context.Background()
	st := openTestStore(t)

	cases := []struct {
		name     string
		threadID string
		graphID  string
		runID    string
		covered  bool
	}{
		{"covered", "th-hist-cov", "g-hcov", "run-hcov", true},
		{"uncovered", "th-hist-unc", "g-hunc", "run-hunc", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			createBatchTestThread(t, ctx, st, tc.threadID)
			seedTriggerlessRun(t, ctx, st, tc.threadID, tc.runID)
			g, tasks := dagTestGraph(tc.graphID, tc.threadID,
				DagTask{ID: "old", Goal: "historical unknown", AgentID: "executor",
					Status: "outcome_unknown", RunID: tc.runID},
			)
			if err := st.CreateTaskGraph(ctx, g, tasks); err != nil {
				t.Fatal(err)
			}
			// The freeze predates the restart: graph already terminal,
			// task already unknown, thread already guarded — recovery
			// must not weaken any of it.
			if err := st.SetTaskGraphStatus(ctx, tc.graphID, []string{"active"}, "cancelled", "done"); err != nil {
				t.Fatal(err)
			}
			if err := st.MarkThreadOutcomeUnknown(ctx, tc.threadID, "online", "", "", "graphs", tc.graphID); err != nil {
				t.Fatal(err)
			}
			idnBefore, err := st.FreezeIdentity(ctx, tc.threadID)
			if err != nil {
				t.Fatal(err)
			}
			if tc.covered {
				if err := st.MarkThreadStopBoundary(ctx, tc.threadID); err != nil {
					t.Fatal(err)
				}
			}

			if _, err := st.RecoverOnStartup(ctx); err != nil {
				t.Fatalf("RecoverOnStartup: %v", err)
			}

			tk, err := st.GetDagTask(ctx, tc.graphID, "old")
			if err != nil {
				t.Fatal(err)
			}
			if tk.Status != "outcome_unknown" {
				t.Fatalf("historical task = %q, want outcome_unknown (untouched)", tk.Status)
			}
			th, err := st.GetThread(ctx, tc.threadID)
			if err != nil {
				t.Fatal(err)
			}
			if th.Status != "outcome_unknown" {
				t.Fatalf("frozen thread = %q, want outcome_unknown (protection kept)", th.Status)
			}
			idnAfter, err := st.FreezeIdentity(ctx, tc.threadID)
			if err != nil {
				t.Fatal(err)
			}
			if idnAfter != idnBefore {
				t.Fatalf("freeze identity changed: %+v -> %+v", idnBefore, idnAfter)
			}
			r, err := st.GetRun(ctx, tc.runID)
			if err != nil {
				t.Fatal(err)
			}
			if tc.covered {
				if r.Status != "interrupted" {
					t.Fatalf("covered historical run = %q, want interrupted (boundary veto)", r.Status)
				}
			} else {
				if r.Status != "outcome_unknown" {
					t.Fatalf("uncovered historical run = %q, want outcome_unknown", r.Status)
				}
				if cause, _, _, err := st.RunOutcomeAttribution(ctx, tc.runID); err != nil || cause != "startup" {
					t.Fatalf("uncovered historical run outcome_cause = %q err=%v, want 'startup'", cause, err)
				}
			}
		})
	}
}
