package scheduler

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"cordloom/internal/activity"
	"cordloom/internal/approval"
	"cordloom/internal/dag"
	"cordloom/internal/logging"
	"cordloom/internal/node"
	"cordloom/internal/prompt"
	"cordloom/internal/runtime"
	"cordloom/internal/store"
	"cordloom/internal/workflow"
	"cordloom/internal/workspace"
)

// Messenger decouples scheduler from Discord transport.
type Messenger interface {
	SendProgress(ctx context.Context, thread store.Thread, agent store.Agent, text string) (string, error)
	EditProgress(ctx context.Context, thread store.Thread, agent store.Agent, discordMsgID, text string) error
	DeleteProgress(ctx context.Context, thread store.Thread, discordMsgID string) error
	SendAgentSpeech(ctx context.Context, thread store.Thread, agent store.Agent, cleanText, badge string) (string, error)
	SendSystemMessage(ctx context.Context, thread store.Thread, text string) error
}

type ThreadQueueInfo struct {
	ThreadID        string `json:"thread_id"`
	Running         bool   `json:"running"`
	WaitingApproval bool   `json:"waiting_approval"`
	ActiveAgent     string `json:"active_agent"`
	ActiveRunID     string `json:"active_run_id"`
	WaitReason      string `json:"wait_reason"`
}

type QueueSnapshot struct {
	ActiveSlots   int               `json:"active_slots"`
	MaxConcurrent int               `json:"max_concurrent"`
	Threads       []ThreadQueueInfo `json:"threads"`
}

// maxDispatchSpecRetries bounds how many times a dispatch rejected for
// dag.ErrInvalidSpec is automatically returned to the same dispatcher for
// correction (total attempts = 1 initial + maxDispatchSpecRetries).
const maxDispatchSpecRetries = 2

type threadCtrl struct {
	running             bool
	waitingApproval     bool
	bypassApproval      bool
	bypassSeq           uint64 // bumped on every !bypass toggle; orders remote sync frames
	activeAgent         string
	activeRunID         string
	activeSessionID     string
	activeRuntime       runtime.Runtime
	waitReason          string
	cancel              context.CancelFunc
	doneCh              chan struct{}
	activePushes        map[uint64]*activePush
	pushApprovalWaits   int
	consecutiveAgentID  string
	consecutiveCount    int
	dispatchRetryAgent  string
	dispatchRetryCount  int
	lastPromptMsgID     int64
	humanPending        bool
	pendingChain        *pendingChainTrigger
	contextRetryPending bool
	contextRetryReason  string
	contextRetryAgent   string
	resetting           bool
	cleaning            bool
	// claimWake marks a chain registered to consume a persisted
	// outcome_unknown auto-resume wake. The wake record stays pending
	// until runRuntimeWithProgress claims it atomically with the run
	// row — every failure-prone prep step (node lookup, slot queue,
	// session ensure, history) runs with the record intact, so an
	// abort simply refires on the next sweep.
	claimWake bool
	// wakePreClaimAborts counts consecutive wake chains that ended
	// without ever reaching the claim/dispatch point — persistent prep
	// failures (e.g. auth expiry on an online node, or a run INSERT
	// that keeps failing inside the claim transaction) would otherwise
	// refire forever. At the cap the wake is dropped with human
	// guidance. wakeAbortNoteID binds the budget to ONE wake identity
	// (its recovery-note message id): the count resets only when a
	// claim commits or a different wake starts aborting, so repeated
	// attempts of the SAME wake accumulate instead of being zeroed by
	// every transaction try.
	wakePreClaimAborts int
	wakeAbortNoteID    int64
	// stopInProgress serializes !stop against wake registration: while
	// set, triggerChain refuses claimWake chains so a stop decision can
	// never race a recovery turn into existence.
	stopInProgress bool
}

// ThreadProtection describes whether a thread's workspace is currently
// protected from dependency cleanup and why.
type ThreadProtection struct {
	Protected bool   `json:"protected"`
	Code      string `json:"code,omitempty"`
	Reason    string `json:"reason,omitempty"`
}

// ThreadProtection evaluates live scheduler state and persisted store state
// to decide whether a thread is safe for dependency cleanup. Any state read
// error is treated as protected ("state_unknown") to fail closed.
func (s *Scheduler) ThreadProtection(ctx context.Context, threadID string) ThreadProtection {
	s.mu.Lock()
	prot := s.threadProtectionMemoryLocked(threadID, false)
	s.mu.Unlock()
	if prot.Protected {
		return prot
	}
	return s.threadProtectionStore(ctx, threadID)
}

func (s *Scheduler) threadProtectionMemoryLocked(threadID string, ignoreSelfCleaning bool) ThreadProtection {
	if s.updateDraining || s.writesFrozen {
		return ThreadProtection{Protected: true, Code: "system_updating", Reason: "系统正在升级或冻结写入，暂不可清理"}
	}
	if _, active := s.dagEngines[threadID]; active {
		return ThreadProtection{Protected: true, Code: "dag_active", Reason: "会话存在活跃任务图，受保护不可清理"}
	}
	if tc, ok := s.threads[threadID]; ok {
		if tc.cleaning && !ignoreSelfCleaning {
			return ThreadProtection{Protected: true, Code: "cleanup_in_progress", Reason: "会话正在执行清理，请勿重复操作"}
		}
		if tc.running {
			if tc.waitingApproval {
				return ThreadProtection{Protected: true, Code: "waiting_approval", Reason: "会话正在等待审批，受保护不可清理"}
			}
			return ThreadProtection{Protected: true, Code: "thread_running", Reason: "会话正在运行中，受保护不可清理"}
		}
		if tc.waitingApproval {
			return ThreadProtection{Protected: true, Code: "waiting_approval", Reason: "会话正在等待审批，受保护不可清理"}
		}
		if len(tc.activePushes) > 0 {
			return ThreadProtection{Protected: true, Code: "push_in_progress", Reason: "会话正在执行远端推送，受保护不可清理"}
		}
		if tc.resetting {
			return ThreadProtection{Protected: true, Code: "thread_resetting", Reason: "会话正在重置中，受保护不可清理"}
		}
		if tc.humanPending || tc.waitReason != "" || tc.pendingChain != nil {
			return ThreadProtection{Protected: true, Code: "thread_queued", Reason: "会话存在排队任务，受保护不可清理"}
		}
	}
	return ThreadProtection{}
}

func (s *Scheduler) threadProtectionStore(ctx context.Context, threadID string) ThreadProtection {
	if s.store == nil {
		return ThreadProtection{Protected: true, Code: "state_unknown", Reason: "无法校验会话持久化状态，受保护不可清理"}
	}
	th, err := s.store.GetThread(ctx, threadID)
	if err != nil {
		return ThreadProtection{Protected: true, Code: "state_unknown", Reason: fmt.Sprintf("无法读取会话状态：%v", err)}
	}
	if th.Status == "outcome_unknown" {
		return ThreadProtection{Protected: true, Code: "outcome_unknown", Reason: "会话存在未确认的未知回合结果，受保护不可清理"}
	}
	counts, err := s.store.ThreadActivityCounts(ctx, threadID)
	if err != nil {
		return ThreadProtection{Protected: true, Code: "state_unknown", Reason: fmt.Sprintf("无法校验会话运行与队列状态：%v", err)}
	}
	switch {
	case counts.Runs > 0:
		return ThreadProtection{Protected: true, Code: "thread_running", Reason: "会话存在运行中或排队中的任务，受保护不可清理"}
	case counts.TaskGraphs > 0 || counts.DagTasks > 0:
		return ThreadProtection{Protected: true, Code: "dag_active", Reason: "会话存在活跃任务图或未完成子任务，受保护不可清理"}
	case counts.WorkflowRuns > 0:
		return ThreadProtection{Protected: true, Code: "workflow_active", Reason: "会话存在运行中或排队中的自动化验证，受保护不可清理"}
	case counts.PendingApprovals > 0:
		return ThreadProtection{Protected: true, Code: "waiting_approval", Reason: "会话存在待处理审批，受保护不可清理"}
	case counts.UnconsumedThreads > 0:
		return ThreadProtection{Protected: true, Code: "thread_queued", Reason: "会话存在待处理的人类消息，受保护不可清理"}
	}
	unknownDAG, err := s.store.ThreadHasUnknownDagRuns(ctx, threadID)
	if err != nil {
		return ThreadProtection{Protected: true, Code: "state_unknown", Reason: fmt.Sprintf("无法校验任务图回合状态：%v", err)}
	}
	if unknownDAG {
		return ThreadProtection{Protected: true, Code: "outcome_unknown", Reason: "会话存在未知结果的任务图回合，受保护不可清理"}
	}
	return ThreadProtection{}
}

// WithThreadCleanupLock acquires an exclusive per-thread cleanup gate,
// re-checks both in-memory scheduler state and persisted store state to
// prevent check-then-act races, and invokes fn only if the thread is idle.
func (s *Scheduler) WithThreadCleanupLock(ctx context.Context, threadID string, fn func() error) (ThreadProtection, error) {
	s.mu.Lock()
	if prot := s.threadProtectionMemoryLocked(threadID, false); prot.Protected {
		s.mu.Unlock()
		return prot, nil
	}
	tc := s.getOrCreateThreadLocked(threadID)
	tc.cleaning = true
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		tc.cleaning = false
		wakeHuman := tc.humanPending
		wakeChain := tc.pendingChain
		s.mu.Unlock()
		if wakeHuman {
			go s.ResumeUnconsumedHumanWork(context.Background())
		}
		if wakeChain != nil {
			go s.triggerChainForMessage(threadID, wakeChain.agentID, wakeChain.msgID)
		}
	}()

	if prot := s.threadProtectionStore(ctx, threadID); prot.Protected {
		return prot, nil
	}
	if err := fn(); err != nil {
		return ThreadProtection{}, err
	}
	return ThreadProtection{}, nil
}

// pendingChainTrigger is a queued non-human chain continuation — today
// only a finished DAG graph's aggregation — waiting for the running
// chain to end. It is explicit state, not a side effect of humanPending:
// human messages are re-scanned from the store on followup, but a system
// aggregation message is not a human trigger and would otherwise be
// lost. Latest wins; the fired turn observes every persisted message.
type pendingChainTrigger struct {
	agentID string
	msgID   int64
}

type Scheduler struct {
	store          *store.Store
	runtimes       map[string]runtime.Runtime
	coord          *approval.Coordinator
	messenger      Messenger
	wsMgr          *workspace.Manager
	nodeMgr        *node.Manager
	webUIPublicURL string
	logDir         string
	logger         *slog.Logger
	// turnTimeout overrides the configured per-turn timeout when > 0 (tests).
	turnTimeout time.Duration
	// preAdmitHook, when set (tests only), runs inside HandleHumanMessage
	// right before the admission lock — it lets a test flip updateDraining
	// in the exact window between the early check and the locked recheck.
	preAdmitHook func()
	// nowFn overrides wall-clock time when set (tests only).
	nowFn func() time.Time
	// preRunTurnHook, when set (tests only), runs inside
	// runRuntimeWithProgress immediately before rt.RunTurn — it lets a
	// test drop the node in the exact claim→dispatch gap.
	preRunTurnHook func()

	mu             sync.Mutex
	threads        map[string]*threadCtrl
	shuttingDown   bool
	updateDraining bool
	writesFrozen   bool // final switch freeze: stronger than draining, routes Discord inbound to persist-only
	authErrors     map[string]string

	semMu             sync.Mutex
	activeSlotsByNode map[string]int
	semNotify         chan struct{}
	// pausedNodes holds nodes temporarily excluded from NEW work
	// assignment (coordinated rolling upgrades). In-flight work is
	// untouched; waiters re-check on every semNotify broadcast.
	pausedNodes map[string]string
	// expectedRestartConn records, per paused node, the connection
	// generation whose disconnect is the PLANNED version-switch drop —
	// marked only after the drain is confirmed and the worker accepted
	// the install trigger. Any other disconnect (crash, network) keeps
	// the normal outcome_unknown protection even while paused.
	expectedRestartConn map[string]string
	// assignMu serializes DAG node selection + claim so concurrent
	// frontier tasks observe each other's persisted assignment when
	// load-balancing — without it two tasks could pick the same
	// "least loaded" node based on a stale snapshot.
	assignMu sync.Mutex

	wg sync.WaitGroup
	// progressWG tracks in-flight turnProgress send loops so shutdown can
	// bounded-wait for progress cleanup without holding execution slots.
	progressWG sync.WaitGroup

	// workflow runs channel-configured verification tasks in parallel with
	// agent turns; it never occupies an execution slot.
	workflow *workflow.Manager

	// dagEngines tracks live P2-1 task-graph engines by thread id. An
	// engine exists only while its graph is active; presence means the
	// thread's workspace may be shared by parallel task turns.
	dagEngines map[string]*dagEngine

	// nodeExecOverride is a test-only seam allowing scheduler tests to wrap
	// or inject a node.Executor for both DAG and workflow operations.
	nodeExecOverride func(nodeID string) (node.Executor, error)

	// summarySem is the independent summary-call pool: bounded
	// concurrency for session summarization that never occupies or waits
	// on the main agent execution slots. Acquisition is non-blocking — a
	// saturated pool skips the rebuild's summary instead of stalling it.
	summarySem chan struct{}

	// pushSeq issues monotonic IDs for active git push registrations; pushOpts
	// overrides push timeout/reconcile/notify policy in tests.
	pushSeq  uint64
	pushOpts *pushPolicy
}

func New(st *store.Store, rts map[string]runtime.Runtime, coord *approval.Coordinator, msg Messenger, logDir string) *Scheduler {
	s := &Scheduler{
		store:               st,
		runtimes:            rts,
		coord:               coord,
		messenger:           msg,
		logDir:              logDir,
		logger:              slog.Default(),
		threads:             make(map[string]*threadCtrl),
		authErrors:          make(map[string]string),
		activeSlotsByNode:   make(map[string]int),
		semNotify:           make(chan struct{}),
		pausedNodes:         make(map[string]string),
		expectedRestartConn: make(map[string]string),
		dagEngines:          make(map[string]*dagEngine),
		summarySem:          make(chan struct{}, sessionSummaryCallConcurrency),
	}
	s.workflow = workflow.New(st, s.workflowNodeExec, nil)
	s.workflow.SetBatchDoneHandler(s.onWorkflowBatchDone)
	return s
}

// workflowNodeExec resolves the executor for verification runs: the thread's
// bound node via the node manager, or a local executor when no manager is
// configured (tests / single-process setups).
func (s *Scheduler) workflowNodeExec(nodeID string) (workflow.Executor, error) {
	if s.nodeExecOverride != nil {
		return s.nodeExecOverride(nodeID)
	}
	if nm := s.getNodeMgr(); nm != nil {
		return nm.Get(nodeID)
	}
	if s.wsMgr == nil {
		return nil, errors.New("workspace manager not configured")
	}
	return node.NewLocalNode(s.wsMgr, s.runtimes), nil
}

// onWorkflowBatchDone posts the verification summary to the Discord thread
// once every run of a trigger group is terminal.
func (s *Scheduler) onWorkflowBatchDone(ctx context.Context, threadID, summary string) {
	th, err := s.store.GetThread(ctx, threadID)
	if err != nil {
		return
	}
	if m := s.getMessenger(); m != nil {
		_ = m.SendSystemMessage(ctx, th, summary)
	}
}

// SetLogger installs the daemon logger used for scheduler lifecycle events.
func (s *Scheduler) SetLogger(l *slog.Logger) {
	if l == nil {
		return
	}
	s.logger = l
}

func (s *Scheduler) SetMessenger(m Messenger) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messenger = m
}

func (s *Scheduler) SetWorkspaceManager(m *workspace.Manager) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.wsMgr = m
}

func (s *Scheduler) SetNodeManager(m *node.Manager) {
	s.mu.Lock()
	s.nodeMgr = m
	s.mu.Unlock()
	if m != nil {
		m.AddOnNodeOffline(func(nodeID, connID string) {
			s.handleNodeOffline(nodeID, connID)
		})
		// A worker that was offline at startup resume time gets another
		// chance here: unconsumed human messages bound to it were left
		// pending and are re-driven once the node is reachable again.
		// Slot waiters parked on the offline hold and DAG engines
		// deferring assignment on this node are woken at the same time.
		// outcome_unknown threads recover automatically too — the per-
		// thread node checks inside keep this scoped to freezes whose
		// implicated nodes are ALL back, so unrelated reconnects cannot
		// unlock them. Human work keeps priority inside each resume, and
		// threads still frozen for human verification get a reminder.
		m.AddOnNodeOnline(func(nodeID string) {
			s.notifySlots()
			s.wakeDagEngines()
			s.ResumeUnconsumedHumanWork(context.Background())
			s.ResumeOutcomeUnknownThreads(context.Background())
			s.notifyOutcomeUnknownThreads(context.Background(), nodeID)
		})
		// Worker-reported update phases change assignment eligibility
		// (a node mid-roll must not receive new work from ANY hub) —
		// wake every slot waiter and let DAG candidates re-read state.
		m.AddOnUpdateEvent(func(nodeID string) {
			s.notifySlots()
		})
	}
}

func (s *Scheduler) getNodeMgr() *node.Manager {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.nodeMgr
}

func (s *Scheduler) SetWebUIPublicURL(u string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.webUIPublicURL = strings.TrimRight(strings.TrimSpace(u), "/")
}

func (s *Scheduler) getWSMgr() *workspace.Manager {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.wsMgr
}

func (s *Scheduler) getWebUIURL() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.webUIPublicURL
}

func (s *Scheduler) getMessenger() Messenger {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.messenger
}

func (s *Scheduler) AuthHealth() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]string, len(s.authErrors))
	for k, v := range s.authErrors {
		out[k] = v
	}
	return out
}

func (s *Scheduler) QueueStatus(ctx context.Context) QueueSnapshot {
	maxConc := s.store.GetSettingInt(ctx, "max_concurrent_runs", 1)
	s.semMu.Lock()
	active := 0
	for _, n := range s.activeSlotsByNode {
		active += n
	}
	s.semMu.Unlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	var list []ThreadQueueInfo
	for tid, tc := range s.threads {
		if tc.running || tc.waitReason != "" {
			list = append(list, ThreadQueueInfo{
				ThreadID:        tid,
				Running:         tc.running,
				WaitingApproval: tc.waitingApproval,
				ActiveAgent:     tc.activeAgent,
				ActiveRunID:     tc.activeRunID,
				WaitReason:      tc.waitReason,
			})
		}
	}
	return QueueSnapshot{
		ActiveSlots:   active,
		MaxConcurrent: maxConc,
		Threads:       list,
	}
}

// SetUpdateDraining engages or releases update entry protection. While
// draining, inbound human messages are still persisted (and deduplicated
// on discord_msg_id) but no new turn, retry or follow-up chain is admitted;
// control commands (!stop/!reset/!confirm/!bypass) keep working.
func (s *Scheduler) SetUpdateDraining(on bool) {
	s.mu.Lock()
	s.updateDraining = on
	s.mu.Unlock()
}

// UpdateDraining reports whether update entry protection is engaged.
func (s *Scheduler) UpdateDraining() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.updateDraining
}

// FreezeWrites engages the FINAL switch freeze: update draining stays on
// and every admission gate treats the scheduler as draining, while Discord
// inbound takes a persist-only fast path (no downloads, no thread/workspace
// prep) so messages received in the last moments before exec are still
// stored, deduplicated and recoverable. Call UnfreezeWrites only when the
// switch aborts before exec; a successful switch replaces the process.
func (s *Scheduler) FreezeWrites() {
	s.mu.Lock()
	s.updateDraining = true
	s.writesFrozen = true
	s.mu.Unlock()
}

// UnfreezeWrites releases the final switch freeze. Update draining is
// managed separately by the update manager's BeginDrain/EndDrain.
func (s *Scheduler) UnfreezeWrites() {
	s.mu.Lock()
	s.writesFrozen = false
	s.mu.Unlock()
}

// WritesFrozen reports whether the final switch freeze is engaged.
func (s *Scheduler) WritesFrozen() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writesFrozen
}

// InFlightCounts reports live in-memory scheduler work for the update idle
// probe: running turns (including slot and approval waits), queued human
// follow-ups, pending chain triggers, in-flight resets and live DAG
// engines. Warm ACP/MCP processes hold no work and are intentionally not
// counted. Any non-zero value means the scheduler is busy.
func (s *Scheduler) InFlightCounts() map[string]int {
	s.mu.Lock()
	defer s.mu.Unlock()
	counts := make(map[string]int)
	var running, approvalWait, humanPending, pendingChain, resetting, activePushes int
	for _, tc := range s.threads {
		if tc.running {
			running++
			if tc.waitingApproval {
				approvalWait++
			}
		} else if tc.waitingApproval {
			approvalWait++
		}
		if len(tc.activePushes) > 0 {
			activePushes += len(tc.activePushes)
		}
		if tc.humanPending {
			humanPending++
		}
		if tc.pendingChain != nil {
			pendingChain++
		}
		if tc.resetting {
			resetting++
		}
	}
	if running > 0 {
		counts["running_turns"] = running
	}
	if approvalWait > 0 {
		counts["waiting_approvals"] = approvalWait
	}
	if activePushes > 0 {
		counts["active_pushes"] = activePushes
	}
	if humanPending > 0 {
		counts["human_pending"] = humanPending
	}
	if pendingChain > 0 {
		counts["pending_chains"] = pendingChain
	}
	if resetting > 0 {
		counts["resetting"] = resetting
	}
	if len(s.dagEngines) > 0 {
		counts["dag_engines"] = len(s.dagEngines)
	}
	return counts
}

// ResumeUnconsumedHumanWork re-drives every thread whose latest human
// message was persisted but never consumed — after a crash restart or an
// aborted update drain. Each candidate goes through the normal follow-up
// path with its durable consumption boundary, so routing, batching and
// mention semantics match a live message and already-consumed mentions
// can never pick the wrong agent. Threads bound to an offline remote node
// keep their pending state; the node-online hook re-runs this scan once
// the worker reconnects.
func (s *Scheduler) ResumeUnconsumedHumanWork(ctx context.Context) {
	threads, err := s.store.ListThreadsWithUnconsumedHuman(ctx)
	if err != nil {
		s.logger.Warn("list unconsumed human threads failed",
			"component", "scheduler", "err", logging.Redact(err.Error()))
		return
	}
	for _, th := range threads {
		if !s.resumeNodeAvailable(th.NodeID) {
			continue
		}
		boundary, err := s.store.HumanConsumptionBoundary(ctx, th.ID)
		if err != nil {
			s.logger.Warn("read consumption boundary failed",
				"component", "scheduler", "thread_id", th.ID, "err", logging.Redact(err.Error()))
			continue
		}
		s.startPendingHumanFollowup(th.ID, boundary)
	}
}

// resumeNodeAvailable reports whether the thread's execution node can take
// work right now. Local threads always qualify; remote threads wait for
// their worker — firing early would burn the trigger into a failed run and
// strand the persisted message.
func (s *Scheduler) resumeNodeAvailable(nodeID string) bool {
	if node.NormalizeNodeID(nodeID) == node.LocalNodeID {
		return true
	}
	nm := s.getNodeMgr()
	if nm == nil {
		return true
	}
	_, err := nm.Get(nodeID)
	return err == nil
}

// dagUnknownTaskSlackSec widens the freeze-timestamp bound when scoping
// interrupted DAG tasks to the current freeze: task finished_at values
// are written in the same scan/transaction as the thread freeze, so a few
// seconds of slack absorbs cross-statement clock skew without admitting
// tasks from an older resolved freeze.
const dagUnknownTaskSlackSec = 3

// ResumeOutcomeUnknownThreads scans threads parked in 'outcome_unknown'
// and automatically resumes those whose interrupted work ran on nodes
// that are all reachable again — the node-reconnect counterpart of
// ResumeUnconsumedHumanWork. It is invoked on every node-online event,
// after freeze paths persist their state (covering fast reconnects that
// beat the offline bookkeeping), at startup, and when update drains
// release. Every guard is re-verified inside the store transaction, so
// duplicate callbacks, human !confirm/!retry/!reset/!stop races and
// cross-node partial recovery all resolve to exactly one outcome.
func (s *Scheduler) ResumeOutcomeUnknownThreads(ctx context.Context) {
	frozen, err := s.store.ListOutcomeUnknownThreads(ctx)
	if err != nil {
		s.logger.Warn("list outcome_unknown threads failed",
			"component", "scheduler", "err", logging.Redact(err.Error()))
	}
	for _, ft := range frozen {
		s.autoResumeUnknownThread(ctx, ft)
	}
	// Wakes persisted by earlier resolves but not yet fired — crash,
	// drain or human-priority survivors. Each re-verifies boundaries
	// before claiming, so stale wakes simply clear.
	wakes, werr := s.store.ListOutcomeWakes(ctx)
	if werr != nil {
		s.logger.Warn("list pending outcome wakes failed",
			"component", "scheduler", "err", logging.Redact(werr.Error()))
		return
	}
	for _, w := range wakes {
		s.fireOutcomeWake(ctx, w.ThreadID)
	}
}

// autoResumeUnknownThread resolves one frozen thread and persists the
// wake intent when every node the unknown work touched is reachable
// again. It never replays DAG subtasks as serial turns: a graph-caused
// freeze wakes the original dispatcher with a recovery brief instead.
// The actual dispatch is delegated to fireOutcomeWake, which re-verifies
// human boundaries so a !stop landing between resolve and wake wins.
func (s *Scheduler) autoResumeUnknownThread(ctx context.Context, ft store.FrozenOutcomeThread) {
	th := ft.Thread

	s.mu.Lock()
	if s.shuttingDown || s.updateDraining || s.writesFrozen {
		s.mu.Unlock()
		return
	}
	tc := s.threads[th.ID]
	if (tc != nil && (tc.cleaning || tc.running)) || ft.OutcomeHead <= 0 ||
		th.ResetSeq >= ft.OutcomeHead || th.CancelSeq >= ft.OutcomeHead {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	// Disconnect attribution gate: only freezes provably caused by a node
	// disconnect auto-resume. 'startup' markers (daemon restart) qualify
	// once every implicated node is back; 'node' markers additionally
	// require the lost connection generation to be superseded by a newer
	// live one. Anything else — an online worker reporting an ambiguous
	// turn, legacy markers — stays manual so a persistently failing
	// runtime can never auto-resume in a loop.
	if ft.Cause != "startup" && ft.Cause != "node" {
		return
	}

	// Attribute the freeze to the exact work that was lost: the marker's
	// cause_kind/cause_ref pin a serial run id or the precise graph ids,
	// so an old graph's lingering unknown tasks can never hijack a new
	// serial freeze (or vice versa). Markers written before precise
	// attribution existed fall back to the frozen_at time window.
	dagTasks, graphs, isDag := s.outcomeFreezeWork(ctx, th.ID, ft.CauseKind, ft.CauseRef, ft.OutcomeFrozenAt)

	// Every node the unknown work touched must be reachable before the
	// guard lifts: the thread's bound node (the wake turn runs there) plus
	// each interrupted task's assigned node. A freeze caused purely by
	// local-runtime failures has no remote node and keeps the manual path.
	bound := node.NormalizeNodeID(th.NodeID)
	if !s.outcomeNodesReady(bound, ft.Cause, ft.CauseNode, ft.LostConn, dagTasks) {
		return
	}

	// A live engine is still draining the freeze — it re-triggers this
	// scan from unregisterDagEngine once the graph is terminal.
	if s.dagEngineFor(th.ID) != nil {
		return
	}

	if isDag {
		// An explicit human pause outranks automatic recovery: the
		// resolve transaction re-verifies this, the early check just
		// avoids the work.
		for _, g := range graphs {
			if g.Status == "paused" {
				return
			}
		}
	}

	ch, err := s.store.GetChannel(ctx, th.ChannelID)
	if err != nil {
		return
	}
	enabledAgents, err := s.store.ListAgents(ctx, true)
	if err != nil {
		return
	}
	routable := s.dispatchableAgents(bound, enabledAgents)

	// Compose the recovery brief, wake target and Discord notice BEFORE
	// the atomic resolve: all three are persisted by
	// AutoResumeUnknownOutcome in the same transaction as the unlock, so
	// a crash between "open" and "wake" can never strand the thread.
	var note, wakeAgentID, notice string
	if isDag {
		wakeAgentID, note = s.buildDagResumeNote(ctx, th, graphs, dagTasks)
		if g := latestInterruptedGraph(graphs); g.ID != "" {
			notice = fmt.Sprintf("🔁 执行节点已恢复连接，已自动解除任务图「%s」的「执行结果未知」保护并唤醒派发者核对进度继续（系统自动恢复，非人工确认）。",
				g.ID)
		} else {
			notice = "🔁 执行节点已恢复连接，已自动解除「执行结果未知」保护并唤醒派发者核对进度继续（系统自动恢复，非人工确认）。"
		}
	} else {
		run := s.outcomeFrozenRun(ctx, th.ID, ft.CauseKind, ft.CauseRef)
		wakeAgentID = run.AgentID
		note = s.buildSerialResumeNote(th)
		target := findAgentByID(wakeAgentID, routable)
		if target.ID == "" {
			target = findAgentByIDOrFirst(ch.DefaultAgentID, routable)
		}
		wakeName := target.Name
		if wakeName == "" {
			wakeName = agentDisplayName(wakeAgentID, enabledAgents)
		}
		notice = fmt.Sprintf("🔁 执行节点 `%s` 已恢复连接，已自动解除「执行结果未知」保护并唤醒 Agent「%s」核对进度继续（系统自动恢复，非人工确认）。",
			bound, wakeName)
	}

	// The identity pins the resolve to THIS scanned freeze: every check
	// above (cause, node availability, freeze work) describes ft as it
	// was listed, so the transaction re-verifies the live marker still
	// matches before lifting the guard — a freeze resolved and re-frozen
	// during the scan→commit gap keeps its own protection.
	if _, err := s.store.AutoResumeUnknownOutcome(ctx, th.ID, ft.FreezeIdentity(), note, wakeAgentID, notice, isDag); err != nil {
		if !errors.Is(err, store.ErrNoUnknownOutcome) && !errors.Is(err, store.ErrNotFound) {
			s.logger.Warn("auto-resume outcome_unknown failed",
				"component", "scheduler", "thread_id", th.ID, "err", logging.Redact(err.Error()))
		}
		return
	}

	// Resolve committed: thread open, note persisted, wake_pending set.
	// fireOutcomeWake re-verifies stop/reset/drain/node state before
	// registering the chain; the wake record itself is only consumed
	// inside runChain's guarded start.
	s.fireOutcomeWake(ctx, th.ID)
}

// outcomeFreezeWork resolves which DAG tasks and graphs a freeze
// actually interrupted. The marker's cause_kind/cause_ref pin the exact
// graph ids when present — an old graph's lingering unknown tasks can
// never be mistaken for a new serial freeze's work (or vice versa).
// Markers predating precise attribution (cause_kind=”) keep the
// frozen_at time-window heuristic. Returns the interrupted
// (status 'outcome_unknown') tasks, the parent graphs (nil when they
// still need loading), and whether the freeze is DAG-attributed.
func (s *Scheduler) outcomeFreezeWork(ctx context.Context, threadID, kind, ref string, frozenAt int64) ([]store.DagTask, map[string]store.TaskGraph, bool) {
	if kind == "run" {
		// Serial freeze: any DAG state on the thread is unrelated
		// history and must not steer attribution.
		return nil, nil, false
	}
	if kind == "graphs" && ref != "" {
		graphs := make(map[string]store.TaskGraph)
		var tasks []store.DagTask
		for _, gid := range strings.Split(ref, ",") {
			gid = strings.TrimSpace(gid)
			if gid == "" {
				continue
			}
			g, gtasks, err := s.store.GetTaskGraphWithTasks(ctx, gid)
			if err != nil {
				continue
			}
			graphs[gid] = g
			for _, t := range gtasks {
				if t.Status == "outcome_unknown" {
					tasks = append(tasks, t)
				}
			}
		}
		if len(graphs) > 0 {
			return tasks, graphs, true
		}
		// Every referenced graph is gone — degrade to the window
		// heuristic rather than dropping the freeze's DAG context.
	}
	// Legacy markers (and the all-graphs-gone edge): frozen_at = 0 means
	// unbounded — every unknown task is a candidate.
	since := int64(0)
	if frozenAt > 0 {
		since = frozenAt - dagUnknownTaskSlackSec
		if since < 0 {
			since = 0
		}
	}
	dagTasks, err := s.store.ListInterruptedDagTasks(ctx, threadID, since)
	if err != nil {
		s.logger.Warn("list interrupted dag tasks failed",
			"component", "scheduler", "thread_id", threadID, "err", logging.Redact(err.Error()))
		return nil, nil, false
	}
	return dagTasks, nil, len(dagTasks) > 0
}

// outcomeFrozenRun resolves the serial run an auto-resume attributes the
// freeze to: the exact run id recorded in the marker when present,
// otherwise the latest non-DAG outcome_unknown run.
func (s *Scheduler) outcomeFrozenRun(ctx context.Context, threadID, kind, ref string) store.Run {
	if kind == "run" && ref != "" {
		if run, err := s.store.GetRun(ctx, ref); err == nil {
			return run
		}
	}
	run, err := s.store.LatestOutcomeUnknownRun(ctx, threadID)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			s.logger.Warn("read latest unknown run failed",
				"component", "scheduler", "thread_id", threadID, "err", logging.Redact(err.Error()))
		}
		return store.Run{}
	}
	return run
}

// outcomeNodesReady re-verifies that every node the frozen work touched
// is reachable: the bound node plus each interrupted task's assigned
// node, and — for 'node'-cause freezes — that the lost connection
// generation has actually been superseded by a newer live one. Shared
// by the resolve scan and the wake fire path so a node dropping between
// the two still vetoes the wake. A freeze touching only the local node
// keeps the manual path (local runtime ambiguity is not a reconnect).
func (s *Scheduler) outcomeNodesReady(bound, cause, causeNode, lostConn string, dagTasks []store.DagTask) bool {
	implicated := map[string]bool{bound: true}
	hasRemote := bound != node.LocalNodeID
	for _, dt := range dagTasks {
		n := node.NormalizeNodeID(dt.AssignedNode)
		implicated[n] = true
		if n != node.LocalNodeID {
			hasRemote = true
		}
	}
	if !hasRemote {
		return false
	}
	for n := range implicated {
		if !s.resumeNodeAvailable(n) {
			return false
		}
	}
	if cause == "node" && !s.outcomeNodeReconnected(causeNode, lostConn) {
		return false
	}
	return true
}

// fireOutcomeWake dispatches one persisted auto-resume wake. Every
// precondition is re-verified here — not trusted from resolve time —
// because human !stop/!reset, graph pauses, node dropouts and update
// drains can all land in the gap. The wake record stays pending until
// runChain's guarded start claims it atomically, so a crash or a human
// boundary anywhere between resolve and turn start can neither lose
// the recovery nor let it override a !stop.
func (s *Scheduler) fireOutcomeWake(ctx context.Context, threadID string) {
	w, err := s.store.GetOutcomeWake(ctx, threadID)
	if err != nil {
		s.logger.Warn("read outcome wake failed",
			"component", "scheduler", "thread_id", threadID, "err", logging.Redact(err.Error()))
		return
	}
	if !w.WakePending {
		return
	}

	s.mu.Lock()
	if s.shuttingDown || s.updateDraining || s.writesFrozen {
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()

	// A !stop/!reset landing after the resolve pushed its boundary past
	// the freeze head, or moved the thread off 'open' — either vetoes
	// the wake permanently.
	if w.Status != "open" || w.ResetSeq >= w.OutcomeHead || w.CancelSeq >= w.OutcomeHead {
		_ = s.store.ClearOutcomeWake(ctx, threadID)
		return
	}
	// An explicit graph pause committed after the resolve likewise wins.
	if _, perr := s.store.PausedTaskGraph(ctx, threadID); perr == nil {
		_ = s.store.ClearOutcomeWake(ctx, threadID)
		return
	}
	// Node availability is re-verified at fire time too: a node that
	// dropped between resolve and now defers the wake — the pending
	// record survives for the next reconnect sweep rather than firing
	// into a dead executor or being silently dropped.
	dagTasks, _, _ := s.outcomeFreezeWork(ctx, threadID, w.CauseKind, w.CauseRef, w.OutcomeFrozenAt)
	if !s.outcomeNodesReady(node.NormalizeNodeID(w.NodeID), w.Cause, w.CauseNode, w.LostConn, dagTasks) {
		return
	}

	// Human instructions queued while the thread was frozen keep
	// priority: drive them through the normal follow-up path first. If
	// that starts a chain, the wake stays pending and refires when the
	// chain ends — the woken turn still sees the recovery note.
	if boundary, berr := s.store.HumanConsumptionBoundary(ctx, threadID); berr == nil {
		s.startPendingHumanFollowup(threadID, boundary)
	}
	s.mu.Lock()
	running := false
	if tc := s.threads[threadID]; tc != nil {
		running = tc.running
	}
	s.mu.Unlock()
	if running {
		return
	}

	th, err := s.store.GetThread(ctx, threadID)
	if err != nil {
		return
	}
	bound := node.NormalizeNodeID(th.NodeID)
	enabledAgents, err := s.store.ListAgents(ctx, true)
	if err != nil {
		return
	}
	routable := s.dispatchableAgents(bound, enabledAgents)
	target := findAgentByID(w.WakeAgentID, routable)
	if target.ID == "" {
		if ch, cerr := s.store.GetChannel(ctx, th.ChannelID); cerr == nil {
			target = findAgentByIDOrFirst(ch.DefaultAgentID, routable)
		}
	}

	// A wake that can never produce a turn is dropped with a standalone
	// explanation naming the REAL reason — never the "已唤醒" notice,
	// which would falsely claim a recovery that did not happen. The
	// record check runs first: a wake without its recovery note can
	// never be claimed regardless of agent availability.
	if w.WakeNoteMsgID <= 0 {
		_ = s.store.ClearOutcomeWake(ctx, threadID)
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, "⚠️ 自动恢复未能继续：持久化的恢复记录不完整（缺少恢复说明消息），已放弃本次自动唤醒。请发送新指令或在 WebUI 处理。")
		}
		return
	}
	if target.ID == "" {
		_ = s.store.ClearOutcomeWake(ctx, threadID)
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("⚠️ 自动恢复未能继续：执行节点 `%s` 上当前没有可调度的 Agent，已放弃本次自动唤醒。请发送新指令或在 WebUI 处理。", bound))
		}
		return
	}

	// Register the chain WITHOUT consuming the wake: wake_pending stays
	// set until runChain's guarded start claims it atomically with fresh
	// boundary checks. !stop landing anywhere in this gap still sees
	// pending work via StopThread's wake check, a crash before the claim
	// simply refires via the next sweep, and the claim itself re-verifies
	// stop/reset/pause so a boundary racing the registration still wins.
	// Wakes never queue pendingChain — the persisted record is the
	// continuation mechanism.
	s.triggerOutcomeWake(threadID, target.ID, w.WakeNoteMsgID)
}

// recordWakePreClaimAbort counts a wake chain that ended without ever
// reaching RunTurn — prep failures before the claim (auth expiry,
// broken session state), a failing claim transaction, or a dispatch
// mark that keeps failing to commit. Any of these would otherwise
// refire the wake on every sweep forever; once the cap is hit the wake
// is dropped and the human gets explicit recovery guidance instead of
// a silent retry loop. The budget is scoped to the wake's note identity:
// a re-resolved wake (new note message) starts fresh, while re-arms and
// rescans of the SAME wake keep accumulating. reason names the actual
// failure domain in the guidance note. It reports whether the cap was
// hit — callers must NOT re-arm an exhausted wake.
func (s *Scheduler) recordWakePreClaimAbort(threadID string, noteID int64, reason string) bool {
	s.mu.Lock()
	tc := s.threads[threadID]
	if tc == nil {
		s.mu.Unlock()
		return false
	}
	if tc.wakeAbortNoteID != noteID {
		tc.wakeAbortNoteID = noteID
		tc.wakePreClaimAborts = 0
	}
	tc.wakePreClaimAborts++
	n := tc.wakePreClaimAborts
	exhausted := n >= outcomeWakeMaxPreClaimAborts
	s.mu.Unlock()
	if !exhausted {
		return false
	}
	s.logger.Warn("outcome wake dropped after repeated pre-dispatch failures",
		"component", "scheduler", "thread_id", threadID, "attempts", n)
	if err := s.store.ClearOutcomeWake(context.Background(), threadID); err != nil {
		s.logger.Warn("clear exhausted outcome wake failed",
			"component", "scheduler", "thread_id", threadID,
			"err", logging.Redact(err.Error()))
	}
	// The guidance must match the thread's real status: !confirm only
	// resolves an outcome_unknown guard, but the auto-resume already
	// lifted it to 'open' — recommending it there would be a dead end.
	// The persisted recovery note plus this message are the recoverable
	// clues a human (or WebUI) needs to pick the work back up.
	hint := "请人工处理：核实远端状态与提交/未提交改动后发送新指令继续，或发送 `!reset` 后重新发起，或在 WebUI 处理。"
	if th, terr := s.store.GetThread(context.Background(), threadID); terr == nil && th.Status == "outcome_unknown" {
		hint = "请人工处理：核实远端状态后发送 `!confirm` 标记已生效并继续，或发送 `!reset` 后重新发起，或在 WebUI 处理。"
	}
	s.noteSystemEvent(context.Background(), threadID, fmt.Sprintf(
		"（系统提示）节点重连自动恢复已连续 %d 次在回合派发前失败（%s）。已停止自动重试；%s", n, reason, hint))
	return true
}

// sendOutcomeWakeNotice announces a committed auto-resume wake. It runs
// only after the wake turn has proven it actually reached the executor —
// the first runtime event or a clean RunTurn return — so the message can
// never claim a recovery whose request never went out (a pre-wire drop
// re-arms the wake and the NEXT attempt notifies instead). It is sent
// best-effort in the background so messenger latency can neither delay
// nor lose the turn.
func (s *Scheduler) sendOutcomeWakeNotice(th store.Thread) {
	w, err := s.store.GetOutcomeWake(context.Background(), th.ID)
	if err != nil || w.WakeNotice == "" {
		return
	}
	noticeTh := th
	go func() {
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(context.Background(), noticeTh, w.WakeNotice)
		}
	}()
}

// outcomeFreezeCause decides whether an outcome_unknown freeze was
// caused by an actual node disconnect, and if so returns the cause node
// and lost connection generation for the freeze marker. Only an
// InFlightDisconnectError in the chain proves it: the hub wrote the
// turn request and the connection dropped before the response — versus
// a worker-side ambiguous outcome (errCodeOutcomeUnknown) arriving as a
// normal response on a live connection, which returns ("", "") and
// keeps the manual path so a persistently failing runtime can never
// auto-resume in a loop. The error carries the dead connection
// generation itself, so attribution stays correct even when the freeze
// lands before the offline callback or after a fast reconnect; an empty
// ConnID degrades to the wildcard (any live connection qualifies).
// fallbackNode covers errors that lost their node identity.
func (s *Scheduler) outcomeFreezeCause(err error, fallbackNode string) (string, string) {
	var inFlight *node.InFlightDisconnectError
	if err == nil || !errors.As(err, &inFlight) {
		return "", ""
	}
	id := node.NormalizeNodeID(inFlight.NodeID)
	if id == node.LocalNodeID || id == "" {
		id = node.NormalizeNodeID(fallbackNode)
	}
	if id == "" || id == node.LocalNodeID {
		return "", ""
	}
	return id, inFlight.ConnID
}

// outcomeNodeReconnected reports whether the node named by a 'node'-cause
// freeze marker is back on a strictly newer connection generation than
// the one that was lost. lostConn == "" means the freeze saw the node
// already down with the dead generation unrecorded — any live
// connection is then proof of reconnect.
func (s *Scheduler) outcomeNodeReconnected(nodeID, lostConn string) bool {
	id := node.NormalizeNodeID(nodeID)
	if id == node.LocalNodeID {
		return true
	}
	nm := s.getNodeMgr()
	if nm == nil {
		return true
	}
	exec, err := nm.Get(id)
	if err != nil {
		return false
	}
	if lostConn == "" {
		return true
	}
	return connGeneration(exec.Info().ConnID) > connGeneration(lostConn)
}

// connGeneration extracts the monotonic sequence from a hub-assigned
// connection id ("conn-N"). Unparseable ids yield 0: a live "conn-N"
// always supersedes them, while an unparseable live id conservatively
// fails the strictly-newer check.
func connGeneration(connID string) int64 {
	if !strings.HasPrefix(connID, "conn-") {
		return 0
	}
	n, err := strconv.ParseInt(connID[len("conn-"):], 10, 64)
	if err != nil {
		return 0
	}
	return n
}

// loadInterruptedGraphs fetches the parent graphs of interrupted DAG
// tasks, keyed by graph id.
func (s *Scheduler) loadInterruptedGraphs(ctx context.Context, threadID string, dagTasks []store.DagTask) map[string]store.TaskGraph {
	out := make(map[string]store.TaskGraph)
	for _, dt := range dagTasks {
		if _, ok := out[dt.GraphID]; ok {
			continue
		}
		if g, err := s.store.GetTaskGraph(ctx, dt.GraphID); err == nil {
			out[dt.GraphID] = g
		}
	}
	return out
}

// latestInterruptedGraph returns the newest graph among the interrupted
// set — the freeze's primary graph whose coordinator should be woken.
func latestInterruptedGraph(graphs map[string]store.TaskGraph) store.TaskGraph {
	var best store.TaskGraph
	for _, g := range graphs {
		if g.CreatedAt >= best.CreatedAt {
			best = g
		}
	}
	return best
}

// agentDisplayName resolves an agent id to its display name for notices.
func agentDisplayName(agentID string, agents []store.Agent) string {
	if a := findAgentByID(agentID, agents); a.ID != "" {
		return a.Name
	}
	return agentID
}

// buildSerialResumeNote is the persisted recovery brief for a serial
// turn interrupted by a node disconnect.
func (s *Scheduler) buildSerialResumeNote(th store.Thread) string {
	return fmt.Sprintf("（系统提示）执行节点 `%s` 已恢复连接。系统检测到上一回合因该节点断线而「执行结果未知」，已自动解除保护并恢复调度（系统自动处理，非人类确认，不代表远端任务已成功）。\n请先核对实际进度：检查 git 提交记录与未提交改动、已推送分支及其他外部副作用（消息、评论、已创建资源等），从未完成处继续；不要重复执行可能已生效的操作，也不要把未知结果当作成功。",
		node.NormalizeNodeID(th.NodeID))
}

// buildDagResumeNote composes the recovery brief handed to the original
// dispatcher: graph identity and status, per-task outcomes with node and
// artifact clues, workspace hints, and explicit verify-first rules. It
// returns the coordinator agent id to wake (empty when the newest graph
// has none — callers fall back to the channel default).
func (s *Scheduler) buildDagResumeNote(ctx context.Context, th store.Thread, graphs map[string]store.TaskGraph, interrupted []store.DagTask) (string, string) {
	g := latestInterruptedGraph(graphs)
	coordID := strings.TrimSpace(g.CoordinatorAgentID)

	var b strings.Builder
	if g.ID != "" {
		fmt.Fprintf(&b, "（系统提示）执行节点已恢复连接。系统检测到任务图 `%s` 因节点断线产生「执行结果未知」的子任务，已自动解除保护并唤醒你继续（系统自动处理，非人类确认，不代表远端任务已成功）。\n", g.ID)
	} else {
		b.WriteString("（系统提示）执行节点已恢复连接。系统检测到任务图因节点断线产生「执行结果未知」的子任务，已自动解除保护并唤醒你继续（系统自动处理，非人类确认，不代表远端任务已成功）。\n")
	}
	if g.Status != "" {
		fmt.Fprintf(&b, "图状态：`%s`。", g.Status)
	}
	fmt.Fprintf(&b, "工作区：`%s`（分支 `%s`，基线 `%s`）。\n", th.WorkspacePath, th.BranchName, th.BaseRef)

	// Per-graph task digest: every task of each interrupted graph with
	// its status, node and artifact clues — the planner needs the full
	// picture to decide what really finished.
	for _, gid := range sortedGraphIDs(graphs, interrupted) {
		gg := graphs[gid]
		tasks, err := s.store.ListDagTasks(ctx, gid)
		if err != nil {
			continue
		}
		counts := map[string]int{}
		for _, t := range tasks {
			counts[t.Status]++
		}
		fmt.Fprintf(&b, "\n任务图 `%s`（状态 `%s`，共 %d 个任务：", gid, gg.Status, len(tasks))
		keys := make([]string, 0, len(counts))
		for k := range counts {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for i, k := range keys {
			if i > 0 {
				b.WriteString("、")
			}
			fmt.Fprintf(&b, "%s %d", k, counts[k])
		}
		b.WriteString("）：\n")
		for _, t := range tasks {
			fmt.Fprintf(&b, "- `%s` [%s/%s] 状态=`%s`", t.ID, t.AgentName, t.Access, t.Status)
			if n := node.NormalizeNodeID(t.AssignedNode); n != node.LocalNodeID || t.AssignedNode != "" {
				fmt.Fprintf(&b, " 节点=`%s`", t.AssignedNode)
			}
			if wp := strings.TrimSpace(t.WorkspacePath); wp != "" {
				fmt.Fprintf(&b, " 工作区=`%s`", wp)
			}
			if goal := boundRunes(strings.TrimSpace(t.Goal), 120); goal != "" {
				fmt.Fprintf(&b, " 目标：%s", goal)
			}
			if t.TaskBranch != "" || t.ResultSHA != "" {
				sha := t.ResultSHA
				if len(sha) > 12 {
					sha = sha[:12]
				}
				fmt.Fprintf(&b, " 分支=`%s` 提交=`%s`", t.TaskBranch, sha)
			}
			if t.Status == "outcome_unknown" && strings.TrimSpace(t.Error) != "" {
				fmt.Fprintf(&b, " 错误：%s", boundRunes(strings.TrimSpace(t.Error), 120))
			}
			b.WriteString("\n")
		}
	}

	b.WriteString(`
请先核对实际进度再决定如何继续：在执行节点上检查 git 提交记录、未提交改动、各任务分支与 result_sha、以及可能的外部副作用，确认哪些任务真实完成、哪些实际中断；然后基于真实进度继续推进或重新派发剩余任务。
禁止：把 outcome_unknown 任务当作成功、把 DAG 子任务当普通串行回合重放、无条件重复执行原始派发指令。`)
	return coordID, boundRunes(b.String(), 8000)
}

// sortedGraphIDs orders graph ids for the recovery note: the newest
// (primary) graph first, then the rest deterministically.
func sortedGraphIDs(graphs map[string]store.TaskGraph, interrupted []store.DagTask) []string {
	seen := make(map[string]bool)
	var order []string
	for _, dt := range interrupted {
		if !seen[dt.GraphID] {
			seen[dt.GraphID] = true
			order = append(order, dt.GraphID)
		}
	}
	for gid := range graphs {
		if !seen[gid] {
			seen[gid] = true
			order = append(order, gid)
		}
	}
	sort.SliceStable(order, func(i, j int) bool {
		return graphs[order[i]].CreatedAt > graphs[order[j]].CreatedAt
	})
	return order
}

// notifyThreadNodeOffline posts a one-time notice when a serial turn
// starts waiting for its bound node to reconnect — the queue waitReason
// is only visible in the WebUI, so Discord-side users need the same
// signal they got when the turn used to fail fast.
func (s *Scheduler) notifyThreadNodeOffline(ctx context.Context, threadID, nodeID string) {
	th, err := s.store.GetThread(ctx, threadID)
	if err != nil {
		return
	}
	if m := s.getMessenger(); m != nil {
		_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("⚠️ 执行节点 `%s` 当前离线，任务将保持排队并在节点重连后自动继续（发送 `!stop` 可取消等待）。", nodeID))
	}
}

// notifyOutcomeUnknownThreads reminds humans that threads frozen by this
// node's disconnect still need manual verification now that it is back —
// the original freeze notices were posted while nobody was watching, so
// without this the pending !confirm/!retry decision is easily missed.
func (s *Scheduler) notifyOutcomeUnknownThreads(ctx context.Context, nodeID string) {
	threads, err := s.store.ListOutcomeUnknownThreadsForNode(ctx, node.NormalizeNodeID(nodeID))
	if err != nil {
		s.logger.Warn("list outcome_unknown threads for node failed",
			"component", "scheduler", "node_id", nodeID, "err", logging.Redact(err.Error()))
		return
	}
	if len(threads) == 0 {
		return
	}
	m := s.getMessenger()
	if m == nil {
		return
	}
	for _, th := range threads {
		_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("🔁 执行节点 `%s` 已恢复连接。该会话仍处于「执行结果未知（`outcome_unknown`）」状态：请核实远端是否已产生副作用后发送 `!confirm`（标记已生效并继续）或 `!retry`（重试本轮），也可在 WebUI 处理。", nodeID))
	}
}

// ResumePendingChains fires chain continuations deferred while update
// draining was engaged (e.g. a DAG aggregation trigger queued inside the
// switch window). Only idle threads fire; running threads keep their
// queue for the normal runChain defer path.
func (s *Scheduler) ResumePendingChains() {
	type pending struct {
		threadID string
		agentID  string
		msgID    int64
	}
	s.mu.Lock()
	var out []pending
	for tid, tc := range s.threads {
		if tc.pendingChain != nil && !tc.running {
			out = append(out, pending{tid, tc.pendingChain.agentID, tc.pendingChain.msgID})
			tc.pendingChain = nil
		}
	}
	s.mu.Unlock()
	for _, p := range out {
		s.triggerChainForMessage(p.threadID, p.agentID, p.msgID)
	}
}

// HandleHumanMessage processes an incoming human message (command or task/interruption) inside a thread.
func (s *Scheduler) HandleHumanMessage(ctx context.Context, threadID, content, discordMsgID string) error {
	trimmed := strings.TrimSpace(content)
	if strings.HasPrefix(trimmed, "!") {
		return s.handleCommand(ctx, threadID, trimmed)
	}

	th, err := s.store.GetThread(ctx, threadID)
	if err != nil {
		return err
	}
	ch, err := s.store.GetChannel(ctx, th.ChannelID)
	if err != nil {
		return err
	}

	msg, inserted, err := s.store.InsertMessage(ctx, store.Message{
		ThreadID:     threadID,
		AuthorType:   "human",
		AuthorID:     "human",
		Kind:         "speech",
		Content:      content,
		DiscordMsgID: discordMsgID,
	})
	if err != nil {
		return err
	}
	if !inserted {
		return nil
	}

	// Update drain: the message is already persisted (and deduplicated on
	// discord_msg_id), so admitting nothing new loses nothing — the post-
	// restart recovery scan re-drives it. Control commands still work.
	if s.UpdateDraining() || s.WritesFrozen() {
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, "系统正在升级，您的消息已记录，将在升级完成后自动处理。")
		}
		return nil
	}

	if strings.TrimSpace(th.NodeID) == "" {
		_ = s.store.UpdateThreadStatus(ctx, threadID, "paused")
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, "⚠️ 该存量 Thread 的执行节点归属不明，已暂停执行，请在 WebUI 为其绑定执行节点后继续。")
		}
		return nil
	}
	if th.Status == "outcome_unknown" {
		if m := s.getMessenger(); m != nil {
			// Only disconnect-attributed freezes auto-resume on
			// reconnect — the hint must not promise it for freezes that
			// can never auto-resume (online runtime ambiguity, legacy
			// markers).
			autoResume := false
			if cause, cerr := s.store.OutcomeFreezeCause(ctx, threadID); cerr == nil {
				autoResume = cause == "node" || cause == "startup"
			}
			// DAG freezes cannot use !retry (subtask replay is
			// impossible) — point at the paths that actually work.
			isDag := false
			if n, derr := s.store.CountOutcomeUnknownDagTasks(ctx, threadID); derr == nil && n > 0 {
				isDag = true
			}
			hint := "⚠️ 上一回合处于「执行结果未知（`outcome_unknown`）」状态，已记录您的消息并暂停自动调度；"
			if autoResume {
				hint += "执行节点恢复连接后将自动解除保护并继续，"
			}
			if isDag {
				hint += "您也可发送 `!confirm`（标记已生效并继续）或 `!reset` 后重新派发，或在 WebUI 处理。"
			} else {
				hint += "您也可发送 `!retry`（重试本轮）或 `!confirm`（标记已生效并继续），或在 WebUI 处理。"
			}
			_ = m.SendSystemMessage(ctx, th, hint)
		}
		return nil
	}

	enabledAgents, err := s.store.ListAgents(ctx, true)
	if err != nil {
		return err
	}
	routableAgents := s.dispatchableAgents(th.NodeID, enabledAgents)
	explicitAgent := s.explicitTargetAgent(ctx, content, enabledAgents)
	var targetAgent store.Agent
	if explicitAgent.ID != "" {
		if findAgentByID(explicitAgent.ID, routableAgents).ID == "" {
			if m := s.getMessenger(); m != nil {
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("Agent「%s」不在当前执行节点 `%s` 的可用 Runtime 列表中，无法参与本 Thread。", explicitAgent.Name, node.NormalizeNodeID(th.NodeID)))
			}
			return nil
		}
		targetAgent = explicitAgent
	} else {
		targetAgent = findAgentByIDOrFirst(ch.DefaultAgentID, routableAgents)
	}
	if targetAgent.ID == "" {
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("当前执行节点 `%s` 没有可参与本 Thread 的已启用 Agent，请检查频道默认 Agent 与节点 Runtime 配置。", node.NormalizeNodeID(th.NodeID)))
		}
		return fmt.Errorf("no enabled agent available for channel %s on node %s", ch.ID, node.NormalizeNodeID(th.NodeID))
	}

	// A live DAG engine owns the thread's workspace: queue the human
	// message instead of starting a competing serial chain. The message is
	// already persisted and will reach the coordinator via the session
	// cursor when the graph aggregates; !stop/!reset still work because
	// commands bypass this path.
	if e := s.dagEngineFor(threadID); e != nil {
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, "任务图正在执行中，您的消息已记录，将在任务图汇聚后优先处理；如需立即中断请发 `!stop`。")
		}
		return nil
	}

	if s.preAdmitHook != nil {
		s.preAdmitHook()
	}
	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		return nil
	}
	// Re-check under the admission lock: draining may have engaged while
	// routing/preemption prep ran above. The message is already persisted
	// and deduplicated, so deferring admission loses nothing — the
	// post-restart recovery scan re-drives it.
	if s.updateDraining || s.writesFrozen {
		s.mu.Unlock()
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, "系统正在升级，您的消息已记录，将在升级完成后自动处理。")
		}
		return nil
	}
	tc := s.getOrCreateThreadLocked(threadID)
	if tc.cleaning {
		tc.humanPending = true
		s.mu.Unlock()
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, "已收到，工作区正在执行依赖清理，完成后自动处理。")
		}
		return nil
	}
	if tc.running {
		tc.humanPending = true
		s.mu.Unlock()
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, "已收到，本回合结束后优先处理；如需立刻打断请发 `!stop`")
		}
		return nil
	}
	// Idle thread: mark running immediately under lock to prevent races.
	budget := s.effectiveTurnBudget(ctx, th, ch)
	if th.Status == "waiting_human" || th.Status == "done" || th.Status == "stopped" || th.Status == "paused" || (budget > 0 && th.TurnsUsed >= budget) {
		_ = s.store.ResetThreadTurns(ctx, threadID)
	}

	runCtx, cancel := context.WithCancel(context.Background())
	tc.running = true
	tc.cancel = cancel
	tc.doneCh = make(chan struct{})
	tc.consecutiveAgentID = ""
	tc.consecutiveCount = 0
	tc.dispatchRetryAgent = ""
	tc.dispatchRetryCount = 0
	tc.lastPromptMsgID = msg.ID
	tc.contextRetryPending = false
	tc.contextRetryReason = ""
	tc.contextRetryAgent = ""
	s.mu.Unlock()

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.runChain(runCtx, threadID, targetAgent.ID, msg.ID)
	}()
	return nil
}

func (s *Scheduler) handleCommand(ctx context.Context, threadID, cmdLine string) error {
	fields := strings.Fields(cmdLine)
	if len(fields) == 0 {
		return nil
	}
	cmd := strings.ToLower(fields[0])
	th, err := s.store.GetThread(ctx, threadID)
	if err != nil {
		return err
	}

	switch cmd {
	case "!stop":
		stopped := s.StopThread(ctx, threadID)
		if m := s.getMessenger(); m != nil {
			if stopped {
				_ = m.SendSystemMessage(ctx, th, "已触发 `!stop`，正在终止当前回合、后台验证任务及任务图（含已暂停任务图）。")
			} else {
				_ = m.SendSystemMessage(ctx, th, "当前没有运行中、排队中或已暂停的任务。")
			}
		}
	case "!pause":
		res, err := s.PauseTaskGraph(ctx, threadID, "用户执行 !pause")
		if m := s.getMessenger(); m != nil {
			switch {
			case errors.Is(err, ErrNoActiveTaskGraph):
				_ = m.SendSystemMessage(ctx, th, "当前没有运行中的任务图可暂停。")
			case errors.Is(err, ErrTaskGraphAlreadyPaused):
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("当前任务图 `%s` 已处于暂停状态，无需重复暂停；可发送 `!resume` 恢复或 `!stop` 强制清除。", res.GraphID))
			case errors.Is(err, ErrTaskGraphConflict):
				_ = m.SendSystemMessage(ctx, th, "任务图状态刚刚发生变化，未能暂停，请发送 `!status` 查看最新状态。")
			case err != nil:
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("暂停任务图失败：%v", err))
			case res.ThreadOutcomeUnknown || res.OutcomeUnknown > 0:
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("⚠️ 任务图 `%s` 已暂停（已完成 %d，待继续 %d，含断点 %d），但有 %d 个任务中断后结果未知（`outcome_unknown`）。请先核实远端状态并发送 `!confirm` 后再 `!resume`。",
					res.GraphID, res.Succeeded, res.Pending, res.Checkpointed, res.OutcomeUnknown))
			default:
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("⏸️ 任务图 `%s` 已暂停并保存进度（已完成 %d，待继续 %d，含断点 %d）。发送 `!resume` 继续执行，或 `!stop` 强制清除；暂停期间默认拒绝新建或追加任务图。",
					res.GraphID, res.Succeeded, res.Pending, res.Checkpointed))
			}
		}
		if err == nil {
			s.noteSystemEvent(ctx, threadID, fmt.Sprintf("（系统提示）人类执行了 !pause：任务图 `%s` 已暂停（已完成 %d，待继续 %d，含断点 %d）。请勿继续推进该任务图；恢复需等待 `!resume` 或新的人工指令。",
				res.GraphID, res.Succeeded, res.Pending, res.Checkpointed))
		}
	case "!resume":
		res, err := s.ResumeTaskGraph(ctx, threadID)
		if m := s.getMessenger(); m != nil {
			switch {
			case errors.Is(err, ErrNoPausedTaskGraph):
				_ = m.SendSystemMessage(ctx, th, "当前没有已暂停的任务图可恢复。")
			case errors.Is(err, ErrTaskGraphAlreadyRunning):
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("当前任务图 `%s` 正在运行中，无需恢复。", res.GraphID))
			case errors.Is(err, ErrTaskGraphConflict):
				_ = m.SendSystemMessage(ctx, th, "任务图状态刚刚发生变化，未能恢复，请发送 `!status` 查看最新状态。")
			case err != nil:
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("恢复任务图失败：%v", err))
			case res.OutcomeUnknown > 0:
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("▶️ 任务图 `%s` 已恢复调度（保留已完成 %d，待执行 %d，含断点 %d）；%d 个 `outcome_unknown` 任务不会被自动重跑，仅调度可安全继续的任务。",
					res.GraphID, res.Succeeded, res.Pending, res.Checkpointed, res.OutcomeUnknown))
			default:
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("▶️ 任务图 `%s` 已恢复调度（保留已完成 %d，待执行 %d，含断点 %d）。",
					res.GraphID, res.Succeeded, res.Pending, res.Checkpointed))
			}
		}
		if err == nil {
			s.noteSystemEvent(ctx, threadID, fmt.Sprintf("（系统提示）人类执行了 !resume：任务图 `%s` 已恢复调度（保留已完成 %d，待执行 %d）。请基于最新人工指令继续推进。",
				res.GraphID, res.Succeeded, res.Pending))
		}
	case "!status":
		ch, _ := s.store.GetChannel(ctx, th.ChannelID)
		budget := s.effectiveTurnBudget(ctx, th, ch)
		snap := s.QueueStatus(ctx)
		s.mu.Lock()
		bypassOn := false
		if tc := s.threads[threadID]; tc != nil {
			bypassOn = tc.bypassApproval
		}
		s.mu.Unlock()
		bypassTag := ""
		if bypassOn {
			bypassTag = " | Bypass: `开启`"
		}
		nodeLabel := strings.TrimSpace(th.NodeID)
		if nodeLabel == "" {
			nodeLabel = "未绑定/未知"
		}
		var info string
		for _, ti := range snap.Threads {
			if ti.ThreadID == threadID {
				state := "运行中"
				if ti.WaitingApproval {
					state = "等待人类审批"
				} else if ti.WaitReason != "" {
					state = "排队中（" + ti.WaitReason + "）"
				}
				info = fmt.Sprintf("状态: `%s` | 节点: `%s` | 轮次: `%d/%d` | 当前 Agent: `%s` | 调度: `%s` | 全局槽位: `%d/%d`%s",
					th.Status, nodeLabel, th.TurnsUsed, budget, ti.ActiveAgent, state, snap.ActiveSlots, snap.MaxConcurrent, bypassTag)
				break
			}
		}
		if info == "" {
			info = fmt.Sprintf("状态: `%s` | 节点: `%s` | 轮次: `%d/%d` | 当前空闲 | 全局槽位: `%d/%d`%s",
				th.Status, nodeLabel, th.TurnsUsed, budget, snap.ActiveSlots, snap.MaxConcurrent, bypassTag)
		}
		if pg, perr := s.store.PausedTaskGraph(ctx, threadID); perr == nil {
			info += fmt.Sprintf(" | 已暂停任务图: `%s`（发送 `!resume` 恢复或 `!stop` 清除）", pg.ID)
		}
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, info)
		}
	case "!retry":
		err := s.RetryUnknownThread(ctx, threadID)
		if m := s.getMessenger(); m != nil {
			switch {
			case errors.Is(err, store.ErrNoUnknownOutcome):
				_ = m.SendSystemMessage(ctx, th, "当前 Thread 不处于「执行结果未知（`outcome_unknown`）」状态，无需重试。")
			case err != nil:
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("重试失败：%v", err))
			default:
				_ = m.SendSystemMessage(ctx, th, "已确认重新执行上一次中断回合。")
			}
		}
		if err == nil {
			s.noteSystemEvent(ctx, threadID, "（系统提示）人类执行了 !retry：已确认重试上一次「执行结果未知」的中断回合。请基于本次重跑的结果继续；若远端实际已生效请勿重复执行其副作用。")
		}
	case "!confirm":
		err := s.ResolveUnknownThread(ctx, threadID)
		if m := s.getMessenger(); m != nil {
			switch {
			case errors.Is(err, store.ErrNoUnknownOutcome):
				_ = m.SendSystemMessage(ctx, th, "当前 Thread 不处于「执行结果未知（`outcome_unknown`）」状态。")
			case err != nil:
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("确认失败：%v", err))
			default:
				_ = m.SendSystemMessage(ctx, th, "已将未知回合标记为已确认生效，可继续发送新指令。")
			}
		}
	case "!bypass":
		arg := ""
		if len(fields) > 1 {
			arg = strings.ToLower(strings.TrimSpace(fields[1]))
		}
		s.mu.Lock()
		tc, ok := s.threads[threadID]
		if !ok {
			tc = &threadCtrl{}
			s.threads[threadID] = tc
		}
		switch arg {
		case "on", "1", "true", "enable":
			tc.bypassApproval = true
		case "off", "0", "false", "disable":
			tc.bypassApproval = false
		case "":
			tc.bypassApproval = !tc.bypassApproval
		default:
			s.mu.Unlock()
			if m := s.getMessenger(); m != nil {
				_ = m.SendSystemMessage(ctx, th, "用法：`!bypass`（切换）、`!bypass on`（开启免审批全放行）、`!bypass off`（恢复审批）")
			}
			return nil
		}
		enabled := tc.bypassApproval
		// bump under the same lock as the flag so the (value, seq) pair
		// stays atomic for BypassState samplers and bypass_sync frames.
		tc.bypassSeq++
		seq := tc.bypassSeq
		s.mu.Unlock()
		// Push the new state to remote workers so in-flight turns observe
		// it on their next permission check instead of keeping the
		// run_turn snapshot. The seq lets workers drop stale frames when
		// concurrent toggles' broadcasts overtake each other. Best-effort:
		// offline nodes re-seed from the next run_turn request.
		if nm := s.getNodeMgr(); nm != nil {
			nm.SyncThreadBypass(threadID, enabled, seq)
		}
		if m := s.getMessenger(); m != nil {
			if enabled {
				_ = m.SendSystemMessage(ctx, th, "⚡ 已开启当前子区 **Bypass 免审批模式**：可写角色的工具与命令将直接放行（`plan` 只读角色仍禁止修改文件）。发送 `!bypass off` 可恢复审批。")
			} else {
				_ = m.SendSystemMessage(ctx, th, "🛡️ 已关闭当前子区 **Bypass 免审批模式**，高风险操作将恢复人类审批。")
			}
		}
		state := "关闭"
		if enabled {
			state = "开启"
		}
		s.noteSystemEvent(ctx, threadID, fmt.Sprintf("（系统提示）人类执行了 !bypass：免审批模式已%s。请按最新审批策略行事。", state))
	case "!reset":
		if err := s.ResetThread(ctx, threadID); err != nil {
			return err
		}
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, "上下文已重置（`reset_seq` 已推进，Session 已清空），后续仅看到重置后的新消息。")
			if cur, err := s.store.GetThread(ctx, threadID); err == nil && cur.Status == "outcome_unknown" {
				hint := "ℹ️ 该 Thread 处于「执行结果未知（`outcome_unknown`）」状态，重置不会解除该保护；请继续发送 `!retry`（重试本轮）或 `!confirm`（标记已生效并继续）。"
				if n, derr := s.store.CountOutcomeUnknownDagTasks(ctx, threadID); derr == nil && n > 0 {
					hint = "ℹ️ 该 Thread 的未知结果来自任务图子任务，重置不会解除保护；`!retry` 不支持将其作为普通回合重放——请核实远端状态后发送 `!confirm` 标记已处理，再重新派发任务图。"
				}
				_ = m.SendSystemMessage(ctx, th, hint)
			}
		}
	case "!remember":
		note := strings.TrimSpace(strings.TrimPrefix(cmdLine, fields[0]))
		wsMgr := s.getWSMgr()
		if note == "" || wsMgr == nil {
			if m := s.getMessenger(); m != nil {
				_ = m.SendSystemMessage(ctx, th, "用法：`!remember <要沉淀到本频道长期记忆的规则/经验>`")
			}
			return nil
		}
		if err := wsMgr.AppendChannelMemory(th.ChannelID, note, workspace.DefaultMemoryMax); err != nil {
			return err
		}
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("已写入频道长期记忆（`MEMORY.md`）：`%s`，新回合将自动生效。", note))
		}
	default:
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, "可用命令：`!stop`（停止当前回合或清除暂停中的任务图）、`!pause`（硬暂停运行中的任务图并保存断点）、`!resume`（恢复已暂停的任务图）、`!status`（查看状态、节点与排队原因）、`!bypass`（切换免审批全放行）、`!reset`（清空当前会话上下文）、`!retry`（确认重试断线未知回合）、`!confirm`（确认未知回合已生效并解锁）、`!remember <内容>`（沉淀项目长期记忆）。")
		}
	}
	return nil
}

// errDagRetryUnsupported rejects !retry when the thread's unknown
// outcome involves DAG graph work: a task's goal, dependencies and
// isolated worktree cannot be reconstructed as a serial turn, its agent
// may only exist on a foreign node, and resolving in bulk would flip
// unverified graph runs. The human path is !confirm after verifying
// remote state, then re-dispatch — or !reset.
var errDagRetryUnsupported = errors.New("未知回合来自任务图子任务，无法按普通串行回合重试（原任务目标、依赖与隔离工作区无法完整还原，执行 Agent 可能只在外节点可用）。请核实远端状态后发送 `!confirm` 标记已处理，再重新派发任务图；或发送 `!reset`。Thread 保持 outcome_unknown 保护中。")

// Outcome-wake claim sentinels returned by runRuntimeWithProgress when a
// wake chain reaches the dispatch point but must not run: the persisted
// wake was refused by a human boundary, or a !stop evaluation is in
// flight. Both leave the chain to stop quietly — the wake record itself
// is either already cleared by the boundary or still pending for the
// post-stop rescan.
var (
	errOutcomeWakeRefused  = errors.New("outcome wake refused by thread boundary")
	errOutcomeWakeDeferred = errors.New("outcome wake deferred by in-progress stop")
	// errDispatchVetoed marks a turn vetoed AFTER its run row was
	// recorded but BEFORE rt.RunTurn — a cancel/stop that landed inside
	// the prep window (re-checked after preRunTurnHook), or a claimed
	// wake whose dispatch mark could not be committed. The request never
	// reached the executor, so the run finalizes as cancelled/
	// interrupted and a still-owned wake claim is re-armed by the caller.
	errDispatchVetoed = errors.New("turn dispatch vetoed before RunTurn")
	// errWakeDispatchMark marks the subset of dispatch vetoes caused by
	// the wake_dispatch_at write itself failing — a local persistence
	// fault, not a node or human boundary. It is bounded by the same
	// per-wake abort budget as pre-claim failures: an unbounded
	// claim→mark-fail→re-arm loop would otherwise spin forever while
	// the wake record stays pending.
	errWakeDispatchMark = errors.New("outcome wake dispatch mark failed")
)

// outcomeWakeMaxPreClaimAborts bounds how many consecutive wake chains
// may end before ever reaching the claim/dispatch point. Persistent
// prep failures on an online node (e.g. auth expiry, broken session
// state) would otherwise refire the wake forever; at the cap the wake
// is dropped and the human gets explicit recovery guidance instead.
const outcomeWakeMaxPreClaimAborts = 3

// RetryUnknownThread confirms re-running the last 'outcome_unknown' turn for a thread.
// All preconditions (bound node online, agent runtime available, agent enabled) are
// validated BEFORE the outcome_unknown guard is lifted, so a failed precondition
// keeps the thread protected and the retry can be attempted again later.
func (s *Scheduler) RetryUnknownThread(ctx context.Context, threadID string) error {
	th, err := s.store.GetThread(ctx, threadID)
	if err != nil {
		return err
	}
	if strings.TrimSpace(th.NodeID) == "" {
		return errors.New("thread execution node is unknown; bind a node before retrying")
	}
	ch, err := s.store.GetChannel(ctx, th.ChannelID)
	if err != nil {
		return err
	}
	enabledAgents, err := s.store.ListAgents(ctx, true)
	if err != nil {
		return err
	}

	// Peek the unknown run without mutating state so agent/runtime preconditions
	// can be checked while the thread is still guarded.
	peek, err := s.store.LatestUnknownOutcomeRun(ctx, threadID)
	switch {
	case errors.Is(err, store.ErrNoUnknownOutcome):
		// A thread frozen by DAG node loss can have NO unknown run row —
		// the task froze before executeTask created its run record. There
		// is no serial instruction to re-drive; the actionable path is
		// !confirm after verifying remote state (or !reset + re-dispatch).
		// The attribution query MUST succeed: when it fails we cannot
		// rule out DAG work, so keep the guard and report the error
		// rather than risk an unverifiable serial replay.
		n, derr := s.store.CountOutcomeUnknownDagTasks(ctx, threadID)
		if derr != nil {
			return fmt.Errorf("无法确认任务图归属，保持保护: %w", derr)
		}
		if n > 0 {
			return errDagRetryUnsupported
		}
		return err
	case err != nil:
		return err
	}
	// DAG-sourced unknown runs cannot be retried as serial turns: the
	// original task goal, dependencies and isolated worktree are not
	// reconstructable here, and the agent may only exist on a foreign
	// node (the fallback below would silently substitute the channel
	// default). ResolveUnknownOutcome would also batch-flip every
	// unknown run on the thread — including graph work a human has not
	// verified. Keep the guard and point at !confirm + re-dispatch.
	// Like the run-less branch, an attribution query failure must fail
	// closed: ResolveUnknownOutcome and RunTurn are never reached.
	if dag, derr := s.store.ThreadHasUnknownDagRuns(ctx, threadID); derr != nil {
		return fmt.Errorf("无法确认任务图归属，保持保护: %w", derr)
	} else if dag {
		return errDagRetryUnsupported
	}
	routableAgents := s.dispatchableAgents(th.NodeID, enabledAgents)
	target := findAgentByID(peek.AgentID, routableAgents)
	if target.ID == "" {
		target = findAgentByIDOrFirst(ch.DefaultAgentID, routableAgents)
	}
	if target.ID == "" {
		return fmt.Errorf("no enabled agent available for channel %s", ch.ID)
	}

	// The bound node must be online and host the agent's runtime; otherwise the
	// retry would immediately fail and strand the thread without its guard.
	if nm := s.getNodeMgr(); nm != nil {
		exec, nErr := nm.Get(th.NodeID)
		if nErr != nil {
			return fmt.Errorf("执行节点 %s 当前离线，无法重试未知回合（Thread 保持 outcome_unknown）: %w", th.NodeID, nErr)
		}
		if _, ok := exec.Runtime(target.Runtime); !ok {
			return fmt.Errorf("执行节点 %s 未配置 Runtime %q，无法重试未知回合（Thread 保持 outcome_unknown）", th.NodeID, target.Runtime)
		}
	} else if _, ok := s.runtimes[target.Runtime]; !ok {
		return fmt.Errorf("runtime %q is not configured, cannot retry", target.Runtime)
	}

	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		return errors.New("scheduler is shutting down")
	}
	if s.updateDraining || s.writesFrozen {
		s.mu.Unlock()
		return errors.New("system is updating; retry after the update completes")
	}
	tc := s.getOrCreateThreadLocked(threadID)
	if tc.cleaning {
		s.mu.Unlock()
		return errors.New("storage cleanup in progress; retry shortly")
	}
	if tc.running {
		s.mu.Unlock()
		return errors.New("thread is currently running")
	}
	runCtx, cancel := context.WithCancel(context.Background())
	tc.running = true
	tc.cancel = cancel
	tc.doneCh = make(chan struct{})
	tc.consecutiveAgentID = ""
	tc.consecutiveCount = 0
	tc.dispatchRetryAgent = ""
	tc.dispatchRetryCount = 0
	tc.lastPromptMsgID = 0
	tc.pendingChain = nil
	s.mu.Unlock()

	clearRunning := func() {
		cancel()
		s.mu.Lock()
		if tc := s.threads[threadID]; tc != nil {
			tc.running = false
			tc.cancel = nil
			if tc.doneCh != nil {
				close(tc.doneCh)
				tc.doneCh = nil
			}
		}
		s.mu.Unlock()
	}

	run, err := s.store.ResolveUnknownOutcome(ctx, threadID, "open", "retried")
	if err != nil {
		clearRunning()
		return err
	}

	// Re-resolve the target from the authoritative run; agents may have changed
	// between the pre-check and the atomic resolve.
	target = findAgentByID(run.AgentID, routableAgents)
	if target.ID == "" {
		target = findAgentByIDOrFirst(ch.DefaultAgentID, routableAgents)
	}
	if target.ID == "" {
		// The guard is already lifted; leave the thread open so the next human
		// message can drive a fresh turn once an agent is available again.
		clearRunning()
		return fmt.Errorf("no enabled agent available for channel %s", ch.ID)
	}

	s.mu.Lock()
	if tc := s.threads[threadID]; tc != nil {
		tc.lastPromptMsgID = run.TriggerMsgID
	}
	s.mu.Unlock()
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.runChain(runCtx, threadID, target.ID, run.TriggerMsgID)
	}()
	return nil
}

// ResolveUnknownThread marks an 'outcome_unknown' thread as resolved so normal messages can proceed.
// The unknown turn's trigger message is marked as seen in the same transaction so the
// next turn does not replay the original instruction as a pending task.
func (s *Scheduler) ResolveUnknownThread(ctx context.Context, threadID string) error {
	s.mu.Lock()
	tc := s.getOrCreateThreadLocked(threadID)
	if tc.running {
		s.mu.Unlock()
		return errors.New("thread is currently running")
	}
	s.mu.Unlock()

	if _, err := s.store.ConfirmUnknownOutcome(ctx, threadID, "open"); err != nil {
		return err
	}
	// Leave an explicit note in the thread history so the next turn (including
	// session-rebuild paths that replay recent speech) knows the interrupted
	// turn was confirmed handled and must not be executed again.
	s.noteSystemEvent(ctx, threadID, "（系统提示）上一回合因执行节点断线结果未知，已由人类确认为「已生效/已处理」。请勿重复执行该回合的原始指令；如需继续请基于后续新消息推进。")
	return nil
}

// noteSystemEvent persists a compact system-authored speech note so the
// next turn — incremental window or session rebuild — can perceive a
// control command's effect. author_type 'system' keeps it invisible to
// the human-only scans (unconsumed-human resume, preemption, consumption
// boundary), so it can never trigger or steer work by itself.
func (s *Scheduler) noteSystemEvent(ctx context.Context, threadID, content string) {
	_, _, _ = s.store.InsertMessage(ctx, store.Message{
		ThreadID:   threadID,
		AuthorType: "system",
		AuthorID:   "system",
		Kind:       "speech",
		Content:    content,
	})
}

// StopThread cancels any active/queued/waiting turn for the given thread,
// plus any in-flight automated verification runs — those run independently
// of agent turns, so a thread with only verification active is still
// stoppable.
func (s *Scheduler) StopThread(_ context.Context, threadID string) bool {
	s.mu.Lock()
	tc := s.getOrCreateThreadLocked(threadID)
	// Serialize the whole stop against outcome-wake registration: while
	// stopInProgress is set, triggerChain refuses claimWake chains, so a
	// recovery turn can never slip between the running/wake reads below
	// and the boundary write. tc.claimWake is deliberately NOT cleared:
	// a wake chain already registered keeps its identity so the claim
	// point inside runRuntimeWithProgress still runs its stop check —
	// clearing it here would let an in-flight wake turn dispatch as an
	// ordinary turn while the stop is being evaluated.
	tc.stopInProgress = true
	running := tc.running
	var cancel context.CancelFunc
	var rt runtime.Runtime
	var sid string
	var pushCancels []context.CancelFunc
	if running {
		cancel = tc.cancel
		rt = tc.activeRuntime
		sid = tc.activeSessionID
	}
	if len(tc.activePushes) > 0 {
		pushCancels = make([]context.CancelFunc, 0, len(tc.activePushes))
		for _, ap := range tc.activePushes {
			if ap.cancel != nil {
				pushCancels = append(pushCancels, ap.cancel)
			}
		}
	}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		if t := s.threads[threadID]; t != nil {
			t.stopInProgress = false
		}
		s.mu.Unlock()
		// Wakes deferred while the stop ran get one immediate re-check:
		// the boundary just written refuses them, or — when the stop
		// found nothing to stop — lets the pending wake proceed now
		// instead of waiting for an unrelated future event.
		s.ResumeOutcomeUnknownThreads(context.Background())
	}()

	pushActive := len(pushCancels) > 0

	// Verification runs are independent of the agent turn loop: always
	// attempt cancellation so background checks stop even when no turn is
	// running (and their local/remote commands are killed via run contexts).
	verifyActive := false
	if s.workflow != nil {
		verifyActive = len(s.workflow.ActiveRunIDs(context.Background(), threadID)) > 0
		s.workflow.CancelThread(context.Background(), threadID)
	}

	// Stop covers the whole active task graph AND any persisted paused graph
	// (including paused graphs surviving a daemon restart with no live engine).
	s.cancelDagEngine(threadID)
	dagActive := s.dagEngineFor(threadID) != nil
	if pg, err := s.store.PausedTaskGraph(context.Background(), threadID); err == nil {
		if _, cerr := s.store.CancelTaskGraphByID(context.Background(), pg.ID, "任务图已被取消"); cerr == nil {
			dagActive = true
		}
	}

	// A leftover 'active' batch is stoppable work even with no live turn:
	// without this, !stop on an otherwise idle thread would report "nothing
	// to stop" and keep injecting stale batch constraints into later turns.
	batchActive := false
	if _, berr := s.store.ActiveThreadBatch(context.Background(), threadID); berr == nil {
		batchActive = true
	}

	// An outcome_unknown guard is itself stoppable work: !stop must still
	// record the cancel boundary so automatic node-reconnect recovery
	// cannot resurrect the frozen turn against the human's decision. The
	// guard itself is never downgraded (checked again below).
	frozen := false
	if th, terr := s.store.GetThread(context.Background(), threadID); terr == nil && th.Status == "outcome_unknown" {
		frozen = true
	}
	// A persisted auto-resume wake is pending work too: the thread may
	// already be 'open' with no running chain, and without this !stop
	// would report "nothing to stop" while the wake still fires.
	pendingWake := false
	if w, werr := s.store.GetOutcomeWake(context.Background(), threadID); werr == nil && w.WakePending {
		pendingWake = true
	}

	if !running && !verifyActive && !dagActive && !pushActive && !batchActive && !frozen && !pendingWake {
		return false
	}
	// Cancel active batches so the next turn hits the one-time batch
	// invalidation notice instead of re-injecting stale goal/scope/
	// acceptance constraints. Also drop a system note into history BEFORE
	// the stop boundary: it sits at/below cancel_seq so human-only scans
	// (unconsumed-human resume, preemption) never see it, while the session
	// cursor still delivers it in the next turn's incremental/rebuild
	// window. ResetThread's reset_seq then masks it like any older note.
	_ = s.store.CancelActiveThreadBatches(context.Background(), threadID)
	s.noteSystemEvent(context.Background(), threadID, "（系统提示）人类执行了 !stop/停止操作：运行中的回合、后台验证任务、任务图及当前活动批次均已终止或取消。请勿假设此前任务仍在运行；如需继续请等待新的人工指令或批次下发。")
	// Persist the cancellation boundary before releasing the turn: every
	// message already stored when the stop lands is cancelled work and
	// must never be resurrected by restart recovery, worker-online resume
	// or update drain-resume. Messages inserted after this point get ids
	// above cancel_seq and remain resumable. Setting it before cancel()
	// keeps the boundary ahead of any message racing the stop.
	_ = s.store.MarkThreadStopBoundary(context.Background(), threadID)
	for _, pc := range pushCancels {
		pc()
	}
	if running {
		if cancel != nil {
			cancel()
		}
		if rt != nil && sid != "" {
			_ = rt.Cancel(sid)
		}
	}
	// Never downgrade an 'outcome_unknown' guard to 'stopped': the remote turn
	// may still have executed, so the thread must keep waiting for !retry/!confirm.
	if th, err := s.store.GetThread(context.Background(), threadID); err == nil && th.Status == "outcome_unknown" {
		return true
	}
	_ = s.store.UpdateThreadStatus(context.Background(), threadID, "stopped")
	return true
}

// ResetThread stops any active turn first, waits for it to settle, then advances reset_seq and clears sessions.
func (s *Scheduler) ResetThread(ctx context.Context, threadID string) error {
	s.mu.Lock()
	resettingTC := s.getOrCreateThreadLocked(threadID)
	resettingTC.resetting = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		if tc := s.threads[threadID]; tc != nil && tc.resetting {
			tc.resetting = false
			tc.pendingChain = nil
		}
		s.mu.Unlock()
	}()

	s.StopThread(ctx, threadID)

	s.mu.Lock()
	tc := s.threads[threadID]
	var doneCh chan struct{}
	if tc != nil && tc.running {
		doneCh = tc.doneCh
	}
	s.mu.Unlock()

	if doneCh != nil {
		select {
		case <-doneCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// A DAG engine cancelled by StopThread keeps draining in-flight task
	// goroutines (turn abort + worktree release) before releasing graph
	// ownership. Reset must not clear session/reset state while old task
	// work may still be live — wait bounded by the caller's context.
	if e := s.dagEngineFor(threadID); e != nil {
		select {
		case <-e.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// Wait bounded by ctx for any cancelled background git push cleanup.
	s.mu.Lock()
	var pushDones []chan struct{}
	if tc := s.threads[threadID]; tc != nil && len(tc.activePushes) > 0 {
		pushDones = make([]chan struct{}, 0, len(tc.activePushes))
		for _, ap := range tc.activePushes {
			pushDones = append(pushDones, ap.done)
		}
	}
	s.mu.Unlock()
	for _, pd := range pushDones {
		select {
		case <-pd:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	// A reset supersedes any outstanding push-retry button: drop the record
	// and remove the button before the store cleanup below wipes the row.
	s.clearPushRetry(threadID)

	resetSeq, err := s.store.ResetThreadSeq(ctx, threadID)
	if err != nil {
		return err
	}
	if err := s.store.CancelActiveThreadBatches(ctx, threadID); err != nil {
		return err
	}
	s.mu.Lock()
	if tc := s.threads[threadID]; tc != nil {
		tc.consecutiveAgentID = ""
		tc.consecutiveCount = 0
		tc.dispatchRetryAgent = ""
		tc.dispatchRetryCount = 0
		tc.humanPending = false
		tc.pendingChain = nil
		tc.lastPromptMsgID = resetSeq
		tc.resetting = false
	}
	s.mu.Unlock()
	return nil
}

// Shutdown gracefully stops all active turns and waits up to ctx deadline.
func (s *Scheduler) Shutdown(ctx context.Context) {
	s.logger.Info("scheduler shutdown started", "component", "scheduler")
	s.mu.Lock()
	s.shuttingDown = true
	var active []*threadCtrl
	var pushCancels []context.CancelFunc
	for _, tc := range s.threads {
		if tc.running {
			active = append(active, tc)
		}
		for _, ap := range tc.activePushes {
			if ap.cancel != nil {
				pushCancels = append(pushCancels, ap.cancel)
			}
		}
	}
	s.mu.Unlock()

	for _, pc := range pushCancels {
		pc()
	}
	for _, tc := range active {
		if tc.cancel != nil {
			tc.cancel()
		}
		if tc.activeRuntime != nil && tc.activeSessionID != "" {
			_ = tc.activeRuntime.Cancel(tc.activeSessionID)
		}
	}
	// DAG engines own their own contexts; cancel them all so in-flight task
	// turns abort and graphs converge to cancelled before wg.Wait returns.
	s.mu.Lock()
	engines := make([]*dagEngine, 0, len(s.dagEngines))
	for _, e := range s.dagEngines {
		engines = append(engines, e)
	}
	s.mu.Unlock()
	for _, e := range engines {
		e.cancel()
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		s.progressWG.Wait()
		if s.workflow != nil {
			s.workflow.Shutdown(ctx)
		}
		close(done)
	}()
	select {
	case <-done:
		s.logger.Info("scheduler shutdown complete", "component", "scheduler")
	case <-ctx.Done():
		s.logger.Warn("scheduler shutdown timed out with active runs",
			"component", "scheduler", "active_runs", len(active))
	}
}

func (s *Scheduler) getOrCreateThreadLocked(threadID string) *threadCtrl {
	tc, ok := s.threads[threadID]
	if !ok {
		tc = &threadCtrl{}
		s.threads[threadID] = tc
	}
	return tc
}

func filterAgentsByRuntimeAvailability(enabled []store.Agent, hasRuntime func(string) bool) []store.Agent {
	out := make([]store.Agent, 0, len(enabled))
	for _, a := range enabled {
		if a.Enabled && hasRuntime(a.Runtime) {
			out = append(out, a)
		}
	}
	return out
}

func (s *Scheduler) availableAgentsOnNode(nodeID string, enabled []store.Agent) ([]store.Agent, error) {
	if nm := s.getNodeMgr(); nm != nil {
		exec, err := nm.Get(nodeID)
		if err != nil {
			return nil, err
		}
		return filterAgentsByRuntimeAvailability(enabled, func(runtimeID string) bool {
			_, ok := exec.Runtime(runtimeID)
			return ok
		}), nil
	}
	return filterAgentsByRuntimeAvailability(enabled, func(runtimeID string) bool {
		_, ok := s.runtimes[runtimeID]
		return ok
	}), nil
}

func (s *Scheduler) dispatchableAgents(nodeID string, enabled []store.Agent) []store.Agent {
	available, err := s.availableAgentsOnNode(nodeID, enabled)
	if err != nil {
		return enabled
	}
	return available
}

// notifySlots wakes every acquireSlot waiter so paused/update-state
// changes are re-evaluated immediately.
func (s *Scheduler) notifySlots() {
	s.semMu.Lock()
	close(s.semNotify)
	s.semNotify = make(chan struct{})
	s.semMu.Unlock()
}

// PauseNode/UnpauseNode bracket a coordinated node upgrade: while a
// node is paused, serial turns bound to it wait in acquireSlot and DAG
// assignment steers away from it (explicit pins defer instead of
// failing). In-flight work is never touched. Both broadcast semNotify
// so every waiter re-evaluates immediately.
func (s *Scheduler) PauseNode(nodeID, reason string) {
	nodeID = node.NormalizeNodeID(nodeID)
	s.semMu.Lock()
	s.pausedNodes[nodeID] = reason
	s.semMu.Unlock()
	s.notifySlots()
}

func (s *Scheduler) UnpauseNode(nodeID string) {
	nodeID = node.NormalizeNodeID(nodeID)
	s.semMu.Lock()
	delete(s.pausedNodes, nodeID)
	delete(s.expectedRestartConn, nodeID)
	s.semMu.Unlock()
	s.notifySlots()
}

// nodePausedReason reports whether NEW assignments to nodeID are paused.
func (s *Scheduler) nodePausedReason(nodeID string) (string, bool) {
	nodeID = node.NormalizeNodeID(nodeID)
	s.semMu.Lock()
	defer s.semMu.Unlock()
	r, ok := s.pausedNodes[nodeID]
	return r, ok
}

// markNodeSwitching records that nodeID's NEXT disconnect on connID is
// the planned version-switch drop. Called only after the drain proved
// zero in-flight work and the worker accepted the install trigger —
// handleNodeOffline trusts the exemption solely for this generation.
func (s *Scheduler) markNodeSwitching(nodeID, connID string) {
	nodeID = node.NormalizeNodeID(nodeID)
	s.semMu.Lock()
	defer s.semMu.Unlock()
	if _, paused := s.pausedNodes[nodeID]; paused {
		s.expectedRestartConn[nodeID] = connID
	}
}

// nodeExpectedRestart reports whether connID's disconnect on nodeID is
// the marked planned restart.
func (s *Scheduler) nodeExpectedRestart(nodeID, connID string) bool {
	nodeID = node.NormalizeNodeID(nodeID)
	s.semMu.Lock()
	defer s.semMu.Unlock()
	return s.expectedRestartConn[nodeID] == connID && connID != ""
}

// nodeUpdateInProgress reports whether the worker's last reported
// update phase means an upgrade is actively coordinated somewhere —
// this Hub pauses explicitly, but OTHER hubs sharing the worker learn
// only through the broadcast state and must defer new assignments the
// same way.
func (s *Scheduler) nodeUpdateInProgress(nodeID string) bool {
	nm := s.getNodeMgr()
	if nm == nil {
		return false
	}
	nodeID = node.NormalizeNodeID(nodeID)
	for _, info := range nm.ListNodes() {
		if info.ID == nodeID {
			return inProgressUpdateStates[info.Update.State]
		}
	}
	return false
}

// nodeSchedulingHeld combines every reason NEW work must not be
// assigned to nodeID right now: an explicit pause (this Hub's roll)
// or a worker-reported upgrade in progress (another Hub's roll).
func (s *Scheduler) nodeSchedulingHeld(nodeID string) (string, bool) {
	if r, ok := s.nodePausedReason(nodeID); ok {
		return r, true
	}
	if s.nodeUpdateInProgress(nodeID) {
		return "worker update in progress", true
	}
	return "", false
}

// nodeOnlineForSlot reports whether NEW work may be dispatched to nid:
// the local node and every connected worker qualify. A missing node
// manager (single-process mode) treats every node as online because
// runtimes execute in-process.
func (s *Scheduler) nodeOnlineForSlot(nodeID string) bool {
	nm := s.getNodeMgr()
	if nm == nil {
		return true
	}
	_, err := nm.Get(nodeID)
	return err == nil
}

// acquireSlotEvalHook, when non-nil, runs inside acquireSlot on every
// poll iteration after the hold checks and before the semaphore lock —
// tests use it to land a reconnect or disconnect inside the exact window
// where a missed semNotify broadcast would park the waiter forever.
// Always nil outside tests.
var acquireSlotEvalHook func()

// acquireSlot blocks until an execution slot is free and returns how long the
// caller waited (queue_ms metric). A zero duration means the slot was free.
//
// waitForNodeOnline additionally parks the caller while the bound node is
// unreachable — used by serial turns, where nothing has been delivered to
// the node yet so waiting is side-effect free and unattended recovery can
// resume the chain the moment the worker reconnects. DAG task turns pass
// false: a claimed task whose node vanished mid-claim is frozen as
// outcome_unknown by handleNodeOffline and must never proceed to execute.
func (s *Scheduler) acquireSlot(ctx context.Context, tc *threadCtrl, threadID, agentID, nodeID string, waitForNodeOnline bool) (time.Duration, error) {
	wait, _, err := s.acquireSlotBound(ctx, tc, threadID, agentID, nodeID, waitForNodeOnline)
	return wait, err
}

// acquireSlotBound is acquireSlot plus the connection generation the
// granted slot was accounted against (NodeInfo.ConnID; "" for the local
// node or a missing node manager). Serial turns bind this generation into
// the pre-delivery entry check so a reconnect landing between the cap
// read and turn dispatch cannot silently move the turn — and its slot
// accounting — onto a different connection.
func (s *Scheduler) acquireSlotBound(ctx context.Context, tc *threadCtrl, threadID, agentID, nodeID string, waitForNodeOnline bool) (time.Duration, string, error) {
	nid := node.NormalizeNodeID(nodeID)
	waitStart := time.Now()
	for {
		maxConc := s.store.GetSettingInt(ctx, "max_concurrent_runs", 1)
		// Grab the wakeup channel BEFORE sampling node state: the node
		// reads below happen outside semMu, so a broadcast landing
		// between the sample and the decision would rotate semNotify
		// and park the waiter on the post-broadcast channel — asleep
		// through the very wakeup the stale verdict needed. Waiting on
		// the channel captured here means every rotation during the
		// sample closes it and forces an immediate re-evaluation. The
		// grant path still uses the sampled (possibly stale) cap/conn on
		// purpose: the entry checks downstream re-validate the
		// connection generation and re-claim, so only the wait itself
		// must never miss a broadcast.
		s.semMu.Lock()
		ch := s.semNotify
		s.semMu.Unlock()
		// A single manager read supplies BOTH the online verdict and the
		// advertised ceiling (hello capabilities.max_concurrent; 0 means
		// the node declared no cap of its own). Reading them through two
		// separate queries lets a reconnect slip between them — the
		// online check sees the new connection while the cap read still
		// saw the node offline, silently falling back to the Hub-wide
		// limit. Re-read every pass: a node that was offline at entry
		// advertises its cap only after reconnecting, and a re-hello may
		// change it while we wait.
		nodeOnline := true
		slotConnID := ""
		if nm := s.getNodeMgr(); nm != nil {
			if exec, err := nm.Get(nid); err == nil {
				info := exec.Info()
				slotConnID = info.ConnID
				if nodeCap := info.Capabilities.MaxConcurrent; nodeCap > 0 && nodeCap < maxConc {
					maxConc = nodeCap
				}
			} else {
				nodeOnline = false
			}
		}
		// Worker-reported upgrade state is read BEFORE semMu: ListNodes
		// takes the node manager lock and must not nest inside it. The
		// pausedNodes map itself stays the authoritative check inside.
		updateHeld := s.nodeUpdateInProgress(nid)
		nodeOffline := waitForNodeOnline && !nodeOnline
		if acquireSlotEvalHook != nil {
			acquireSlotEvalHook()
		}
		s.semMu.Lock()
		if reason, paused := s.pausedNodes[nid]; paused || updateHeld || nodeOffline {
			waitMsg := ""
			switch {
			case nodeOffline:
				waitMsg = fmt.Sprintf("节点 %s 离线，等待重连", nid)
			case paused:
				waitMsg = fmt.Sprintf("节点 %s 正在升级（%s），等待恢复", nid, reason)
			default:
				waitMsg = fmt.Sprintf("节点 %s 正在升级（worker update in progress），等待恢复", nid)
			}
			s.semMu.Unlock()
			// ch was grabbed before the node-state sample: a broadcast
			// landing anywhere in the sample→decision window already
			// closed it, so re-checking the hold once covers state that
			// cleared without this pass noticing — every release path
			// writes its state before broadcasting, and a hold released
			// after this point closes ch and wakes the select normally.
			if !s.slotHoldActive(nid, waitForNodeOnline) {
				continue
			}
			s.mu.Lock()
			notifyOffline := nodeOffline && !strings.Contains(tc.waitReason, "离线")
			tc.waitReason = waitMsg
			s.mu.Unlock()
			if notifyOffline {
				s.notifyThreadNodeOffline(ctx, threadID, nid)
			}
			select {
			case <-ctx.Done():
				s.mu.Lock()
				tc.waitReason = ""
				s.mu.Unlock()
				return 0, "", ctx.Err()
			case <-ch:
			}
			continue
		}
		if s.activeSlotsByNode[nid] < maxConc {
			s.activeSlotsByNode[nid]++
			s.semMu.Unlock()
			s.mu.Lock()
			tc.waitReason = ""
			s.mu.Unlock()
			s.logger.Debug("execution slot acquired",
				"component", "scheduler", "thread_id", threadID, "agent_id", agentID, "node_id", nid)
			return time.Since(waitStart), slotConnID, nil
		}
		s.semMu.Unlock()

		s.mu.Lock()
		firstWait := tc.waitReason == ""
		tc.waitReason = "正在等待同一节点上的其他任务完成"
		s.mu.Unlock()
		if firstWait {
			s.logger.Info("run waiting for execution slot",
				"component", "scheduler", "thread_id", threadID, "agent_id", agentID, "node_id", nid)
		}

		select {
		case <-ctx.Done():
			s.mu.Lock()
			tc.waitReason = ""
			s.mu.Unlock()
			return 0, "", ctx.Err()
		case <-ch:
		}
	}
}

// slotHoldActive re-evaluates the acquireSlot hold conditions after the
// wait channel was grabbed. The hold checks and the semNotify grab are
// not atomic: a release broadcast landing between them rotates
// semNotify, and sleeping on the fresh channel would miss the wakeup
// entirely. Every release path (unpause, worker update event, node
// (re)connect, slot release) writes its state before broadcasting, so a
// hold that already cleared is visible to this fresh read; a hold
// released after it closes the grabbed channel and wakes the select.
func (s *Scheduler) slotHoldActive(nid string, waitForNodeOnline bool) bool {
	if _, paused := s.nodePausedReason(nid); paused {
		return true
	}
	if s.nodeUpdateInProgress(nid) {
		return true
	}
	return waitForNodeOnline && !s.nodeOnlineForSlot(nid)
}

func (s *Scheduler) releaseSlot(nodeID string) {
	nid := node.NormalizeNodeID(nodeID)
	s.semMu.Lock()
	if s.activeSlotsByNode[nid] > 0 {
		s.activeSlotsByNode[nid]--
	}
	close(s.semNotify)
	s.semNotify = make(chan struct{})
	s.semMu.Unlock()
}

// errNodeRebound marks a post-wait snapshot check whose thread moved to
// a different execution node: the slot already taken belongs to the old
// worker, so the caller releases it and retries the chain iteration.
var errNodeRebound = errors.New("thread rebound to another node")

// errTurnInvalidated marks a post-wait snapshot check whose pending turn
// must be abandoned — the thread was frozen (outcome_unknown) or its
// agent was disabled meanwhile.
var errTurnInvalidated = errors.New("thread state changed during slot wait")

// errSlotNodeOffline marks a post-wait snapshot check whose execution
// node dropped after the slot was granted: nothing was delivered yet,
// so the caller releases the slot and retries the chain iteration,
// which parks in acquireSlot's offline wait until the worker returns.
var errSlotNodeOffline = errors.New("execution node offline after slot grant")

// errSlotConnReplaced marks a post-grant entry check whose node
// reconnected on a new connection generation: the slot was accounted
// against the old connection's advertised cap, so the caller releases
// it and loops to re-acquire — nothing was delivered yet.
var errSlotConnReplaced = errors.New("execution node reconnected on a new connection")

// turnEntryEvalHook, when non-nil, runs at the top of turnEntryForSlot —
// tests use it to land a disconnect inside the window between the slot
// grant and the execution-entry resolution. Always nil outside tests.
var turnEntryEvalHook func()

// sessionPrepareEvalHook, when non-nil, runs immediately before each
// session-preparation RPC (ResumeSession and EnsureSession) inside
// executeSingleTurn and the DAG executeTask/executeReviewTurnWithVerify
// paths — tests use it to land a disconnect in the window between the
// slot-bound entry check and the main turn dispatch. Always nil outside
// tests.
var sessionPrepareEvalHook func()

// preRunTurnEvalHook, when non-nil, runs immediately before every
// runtime.RunTurn dispatch (serial main/format-repair turns and DAG
// task/review turns) — tests use it to land a disconnect at the last
// provably-pre-delivery point. Always nil outside tests.
var preRunTurnEvalHook func()

// preRunTurnPreDispatchHook, when non-nil, is carried into RunTurn via
// TurnMeta.PreDispatch and invoked inside remoteRuntime.RunTurn after
// the turn is registered but before the request reaches the
// transport's closed check — the exact window where a
// same-generation disconnect can complete its offline bookkeeping
// while delivery is still unproven. Only the DAG task/review paths set
// it (through their TurnMeta); tests use it to assert the delivery
// marker — not RunTurn entry — gates the offline freeze. Always nil
// outside tests.
var preRunTurnPreDispatchHook func()

// turnEntryForSlot resolves the executor a serial turn will run on and
// requires it to still be the connection generation the slot was granted
// against: the concurrency cap was read from that connection, so moving
// the turn to a replacement connection would account the slot against
// the wrong ceiling. A missing entry means the node is offline; a
// different ConnID means it reconnected — both are recoverable because
// nothing has been delivered yet, so the caller releases the slot and
// loops back through acquireSlot. Returns (nil, nil) with no node
// manager: turns then run on in-process runtimes.
func (s *Scheduler) turnEntryForSlot(nodeID, connID string) (node.Executor, error) {
	if turnEntryEvalHook != nil {
		turnEntryEvalHook()
	}
	nm := s.getNodeMgr()
	if nm == nil {
		return nil, nil
	}
	exec, err := nm.Get(node.NormalizeNodeID(nodeID))
	if err != nil {
		return nil, errSlotNodeOffline
	}
	if exec.Info().ConnID != connID {
		return nil, errSlotConnReplaced
	}
	return exec, nil
}

// revalidateTurnSnapshot refreshes the thread/channel/agent snapshots
// after a slot wait that may have lasted hours (node offline). It
// returns errNodeRebound when the thread's node binding changed — the
// caller must release the slot taken on the old node and loop — and
// errTurnInvalidated when the turn must be abandoned. On success the
// snapshots are replaced with fresh rows so the turn never executes on
// stale state.
func (s *Scheduler) revalidateTurnSnapshot(ctx context.Context, threadID, agentID, slotNodeID string, th *store.Thread, ch *store.Channel, agent *store.Agent) error {
	freshTh, err := s.store.GetThread(ctx, threadID)
	if err != nil {
		return err
	}
	// Mirror the chain-top guard exactly: only outcome_unknown forbids
	// the turn. Terminal-ish statuses like "done" still allow queued
	// continuations (!resume, pendingChain aggregation) to run.
	if freshTh.Status == "outcome_unknown" {
		return errTurnInvalidated
	}
	// A cleared binding normalizes differently from the slot's node and
	// takes the same rebound path: the loop top then pauses the thread
	// with its dedicated notice instead of dropping the turn silently.
	if node.NormalizeNodeID(freshTh.NodeID) != node.NormalizeNodeID(slotNodeID) {
		return errNodeRebound
	}
	// The node may have dropped between the slot grant and this
	// revalidation: deliver nothing and let the chain re-park on the
	// offline wait instead of failing the turn on a dead worker.
	if !s.nodeOnlineForSlot(slotNodeID) {
		return errSlotNodeOffline
	}
	freshAgent, err := s.store.GetAgent(ctx, agentID)
	if err != nil {
		return errTurnInvalidated
	}
	if !freshAgent.Enabled {
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, freshTh, fmt.Sprintf("目标 Agent (%s) 不可用，已暂停。", agentID))
		}
		return errTurnInvalidated
	}
	freshCh, err := s.store.GetChannel(ctx, freshTh.ChannelID)
	if err != nil {
		return errTurnInvalidated
	}
	*th, *ch, *agent = freshTh, freshCh, freshAgent
	return nil
}

// turnBudgetExceeded reports whether the thread already spent its turn
// budget, parking it in waiting_human with a notice when it has.
func (s *Scheduler) turnBudgetExceeded(ctx context.Context, th store.Thread, ch store.Channel) bool {
	budget := s.effectiveTurnBudget(ctx, th, ch)
	if budget <= 0 || th.TurnsUsed < budget {
		return false
	}
	_ = s.store.UpdateThreadStatus(ctx, th.ID, "waiting_human")
	if m := s.getMessenger(); m != nil {
		_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("本 Thread 已达到轮次预算上限（%d/%d），请人类介入或发消息重置预算。", th.TurnsUsed, budget))
	}
	return true
}

func (s *Scheduler) startPendingHumanFollowup(threadID string, seenID int64) {
	ctx := context.Background()
	th, err := s.store.GetThread(ctx, threadID)
	if err != nil || th.Status == "outcome_unknown" || strings.TrimSpace(th.NodeID) == "" {
		return
	}
	// A live DAG engine owns the thread's turn stream; the persisted
	// message reaches the coordinator via the session cursor instead.
	if s.dagEngineFor(threadID) != nil {
		return
	}
	ch, err := s.store.GetChannel(ctx, th.ChannelID)
	if err != nil {
		return
	}
	enabledAgents, err := s.store.ListAgents(ctx, true)
	if err != nil {
		return
	}
	routableAgents := s.dispatchableAgents(th.NodeID, enabledAgents)
	target, nextTrig, ok := s.checkHumanPreemption(ctx, th, ch, enabledAgents, routableAgents, seenID)
	if !ok {
		return
	}

	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		return
	}
	if s.updateDraining || s.writesFrozen {
		s.mu.Unlock()
		return
	}
	tc := s.getOrCreateThreadLocked(threadID)
	if tc.resetting {
		s.mu.Unlock()
		return
	}
	if tc.running || tc.cleaning {
		tc.humanPending = true
		s.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(context.Background())
	tc.running = true
	tc.cancel = cancel
	tc.doneCh = make(chan struct{})
	tc.consecutiveAgentID = ""
	tc.consecutiveCount = 0
	tc.dispatchRetryAgent = ""
	tc.dispatchRetryCount = 0
	tc.lastPromptMsgID = nextTrig
	tc.humanPending = false
	s.mu.Unlock()

	_ = s.store.ResetThreadTurns(ctx, threadID)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.runChain(runCtx, threadID, target.ID, nextTrig)
	}()
}

func (s *Scheduler) runChain(ctx context.Context, threadID, agentID string, triggerMsgID int64) {
	activity.Touch()
	defer activity.Touch()
	defer func() {
		followup := false
		var seenID int64
		var chain *pendingChainTrigger
		unclaimedWake := false
		s.mu.Lock()
		if tc := s.threads[threadID]; tc != nil {
			followup = tc.humanPending
			seenID = tc.lastPromptMsgID
			chain = tc.pendingChain
			tc.humanPending = false
			tc.pendingChain = nil
			// claimWake still set means the chain ended before the
			// claim/dispatch point consumed it — a prep failure, not a
			// boundary refusal or a stop (those consume or cancel).
			unclaimedWake = tc.claimWake
			tc.claimWake = false
			tc.running = false
			if tc.pushApprovalWaits == 0 {
				tc.waitingApproval = false
			}
			tc.activeAgent = ""
			tc.activeRunID = ""
			tc.activeSessionID = ""
			tc.activeRuntime = nil
			tc.waitReason = ""
			if tc.doneCh != nil {
				close(tc.doneCh)
				tc.doneCh = nil
			}
		}
		s.mu.Unlock()
		if ctx.Err() == nil && unclaimedWake {
			s.recordWakePreClaimAbort(threadID, triggerMsgID, "通常为执行节点运行时登录/配置问题，而非断线")
		}
		// A turn may have frozen a thread as outcome_unknown while its
		// node was already back online — the online callback raced ahead
		// of the freeze write, so rescan now that no chain is running.
		// Frozen threads whose nodes are still down simply skip.
		s.ResumeOutcomeUnknownThreads(context.Background())
		if ctx.Err() != nil {
			// Cancelled chain (stop/reset/shutdown): queued continuations
			// are dropped with it — human preemption, cancel and reset
			// always win over a pending aggregation resume.
			return
		}
		if followup {
			// Human preemption runs first; if it starts a chain, the
			// pendingChain trigger re-queues behind it and fires after —
			// the aggregation still resumes the coordinator exactly once.
			s.startPendingHumanFollowup(threadID, seenID)
		}
		if chain != nil {
			s.triggerChainForMessage(threadID, chain.agentID, chain.msgID)
		}
	}()

	nextAgentID := agentID
	curTriggerID := triggerMsgID
	curHandoffNote := ""

	for nextAgentID != "" {
		if ctx.Err() != nil {
			return
		}
		th, err := s.store.GetThread(ctx, threadID)
		if err != nil {
			return
		}
		if strings.TrimSpace(th.NodeID) == "" {
			_ = s.store.UpdateThreadStatus(ctx, th.ID, "paused")
			if m := s.getMessenger(); m != nil {
				_ = m.SendSystemMessage(ctx, th, "⚠️ 该存量 Thread 的执行节点归属不明，已暂停执行，请在 WebUI 为其绑定执行节点后继续。")
			}
			return
		}
		if th.Status == "outcome_unknown" {
			return
		}
		ch, err := s.store.GetChannel(ctx, th.ChannelID)
		if err != nil {
			return
		}
		agent, err := s.store.GetAgent(ctx, nextAgentID)
		if err != nil || !agent.Enabled {
			if m := s.getMessenger(); m != nil {
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("目标 Agent (%s) 不可用，已暂停。", nextAgentID))
			}
			return
		}

		// Budget check
		if s.turnBudgetExceeded(ctx, th, ch) {
			return
		}

		s.mu.Lock()
		tc := s.threads[threadID]
		tc.activeAgent = agent.Name
		s.mu.Unlock()

		queueWait, slotConn, err := s.acquireSlotBound(ctx, tc, threadID, agent.ID, th.NodeID, true)
		if err != nil {
			return
		}
		// The offline wait can last hours; the thread/channel/agent
		// snapshots fetched before it may be stale. Re-validate before
		// delivering a turn — a remote side effect — on changed state,
		// and always give the slot back on the way out.
		rerr := s.revalidateTurnSnapshot(ctx, threadID, agent.ID, th.NodeID, &th, &ch, &agent)
		if errors.Is(rerr, errNodeRebound) || errors.Is(rerr, errSlotNodeOffline) {
			// Rebound during the wait, or the node dropped after the
			// slot grant: this slot belongs to a node the chain must
			// re-evaluate. Loop around so it re-reads state and either
			// acquires on the new node or parks in the offline wait.
			s.releaseSlot(th.NodeID)
			continue
		}
		if rerr != nil {
			s.releaseSlot(th.NodeID)
			return
		}
		// The budget check above ran on pre-wait counters; re-check on
		// the refreshed snapshots before delivering the turn.
		if s.turnBudgetExceeded(ctx, th, ch) {
			s.releaseSlot(th.NodeID)
			return
		}
		// The slot grant, concurrency cap and execution entry must all
		// describe the same connection generation: the worker may have
		// reconnected (new ConnID) or dropped entirely while the chain
		// prepared. Nothing has been delivered yet, so a stale or missing
		// entry hands the slot back and loops — acquireSlot re-reads the
		// live cap and parks if the node is down. Trigger, handoff,
		// context-retry state and budget semantics all survive the loop
		// untouched, and the recoverable check runs before
		// executeSingleTurn can consume any of them.
		entry, eerr := s.turnEntryForSlot(th.NodeID, slotConn)
		if errors.Is(eerr, errSlotNodeOffline) || errors.Is(eerr, errSlotConnReplaced) {
			s.releaseSlot(th.NodeID)
			continue
		}
		if eerr != nil {
			s.releaseSlot(th.NodeID)
			return
		}

		outcome := s.executeSingleTurn(ctx, tc, th, ch, agent, curTriggerID, curHandoffNote, queueWait, entry)
		s.releaseSlot(th.NodeID)

		if outcome.requeue {
			// The turn provably never reached the worker — session
			// preparation or the run_turn request itself was rejected
			// before delivery — so nothing was sent, no remote side
			// effects exist and every piece of chain state (agent,
			// trigger, handoff, context-retry marks) was preserved by
			// executeSingleTurn. The slot is already handed back; loop
			// so the chain re-reads thread state, re-binds the live
			// connection generation and re-reads the node cap — exactly
			// like the recoverable slot-entry paths above.
			if ctx.Err() != nil {
				return
			}
			nextAgentID = agent.ID
			continue
		}

		if outcome.stop {
			s.mu.Lock()
			seenID := tc.lastPromptMsgID
			s.mu.Unlock()
			if enabledAgents, listErr := s.store.ListAgents(ctx, true); listErr == nil {
				routableAgents := s.dispatchableAgents(th.NodeID, enabledAgents)
				if preemptAgent, nextTrig, ok := s.checkHumanPreemption(ctx, th, ch, enabledAgents, routableAgents, seenID); ok {
					_ = s.store.ResetThreadTurns(ctx, th.ID)
					s.mu.Lock()
					tc.consecutiveAgentID = ""
					tc.consecutiveCount = 0
					tc.dispatchRetryAgent = ""
					tc.dispatchRetryCount = 0
					s.mu.Unlock()
					nextAgentID = preemptAgent.ID
					curTriggerID = nextTrig
					curHandoffNote = ""
					continue
				}
			}
			return
		}
		if outcome.nextAgentID != agent.ID {
			s.mu.Lock()
			tc.dispatchRetryAgent = ""
			tc.dispatchRetryCount = 0
			s.mu.Unlock()
		}
		nextAgentID = outcome.nextAgentID
		curHandoffNote = outcome.handoffNote
		if outcome.nextTriggerID > 0 {
			curTriggerID = outcome.nextTriggerID
		}
	}
}

type turnOutcome struct {
	stop bool
	// requeue marks a turn that provably never reached the execution
	// node: runChain releases the slot and loops to re-acquire on the
	// live connection generation instead of failing or freezing.
	requeue       bool
	nextAgentID   string
	nextTriggerID int64
	handoffNote   string
}

// holdHumanBacklogBoundary advances the in-memory human-preemption cursor to
// the newest unread human instruction without touching the persisted session
// cursor. A turn that aborts before runtime (for example an oversized human
// instruction that cannot fit the history budget) must not be immediately
// re-detected by runChain's stop path or the deferred humanPending followup:
// that would loop the same explicit notice forever. Persisted LastSeenMsgID
// still stops before the instruction, so restart/update recovery and any
// later human message remain able to retry it.
func holdHumanBacklogBoundary(tc *threadCtrl, msgs []store.Message) {
	if tc == nil {
		return
	}
	var maxID int64
	for _, m := range msgs {
		if m.AuthorType == "human" && m.ID > maxID {
			maxID = m.ID
		}
	}
	if maxID > tc.lastPromptMsgID {
		tc.lastPromptMsgID = maxID
	}
}

// abortTurnOnHistoryError handles a real failure reading prompt history.
// The turn must not run on partial context: last_seen_msg_id would otherwise
// advance past undelivered messages (including human instructions) and the
// agent would answer without them. Aborting leaves the cursor untouched so
// the next trigger redelivers everything; stop:true prevents any automatic
// retry loop — recovery happens on the next human/handoff trigger.
func (s *Scheduler) abortTurnOnHistoryError(ctx context.Context, th store.Thread, what string, err error) {
	s.logger.Warn("history read failed; aborting turn",
		"component", "scheduler",
		"thread_id", th.ID,
		"what", what,
		"err", logging.Redact(err.Error()),
	)
	if m := s.getMessenger(); m != nil {
		_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("读取%s失败：%v，已中止本回合以避免上下文缺失；请稍后重试。", what, err))
	}
}

func (s *Scheduler) executeSingleTurn(
	ctx context.Context,
	tc *threadCtrl,
	th store.Thread,
	ch store.Channel,
	agent store.Agent,
	triggerMsgID int64,
	handoffNote string,
	queueWait time.Duration,
	entry node.Executor,
) turnOutcome {
	prepStart := time.Now()
	mainMT := &turnMetrics{}
	mainMT.setQueue(queueWait)
	repairMT := &turnMetrics{}
	var lastRuntimeEnd time.Time
	var runID string
	contextRetryReason := ""
	s.mu.Lock()
	consumedRetryPending := tc.contextRetryPending
	consumedRetryReason := tc.contextRetryReason
	if tc.contextRetryPending {
		contextRetryReason = tc.contextRetryReason
		if contextRetryReason == "" {
			contextRetryReason = "context_limit"
		}
		tc.contextRetryPending = false
		tc.contextRetryReason = ""
		tc.contextRetryAgent = agent.ID
	}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		if tc.contextRetryAgent == agent.ID {
			tc.contextRetryAgent = ""
		}
		s.mu.Unlock()
	}()
	// requeueUnsentTurn is the explicit requeue outcome for a turn that
	// provably never reached the execution node: session preparation or
	// the run_turn request itself was rejected before delivery, so no
	// remote side effects exist and runChain may safely re-acquire the
	// slot on the live connection generation. A context-limit retry mark
	// consumed at the top of this pass is restored so the next pass
	// observes exactly the same retry state — an unsent attempt must not
	// spend the mark.
	requeueUnsentTurn := func() turnOutcome {
		if consumedRetryPending {
			s.mu.Lock()
			tc.contextRetryPending = true
			tc.contextRetryReason = consumedRetryReason
			s.mu.Unlock()
		}
		return turnOutcome{requeue: true}
	}
	// Persist stage metrics for the main run once the turn fully settles;
	// handoff_ms covers everything after the last RunTurn returned.
	defer func() {
		if runID == "" || lastRuntimeEnd.IsZero() {
			return
		}
		mainMT.setHandoff(time.Since(lastRuntimeEnd))
		// Persist unconditionally: a collected all-zero breakdown must stay
		// distinguishable from runs recorded before metrics existed.
		_ = s.store.SetRunMetrics(context.Background(), runID, mainMT.snapshot())
	}()

	enabledAgents, err := s.store.ListAgents(ctx, true)
	if err != nil {
		return turnOutcome{stop: true}
	}
	agentNames := make(map[string]string, len(enabledAgents))
	for _, a := range enabledAgents {
		agentNames[a.ID] = a.Name
	}

	var rt runtime.Runtime
	var ok bool
	var runtimeLookup func(string) (runtime.Runtime, bool)
	nodeID := strings.TrimSpace(th.NodeID)
	if entry == nil {
		if nm := s.getNodeMgr(); nm != nil {
			if nodeID == "" {
				_ = s.store.UpdateThreadStatus(context.Background(), th.ID, "paused")
				if m := s.getMessenger(); m != nil {
					_ = m.SendSystemMessage(ctx, th, "⚠️ 该存量 Thread 的执行节点归属不明，已暂停执行，请在 WebUI 为其绑定执行节点后继续。")
				}
				return turnOutcome{stop: true}
			}
			var nErr error
			entry, nErr = nm.Get(nodeID)
			if nErr != nil {
				if m := s.getMessenger(); m != nil {
					_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("执行节点 `%s` 当前离线，无法执行本回合（请检查该机器上的 `agent-channel worker` 是否运行）。", nodeID))
				}
				return turnOutcome{stop: true}
			}
		}
	}
	if entry != nil {
		// Bound by turnEntryForSlot to the connection generation the slot
		// was granted against — never re-resolved by node ID here, which
		// could silently land the turn on a replacement connection.
		runtimeLookup = entry.Runtime
	} else {
		runtimeLookup = func(name string) (runtime.Runtime, bool) {
			r, exists := s.runtimes[name]
			return r, exists
		}
	}
	rt, ok = runtimeLookup(agent.Runtime)
	if !ok {
		if m := s.getMessenger(); m != nil {
			dispNode := nodeID
			if dispNode == "" {
				dispNode = store.DefaultNodeID
			}
			_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("节点 `%s` 未配置 Runtime `%s`，无法执行。", dispNode, agent.Runtime))
		}
		return turnOutcome{stop: true}
	}

	routableAgents := filterAgentsByRuntimeAvailability(enabledAgents, func(runtimeID string) bool {
		_, exists := runtimeLookup(runtimeID)
		return exists
	})

	// Read the active batch once: the same snapshot feeds the turn prompt and
	// the run record, so a failed read aborts before any runtime work starts.
	var activeBatch *store.ThreadBatch
	batch, berr := s.store.ActiveThreadBatch(ctx, th.ID)
	if berr == nil {
		b := batch
		activeBatch = &b
	} else if !errors.Is(berr, store.ErrNotFound) {
		s.logger.Warn("read active batch failed",
			"component", "scheduler",
			"thread_id", th.ID,
			"err", logging.Redact(berr.Error()),
		)
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("读取当前批次失败：%v，已中止本回合以避免运行丢失批次关联。", berr))
		}
		return turnOutcome{stop: true}
	}
	batchID := ""
	if activeBatch != nil {
		batchID = activeBatch.ID
	}

	// The system prompt carries only stable layers (identity, teammates,
	// channel rules, protocol). Channel long-term memory and batch context
	// are versioned dynamic layers injected per turn below, so their updates
	// never force a session rebuild.
	sysPrompt := prompt.AssembleSystemPromptWithOptions(agent, routableAgents, ch.ChannelPrompt, prompt.SystemPromptOptions{
		MaxConcurrentRuns: s.effectiveMaxConcurrent(ctx, nodeID),
	})
	// The session fingerprint binds the stable prompt to the execution
	// environment: runtime implementation, execution node, workspace, and
	// the agent config proc-based runtimes bake into session identity
	// (mode/model/effort — the same tuple claudeProcKey uses). Switching any
	// of them must rebuild: a session id minted for one runtime or node must
	// never be handed to another. Credentials and dynamic fields are
	// excluded; pre-existing rows carry the old prompt-only hash and rebuild
	// once on upgrade.
	fingerprint := strings.Join([]string{
		sysPrompt,
		agent.Runtime,
		nodeID,
		th.WorkspacePath,
		agent.Mode,
		agent.Model,
		agent.Effort,
	}, "\x00")
	pHash := prompt.ComputePromptHash(fingerprint)

	sess, sessErr := s.store.GetSession(ctx, agent.ID, th.ID)
	nowSec := s.nowTime().Unix()
	coldWakeSec := int64(s.effectiveColdWakeMin(ctx)) * 60
	maxSessTurns := s.effectiveSessionMaxTurns(ctx)
	needRebuild := false
	rebuildReason := ""
	switch {
	case sessErr != nil || sess.RuntimeSessionID == "":
		needRebuild = true
		rebuildReason = "new_session"
	case sess.PromptHash != pHash:
		needRebuild = true
		rebuildReason = "prompt_changed"
	case coldWakeSec > 0 && sess.UpdatedAt > 0 && nowSec-sess.UpdatedAt >= coldWakeSec:
		needRebuild = true
		rebuildReason = "cold_wake"
	case maxSessTurns > 0 && sess.Turns >= maxSessTurns:
		needRebuild = true
		rebuildReason = "turn_cap"
	}
	if contextRetryReason != "" {
		needRebuild = true
		rebuildReason = contextRetryReason
	}

	// Proactive context budget: estimate the next incremental payload before
	// resuming. ContextChars is a rune estimate (see effectiveSessionContext-
	// Budget); the reserve covers identity/dynamic layers assembled later.
	if !needRebuild {
		if budgetChars := s.effectiveSessionContextBudget(ctx); budgetChars > 0 {
			estAfterID := sess.LastSeenMsgID
			if th.ResetSeq > estAfterID {
				estAfterID = th.ResetSeq
			}
			if unseen, uErr := s.store.ListMessagesSince(ctx, th.ID, estAfterID, ""); uErr == nil {
				turnBudget := s.effectiveTurnBudget(ctx, th, ch)
				incRes := prompt.BuildIncrementalPromptWindow(unseen, agentNames, agent.ID, estAfterID, th.TurnsUsed+1, turnBudget, prompt.DefaultIncrementalBudgetRunes)
				estimated := sess.ContextChars + int64(len([]rune(incRes.Text))) + contextBudgetEstimateReserveRunes
				if estimated > int64(budgetChars) {
					needRebuild = true
					rebuildReason = "context_budget"
				}
			}
		}
	}

	var runtimeSID string
	var turnPrompt string
	var maxSeenID int64

	coAuthorEnabled := s.gitCoAuthorEnabled(ctx)
	sessCtx := runtime.WithGitCoAuthorEnabled(ctx, coAuthorEnabled)
	// Session ensure/resume shares the per-turn wall-clock budget: a
	// wedged remote ensure must fail the turn instead of pinning the
	// thread's serial slot forever.
	if ensureTimeout := s.effectiveTurnTimeout(ctx); ensureTimeout > 0 {
		var cancelEnsure context.CancelFunc
		sessCtx, cancelEnsure = context.WithTimeout(sessCtx, ensureTimeout)
		defer cancelEnsure()
	}

	if !needRebuild {
		if resumer, ok := rt.(runtime.SessionResumer); ok {
			if sessionPrepareEvalHook != nil {
				sessionPrepareEvalHook()
			}
			resumedID, rErr := resumer.ResumeSession(sessCtx, sess.RuntimeSessionID, agent, th, sysPrompt)
			if rErr == nil && resumedID != "" {
				runtimeSID = resumedID
			} else {
				needRebuild = true
				rebuildReason = "resume_failed"
			}
		} else {
			needRebuild = true
			rebuildReason = "resume_unsupported"
		}
	}

	// --- dynamic context layers -------------------------------------------
	// Memory: inject the full current content whenever its version differs
	// from what this runtime session last saw (add/edit/delete all covered;
	// empty content still injects an explicit cleared notice). Rebuilds
	// always inject the current version — a fresh session has seen nothing.
	// The recorded hash only advances after a successful turn, so failed
	// turns re-inject on retry.
	//
	// Runtimes that trim their own message history (HistoryTrimmer) lose
	// injected context as the window slides, so for them the current memory
	// is re-injected every turn; cleared/empty transitions still inject only
	// once because older injections age out before or together with the
	// notice that supersedes them.
	//
	// A real read error is NOT the same as empty memory: skip injection and
	// keep the recorded hash so the next turn retries, never recording a
	// phantom "cleared" version.
	memoryText := ""
	memReadOK := true
	if wsMgr := s.getWSMgr(); wsMgr != nil {
		var mErr error
		memoryText, mErr = wsMgr.ReadChannelMemory(ch.ID, workspace.DefaultMemoryMax)
		if mErr != nil {
			memReadOK = false
			s.logger.Warn("channel memory read failed; skipping memory injection this turn",
				"component", "scheduler", "thread_id", th.ID, "channel_id", ch.ID, "err", mErr)
		}
	}
	memHash := ""
	if memReadOK && strings.TrimSpace(memoryText) != "" {
		memHash = prompt.ComputePromptHash(memoryText)
	}
	dynEveryTurn := false
	if ht, ok := rt.(runtime.HistoryTrimmer); ok {
		dynEveryTurn = ht.TrimsMessageHistory()
	}
	pendingMemHash := sess.MemHash
	injectMem := false
	if memReadOK {
		switch {
		case needRebuild:
			pendingMemHash = memHash
			injectMem = memHash != ""
		case dynEveryTurn:
			pendingMemHash = memHash
			injectMem = memHash != "" || sess.MemHash != ""
		case sess.MemHash != memHash:
			injectMem = true
			pendingMemHash = memHash
		}
	} else if needRebuild {
		// Unknown memory state on a fresh session: record "nothing seen" so
		// the next successful read re-evaluates and injects if needed.
		pendingMemHash = ""
	}

	// Batch: the stable block (goal/scope/acceptance) is injected on
	// rebuilds and stable-field changes; progress-only updates inject a
	// compact note. Unchanged batches inject nothing on reliable
	// continuations — except HistoryTrimmer runtimes, which re-receive the
	// full block (it embeds the latest progress) every turn. Hashes are
	// per (agent, thread) session, so a batch first seen by a different
	// agent is injected into that agent's session. When the active batch
	// ends, sessions that had it injected get a one-time invalidation
	// notice so stale constraints are not silently reused.
	pendingBatchStable, pendingBatchProg := sess.BatchStable, sess.BatchProg
	var batchInject string
	if activeBatch != nil {
		ownerName := agentNames[activeBatch.OwnerAgentID]
		stableText := prompt.BuildBatchStableContext(*activeBatch, ownerName)
		if stableText != "" {
			stableHash := prompt.ComputePromptHash(activeBatch.ID + "\x00" + stableText)
			progText := strings.TrimSpace(activeBatch.Progress)
			progHash := prompt.ComputePromptHash(activeBatch.ID + "\x00" + progText + "\x00" +
				strconv.FormatInt(activeBatch.ProgressAt, 10))
			switch {
			case needRebuild || sess.BatchStable != stableHash || dynEveryTurn:
				batchInject = prompt.BuildBatchContext(*activeBatch, ownerName)
				pendingBatchStable, pendingBatchProg = stableHash, progHash
			case sess.BatchProg != progHash:
				batchInject = prompt.BuildBatchProgressNote(*activeBatch, ownerName, progText)
				pendingBatchProg = progHash
			}
		}
	} else {
		if sess.BatchStable != "" && !needRebuild {
			batchInject = "[系统: 当前已无活动批次。此前注入的批次目标、范围与验收约束均已失效，请勿再沿用；如需继续请等待新批次下发。]"
		}
		pendingBatchStable, pendingBatchProg = "", ""
	}

	if needRebuild {
		histMaxRunes := s.effectiveRebuildHistoryChars(ctx)
		histMaxMsgs := s.effectiveRebuildHistoryMsgs(ctx)
		scanLimit := s.effectiveRebuildHistoryScan(ctx, histMaxMsgs)
		recent, rErr := s.store.ListRecentSpeechSince(ctx, th.ID, th.ResetSeq, scanLimit)
		if rErr != nil {
			s.abortTurnOnHistoryError(ctx, th, "recent history", rErr)
			return turnOutcome{stop: true}
		}
		// Only humans beyond this agent's cursor are undelivered authority
		// messages; humans at/below it are read history and may roll out of
		// the rebuild window like any other context.
		humanFloor := sess.LastSeenMsgID
		if th.ResetSeq > humanFloor {
			humanFloor = th.ResetSeq
		}
		humans, hErr := s.store.ListMessagesSince(ctx, th.ID, humanFloor, "human")
		if hErr != nil {
			s.abortTurnOnHistoryError(ctx, th, "undelivered human history", hErr)
			return turnOutcome{stop: true}
		}
		inWindow := make(map[int64]struct{}, len(recent)+len(humans))
		for _, m := range recent {
			inWindow[m.ID] = struct{}{}
		}
		histMsgs := append([]store.Message(nil), recent...)
		for _, m := range humans {
			if _, ok := inWindow[m.ID]; !ok {
				histMsgs = append(histMsgs, m)
			}
		}
		histRes := prompt.BuildRebuildHistoryWindow(histMsgs, agentNames, sess.LastSeenMsgID, th.ResetSeq, prompt.RebuildHistoryOptions{
			MaxMsgs:  histMaxMsgs,
			MaxRunes: histMaxRunes,
		})
		if histRes.Blocking {
			holdHumanBacklogBoundary(tc, humans)
			if m := s.getMessenger(); m != nil {
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("未读人类指令超过重建历史预算（约 %d 字，预算 %d 字），已中止本回合以避免截断指令。该超长消息仍是未读指令，会继续阻塞其后所有消息，仅拆分重发无法绕过。恢复方式：发送 `!reset` 重置上下文（清空会话、取消活动批次、忽略重置前的消息，历史记录仍保留），然后将指令拆分后重新发送；若希望保留上下文，也可先调大 session_rebuild_history_chars 使该指令可完整投递。",
					histRes.DeferredHumanRunes, histMaxRunes))
			}
			return turnOutcome{stop: true}
		}
		histText := histRes.Text
		maxSeenID = histRes.SafeCursor
		if maxSeenID < th.ResetSeq {
			maxSeenID = th.ResetSeq
		}

		// Incremental history summary: fold read messages that exited the
		// raw rebuild window into the persisted per-(agent, thread)
		// summary, then inject it as bounded non-authoritative context.
		sumCfg := s.sessionSummaryConfig(ctx)
		summaryText := ""
		if sumCfg.enabled {
			summaryText = s.refreshSessionSummary(ctx, th, sess, agentNames, histRes.KeptIDs, sumCfg)
		}

		if sessionPrepareEvalHook != nil {
			sessionPrepareEvalHook()
		}
		sid, eErr := rt.EnsureSession(sessCtx, agent, th, sysPrompt)
		if eErr != nil {
			// The worker connection died during session preparation —
			// before the main RunTurn was ever dispatched — so the turn
			// provably carries no remote side effects. Requeue instead
			// of failing: runChain releases the slot and re-acquires on
			// the live connection (or parks in the offline wait).
			if ctx.Err() == nil && turnSessionConnInvalid(eErr) {
				return requeueUnsentTurn()
			}
			s.logger.Warn("runtime session setup failed",
				"component", "scheduler",
				"thread_id", th.ID,
				"agent_id", agent.ID,
				"runtime", agent.Runtime,
				"err", eErr,
			)
			return s.handleTurnError(ctx, th, agent, triggerMsgID, false, "", eErr)
		}
		runtimeSID = sid
		budget := s.effectiveTurnBudget(ctx, th, ch)
		wsSnap := s.collectRebuildWorkspaceContext(ctx, th)
		var rebuildParts []string
		if summaryText != "" {
			rebuildParts = append(rebuildParts, prompt.BuildSummaryContext(summaryText, sumCfg.maxChars))
		}
		if wsSnap != "" {
			rebuildParts = append(rebuildParts, "以下是当前工作区快照：\n\n"+wsSnap)
		}
		if histText != "" {
			rebuildParts = append(rebuildParts, "以下是本 Thread 近期上下文：\n\n"+histText)
		}
		var rebuildNote string
		switch rebuildReason {
		case "cold_wake":
			rebuildNote = "[系统: 会话闲置已过缓存窗口，已自动重建精简会话以避免冷启动重算冗长历史。]\n"
		case "turn_cap":
			rebuildNote = "[系统: 会话已达轮次归档上限，已自动重建精简会话以保持上下文清爽。]\n"
		case "context_budget":
			rebuildNote = "[系统: 会话累计上下文已达保守预算，已自动重建滚动窗口会话。]\n"
		case "context_limit":
			rebuildNote = "[系统: 上一回合触发运行时上下文超限，已重建精简会话后重试。]\n"
		}
		if len(rebuildParts) > 0 {
			turnPrompt = strings.Join(rebuildParts, "\n\n") + fmt.Sprintf("\n\n%s[系统: 本轮已用 %d/%d 步]\n请基于以上最新进展继续你的工作。", rebuildNote, th.TurnsUsed+1, budget)
		} else {
			turnPrompt = fmt.Sprintf("%s[系统: 本轮已用 %d/%d 步]\n请开始处理。", rebuildNote, th.TurnsUsed+1, budget)
		}
	} else {
		budget := s.effectiveTurnBudget(ctx, th, ch)
		afterID := sess.LastSeenMsgID
		if th.ResetSeq > afterID {
			afterID = th.ResetSeq
		}
		unseen, uErr := s.store.ListMessagesSince(ctx, th.ID, afterID, "")
		if uErr != nil {
			s.abortTurnOnHistoryError(ctx, th, "incremental history", uErr)
			return turnOutcome{stop: true}
		}
		incRes := prompt.BuildIncrementalPromptWindow(unseen, agentNames, agent.ID, afterID, th.TurnsUsed+1, budget, prompt.DefaultIncrementalBudgetRunes)
		if incRes.Blocking {
			holdHumanBacklogBoundary(tc, unseen)
			if m := s.getMessenger(); m != nil {
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("未读人类指令超过增量历史预算（约 %d 字，预算 %d 字），已中止本回合以避免截断指令，已读游标未推进。该超长消息仍是未读指令，会继续阻塞其后所有消息，仅拆分重发无法绕过。恢复方式：发送 `!reset` 重置上下文（清空会话、取消活动批次、忽略重置前的消息，历史记录仍保留），然后将指令拆分后重新发送。",
					incRes.DeferredHumanRunes, prompt.DefaultIncrementalBudgetRunes))
			}
			return turnOutcome{stop: true}
		}
		maxSeenID = incRes.SafeCursor
		if incRes.Text == "" {
			turnPrompt = fmt.Sprintf("[系统: 本轮已用 %d/%d 步]\n请继续。", th.TurnsUsed+1, budget)
		} else {
			turnPrompt = incRes.Text
		}
	}
	agent = agentForDisplay(rt, runtimeSID, agent)
	identityPrefix := prompt.BuildTurnIdentity(agent) + "\n" + prompt.BuildAvailableActionsBlock(agent, routableAgents)
	if batchInject != "" {
		identityPrefix += "\n\n" + batchInject
	}
	if injectMem {
		identityPrefix += "\n\n" + prompt.BuildMemoryInjection(memoryText)
	}
	if timeoutCtx := s.buildTimeoutContext(ctx, th, ch, agentNames); timeoutCtx != "" {
		identityPrefix += "\n\n" + timeoutCtx
	}
	if strings.TrimSpace(handoffNote) != "" {
		identityPrefix += "\n\n" + handoffNote
	}
	turnPrompt = identityPrefix + "\n\n" + turnPrompt
	// Record what actually reaches the runtime this turn: the turn prompt
	// always, plus the system prompt when a fresh session receives it.
	contextChars := int64(len([]rune(turnPrompt)))
	systemChars := int64(len([]rune(sysPrompt)))
	if needRebuild {
		contextChars += systemChars
	}
	contextPath := "incremental"
	if needRebuild {
		contextPath = "rebuild"
	}
	mainMT.setContext(contextPath, rebuildReason, contextChars, systemChars)
	s.mu.Lock()
	if maxSeenID > tc.lastPromptMsgID {
		tc.lastPromptMsgID = maxSeenID
	}
	s.mu.Unlock()

	mainMT.setPrepare(time.Since(prepStart))

	// The persisted auto-resume wake is consumed inside
	// runRuntimeWithProgress: node lookup, slot queueing, session
	// ensure/resume and history assembly all ran with wake_pending
	// intact, and the claim commits atomically with the run row right
	// before dispatch — a crash or insert failure can never strand the
	// wake, and a !stop landing anywhere still wins via the boundary
	// guards plus the in-progress stop check at the claim point. The
	// dispatch mark commits at the point of no return; the Discord
	// notice waits for proof the request actually reached the executor.
	rawReply, resolvedSID, usageJSON, runID, wakeClaimed, err := s.runRuntimeWithProgress(ctx, tc, th, agent, rt, runtimeSID, turnPrompt, triggerMsgID, false, batchID, mainMT)
	lastRuntimeEnd = time.Now()
	if err != nil {
		// The wake's re-arm/freeze pairing committed atomically inside
		// runRuntimeWithProgress via the store's completion APIs — a
		// provable non-delivery re-hangs the wake, an ambiguous outcome
		// freezes the thread, and nothing here can split the two writes.
		if errors.Is(err, errOutcomeWakeRefused) || errors.Is(err, errOutcomeWakeDeferred) || errors.Is(err, errDispatchVetoed) {
			// A human boundary, an in-progress !stop, or the dispatch
			// gate vetoed the turn — stop the chain quietly; the wake
			// record is either cleared by the boundary, re-armed above,
			// or still pending for the post-stop rescan.
			return turnOutcome{stop: true}
		}
		s.mu.Lock()
		alreadyContextRetried := tc.contextRetryAgent == agent.ID
		s.mu.Unlock()
		// node.ErrTurnNotSent proves the run_turn request never reached
		// the wire — the connection was already closed before the write
		// was attempted — so the turn produced no remote side effects
		// and is safe to requeue. The cause is read from the error
		// chain, never from a timeout flag: a send killed by the turn's
		// own deadline wraps context.DeadlineExceeded and must fail
		// instead of requeueing forever. Every possibly-delivered
		// outcome (ErrTurnOutcomeUnknown, in-flight disconnects,
		// ordinary failures) keeps its existing handling below.
		if ctx.Err() == nil && errors.Is(err, node.ErrTurnNotSent) && dagNotSentConnCaused(err) {
			if wakeClaimed {
				// A claimed wake's own re-arm already committed inside
				// completeTurnRun: requeueing the chain would park a
				// second driver on the dead node and double-fire the
				// recovery next to the pending wake. End the chain —
				// the wake record owns the retry.
				return turnOutcome{stop: true}
			}
			return requeueUnsentTurn()
		}
		if ctx.Err() == nil && contextLimitRetrySafe(err) && !alreadyContextRetried {
			invErr := s.store.InvalidateSessionRuntime(ctx, agent.ID, th.ID)
			if invErr == nil {
				s.mu.Lock()
				tc.contextRetryPending = true
				tc.contextRetryReason = "context_limit"
				s.mu.Unlock()
				return turnOutcome{nextAgentID: agent.ID, nextTriggerID: triggerMsgID, handoffNote: handoffNote}
			}
			s.logger.Warn("failed to invalidate context-limited session",
				"component", "scheduler",
				"thread_id", th.ID,
				"agent_id", agent.ID,
				"err", logging.Redact(invErr.Error()),
			)
		}
		return s.handleTurnError(ctx, th, agent, triggerMsgID, false, runID, err)
	}
	if resolvedSID != "" {
		runtimeSID = resolvedSID
	}

	// Clear auth health on success
	s.mu.Lock()
	delete(s.authErrors, agent.Runtime)
	s.mu.Unlock()

	newTurns, _ := s.store.IncrementThreadTurns(ctx, th.ID)
	th.TurnsUsed = newTurns

	_, _, _ = s.store.InsertMessage(ctx, store.Message{
		ThreadID:   th.ID,
		AuthorType: "agent",
		AuthorID:   agent.ID,
		Kind:       "speech",
		Content:    rawReply,
	})
	lastSeenMsgID := sess.LastSeenMsgID
	if maxSeenID > lastSeenMsgID {
		lastSeenMsgID = maxSeenID
	}
	nextTurns := sess.Turns + 1
	if needRebuild {
		nextTurns = 1
	}
	nextContextChars := sess.ContextChars + contextChars
	if needRebuild {
		nextContextChars = contextChars
	}
	_ = s.store.UpsertSession(ctx, store.Session{
		AgentID:          agent.ID,
		ThreadID:         th.ID,
		RuntimeSessionID: runtimeSID,
		PromptHash:       pHash,
		LastSeenMsgID:    lastSeenMsgID,
		MemHash:          pendingMemHash,
		BatchStable:      pendingBatchStable,
		BatchProg:        pendingBatchProg,
		Turns:            nextTurns,
		UpdatedAt:        s.nowTime().Unix(),
		ContextChars:     nextContextChars,
	})

	// Check human preemption BEFORE parsing/repair so interruptions always win.
	if preemptAgent, nextTrig, ok := s.checkHumanPreemption(ctx, th, ch, enabledAgents, routableAgents, maxSeenID); ok {
		cleanText, _, _, _ := prompt.ParseAction(rawReply)
		if m := s.getMessenger(); m != nil && strings.TrimSpace(cleanText) != "" {
			_, _ = m.SendAgentSpeech(ctx, th, agent, cleanText, "↳ 收到人类新指示，已切换处理")
		}
		_ = s.store.CompleteRun(ctx, runID, "done", "preempted", "", usageJSON, time.Now().Unix(), mainMT.runtimeDuration())
		_ = s.store.ResetThreadTurns(ctx, th.ID)
		s.mu.Lock()
		tc.consecutiveAgentID = ""
		tc.consecutiveCount = 0
		tc.dispatchRetryAgent = ""
		tc.dispatchRetryCount = 0
		s.mu.Unlock()
		return turnOutcome{nextAgentID: preemptAgent.ID, nextTriggerID: nextTrig}
	}

	cleanText, act, badge, parsedOK := prompt.ParseAction(rawReply)
	actionParse := ""
	if parsedOK {
		actionParse = "standard"
	} else if rClean, rAct, rBadge, repaired := prompt.RepairAction(rawReply); repaired {
		// Deterministic local repair: the action intent was unambiguous, so
		// no extra runtime turn is spent on a repair prompt.
		cleanText, act, badge, parsedOK = rClean, rAct, rBadge, true
		actionParse = "local"
	}
	if !parsedOK {
		// Trigger 1 repair turn. prepare_ms for the repair run covers the gap
		// since the main RunTurn returned: message/session persist, preemption
		// check, action parse, and repair prompt build.
		repairMT.setPrepare(time.Since(lastRuntimeEnd))
		repairReason := prompt.DiagnoseActionFailure(rawReply)
		repairPrompt := prompt.BuildTurnIdentity(agent) + "\n\n" + prompt.BuildActionRepairPrompt(agent, routableAgents, repairReason)
		repairReply, rSID, _, rRunID, _, rErr := s.runRuntimeWithProgress(ctx, tc, th, agent, rt, runtimeSID, repairPrompt, triggerMsgID, true, batchID, repairMT)
		lastRuntimeEnd = time.Now()
		if rSID != "" {
			runtimeSID = rSID
		}
		if rErr != nil && isOutcomeUnknown(rErr) && ctx.Err() == nil {
			_ = s.store.CompleteRun(context.Background(), runID, "done", "repair_unknown", "", usageJSON, time.Now().Unix(), mainMT.runtimeDuration())
			return s.handleTurnError(ctx, th, agent, triggerMsgID, true, rRunID, rErr)
		}
		// Check preemption again after repair turn
		if preemptAgent, nextTrig, ok := s.checkHumanPreemption(ctx, th, ch, enabledAgents, routableAgents, maxSeenID); ok {
			if m := s.getMessenger(); m != nil && strings.TrimSpace(cleanText) != "" {
				_, _ = m.SendAgentSpeech(ctx, th, agent, cleanText, "↳ 收到人类新指示，已切换处理")
			}
			_ = s.store.CompleteRun(ctx, runID, "done", "preempted", "", usageJSON, time.Now().Unix(), mainMT.runtimeDuration())
			_ = s.store.ResetThreadTurns(ctx, th.ID)
			s.mu.Lock()
			tc.consecutiveAgentID = ""
			tc.consecutiveCount = 0
			tc.dispatchRetryAgent = ""
			tc.dispatchRetryCount = 0
			s.mu.Unlock()
			return turnOutcome{nextAgentID: preemptAgent.ID, nextTriggerID: nextTrig}
		}
		if rErr == nil {
			_, act, badge, parsedOK = prompt.ParseAction(repairReply)
			if !parsedOK {
				// The repair turn already ran; a deterministic local fix of
				// its output is free and avoids the repair_failed fallback.
				if _, rAct2, rBadge2, repaired := prompt.RepairAction(repairReply); repaired {
					act, badge, parsedOK = rAct2, rBadge2, true
				}
			}
			if parsedOK {
				actionParse = "model"
			}
		}
	}
	mainMT.setActionParse(actionParse)

	if !parsedOK {
		if m := s.getMessenger(); m != nil {
			_, _ = m.SendAgentSpeech(ctx, th, agent, cleanText, "↳ 动作块缺失，转交默认 Agent")
			_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("Agent「%s」补回合后仍未输出合法动作块，已强制转交默认 Agent。", agent.Name))
		}
		_ = s.store.CompleteRun(ctx, runID, "done", "repair_failed", "", usageJSON, time.Now().Unix(), mainMT.runtimeDuration())
		if fallback := findAgentByIDOrFirst(ch.DefaultAgentID, routableAgents); fallback.ID != "" && fallback.ID != agent.ID {
			return turnOutcome{nextAgentID: fallback.ID}
		}
		return turnOutcome{stop: true}
	}

	if m := s.getMessenger(); m != nil {
		if _, sErr := m.SendAgentSpeech(ctx, th, agent, cleanText, badge); sErr != nil {
			s.logger.Warn("send agent speech failed",
				"component", "scheduler",
				"thread_id", th.ID,
				"run_id", runID,
				"agent_id", agent.ID,
				"err", logging.Redact(sErr.Error()),
			)
		}
	}
	_ = s.store.CompleteRun(ctx, runID, "done", act.Action, "", usageJSON, time.Now().Unix(), mainMT.runtimeDuration())

	if preemptAgent, nextTrig, ok := s.checkHumanPreemption(ctx, th, ch, enabledAgents, routableAgents, maxSeenID); ok {
		_ = s.store.ResetThreadTurns(ctx, th.ID)
		s.mu.Lock()
		tc.consecutiveAgentID = ""
		tc.consecutiveCount = 0
		tc.dispatchRetryAgent = ""
		tc.dispatchRetryCount = 0
		s.mu.Unlock()
		return turnOutcome{nextAgentID: preemptAgent.ID, nextTriggerID: nextTrig}
	}

	switch act.Action {
	case "report":
		// Final acceptance is gated on required automated verification for
		// the current workspace version — the same rule that guards push.
		// While checks are pending, failed, or the version is unknown the
		// thread and batch must not be marked done; progress is still
		// recorded and the reason is surfaced without blocking the slot.
		if s.workflow != nil {
			if passed, detail := s.workflow.RequiredGate(ctx, th, ch); !passed {
				pb := act.Batch
				if pb != nil {
					cp := *pb
					cp.Status = ""
					pb = &cp
				}
				s.applyActionBatch(ctx, th, ch, pb, "")
				_ = s.store.UpdateThreadStatus(ctx, th.ID, "open")
				if m := s.getMessenger(); m != nil {
					_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("已收到完成报告，但暂不标记 Thread/批次完成：%s。验证通过后可再次报告完成。", detail))
				}
				return turnOutcome{stop: true}
			}
			if len(act.Verify) > 0 {
				extraTasks, verr := prompt.ActionVerifyToStore(act.Verify)
				if verr != nil {
					_ = s.store.UpdateThreadStatus(ctx, th.ID, "open")
					if m := s.getMessenger(); m != nil {
						_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("动态验证配置无效，暂不标记 Thread/批次完成：%v", verr))
					}
					return turnOutcome{stop: true}
				}
				vreport, vok := s.workflow.VerifyTasksSync(ctx, th, th.WorkspacePath, "agent_verify", extraTasks)
				if !vok {
					pb := act.Batch
					if pb != nil {
						cp := *pb
						cp.Status = ""
						pb = &cp
					}
					s.applyActionBatch(ctx, th, ch, pb, "")
					_ = s.store.UpdateThreadStatus(ctx, th.ID, "open")
					if m := s.getMessenger(); m != nil {
						_ = m.SendSystemMessage(ctx, th, "已收到完成报告，但动态验证未通过，暂不标记 Thread/批次完成：\n"+vreport)
					}
					return turnOutcome{stop: true}
				}
				if strings.TrimSpace(vreport) != "" {
					if m := s.getMessenger(); m != nil {
						_ = m.SendSystemMessage(ctx, th, "动态验证已通过：\n"+vreport)
					}
				}
			}
		}
		_ = s.store.UpdateThreadStatus(ctx, th.ID, "done")
		s.applyActionBatch(ctx, th, ch, act.Batch, "")
		s.handleGitReportPush(ctx, th, ch, runID, cleanText)
		return turnOutcome{stop: true}

	case "ask":
		_ = s.store.UpdateThreadStatus(ctx, th.ID, "waiting_human")
		return turnOutcome{stop: true}

	case "silent":
		_ = s.store.UpdateThreadStatus(ctx, th.ID, "open")
		return turnOutcome{stop: true}

	case "continue":
		s.applyActionBatch(ctx, th, ch, act.Batch, "")
		return s.routeSelfTurn(ctx, tc, th, ch, agent, routableAgents)

	case "dispatch":
		// Structured task graph: validate the WHOLE spec up front (unknown
		// or disabled agents, dup/missing/self deps, cycles, oversized
		// graphs all reject before anything runs), persist it, and hand
		// execution to the DAG engine. The chain stops here; the engine
		// posts one aggregation and resumes the coordinator on completion.
		graphID, nTasks, derr := s.dispatchGraph(ctx, th, agent, routableAgents, act)
		if derr != nil {
			s.logger.Warn("dispatch rejected",
				"component", "scheduler", "thread_id", th.ID, "agent_id", agent.ID,
				"err", logging.Redact(derr.Error()))
			if errors.Is(derr, dag.ErrInvalidSpec) {
				s.mu.Lock()
				if tc.dispatchRetryAgent == agent.ID {
					tc.dispatchRetryCount++
				} else {
					tc.dispatchRetryAgent = agent.ID
					tc.dispatchRetryCount = 1
				}
				attempt := tc.dispatchRetryCount
				s.mu.Unlock()
				if attempt <= maxDispatchSpecRetries {
					s.postDAGNotice(ctx, th, fmt.Sprintf("任务图派发被拒绝：%v。已自动退回「%s」修正重派（第 %d/%d 次自动重试）。", derr, agent.Name, attempt, maxDispatchSpecRetries))
					return turnOutcome{
						nextAgentID: agent.ID,
						handoffNote: fmt.Sprintf("[系统: 任务图派发被拒绝]\n原因：%v\n\n请修正任务定义（例如检查 goal 长度上限 %d 字、任务 ID、依赖关系、Agent 名称、node/pool/reviewer/verify 配置等）后重新输出 dispatch 动作块，或改用 handoff 串行协作。当前为第 %d/%d 次自动重试。", derr, dag.MaxGoalRunes, attempt, maxDispatchSpecRetries),
					}
				}
				s.mu.Lock()
				tc.dispatchRetryAgent = ""
				tc.dispatchRetryCount = 0
				s.mu.Unlock()
				_ = s.store.UpdateThreadStatus(ctx, th.ID, "waiting_human")
				s.postDAGNotice(ctx, th, fmt.Sprintf("任务图派发被拒绝：%v。已自动重试 %d 次仍未通过，已暂停并等待人类介入。", derr, maxDispatchSpecRetries))
				return turnOutcome{stop: true}
			}
			s.mu.Lock()
			tc.dispatchRetryAgent = ""
			tc.dispatchRetryCount = 0
			s.mu.Unlock()
			s.postDAGNotice(ctx, th, fmt.Sprintf("任务图派发被拒绝：%v。请修正任务定义后重试，或改用 handoff 串行协作。", derr))
			return turnOutcome{stop: true}
		}
		s.mu.Lock()
		tc.dispatchRetryAgent = ""
		tc.dispatchRetryCount = 0
		s.mu.Unlock()
		s.postDAGNotice(ctx, th, fmt.Sprintf("任务图 `%s` 已启动：%d 个任务将按依赖关系调度（只读任务并行、写任务互斥），全部结束后汇总给「%s」。", graphID, nTasks, agent.Name))
		return turnOutcome{stop: true}

	case "handoff":
		target := findAgentByName(act.To, routableAgents)
		if target.ID == "" {
			// Persist batch progress before falling back so blocking evidence is
			// not lost — but strip status: a failed handoff must never close the
			// batch, that decision belongs to the intended recipient.
			if act.Batch != nil {
				pb := *act.Batch
				pb.Status = ""
				s.applyActionBatch(ctx, th, ch, &pb, "")
			}
			reason := "不存在或未启用"
			if unavailable := findAgentByName(act.To, enabledAgents); unavailable.ID != "" {
				reason = fmt.Sprintf("不在当前执行节点 `%s`", node.NormalizeNodeID(th.NodeID))
			}
			if m := s.getMessenger(); m != nil {
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("handoff 目标「%s」%s，已转交默认 Agent。", act.To, reason))
			}
			if fallback := findAgentByIDOrFirst(ch.DefaultAgentID, routableAgents); fallback.ID != "" && fallback.ID != agent.ID {
				return turnOutcome{nextAgentID: fallback.ID}
			}
			return turnOutcome{stop: true}
		}
		if target.ID == agent.ID {
			s.applyActionBatch(ctx, th, ch, act.Batch, "")
			return s.routeSelfTurn(ctx, tc, th, ch, agent, routableAgents)
		}
		s.applyActionBatch(ctx, th, ch, act.Batch, target.ID)
		s.mu.Lock()
		tc.consecutiveAgentID = target.ID
		tc.consecutiveCount = 1
		s.mu.Unlock()

		// Automated verification: a code-producing agent (non-plan mode)
		// handing off to a read-only reviewer/planner (plan mode) triggers the
		// channel's configured checks in parallel with the review turn. Runs
		// execute on the bound node without occupying an agent slot. The
		// status note is attached to every handoff so downstream agents
		// (reviewer AND planner) see verification state without extra turns.
		var verifyNote string
		if s.workflow != nil {
			if agent.Mode != "plan" && target.Mode == "plan" {
				res := s.workflow.Trigger(ctx, th, ch, runID, "handoff")
				switch {
				case res.Failed != "":
					// Probe/infrastructure failures are user-visible: an old
					// worker or offline node must never silently skip checks.
					s.logger.Warn("workflow verification failed to start",
						"component", "scheduler", "thread_id", th.ID,
						"err", logging.Redact(res.Failed))
					if m := s.getMessenger(); m != nil {
						_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("⚠️ 自动化验证未能启动：%s", res.Failed))
					}
				case res.Started+res.Reused > 0:
					s.logger.Info("workflow verification triggered",
						"component", "scheduler", "thread_id", th.ID, "node_id", th.NodeID,
						"started", res.Started, "reused", res.Reused)
				}
			}
			verifyNote = s.workflow.Note(ctx, th, ch)
			if len(act.Verify) > 0 {
				extraTasks, verr := prompt.ActionVerifyToStore(act.Verify)
				if verr != nil {
					if m := s.getMessenger(); m != nil {
						_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("⚠️ 动态验证参数无效：%v", verr))
					}
				} else {
					res := s.workflow.TriggerExtra(ctx, th, ch, runID, "agent_verify", extraTasks)
					switch {
					case res.Failed != "":
						s.logger.Warn("dynamic workflow verification failed to start",
							"component", "scheduler", "thread_id", th.ID,
							"err", logging.Redact(res.Failed))
						if m := s.getMessenger(); m != nil {
							_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("⚠️ 动态验证未能启动：%s", res.Failed))
						}
					case res.Started+res.Reused > 0:
						s.logger.Info("dynamic workflow verification triggered",
							"component", "scheduler", "thread_id", th.ID, "node_id", th.NodeID,
							"started", res.Started, "reused", res.Reused)
						names := make([]string, 0, len(extraTasks))
						for _, t := range extraTasks {
							names = append(names, t.Name)
						}
						line := fmt.Sprintf("[系统: 动态验证已触发] %s（已启动 %d，复用 %d）",
							strings.Join(names, "、"), res.Started, res.Reused)
						if verifyNote != "" {
							verifyNote += "\n" + line
						} else {
							verifyNote = line
						}
					}
				}
			}
		}
		handoffNote := s.buildHandoffGitNote(ctx, th, ch)
		if verifyNote != "" {
			if handoffNote != "" {
				handoffNote += "\n\n"
			}
			handoffNote += verifyNote
		}
		return turnOutcome{
			nextAgentID: target.ID,
			handoffNote: handoffNote,
		}
	}

	return turnOutcome{stop: true}
}

// applyActionBatch persists optional batch fields from a handoff/report action.
// ownerAgentID non-empty enables batch creation (handoff target becomes the
// batch owner); report passes "" so only progress/status apply to the active
// batch. A new active batch atomically cancels prior ones in the store.
// A batch may only reach status "done" after required automated verification
// passes on the current workspace version; "cancelled" is always allowed.
func (s *Scheduler) applyActionBatch(ctx context.Context, th store.Thread, ch store.Channel, b *prompt.ActionBatch, ownerAgentID string) {
	if b == nil {
		return
	}
	goal := strings.TrimSpace(b.Goal)
	progress := strings.TrimSpace(b.Progress)
	status := strings.ToLower(strings.TrimSpace(b.Status))
	wantsStatus := status == "done" || status == "cancelled"
	if wantsStatus && status == "done" && s.workflow != nil {
		if passed, detail := s.workflow.RequiredGate(ctx, th, ch); !passed {
			wantsStatus = false
			if m := s.getMessenger(); m != nil {
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("批次未标记完成：%s。验证通过后可再次报告完成。", detail))
			}
		}
	}
	if goal == "" && progress == "" && !wantsStatus {
		return
	}

	var batchID string
	if goal != "" && ownerAgentID != "" {
		nb := store.ThreadBatch{
			ID:           fmt.Sprintf("batch-%d", time.Now().UnixNano()),
			ThreadID:     th.ID,
			Goal:         goal,
			Scope:        strings.TrimSpace(b.Scope),
			Acceptance:   strings.TrimSpace(b.Acceptance),
			OwnerAgentID: ownerAgentID,
			Status:       "active",
		}
		if err := s.store.CreateThreadBatch(ctx, nb); err != nil {
			s.logger.Warn("create thread batch failed",
				"component", "scheduler",
				"thread_id", th.ID,
				"err", logging.Redact(err.Error()),
			)
			if m := s.getMessenger(); m != nil {
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("批次创建失败：%v", err))
			}
			return
		}
		batchID = nb.ID
	} else if cur, err := s.store.ActiveThreadBatch(ctx, th.ID); err == nil {
		batchID = cur.ID
	}

	if batchID == "" {
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, "批次字段已忽略：当前 Thread 没有活动批次（新批次只能通过带 goal 的 handoff 创建）。")
		}
		return
	}
	if progress != "" {
		if err := s.store.UpdateThreadBatchProgress(ctx, batchID, progress); err != nil {
			s.logger.Warn("update thread batch progress failed",
				"component", "scheduler", "thread_id", th.ID, "batch_id", batchID,
				"err", logging.Redact(err.Error()))
		}
	}
	if wantsStatus {
		if err := s.store.SetThreadBatchStatus(ctx, batchID, status); err != nil {
			s.logger.Warn("update thread batch status failed",
				"component", "scheduler", "thread_id", th.ID, "batch_id", batchID,
				"err", logging.Redact(err.Error()))
		}
	}
}

func (s *Scheduler) collectDiff(ctx context.Context, nodeID, wsPath, baseRef string, maxBytes int) (workspace.DiffSummary, error) {
	if s.nodeExecOverride != nil {
		exec, err := s.nodeExecOverride(nodeID)
		if err != nil {
			return workspace.DiffSummary{}, err
		}
		return exec.CollectDiff(ctx, wsPath, baseRef, maxBytes)
	}
	if nm := s.getNodeMgr(); nm != nil {
		exec, err := nm.Get(nodeID)
		if err != nil {
			return workspace.DiffSummary{}, err
		}
		return exec.CollectDiff(ctx, wsPath, baseRef, maxBytes)
	}
	return workspace.CollectDiff(ctx, wsPath, baseRef, maxBytes)
}

// collectDiffSummary is the patch-free variant for consumers that only need
// status/commits/stat (handoff notes), avoiding full patch generation on both
// local and remote workers.
func (s *Scheduler) collectDiffSummary(ctx context.Context, nodeID, wsPath, baseRef string) (workspace.DiffSummary, error) {
	if nm := s.getNodeMgr(); nm != nil {
		exec, err := nm.Get(nodeID)
		if err != nil {
			return workspace.DiffSummary{}, err
		}
		return exec.CollectDiffSummary(ctx, wsPath, baseRef)
	}
	return workspace.CollectDiffSummary(ctx, wsPath, baseRef)
}

func (s *Scheduler) gitCoAuthorEnabled(ctx context.Context) bool {
	if s == nil || s.store == nil {
		return false
	}
	val, ok := s.store.GetSetting(ctx, workspace.GitCoAuthorSettingKey)
	return workspace.IsGitCoAuthorEnabledSetting(val, ok)
}

// buildTimeoutContext returns a continuation hint when the thread's latest run
// ended in a turn timeout, so the next agent can reconcile batch progress and
// workspace state before continuing. Empty when the latest run is not a timeout.
func (s *Scheduler) buildTimeoutContext(ctx context.Context, th store.Thread, ch store.Channel, agentNames map[string]string) string {
	runs, err := s.store.ListRuns(ctx, th.ID, 1)
	if err != nil || len(runs) == 0 || runs[0].ErrorMsg != "turn timeout" {
		return ""
	}
	r := runs[0]
	agentLabel := agentNames[r.AgentID]
	if agentLabel == "" {
		agentLabel = r.AgentID
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "[系统: 上一回合超时中断]\n- 中断运行：%s（%s，开始于 %s）",
		r.ID, agentLabel, time.Unix(r.StartedAt, 0).Format("2006-01-02 15:04:05"))
	if gitNote := s.buildHandoffGitNote(ctx, th, ch); gitNote != "" {
		sb.WriteString("\n" + gitNote)
	}
	sb.WriteString("\n请先核对上方批次进度与工作区改动，确认已完成步骤后从未完成处继续，避免重复执行。")
	return sb.String()
}

func (s *Scheduler) buildHandoffGitNote(ctx context.Context, th store.Thread, _ store.Channel) string {
	if th.WorkspaceType != "worktree" || th.WorkspacePath == "" || strings.TrimSpace(th.NodeID) == "" {
		return ""
	}
	diff, err := s.collectDiffSummary(ctx, th.NodeID, th.WorkspacePath, th.BaseRef)
	if err != nil {
		return ""
	}
	var parts []string
	if diff.DirtyStatus != "" {
		parts = append(parts, "git status:\n"+diff.DirtyStatus)
	}
	if diff.Commits != "" {
		parts = append(parts, "commits:\n"+diff.Commits)
	}
	if diff.Stat != "" {
		parts = append(parts, "diff --stat:\n"+diff.Stat)
	}
	if len(parts) == 0 {
		return "[系统交棒附注] 当前工作区相对基准分支暂无代码变更。"
	}
	return "[系统交棒附注 - 工作区变更现状]\n" + strings.Join(parts, "\n\n")
}

func (s *Scheduler) routeSelfTurn(ctx context.Context, tc *threadCtrl, th store.Thread, ch store.Channel, agent store.Agent, routableAgents []store.Agent) turnOutcome {
	s.mu.Lock()
	if tc.consecutiveAgentID == agent.ID {
		tc.consecutiveCount++
	} else {
		tc.consecutiveAgentID = agent.ID
		tc.consecutiveCount = 1
	}
	count := tc.consecutiveCount
	s.mu.Unlock()

	if count >= 4 {
		if m := s.getMessenger(); m != nil {
			_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("Agent「%s」连续运行已达上限（%d 次），强制转交默认 Agent。", agent.Name, count))
		}
		if fallback := findAgentByIDOrFirst(ch.DefaultAgentID, routableAgents); fallback.ID != "" && fallback.ID != agent.ID {
			s.mu.Lock()
			tc.consecutiveAgentID = fallback.ID
			tc.consecutiveCount = 1
			s.mu.Unlock()
			return turnOutcome{nextAgentID: fallback.ID}
		}
		return turnOutcome{stop: true}
	}
	return turnOutcome{nextAgentID: agent.ID}
}

func (s *Scheduler) checkHumanPreemption(ctx context.Context, th store.Thread, ch store.Channel, enabled, routable []store.Agent, triggerMsgID int64) (store.Agent, int64, bool) {
	afterID := triggerMsgID
	if th.ResetSeq > afterID {
		afterID = th.ResetSeq
	}
	if th.CancelSeq > afterID {
		// Messages at/below cancel_seq were cancelled by an explicit stop:
		// their mentions must never steer agent selection or replay work.
		afterID = th.CancelSeq
	}
	msgs, err := s.store.ListMessagesSince(ctx, th.ID, afterID, "human")
	if err != nil || len(msgs) == 0 {
		return store.Agent{}, 0, false
	}

	// Merge batch: pick last explicit mention (role <@&id> or @Name/@ID) across all queued human messages.
	var picked store.Agent
	hasDispatchableMessage := false
	for _, msg := range msgs {
		explicit := s.explicitTargetAgent(ctx, msg.Content, enabled)
		if explicit.ID == "" {
			hasDispatchableMessage = true
			continue
		}
		if target := findAgentByID(explicit.ID, routable); target.ID != "" {
			picked = target
			hasDispatchableMessage = true
		}
	}
	if !hasDispatchableMessage {
		return store.Agent{}, 0, false
	}
	if picked.ID == "" {
		picked = findAgentByIDOrFirst(ch.DefaultAgentID, routable)
	}
	return picked, msgs[len(msgs)-1].ID, picked.ID != ""
}

func agentTextCoversCommits(reportText, commits string) bool {
	haystack := strings.ToLower(strings.Join(strings.Fields(reportText), " "))
	if haystack == "" {
		return false
	}
	covered := false
	for _, line := range strings.Split(commits, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		id := strings.ToLower(fields[0])
		subject := strings.ToLower(strings.Join(strings.Fields(strings.TrimPrefix(line, fields[0])), " "))
		if !strings.Contains(haystack, id) && (subject == "" || !strings.Contains(haystack, subject)) {
			return false
		}
		covered = true
	}
	return covered
}

func (s *Scheduler) runRuntimeWithProgress(
	ctx context.Context,
	tc *threadCtrl,
	th store.Thread,
	agent store.Agent,
	rt runtime.Runtime,
	sessionID string,
	turnPrompt string,
	triggerMsgID int64,
	isRepair bool,
	batchID string,
	mt *turnMetrics,
) (reply, resolvedSID, usageJSON, runID string, wakeClaimed bool, err error) {
	if mt == nil {
		mt = &turnMetrics{}
	}
	runID = fmt.Sprintf("run-%d", time.Now().UnixNano())
	startedAt := time.Now()
	logw := newRunLogWriter(s.logDir, runID, th, agent, triggerMsgID, isRepair, startedAt, s.logger)
	defer logw.close()
	logPath := logw.path

	run := store.Run{
		ID:           runID,
		ThreadID:     th.ID,
		AgentID:      agent.ID,
		TriggerMsgID: triggerMsgID,
		IsRepair:     isRepair,
		Status:       "running",
		StartedAt:    startedAt.Unix(),
		LogPath:      logPath,
		BatchID:      batchID,
	}

	// Consume the persisted outcome wake at the last possible moment,
	// under the same mutex that serializes !stop: a stop evaluation in
	// flight defers the claim (the wake stays pending for the post-stop
	// rescan), and the claim itself commits atomically with the run row
	// so a crash or insert failure can never strand it. Only the FIRST
	// turn of a wake chain carries claimWake; handoffs and repair turns
	// see it already consumed.
	s.mu.Lock()
	wakeToClaim := tc.claimWake
	if wakeToClaim {
		if tc.stopInProgress {
			tc.claimWake = false
			s.mu.Unlock()
			return "", "", "", runID, false, errOutcomeWakeDeferred
		}
		tc.claimWake = false
		// wakePreClaimAborts is deliberately NOT reset here: the budget
		// only clears once the claim transaction commits (below) or a
		// different wake identity starts aborting. Resetting before the
		// attempt let persistent claim/insert failures loop forever.
	}
	s.mu.Unlock()

	if wakeToClaim {
		claimed, cerr := s.store.ClaimOutcomeWakeAndCreateRun(ctx, th.ID, run)
		if cerr != nil {
			s.logger.Warn("claim outcome wake failed",
				"component", "scheduler", "thread_id", th.ID,
				"err", logging.Redact(cerr.Error()))
			// The transaction rolled back — the wake is still pending.
			// Restore the in-memory flag so chain-end accounting counts
			// this as an unconsumed wake bounded by the abort cap.
			s.mu.Lock()
			tc.claimWake = true
			s.mu.Unlock()
			return "", "", "", runID, false, fmt.Errorf("claim outcome wake %s: %w", th.ID, cerr)
		}
		if !claimed {
			return "", "", "", runID, false, errOutcomeWakeRefused
		}
		wakeClaimed = true
		// The abort budget is deliberately NOT reset at claim commit:
		// a claim whose dispatch mark then keeps failing must keep
		// accumulating against the same wake. The reset happens at the
		// dispatch point of no return instead — the true takeover.
	} else if err := s.store.CreateRun(ctx, run); err != nil {
		s.logger.Error("failed to record run before starting runtime",
			"component", "scheduler",
			"thread_id", th.ID,
			"run_id", runID,
			"agent_id", agent.ID,
			"err", logging.Redact(err.Error()),
		)
		return "", "", "", runID, false, fmt.Errorf("record run %s: %w", runID, err)
	}
	s.logger.Info("run started",
		"component", "scheduler",
		"thread_id", th.ID,
		"run_id", runID,
		"agent_id", agent.ID,
		"agent_name", agent.Name,
		"runtime", agent.Runtime,
		"is_repair", isRepair,
		"trigger_msg_id", triggerMsgID,
	)

	// Pauseable timeout timer
	timeoutMin := s.store.GetSettingInt(ctx, "turn_timeout_min", 15)
	timeoutDur := time.Duration(timeoutMin) * time.Minute
	if s.turnTimeout > 0 {
		timeoutDur = s.turnTimeout
	}
	turnCtx, cancelTurn := context.WithCancel(ctx)
	defer cancelTurn()

	var pauseMu sync.Mutex
	paused := false
	remaining := timeoutDur
	lastTick := time.Now()
	timedOut := false

	stopTicker := make(chan struct{})
	go func() {
		tk := time.NewTicker(500 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-stopTicker:
				return
			case now := <-tk.C:
				pauseMu.Lock()
				if !paused {
					remaining -= now.Sub(lastTick)
					if remaining <= 0 {
						timedOut = true
						pauseMu.Unlock()
						cancelTurn()
						return
					}
				}
				lastTick = now
				pauseMu.Unlock()
			}
		}
	}()
	defer close(stopTicker)

	s.mu.Lock()
	tc.activeRunID = runID
	tc.activeSessionID = sessionID
	tc.activeRuntime = rt
	s.mu.Unlock()

	coAuthorEnabled := s.gitCoAuthorEnabled(ctx)
	var turnDone atomic.Bool
	turnCtx = runtime.WithTurnMeta(turnCtx, runtime.TurnMeta{
		RunID:              runID,
		ThreadID:           th.ID,
		GitCoAuthorEnabled: &coAuthorEnabled,
		OnMCPPrepare: func(st runtime.MCPPrepareStats) {
			mt.setMCP(st)
		},
		IsBypass: func() bool {
			s.mu.Lock()
			defer s.mu.Unlock()
			return tc.bypassApproval
		},
		BypassState: func() (bool, uint64) {
			s.mu.Lock()
			defer s.mu.Unlock()
			return tc.bypassApproval, tc.bypassSeq
		},
		OnApprovalWait: func(waiting bool) {
			if turnDone.Load() {
				return
			}
			mt.onApprovalWait(waiting, time.Now())
			pauseMu.Lock()
			now := time.Now()
			if !paused && waiting {
				remaining -= now.Sub(lastTick)
			}
			paused = waiting
			lastTick = now
			pauseMu.Unlock()

			s.mu.Lock()
			tc.waitingApproval = waiting
			if waiting {
				tc.waitReason = "等待人类审批"
			} else {
				tc.waitReason = ""
			}
			s.mu.Unlock()
			if waiting {
				s.logger.Info("run waiting for approval",
					"component", "scheduler",
					"thread_id", th.ID,
					"run_id", runID,
					"agent_id", agent.ID,
					"runtime", agent.Runtime,
				)
				_ = s.store.UpdateRunStatus(context.Background(), runID, "waiting_approval", 0)
			} else {
				s.logger.Info("run approval resolved",
					"component", "scheduler",
					"thread_id", th.ID,
					"run_id", runID,
					"agent_id", agent.ID,
					"runtime", agent.Runtime,
				)
				_ = s.store.UpdateRunStatus(context.Background(), runID, "running", 0)
			}
		},
	})

	pg := newTurnProgress(s, tc, th, agent, runID)
	// wakeNoticeArm is set only when a claimed wake's dispatch mark
	// commits; from then on the first runtime event (proof the worker
	// actually received the turn) or a clean RunTurn return emits the
	// recovery notice exactly once. A pre-wire drop re-arms the wake
	// and stays silent — the attempt that truly takes over notifies.
	// The notice is additionally gated on THIS turn still being live:
	// a !stop/!reset/shutdown cancel or a turn timeout cancels turnCtx,
	// and a late event or post-cancel response must never emit a
	// "recovery succeeded" claim for a turn the human already stopped.
	var wakeNoticeArm atomic.Bool
	var wakeNoticeOnce sync.Once
	emitWakeNotice := func() {
		if !wakeNoticeArm.Load() || turnCtx.Err() != nil {
			return
		}
		wakeNoticeOnce.Do(func() { s.sendOutcomeWakeNotice(th) })
	}
	var runStart time.Time
	sawToolEvent := false
	onEvent := func(ev runtime.Event) {
		emitWakeNotice()
		logw.event(ev)
		if ev.Kind == "text" {
			mt.markFirstEvent(time.Now(), runStart)
		}
		switch ev.Kind {
		case "session_id":
			resolvedSID = ev.Text
			s.mu.Lock()
			tc.activeSessionID = ev.Text
			s.mu.Unlock()
		case "usage":
			usageJSON = ev.Text
		case "tool", "plan", "text", "notice":
			if ev.Kind == "tool" {
				sawToolEvent = true
			}
			if isRepair {
				return
			}
			pg.onEvent(ev)
		}
	}

	runStart = time.Now()
	if s.preRunTurnHook != nil {
		s.preRunTurnHook()
	}

	// Dispatch gate: re-check cancel/stop AFTER the hook and BEFORE
	// RunTurn. The run row (and for a wake, the claim) committed
	// earlier, so without this a !stop landing anywhere in the prep or
	// hook window could still see its request written to the wire.
	// ctx.Err() covers stops/resets/shutdown that already invoked
	// tc.cancel; stopInProgress covers the window where StopThread has
	// committed its boundary but has not yet reached cancel().
	vetoErr := ctx.Err()
	if vetoErr == nil {
		s.mu.Lock()
		if tc.stopInProgress {
			vetoErr = errDispatchVetoed
		}
		s.mu.Unlock()
	}
	if vetoErr == nil && wakeClaimed {
		// Point of no return for the persisted wake: from here the
		// request may reach the executor, so the dispatch mark must be
		// committed BEFORE RunTurn — a crash afterwards can then never
		// be mistaken for a provably-undispatched claim. A failed mark
		// or a superseded claim vetoes the turn: running on a stale
		// note could double-apply remote side effects. The recovery
		// notice is NOT sent here — dispatch commitment only means the
		// request MAY reach the wire; it fires once the turn proves it
		// actually did (first event or clean return).
		marked, merr := s.store.MarkOutcomeWakeDispatching(ctx, th.ID, runID)
		switch {
		case merr != nil:
			s.logger.Warn("mark outcome wake dispatching failed",
				"component", "scheduler", "thread_id", th.ID, "run_id", runID,
				"err", logging.Redact(merr.Error()))
			if ctx.Err() != nil {
				// The turn context died alongside the write — a cancel,
				// not a store fault. Keep the veto shape so the wake is
				// still re-armed when no human boundary forbids it, but
				// skip the abort budget: it bounds persistent write
				// failures, not cancellations.
				vetoErr = fmt.Errorf("%w: %w", errDispatchVetoed, ctx.Err())
			} else {
				vetoErr = fmt.Errorf("%w: %w: %v", errDispatchVetoed, errWakeDispatchMark, merr)
			}
		case !marked:
			vetoErr = errOutcomeWakeRefused
		default:
			// Dispatch committed — the wake actually took over, so the
			// pre-dispatch abort budget for this wake identity resets.
			s.mu.Lock()
			tc.wakePreClaimAborts = 0
			tc.wakeAbortNoteID = 0
			s.mu.Unlock()
			wakeNoticeArm.Store(true)
		}
	}
	runTurnInvoked := false
	var verdict *runTurnVerdictState
	if vetoErr == nil {
		// A claimed wake installs the response-receipt hook: any genuine
		// worker reply — clean result, plain error, auth_required or
		// outcome_unknown — proves the request reached the executor, so
		// the recovery notice fires on receipt even when the turn ends
		// in an error with no runtime events. It shares emitWakeNotice's
		// once-guard with the first-event and clean-return paths; local
		// runtimes ignore the context value entirely.
		runCtx := turnCtx
		if wakeClaimed {
			runCtx = node.WithRunTurnResponse(runCtx, emitWakeNotice)
		}
		// Structured verdict on EVERY turn — not just claimed wakes: any
		// serial turn can hit a worker-attested outcome_unknown on a live
		// connection, and the 'online' protection must be durable before
		// RunTurn returns, before cancel cleanup and before finalize.
		verdict = &runTurnVerdictState{}
		runCtx = node.WithRunTurnVerdict(runCtx, s.watchRunTurnVerdict(runID, verdict))
		// preRunTurnEvalHook marks the last provably-pre-delivery point:
		// tests land a disconnect here to exercise the not-sent requeue
		// path. It fires only when the dispatch gate actually lets the
		// turn reach RunTurn.
		if preRunTurnEvalHook != nil {
			preRunTurnEvalHook()
		}
		runTurnInvoked = true
		reply, err = rt.RunTurn(runCtx, sessionID, turnPrompt, onEvent)
		turnDone.Store(true)
		s.mu.Lock()
		if tc.waitingApproval {
			tc.waitingApproval = false
			tc.waitReason = ""
		}
		s.mu.Unlock()
		if err == nil {
			// A clean return proves end-to-end execution even when the
			// runtime emitted no events — the notice is still owed once.
			emitWakeNotice()
		}
	} else {
		err = vetoErr
	}

	// dispatchPhase is the structured, error-text-free record of how far
	// this turn's request provably progressed toward the executor,
	// persisted on the run row so startup recovery never has to infer
	// delivery from error_msg. 'pre_wire' requires positive proof —
	// RunTurn was never invoked (a dispatch veto) or the error is a
	// typed non-delivery (node offline / send failure). An in-flight
	// disconnect or outcome_unknown chain proves the request WAS
	// written, and everything else stays 'sent': unknown delivery must
	// freeze on recovery, never replay.
	dispatchPhase := store.RunDispatchSent
	if !runTurnInvoked || provableNonDelivery(err) {
		dispatchPhase = store.RunDispatchPreWire
	}
	// Single end timestamp for duration_ms, runtime_ms and the approval-wait
	// close so the three can never disagree by a millisecond boundary.
	runEnd := time.Now()
	durMs := runEnd.Sub(startedAt).Milliseconds()
	mt.setRuntime(runEnd.Sub(startedAt))
	mt.closeApprovalWait(runEnd)

	pg.stop()

	pauseMu.Lock()
	isTimedOut := timedOut
	pauseMu.Unlock()

	if err != nil {
		// Structured verdict BEFORE classification: a trusted online
		// anomaly (matched worker outcome_unknown, or a local runtime's
		// own attestation) gets its durable record + 'online' mark
		// (re)attempted here — after RunTurn returned but before cancel
		// cleanup, the finalize write, notification and the terminal
		// status — and it outranks the turn timeout. Only a human stop
		// boundary (ctx.Err()) still wins below.
		onlineAnomaly := s.turnOnlineAnomaly(runID, verdict, err)
		status := "failed"
		errMsg := err.Error()
		retErr := err
		classErr := err
		if (onlineAnomaly || isOutcomeUnknown(err)) && ctx.Err() == nil {
			// A turn that timed out AND lost contact with the worker is not a
			// clean timeout: the remote side may have executed, so it must go
			// through manual verification instead of auto-continuation. A
			// matched online anomaly likewise outranks isTimedOut: the
			// attested verdict — not the surfaced deadline — decides.
			status = "outcome_unknown"
			if onlineAnomaly {
				// The trusted anomaly always supplies its own attested
				// text — even when the surfaced error already reads
				// outcome_unknown (e.g. an unconfirmed-cancel verdict
				// from the transport): the worker's marker, not the
				// transport wrapper, is the judgment callers freeze on.
				classErr = verdict.anomalyError(err)
				retErr = classErr
				errMsg = classErr.Error()
			}
		} else if isTimedOut {
			errMsg = "turn timeout"
			retErr = fmt.Errorf("单回合已超时（%d 分钟），可在系统设置中调大单回合超时时间", timeoutMin)
			// A definitive pre-send disconnect verdict outranks the
			// deadline flag: the request provably never reached the
			// wire, so the caller's ErrTurnNotSent check must still see
			// the chain — masking it as a plain timeout would turn a
			// recoverable unsent attempt into a failure. Deadline- or
			// cancel-killed sends keep the timeout verdict: requeueing
			// those would loop claim→timeout→requeue forever.
			if errors.Is(err, node.ErrTurnNotSent) && dagNotSentConnCaused(err) {
				retErr = err
			}
		} else if errors.Is(err, runtime.ErrAuthRequired) {
			errMsg = "auth_required"
		} else if ctx.Err() != nil || errors.Is(err, errDispatchVetoed) {
			s.mu.Lock()
			shutting := s.shuttingDown
			s.mu.Unlock()
			if shutting {
				status = "interrupted"
			} else {
				status = "cancelled"
			}
		}
		s.completeTurnRun(context.Background(), th, triggerMsgID, wakeClaimed,
			store.RunCompletion{
				ID:            runID,
				ThreadID:      th.ID,
				Status:        status,
				ErrMsg:        errMsg,
				TokenUsage:    usageJSON,
				EndedAt:       time.Now().Unix(),
				DurationMs:    durMs,
				DispatchPhase: dispatchPhase,
			}, classErr, verdict)
		_ = s.store.SetRunMetrics(context.Background(), runID, mt.snapshot())
		logw.finish(status, errMsg, durMs)
		s.logger.Info("run finished",
			"component", "scheduler",
			"thread_id", th.ID,
			"run_id", runID,
			"agent_id", agent.ID,
			"runtime", agent.Runtime,
			"status", status,
			"duration_ms", durMs,
			"timed_out", isTimedOut,
			"error", logging.Redact(errMsg),
		)
		if sawToolEvent && retErr != nil {
			retErr = &sideEffectTurnError{err: retErr}
		}
		return "", resolvedSID, usageJSON, runID, wakeClaimed, retErr
	}

	if isRepair {
		_ = s.store.CompleteRunDetailed(context.Background(), store.RunCompletion{
			ID:            runID,
			ThreadID:      th.ID,
			Status:        "done",
			Action:        "repair",
			TokenUsage:    usageJSON,
			EndedAt:       time.Now().Unix(),
			DurationMs:    durMs,
			DispatchPhase: dispatchPhase,
		})
		_ = s.store.SetRunMetrics(context.Background(), runID, mt.snapshot())
	}
	logw.finish("done", "", durMs)
	s.logger.Info("run finished",
		"component", "scheduler",
		"thread_id", th.ID,
		"run_id", runID,
		"agent_id", agent.ID,
		"runtime", agent.Runtime,
		"status", "done",
		"duration_ms", durMs,
		"timed_out", isTimedOut,
	)
	return reply, resolvedSID, usageJSON, runID, wakeClaimed, nil
}

// runTurnVerdictState tracks the structured worker verdict observed for
// one run_turn call and the persistence state of its online-anomaly
// protection. The verdict callback runs on the worker connection's read
// loop; the scheduler goroutine reads it after RunTurn returns.
type runTurnVerdictState struct {
	mu      sync.Mutex
	online  bool
	errMsg  string
	marked  bool
	markErr error
}

// watchRunTurnVerdict returns the WithRunTurnVerdict callback for one
// run_turn: the moment the worker's response is read off the connection —
// before RunTurn can return and before any cancel cleanup or finalize
// write — an outcome_unknown attestation is persisted as the run's
// 'online' verdict via MarkRunOutcomeOnline, so a crash in that window
// still leaves human-confirmation protection on the run row and a racing
// disconnect stamp can never turn it into auto-resumable proof. The
// store write uses a detached context: turn teardown must never cancel
// the protection write. A failed write is recorded for
// ensureRunOutcomeOnline to retry before finalize — never silent.
func (s *Scheduler) watchRunTurnVerdict(runID string, v *runTurnVerdictState) func(node.RunTurnVerdict) {
	return func(vd node.RunTurnVerdict) {
		if !vd.OutcomeUnknown() {
			return
		}
		v.mu.Lock()
		v.online, v.errMsg = true, vd.Error
		v.mu.Unlock()
		s.markRunOutcomeOnline(runID, vd.Error, v)
	}
}

func (s *Scheduler) markRunOutcomeOnline(runID, errMsg string, v *runTurnVerdictState) {
	applied, err := s.store.MarkRunOutcomeOnline(context.Background(), runID, errMsg)
	v.mu.Lock()
	v.marked, v.markErr = applied, err
	v.mu.Unlock()
	if err != nil {
		s.logger.Warn("persist run online-outcome verdict failed",
			"component", "scheduler", "run_id", runID,
			"err", logging.Redact(err.Error()))
	}
}

// ensureRunOutcomeOnline reports whether this turn's worker verdict was
// an online outcome_unknown anomaly, re-attempting the pre-finalize
// persistence once when the read-loop write failed. It runs before any
// cancel cleanup and before the finalize write so the protection is
// durable ahead of both. The verdict — not the error chain — is
// authoritative: a response already read stays proof of an online
// anomaly even when a concurrent close makes RunTurn surface an
// in-flight disconnect instead. Callers use the result to stamp the
// finalize's outcome attribution 'online', so even a persist failure
// cannot silently degrade to auto-resumable disconnect proof.
func (s *Scheduler) ensureRunOutcomeOnline(runID string, v *runTurnVerdictState) bool {
	if v == nil {
		return false
	}
	v.mu.Lock()
	if !v.online {
		v.mu.Unlock()
		return false
	}
	if v.marked {
		v.mu.Unlock()
		return true
	}
	errMsg := v.errMsg
	v.mu.Unlock()
	s.markRunOutcomeOnline(runID, errMsg, v)
	v.mu.Lock()
	marked, markErr := v.marked, v.markErr
	v.mu.Unlock()
	if !marked && markErr != nil {
		s.logger.Error("online outcome verdict still unpersisted; finalize carries the verdict",
			"component", "scheduler", "run_id", runID,
			"err", logging.Redact(markErr.Error()))
	}
	return true
}

// adoptOnline promotes a trusted online anomaly that arrived WITHOUT
// the RPC verdict hook — a local runtime's own runtime.ErrOutcomeUnknown
// attestation — into the verdict state, so every turn finalizes through
// the same durable-record-then-attribution path. Remote disconnects
// never reach this: they surface node.ErrTurnOutcomeUnknown over
// InFlightDisconnectError, not runtime.ErrOutcomeUnknown.
func (v *runTurnVerdictState) adoptOnline(errMsg string) {
	v.mu.Lock()
	if !v.online {
		v.online, v.errMsg = true, errMsg
	}
	v.mu.Unlock()
}

// anomalyError returns an error isOutcomeUnknown recognizes for a
// matched online anomaly whose RunTurn surfaced a different failure —
// e.g. the bounded matched-delivery wait expired or the turn deadline
// raced the persist — so the returned error, the run's persisted error
// and every downstream freeze/notification decision describe the same
// attested anomaly. The worker's (or runtime's) own error text is
// preserved; the deadline/cancel detail is deliberately dropped because
// the anomaly — not the transport — is the outcome.
func (v *runTurnVerdictState) anomalyError(fallback error) error {
	msg := ""
	if v != nil {
		v.mu.Lock()
		msg = v.errMsg
		v.mu.Unlock()
	}
	if msg == "" && fallback != nil {
		msg = fallback.Error()
	}
	return fmt.Errorf("%w: %s", node.ErrTurnOutcomeUnknown, msg)
}

// turnOnlineAnomaly is the single structured judgment every turn path
// (serial, DAG task, DAG review) consults before terminal
// classification: it reports whether the turn carries a TRUSTED online
// anomaly — the worker's matched outcome_unknown verdict, or a local
// runtime's own ErrOutcomeUnknown attestation adopted into the verdict
// state — and re-attempts the durable 'online' persistence FIRST, so
// the independent record and the main-db mark both land ahead of
// attribution, notification and termination writes.
//
// Crash guarantees: MarkRunOutcomeOnline persists the per-run verdict
// record (fsync + rename, independent of the SQLite write lock) before
// its database UPDATE. Once that record exists, a crash at ANY later
// point — including while the main-db attribution is still blocked —
// still recovers the run as 'online'/outcome_unknown for human
// confirmation via RecoverOnStartup's verdict merge. Before the record
// commits there is no durable evidence (the same exposure any in-memory
// observation has); after it commits the anomaly can never be silently
// downgraded to disconnect or 'startup' proof. A persist failure is
// never silent either: it is logged, retried by ensureRunOutcomeOnline
// and later by ApplyOnlineVerdicts/RecoverOnStartup, and the turn still
// classifies as outcome_unknown — never as an auto-resumable
// disconnect or a plain timeout/failure.
func (s *Scheduler) turnOnlineAnomaly(runID string, verdict *runTurnVerdictState, turnErr error) bool {
	if verdict != nil && turnErr != nil && errors.Is(turnErr, runtime.ErrOutcomeUnknown) {
		verdict.adoptOnline(turnErr.Error())
	}
	return s.ensureRunOutcomeOnline(runID, verdict)
}

// completeTurnRun persists a finished run's terminal fields, pairing the
// write with the wake bookkeeping it implies in ONE transaction whenever
// the outcome belongs to a claimed wake:
//
//   - outcome_unknown (the turn may have executed): the run row and the
//     thread's outcome_unknown freeze commit together via
//     CompleteRunAndFreezeOutcome — the old split left a crash window in
//     which the run read 'outcome_unknown' while the thread stayed
//     schedulable over unverified remote side effects.
//   - provable non-delivery on a claimed wake (pre-wire node offline or a
//     dispatch veto): the run row and the wake's re-arm commit together
//     via CompleteRunAndRearmWake — the old split could strand the
//     consumed wake forever or double-process it.
//
// Every other outcome persists through CompleteRunDetailed, which writes
// the terminal status TOGETHER with the run's dispatch phase and outcome
// attribution — the structured proof startup recovery classifies crash-
// left runs by, never error text.
//
// When a paired write fails there is deliberately NO fallback to split
// writes: retrying CompleteRun + RearmOutcomeWake / MarkThreadOutcomeUnknown
// as separate transactions is exactly the crash window the atomic APIs
// closed, and a blind re-arm could replay a request that did reach the
// executor. Instead the run's terminal state — status, dispatch_phase and
// outcome_* attribution — is persisted atomically on its own, leaving the
// consumed wake for startup recovery to re-drive ONLY from that persisted
// proof (a 'pre_wire' claim re-arms, an 'outcome_unknown' run freezes with
// its recorded attribution), while human boundaries keep vetoing inside
// the audit's own guards. The re-arm failure additionally leaves a
// persisted guidance note: without a restart nothing refires the wake, so
// the human needs a concrete way forward.
func (s *Scheduler) completeTurnRun(ctx context.Context, th store.Thread, triggerMsgID int64, wakeClaimed bool, c store.RunCompletion, turnErr error, verdict *runTurnVerdictState) {
	// Mirror this turn's trusted freeze attribution onto the run
	// completion up front, so EVERY persistence path below — the paired
	// freeze and the auditable fallback alike — carries the same
	// outcome_* proof startup recovery reads. An online-anomaly verdict
	// overrides disconnect attribution: the worker answered on a live
	// connection, so even an error chain that also carries an in-flight
	// disconnect finalizes as 'online' — never as auto-resumable
	// 'node'/'startup' proof. ensureRunOutcomeOnline re-attempts the
	// pre-finalize mark first; the finalize write itself then carries
	// 'online' so a persist failure cannot silently degrade.
	onlineAnomaly := s.ensureRunOutcomeOnline(c.ID, verdict)
	if isOutcomeUnknown(turnErr) {
		if onlineAnomaly {
			c.OutcomeCause, c.OutcomeNode, c.OutcomeLostConn = store.OutcomeCauseOnline, "", ""
		} else {
			causeNode, lostConn := s.outcomeFreezeCause(turnErr, th.NodeID)
			c.OutcomeNode, c.OutcomeLostConn = causeNode, lostConn
			if causeNode != "" {
				c.OutcomeCause = "node"
			}
		}
		// The outcome verdict is decided: every persistence path below
		// writes the attribution verbatim so a racing stamp can never
		// be preserved into an unattributed result.
		c.OutcomeExplicit = true
	}

	// finalizeRun is the auditable fallback: it persists the run's
	// terminal fields in ONE transaction and touches NO wake bookkeeping.
	// A consumed wake stays consumed — startup recovery re-drives it only
	// from the persisted structured proof, never from a blind replay
	// attempted here.
	finalizeRun := func(cause error) {
		s.logger.Warn("atomic run completion failed; persisting terminal run state without paired wake bookkeeping",
			"component", "scheduler", "thread_id", th.ID, "run_id", c.ID,
			"err", logging.Redact(cause.Error()))
		if err := s.store.CompleteRunDetailed(ctx, c); err != nil {
			s.logger.Error("run completion persistence failed; startup audit will classify the run",
				"component", "scheduler", "thread_id", th.ID, "run_id", c.ID,
				"err", logging.Redact(err.Error()))
		}
	}

	switch {
	case c.Status == "outcome_unknown":
		if err := s.store.CompleteRunAndFreezeOutcome(ctx, c, store.OutcomeFreezeAttribution{
			Cause:     c.OutcomeCause,
			CauseNode: c.OutcomeNode,
			LostConn:  c.OutcomeLostConn,
			CauseKind: "run",
			CauseRef:  c.ID,
		}); err != nil {
			finalizeRun(err)
			// The freeze itself is retried by handleTurnError's
			// MarkThreadOutcomeUnknown, same as before the atomic path;
			// if that fails too the run row's outcome_* proof lets the
			// startup orphan audit freeze with correct attribution.
		}

	case wakeClaimed && provableNonDelivery(turnErr):
		// Provable non-delivery only: a dispatch veto or a typed
		// node-offline/send failure — a plain failure or an ambiguous
		// outcome must NOT resurrect the wake. The caller recorded
		// dispatch_phase='pre_wire' from the trusted dispatch result and
		// the paired transaction re-asserts it, so the same proof
		// survives a failed paired write for startup recovery.
		rearm := true
		if errors.Is(turnErr, errWakeDispatchMark) {
			// A persistently failing dispatch-mark write would otherwise
			// claim → fail → re-arm → refire forever; it shares the
			// wake's bounded pre-claim abort budget.
			rearm = !s.recordWakePreClaimAbort(th.ID, triggerMsgID,
				"派发状态写入失败（本地存储故障，远端请求未发出）")
		}
		if !rearm {
			if err := s.store.CompleteRunDetailed(ctx, c); err != nil {
				s.logger.Warn("complete run failed",
					"component", "scheduler", "thread_id", th.ID, "run_id", c.ID,
					"err", logging.Redact(err.Error()))
			}
			return
		}
		if _, err := s.store.CompleteRunAndRearmWake(ctx, c); err != nil {
			finalizeRun(err)
			// The wake stays consumed with its claim audit intact: the
			// persisted 'pre_wire' phase lets startup recovery re-arm it,
			// but only after a restart — until then nothing refires it,
			// so leave the human a concrete way forward.
			s.noteSystemEvent(context.Background(), th.ID,
				"（系统提示）自动恢复回合的原子收尾写入失败（本地存储故障），远端请求未发出、未产生副作用；恢复所需状态已持久化，Hub 重启后将自动继续，也可直接发送新指令。")
		}

	default:
		if err := s.store.CompleteRunDetailed(ctx, c); err != nil {
			s.logger.Warn("complete run failed",
				"component", "scheduler", "thread_id", th.ID, "run_id", c.ID,
				"err", logging.Redact(err.Error()))
		}
	}
}

// agentForDisplay returns a copy of agent whose Model carries the model the
// runtime session confirmed, for display purposes (e.g. the Discord speaker
// label). Runtimes that cannot confirm a concrete model keep the explicitly
// configured agent.Model.
func agentForDisplay(rt runtime.Runtime, sessionID string, agent store.Agent) store.Agent {
	mr, ok := rt.(runtime.ModelReporter)
	if !ok {
		return agent
	}
	m := strings.TrimSpace(mr.ConfirmedModel(sessionID))
	if m == "" || strings.EqualFold(m, "default") {
		return agent
	}
	agent.Model = m
	return agent
}

func (s *Scheduler) effectiveMaxConcurrent(ctx context.Context, nodeID string) int {
	maxConc := s.store.GetSettingInt(ctx, "max_concurrent_runs", 1)
	if maxConc < 1 {
		maxConc = 1
	}
	if nm := s.getNodeMgr(); nm != nil {
		if exec, err := nm.Get(node.NormalizeNodeID(nodeID)); err == nil {
			if cap := exec.Info().Capabilities.MaxConcurrent; cap > 0 && cap < maxConc {
				maxConc = cap
			}
		}
	}
	return maxConc
}

func (s *Scheduler) effectiveTurnBudget(ctx context.Context, th store.Thread, ch store.Channel) int {
	if ch.TurnBudget > 0 {
		return ch.TurnBudget
	}
	if globalBudget := s.store.GetSettingInt(ctx, "turn_budget", 0); globalBudget > 0 {
		return globalBudget
	}
	return th.TurnBudget
}

const (
	defaultSessionColdWakeMin = 15
	defaultSessionMaxTurns    = 12
	rebuildSnapshotTimeout    = 3 * time.Second
	maxRebuildPlanBytes       = 16 * 1024
)

func (s *Scheduler) nowTime() time.Time {
	if s.nowFn != nil {
		return s.nowFn()
	}
	return time.Now()
}

func (s *Scheduler) effectiveColdWakeMin(ctx context.Context) int {
	val, ok := s.store.GetSetting(ctx, "session_cold_wake_min")
	if !ok {
		return defaultSessionColdWakeMin
	}
	n, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil {
		return defaultSessionColdWakeMin
	}
	if n <= 0 {
		return 0
	}
	return n
}

func (s *Scheduler) effectiveSessionMaxTurns(ctx context.Context) int {
	val, ok := s.store.GetSetting(ctx, "session_max_turns")
	if !ok {
		return defaultSessionMaxTurns
	}
	n, err := strconv.Atoi(strings.TrimSpace(val))
	if err != nil {
		return defaultSessionMaxTurns
	}
	if n <= 0 {
		return 0
	}
	return n
}

func (s *Scheduler) collectRebuildWorkspaceContext(ctx context.Context, th store.Thread) string {
	wsPath := strings.TrimSpace(th.WorkspacePath)
	if wsPath == "" || (th.WorkspaceType != "worktree" && th.WorkspaceType != "dir") {
		return ""
	}
	snap := prompt.WorkspaceRebuildSnapshot{
		Branch:  th.BranchName,
		BaseRef: th.BaseRef,
	}
	if th.WorkspaceType == "worktree" && strings.TrimSpace(th.NodeID) != "" {
		snapCtx, cancel := context.WithTimeout(ctx, rebuildSnapshotTimeout)
		if diff, err := s.collectDiffSummary(snapCtx, th.NodeID, wsPath, th.BaseRef); err == nil {
			snap.HeadSHA = diff.HeadSHA
			snap.Commits = diff.Commits
			snap.DiffStat = diff.Stat
			snap.DirtyStatus = diff.DirtyStatus
		}
		cancel()
	}
	planPath := filepath.Join(wsPath, workspace.InboxDirName, "PLAN.md")
	if data, err := os.ReadFile(planPath); err == nil {
		if len(data) > maxRebuildPlanBytes {
			data = data[:maxRebuildPlanBytes]
		}
		snap.PlanMD = string(data)
	}
	return prompt.BuildRebuildWorkspaceContext(snap, 2500)
}

// isOutcomeUnknown reports whether a turn error means the prompt may have
// been delivered but its result was never observed. Remote runtimes surface
// this as node.ErrTurnOutcomeUnknown (wrapped from the worker's
// outcome_unknown error code); local runtimes return runtime.ErrOutcomeUnknown
// directly. Neither may be auto-retried.
func isOutcomeUnknown(err error) bool {
	return errors.Is(err, node.ErrTurnOutcomeUnknown) || errors.Is(err, runtime.ErrOutcomeUnknown)
}

// provableNonDelivery reports whether turnErr is trusted typed evidence
// that the turn request never reached the executor: a dispatch veto
// recorded before RunTurn, or a node-offline/send failure. It deliberately
// excludes outcome_unknown chains and in-flight disconnects — both prove
// the request WAS written to the wire — and never consults error text, so
// a worker returning the offline message as an ordinary business failure
// can never masquerade as non-delivery.
func provableNonDelivery(err error) bool {
	if err == nil || isOutcomeUnknown(err) {
		return false
	}
	var inFlight *node.InFlightDisconnectError
	if errors.As(err, &inFlight) {
		return false
	}
	return errors.Is(err, node.ErrNodeOffline) || errors.Is(err, errDispatchVetoed)
}

// turnSessionConnInvalid reports whether a session-preparation error
// (ResumeSession/EnsureSession) proves the worker connection is gone.
// Those RPCs only establish the runtime session — the main RunTurn has
// provably not been dispatched at this point — so a dropped connection
// means the turn carries no remote side effects and is safe to requeue
// once the node returns. Errors that do not prove connection loss
// (runtime rejections, cancellations, outcome-unknown) keep their
// normal handling; callers additionally require ctx.Err() == nil.
func turnSessionConnInvalid(err error) bool {
	return errors.Is(err, node.ErrNodeOffline) && !isOutcomeUnknown(err)
}

func (s *Scheduler) handleTurnError(ctx context.Context, th store.Thread, agent store.Agent, _ int64, _ bool, runID string, err error) turnOutcome {
	if isOutcomeUnknown(err) && ctx.Err() == nil {
		// Attribute the freeze: only an in-flight disconnect (the turn
		// request was written and the conn dropped before the response)
		// makes it auto-resumable on reconnect; a worker-side ambiguous
		// outcome on a live connection stays unattributed — manual path,
		// no resume loop. The run id pins recovery to THIS turn.
		causeNode, lostConn := s.outcomeFreezeCause(err, th.NodeID)
		cause, kind, ref := "", "", ""
		if causeNode != "" {
			cause = "node"
		}
		// A persisted 'online' verdict on the run is authoritative over
		// the error chain: the worker answered on a live connection
		// before any disconnect, so this freeze is an online anomaly —
		// the marker must not claim disconnect proof the run denies.
		// This path only runs when the paired freeze write failed, so
		// the marker is the only attribution left to get right.
		if runID != "" {
			if oc, _, _, oerr := s.store.RunOutcomeAttribution(context.Background(), runID); oerr == nil && oc == store.OutcomeCauseOnline {
				cause, causeNode, lostConn = store.OutcomeCauseOnline, "", ""
			}
		}
		if runID != "" {
			kind, ref = "run", runID
		}
		_ = s.store.MarkThreadOutcomeUnknown(context.Background(), th.ID, cause, causeNode, lostConn, kind, ref)
		if m := s.getMessenger(); m != nil {
			if causeNode != "" {
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("⚠️ 执行节点 `%s` 在回合执行期间断开连接，未能确认远端是否已执行完成（状态已置为 `outcome_unknown`）。为避免重复执行副作用，已暂停自动重试；执行节点恢复连接后将自动解除保护并唤醒 Agent 核对进度继续。也可发送 `!retry`（重试本轮）或 `!confirm`（标记已生效并继续），或在 WebUI 处理。", th.NodeID))
			} else {
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("⚠️ 执行节点 `%s` 回合执行结果未知（`outcome_unknown`），未确认远端是否已执行完成。为避免重复执行副作用，已暂停自动重试；该状态不会因重连自动恢复，请在核实远端进度后发送 `!retry`（重试本轮）或 `!confirm`（标记已生效并继续），或在 WebUI 处理。", th.NodeID))
			}
		}
		return turnOutcome{stop: true}
	}
	if errors.Is(err, runtime.ErrAuthRequired) {
		s.mu.Lock()
		_, alreadyAlerted := s.authErrors[agent.Runtime]
		s.authErrors[agent.Runtime] = err.Error()
		s.mu.Unlock()

		if !alreadyAlerted {
			if m := s.getMessenger(); m != nil {
				_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("%s 登录已过期，请在 daemon 机器上重新登录。", agent.Runtime))
			}
		}
		return turnOutcome{stop: true}
	}
	if ctx.Err() != nil {
		s.mu.Lock()
		shutting := s.shuttingDown
		s.mu.Unlock()
		if !shutting {
			_ = s.store.UpdateThreadStatus(context.Background(), th.ID, "stopped")
		}
		return turnOutcome{stop: true}
	}
	if m := s.getMessenger(); m != nil {
		_ = m.SendSystemMessage(ctx, th, fmt.Sprintf("执行回合失败：%v", err))
	}
	return turnOutcome{stop: true}
}

// MatchMentionedAgent finds the first enabled @AgentName in content, falling back to defaultAgentID.
func MatchMentionedAgent(content string, enabled []store.Agent, defaultAgentID string) store.Agent {
	if a := MatchExplicitMention(content, enabled); a.ID != "" {
		return a
	}
	return findAgentByIDOrFirst(defaultAgentID, enabled)
}

var mentionRe = regexp.MustCompile(`@([^\s@，。！？,.:;!?]+)`)

// roleMentionRe matches Discord native role mentions (<@&ROLE_ID>) preserved in message content.
var roleMentionRe = regexp.MustCompile(`<@&(\d+)>`)

// matchTargetAgent resolves the dispatch target for a human message:
// native role mention first, then @Name/@ID text mention, then the channel default agent.
func (s *Scheduler) matchTargetAgent(ctx context.Context, content string, enabled []store.Agent, defaultAgentID string) store.Agent {
	if a := s.explicitTargetAgent(ctx, content, enabled); a.ID != "" {
		return a
	}
	return findAgentByIDOrFirst(defaultAgentID, enabled)
}

// explicitTargetAgent returns the agent explicitly targeted by content, or a zero Agent.
func (s *Scheduler) explicitTargetAgent(ctx context.Context, content string, enabled []store.Agent) store.Agent {
	if a := s.matchRoleMentionAgent(ctx, content, enabled); a.ID != "" {
		return a
	}
	return MatchExplicitMention(content, enabled)
}

// matchRoleMentionAgent resolves the first <@&roleID> mention mapped to an enabled agent.
func (s *Scheduler) matchRoleMentionAgent(ctx context.Context, content string, enabled []store.Agent) store.Agent {
	for _, m := range roleMentionRe.FindAllStringSubmatch(content, -1) {
		if len(m) < 2 {
			continue
		}
		agentID, err := s.store.GetAgentIDByRole(ctx, m[1])
		if err != nil {
			continue
		}
		if a := findAgentByID(agentID, enabled); a.ID != "" {
			return a
		}
	}
	return store.Agent{}
}

// MatchExplicitMention returns the first enabled agent explicitly mentioned with @Name.
func MatchExplicitMention(content string, enabled []store.Agent) store.Agent {
	matches := mentionRe.FindAllStringSubmatch(content, -1)
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		name := strings.TrimSpace(m[1])
		if a := findAgentByName(name, enabled); a.ID != "" {
			return a
		}
	}
	// Also handle "@Name" immediately followed by text without spaces
	for _, a := range enabled {
		if a.Name != "" && strings.Contains(content, "@"+a.Name) {
			return a
		}
	}
	return store.Agent{}
}

func findAgentByName(name string, agents []store.Agent) store.Agent {
	for _, a := range agents {
		if a.Name == name || strings.EqualFold(a.ID, name) {
			return a
		}
	}
	return store.Agent{}
}

func findAgentByID(id string, agents []store.Agent) store.Agent {
	for _, a := range agents {
		if a.ID == id {
			return a
		}
	}
	return store.Agent{}
}

func findAgentByIDOrFirst(id string, agents []store.Agent) store.Agent {
	for _, a := range agents {
		if a.ID == id {
			return a
		}
	}
	if len(agents) > 0 {
		return agents[0]
	}
	return store.Agent{}
}
