package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"cordloom/internal/scheduler"
	"cordloom/internal/store"
	"cordloom/internal/update"
	"cordloom/internal/version"
	"cordloom/internal/webui"
)

// nodeCatchUpCoordinator reconciles remote workers that lag behind the
// running Hub version — either automatically in the background (with
// backoff when workers defer) or on demand via the WebUI API.
//
// Catch-up rolls never call Hub-wide SetUpdateDraining: RollNodeUpgrade
// pauses/holds/drains each lagging worker individually so the Hub and
// sibling nodes keep serving traffic.
type nodeCatchUpCoordinator struct {
	sched         *scheduler.Scheduler
	updMgr        *update.Manager
	st            *store.Store
	logger        *slog.Logger
	targetVersion func() string
	isDev         func() bool

	initialDelay time.Duration
	baseInterval time.Duration
	maxBackoff   time.Duration
	rollOpts     scheduler.NodeUpgradeOptions

	mu           sync.Mutex
	running      bool
	activeCancel context.CancelFunc
	doneCh       chan struct{}
}

func newNodeCatchUpCoordinator(sched *scheduler.Scheduler, updMgr *update.Manager, st *store.Store, logger *slog.Logger) *nodeCatchUpCoordinator {
	if logger == nil {
		logger = slog.Default()
	}
	return &nodeCatchUpCoordinator{
		sched:         sched,
		updMgr:        updMgr,
		st:            st,
		logger:        logger,
		targetVersion: func() string { return version.Version },
		isDev:         version.IsDev,
		initialDelay:  2 * time.Minute,
		baseInterval:  5 * time.Minute,
		maxBackoff:    60 * time.Minute,
	}
}

func (c *nodeCatchUpCoordinator) initDelay() time.Duration {
	if c.initialDelay > 0 {
		return c.initialDelay
	}
	return 2 * time.Minute
}

func (c *nodeCatchUpCoordinator) baseDur() time.Duration {
	if c.baseInterval > 0 {
		return c.baseInterval
	}
	return 5 * time.Minute
}

func (c *nodeCatchUpCoordinator) maxBackoffDur() time.Duration {
	if c.maxBackoff > 0 {
		return c.maxBackoff
	}
	return 60 * time.Minute
}

func (c *nodeCatchUpCoordinator) target() string {
	if c.targetVersion == nil {
		return version.Version
	}
	return c.targetVersion()
}

func (c *nodeCatchUpCoordinator) devBuild() bool {
	if c.isDev == nil {
		return version.IsDev()
	}
	return c.isDev()
}

// CancelAndWait aborts any active catch-up pass and waits for it to exit (or
// for ctx to expire). Hub upgrades call this before starting their own roll.
func (c *nodeCatchUpCoordinator) CancelAndWait(ctx context.Context) {
	c.mu.Lock()
	cancel := c.activeCancel
	done := c.doneCh
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done == nil {
		return
	}
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// RunLoop periodically looks for lagging capable workers and upgrades them
// to the running Hub version. It backs off exponentially after deferred or
// failed passes and resets immediately once workers catch up or upgrade.
func (c *nodeCatchUpCoordinator) RunLoop(ctx context.Context) {
	if c.devBuild() || c.sched == nil || c.updMgr == nil {
		return
	}
	timer := time.NewTimer(c.initDelay())
	defer timer.Stop()

	backoff := c.baseDur()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}

		next := c.baseDur()
		if c.shouldAutoRun() {
			target := c.target()
			if len(c.sched.LaggingCapableNodes(target)) > 0 {
				upgraded, deferred, err := c.runAutoPass(ctx, target)
				if upgraded > 0 {
					backoff = c.baseDur()
					next = backoff
				} else if deferred > 0 || err != nil {
					if backoff < c.baseDur() {
						backoff = c.baseDur()
					} else {
						backoff *= 2
					}
					if backoff > c.maxBackoffDur() {
						backoff = c.maxBackoffDur()
					}
					next = backoff
				} else {
					backoff = c.baseDur()
					next = backoff
				}
			} else {
				backoff = c.baseDur()
				next = backoff
			}
		}

		timer.Reset(next)
	}
}

func (c *nodeCatchUpCoordinator) shouldAutoRun() bool {
	if c.devBuild() || !c.updMgr.Enabled() {
		return false
	}
	if c.updMgr.PendingSnapshot() != nil {
		return false
	}
	st := c.updMgr.Status()
	return !st.Draining && !st.Switching
}

func (c *nodeCatchUpCoordinator) runAutoPass(ctx context.Context, target string) (upgraded, deferred int, err error) {
	c.mu.Lock()
	if c.running {
		c.mu.Unlock()
		return 0, 0, nil
	}
	passCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	c.running = true
	c.activeCancel = cancel
	c.doneCh = done
	c.mu.Unlock()

	defer func() {
		cancel()
		c.mu.Lock()
		c.running = false
		c.activeCancel = nil
		c.doneCh = nil
		c.mu.Unlock()
		close(done)
	}()

	return c.runPass(passCtx, target, false)
}

// TriggerManual launches a catch-up roll in the background for lagging
// capable workers. Returns (targets, started, err).
func (c *nodeCatchUpCoordinator) TriggerManual(bgCtx context.Context) (int, bool, error) {
	if c.devBuild() {
		return 0, false, errors.New("开发构建不支持自动同步节点版本")
	}
	if c.updMgr == nil || c.sched == nil {
		return 0, false, errors.New("节点同步升级组件不可用")
	}
	if c.updMgr.PendingSnapshot() != nil {
		return 0, false, errors.New("Hub 已有待安装的新版本，将在 Hub 升级时统一滚动升级所有节点")
	}
	c.mu.Lock()
	if c.running {
		c.mu.Unlock()
		return 0, false, webui.ErrNodeRollInProgress
	}
	target := c.target()
	lagging := c.sched.LaggingCapableNodes(target)
	if len(lagging) == 0 {
		c.mu.Unlock()
		return 0, false, nil
	}
	passCtx, cancel := context.WithCancel(bgCtx)
	done := make(chan struct{})
	c.running = true
	c.activeCancel = cancel
	c.doneCh = done
	c.mu.Unlock()

	go func() {
		defer func() {
			cancel()
			c.mu.Lock()
			c.running = false
			c.activeCancel = nil
			c.doneCh = nil
			c.mu.Unlock()
			close(done)
		}()
		_, _, _ = c.runPass(passCtx, target, true)
	}()

	return len(lagging), true, nil
}

func (c *nodeCatchUpCoordinator) runPass(ctx context.Context, target string, manual bool) (upgraded, deferred int, err error) {
	opts := c.rollOpts
	opts.TargetVersion = target
	opts.Abort = func(actx context.Context) string {
		if c.updMgr != nil && c.updMgr.PendingSnapshot() != nil {
			return "hub has pending update"
		}
		if !manual && c.updMgr != nil {
			if en, enErr := c.updMgr.EnabledStrict(); enErr != nil || !en {
				return "auto-update disabled"
			}
		}
		return ""
	}

	reports, rollErr := c.sched.RollNodeUpgrade(ctx, opts)
	var failed int
	var parts []string
	for _, r := range reports {
		c.logger.Info("worker catch-up roll outcome",
			"component", "update", "node_id", r.NodeID,
			"outcome", r.Outcome, "detail", r.Detail)
		switch r.Outcome {
		case "upgraded":
			upgraded++
			parts = append(parts, r.NodeID+": upgraded")
		case "deferred":
			deferred++
		case "failed":
			failed++
			parts = append(parts, fmt.Sprintf("%s: failed (%s)", r.NodeID, r.Detail))
		}
	}
	if rollErr != nil {
		c.logger.Warn("worker catch-up roll finished with error",
			"component", "update", "target", target, "err", rollErr)
	}
	if c.st != nil && (upgraded > 0 || failed > 0) {
		summary := strings.Join(parts, "; ")
		if summary == "" && rollErr != nil {
			summary = rollErr.Error()
		}
		evCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := c.st.AddUpdateEvent(evCtx, "node_roll", target, summary); err != nil {
			c.logger.Warn("record node_roll update event failed", "component", "update", "err", err)
		}
	}
	return upgraded, deferred, rollErr
}
