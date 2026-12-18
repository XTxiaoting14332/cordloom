package update

import (
	"context"
	"errors"
	"fmt"
	"time"

	"cordloom/internal/activity"
)

// idle.go — P1-1: global idle detection and atomic entry protection.
//
// The manager only considers switching once a verified payload has been
// pending for a continuous IdleWindow with every activity probe reporting
// zero in-flight work. Right before engaging entry protection it re-verifies
// the enabled flag, the pending version and a fresh idle sample; after
// BeginDrain it re-verifies all three again so anything admitted in the gap
// aborts the switch. Probe errors fail closed: unconfirmed idle defers.
//
// The actual version switch is delegated to SwitchHooks.Switch, wired by
// the host process in P1-2. Until then the manager runs in detect-only
// mode: it reports readiness but never installs anything.

const (
	defaultIdleWindow = 60 * time.Second
	defaultIdlePoll   = 5 * time.Second
	probeTimeout      = 10 * time.Second
)

// ErrUpgradeAborted marks a Switch-hook failure that is a deliberate
// cancellation — auto-update disabled mid-roll, the pending payload
// cancelled or replaced, or new human work arriving — not a broken
// upgrade. attemptSwitch records it as "deferred" instead of
// "switch_failed" so the version is neither suppressed nor reported as
// a failure, and the normal idle window simply retries later.
var ErrUpgradeAborted = errors.New("upgrade aborted")

// ProbeFunc samples in-flight work across the daemon. The returned map keys
// are subsystem names and values are in-flight counts; any value > 0 means
// busy. An error means idle cannot be confirmed and the switch defers.
type ProbeFunc func(ctx context.Context) (map[string]int, error)

// CombineProbes merges several probes into one. Probe errors fail closed:
// the combined probe returns the error instead of a partial snapshot.
func CombineProbes(probes ...ProbeFunc) ProbeFunc {
	return func(ctx context.Context) (map[string]int, error) {
		out := make(map[string]int)
		for _, p := range probes {
			if p == nil {
				continue
			}
			counts, err := p(ctx)
			if err != nil {
				return nil, err
			}
			for k, v := range counts {
				out[k] += v
			}
		}
		return out, nil
	}
}

// SwitchHooks let the host process engage entry protection and perform the
// version switch once the idle window completes. All hooks are optional;
// a nil Switch leaves the manager in detect-only mode.
type SwitchHooks struct {
	// BeginDrain engages entry protection: inbound work admission is
	// blocked while persisted messages are still accepted. Called once per
	// switch attempt after the pre-drain idle re-check passes. Must be
	// idempotent and cheap; on error the attempt aborts.
	BeginDrain func(ctx context.Context) error
	// EndDrain releases entry protection when an attempt returns without
	// the process exiting — aborted attempts always, and successful
	// switches too if Switch returns while the process survives. Always
	// paired with a successful BeginDrain.
	EndDrain func()
	// Switch performs the verified version switch for the pending payload.
	// Returning nil means the switch was handed off (e.g. exec/restart);
	// returning an error records a failed attempt and releases protection.
	Switch func(ctx context.Context, p PendingInfo) error
}

// idleWindow is the continuous idle duration required before a switch.
func (m *Manager) idleWindow() time.Duration {
	if m.opts.IdleWindow > 0 {
		return m.opts.IdleWindow
	}
	return defaultIdleWindow
}

func (m *Manager) idlePoll() time.Duration {
	if m.opts.IdlePoll > 0 {
		return m.opts.IdlePoll
	}
	return defaultIdlePoll
}

// probeActivity samples all registered activity probes. A nil probe means
// idle can never be confirmed — the manager stays pending forever rather
// than guessing (fail-closed).
func (m *Manager) probeActivity(ctx context.Context) (map[string]int, error) {
	if m.opts.ActivityProbe == nil {
		return nil, errors.New("no activity probe configured")
	}
	pctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	return m.opts.ActivityProbe(pctx)
}

func activityBusy(counts map[string]int) bool {
	for _, n := range counts {
		if n > 0 {
			return true
		}
	}
	return false
}

// resetIdle restarts the idle window from now: aborted attempts, disabled
// periods and pending changes must each re-confirm a FULL continuous idle
// window before the next switch attempt — anchoring at an old activity
// timestamp would retry immediately and hot-loop on persistent failures.
func (m *Manager) resetIdle() {
	m.mu.Lock()
	m.idleSince = m.opts.Now()
	m.idleFor = 0
	m.mu.Unlock()
}

// idleLoop ticks the idle probe while the manager runs. It is started by
// Run and shares the manager's stop channel.
func (m *Manager) idleLoop(ctx context.Context) {
	t := time.NewTicker(m.idlePoll())
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-m.stopCh:
			return
		case <-t.C:
			m.idleTick(ctx)
		}
	}
}

// idleTick samples activity once. With a pending verified payload and
// auto-update enabled it accumulates continuous idle time; once the window
// completes it attempts the gated switch.
func (m *Manager) idleTick(ctx context.Context) {
	m.mu.Lock()
	pend := m.state.Pending
	switching := m.switching
	m.mu.Unlock()
	if pend == nil || switching {
		m.mu.Lock()
		m.idleSince = time.Time{}
		m.idleFor = 0
		m.lastActivity = nil
		m.mu.Unlock()
		return
	}
	// A persisted pending for a version that already failed an upgrade is
	// never retried — covers payloads restored from state after a rollback.
	if m.Suppressed(pend.Version) {
		m.mu.Lock()
		if m.state.Pending != nil && m.state.Pending.Version == pend.Version {
			m.state.Pending = nil
			m.idleSince = time.Time{}
			m.idleFor = 0
			m.readyNotified = false
			m.probeGap = false
			m.saveState()
		}
		m.mu.Unlock()
		m.record("suppressed", pend.Version, "pending cleared: version previously failed upgrade")
		return
	}
	if !m.Enabled() {
		m.resetIdle()
		return
	}

	counts, err := m.probeActivity(ctx)
	now := m.opts.Now()

	m.mu.Lock()
	if counts != nil {
		m.lastActivity = counts
	}
	if err != nil || activityBusy(counts) {
		// Restart the window at this observation: after probe errors or
		// busy periods the daemon must re-confirm a FULL continuous idle
		// window — idle time accumulated before the gap cannot be reused.
		// probeGap forces the NEXT successful probe to re-anchor at its
		// own observation time rather than the last failed tick.
		m.idleSince = now
		m.idleFor = 0
		m.probeGap = true
		m.mu.Unlock()
		return
	}
	// The continuous idle window is anchored at the last business activity,
	// not at the last zero probe: probes sample every few seconds and can
	// miss work that starts and finishes between ticks, while every
	// business boundary Touch()es the activity clock. Re-anchoring here
	// also covers probe-busy work whose end-of-work touch lands between
	// samples.
	lastAct := activity.Last()
	if m.probeGap {
		// First confirmed-idle observation after a probe gap: the window
		// starts here, not at the last (unverifiable) tick.
		m.probeGap = false
		m.idleSince = now
	} else if m.idleSince.IsZero() {
		// First idle observation (startup or after reset): anchor at the
		// last recorded activity, or now when nothing was ever recorded —
		// anchoring at `now` on every tick would pin the window at zero.
		if lastAct.IsZero() {
			lastAct = now
		}
		m.idleSince = lastAct
	} else if !lastAct.IsZero() && lastAct.After(m.idleSince) {
		m.idleSince = lastAct
	}
	m.idleFor = now.Sub(m.idleSince)
	// Detect-only mode reports readiness once per pending payload; without
	// a Switch hook there is nothing left to do until the payload changes,
	// so skip re-running the drain rehearsal every window.
	ready := m.idleFor >= m.idleWindow() &&
		(m.opts.Switch != nil && m.opts.Switch.Switch != nil || !m.readyNotified)
	m.mu.Unlock()

	if ready {
		m.attemptSwitch(ctx)
	}
}

// attemptSwitch performs the gated pre-switch sequence:
//
//  1. Re-verify enabled + pending version under lock.
//  2. Fresh idle probe — anything in flight aborts before drain engages.
//  3. BeginDrain engages atomic entry protection.
//  4. Re-verify enabled + pending version + fresh idle probe AFTER drain,
//     catching work admitted in the gap.
//  5. Invoke Switch (or report detect-only readiness once per payload).
func (m *Manager) attemptSwitch(ctx context.Context) {
	m.mu.Lock()
	if m.switching {
		m.mu.Unlock()
		return
	}
	want := ""
	if m.state.Pending != nil && m.Enabled() {
		want = m.state.Pending.Version
	}
	if want == "" {
		m.mu.Unlock()
		return
	}
	m.switching = true
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		m.switching = false
		m.mu.Unlock()
	}()

	// Every outcome leaves the idle window cleared: aborted attempts need a
	// fresh continuous window, and a successful switch has no pending left.
	defer m.resetIdle()

	// Pre-drain re-check: a fresh idle sample must pass before entry
	// protection engages.
	if counts, err := m.probeActivity(ctx); err != nil || activityBusy(counts) {
		m.record("deferred", want, "activity detected before switch")
		return
	}

	hooks := m.opts.Switch
	if hooks != nil && hooks.BeginDrain != nil {
		if err := hooks.BeginDrain(ctx); err != nil {
			m.record("deferred", want, fmt.Sprintf("begin drain failed: %v", err))
			return
		}
		m.mu.Lock()
		m.draining = true
		m.mu.Unlock()
		defer func() {
			m.mu.Lock()
			m.draining = false
			m.mu.Unlock()
			if hooks.EndDrain != nil {
				hooks.EndDrain()
			}
		}()
	}

	// Post-drain re-check: the enabled flag, the pending payload and a
	// fresh idle sample must all still hold.
	m.mu.Lock()
	var pend PendingInfo
	ok := m.Enabled() && m.state.Pending != nil && m.state.Pending.Version == want
	if ok {
		pend = *m.state.Pending
	}
	m.mu.Unlock()
	if !ok {
		m.record("deferred", want, "update disabled or pending changed during drain")
		return
	}
	if counts, err := m.probeActivity(ctx); err != nil || activityBusy(counts) {
		m.record("deferred", want, "activity detected after drain engaged")
		return
	}
	// Work finishing while the drain was engaged touched the activity
	// clock; the continuous idle window must still hold at switch time.
	if d := m.opts.Now().Sub(activity.Last()); d < m.idleWindow() {
		m.record("deferred", want, "activity during drain restarted the idle window")
		return
	}

	if hooks == nil || hooks.Switch == nil {
		// Detect-only mode (P1): report readiness once per pending payload.
		m.mu.Lock()
		first := !m.readyNotified
		m.readyNotified = true
		m.mu.Unlock()
		if first {
			m.record("ready", want, "idle window reached; installer activates with P1-2")
		}
		return
	}

	m.record("switching", want, "idle window reached; entry protection engaged")
	if err := hooks.Switch(ctx, pend); err != nil {
		if errors.Is(err, ErrUpgradeAborted) {
			// Deliberate cancellation (disabled / pending changed / new
			// human work): not a failure — no switch_failed state, the
			// payload stays pending and a later idle window retries.
			m.record("deferred", want, fmt.Sprintf("upgrade aborted: %v", err))
			return
		}
		m.mu.Lock()
		m.state.LastError = fmt.Sprintf("switch failed: %v", err)
		m.state.LastResult = "switch_failed"
		m.saveState()
		m.mu.Unlock()
		m.record("failed", want, fmt.Sprintf("switch failed: %v", err))
		return
	}
	m.record("switched", want, "version switch completed")
	// A successful switch normally ends in process exit/restart; clear the
	// pending mark so a surviving process does not attempt it again.
	m.mu.Lock()
	if m.state.Pending != nil && m.state.Pending.Version == want {
		m.state.Pending = nil
		m.saveState()
	}
	m.mu.Unlock()
}
