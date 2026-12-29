package discord

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"sync"
	"time"

	"cordloom/internal/activity"
)

const (
	// outboundLaneQueueSize bounds pending sends per Discord thread lane.
	outboundLaneQueueSize = 64
	// outboundDrainTimeout bounds how long queue shutdown waits for sends
	// already accepted into lanes to finish before force-cancelling them.
	outboundDrainTimeout = 12 * time.Second
	// outboundCancelGrace is the extra wait after cancelling in-flight sends
	// during shutdown before giving up on stragglers.
	outboundCancelGrace = 3 * time.Second
)

var errOutboundClosed = errors.New("discord outbound queue is closed")

// barrierToken represents one pending or in-flight formal message (agent
// speech or system message) that subsequent SendProgress calls on the same
// thread wait for. done is closed once when the item finishes or is rejected.
type barrierToken struct {
	done chan struct{}
}

// outboundItem is one serialized Discord send. run executes the actual
// transport call with a queue-owned context, so an expired turn context can
// never drop a message that was already accepted into the queue.
type outboundItem struct {
	desc       string
	barrier    bool
	skipErrLog bool
	onDone     func()
	run        func(ctx context.Context) error
	result     chan error // buffered(1); always signaled by the worker
}

// outboundLane serializes sends for one Discord thread: FIFO within the
// lane, parallel across lanes. mu guards pending/dead/open only — senders
// never hold it while blocked on the channel, so a full lane can always drain.
type outboundLane struct {
	mu      sync.Mutex
	ch      chan outboundItem
	wake    chan struct{} // capacity-1 nudge so a pending->0 transition re-checks retirement
	pending int           // senders past the dead-check whose channel op has not finished
	dead    bool          // guarded by mu; set when the lane retires on an empty queue
	open    map[*barrierToken]struct{}
}

// outboundQueue fans sends out to per-thread lanes. Lane workers are created
// lazily on first use and retire as soon as their queue drains, so goroutine
// count tracks active threads rather than total threads ever seen.
type outboundQueue struct {
	mu           sync.Mutex
	lanes        map[string]*outboundLane
	queueSz      int
	drainTimeout time.Duration
	done         chan struct{}
	closed       bool
	wg           sync.WaitGroup
	logger       *slog.Logger
	ctx          context.Context
	cancel       context.CancelFunc
}

// depth reports queued plus in-flight sends across all lanes — the update
// idle probe treats a non-zero depth as busy outbound work. Lane pointers
// are snapshotted under q.mu first because tryRetire takes lane.mu before
// q.mu; holding both in the opposite order would deadlock.
func (q *outboundQueue) depth() int {
	q.mu.Lock()
	lanes := make([]*outboundLane, 0, len(q.lanes))
	for _, l := range q.lanes {
		lanes = append(lanes, l)
	}
	q.mu.Unlock()
	n := 0
	for _, l := range lanes {
		l.mu.Lock()
		n += len(l.ch) + l.pending
		l.mu.Unlock()
	}
	return n
}

func newOutboundQueue(logger *slog.Logger, queueSize int, drainTimeout time.Duration) *outboundQueue {
	if logger == nil {
		logger = slog.Default()
	}
	if queueSize <= 0 {
		queueSize = outboundLaneQueueSize
	}
	if drainTimeout <= 0 {
		drainTimeout = outboundDrainTimeout
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &outboundQueue{
		lanes:        make(map[string]*outboundLane),
		queueSz:      queueSize,
		drainTimeout: drainTimeout,
		done:         make(chan struct{}),
		logger:       logger,
		ctx:          ctx,
		cancel:       cancel,
	}
}

// submit enqueues item on the lane for laneKey and returns once it is
// accepted (not sent). A full lane blocks until space frees, the caller's
// context ends, or the queue closes — a rejected item is never silently
// dropped: the caller receives the error. lane.mu is only held for the
// pending counter update, never across the blocking channel send, so a
// saturated lane always keeps draining.
func (q *outboundQueue) submit(ctx context.Context, laneKey string, item outboundItem) error {
	if item.result == nil {
		item.result = make(chan error, 1)
	}
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return errOutboundClosed
		}
		lane := q.lanes[laneKey]
		if lane == nil {
			lane = &outboundLane{
				ch:   make(chan outboundItem, q.queueSz),
				wake: make(chan struct{}, 1),
			}
			q.lanes[laneKey] = lane
			q.wg.Add(1)
			go q.runLane(laneKey, lane)
		}
		q.mu.Unlock()

		lane.mu.Lock()
		if lane.dead {
			// Lane retired between lookup and lock; retry for a fresh one.
			lane.mu.Unlock()
			continue
		}
		lane.pending++
		var tok *barrierToken
		if item.barrier {
			tok = &barrierToken{done: make(chan struct{})}
			if lane.open == nil {
				lane.open = make(map[*barrierToken]struct{})
			}
			lane.open[tok] = struct{}{}
			item.onDone = func() {
				lane.finishBarrier(tok)
			}
		}
		lane.mu.Unlock()

		var sendErr error
		select {
		case lane.ch <- item:
		case <-ctx.Done():
			sendErr = ctx.Err()
		case <-q.done:
			sendErr = errOutboundClosed
		}
		if sendErr != nil && tok != nil {
			lane.finishBarrier(tok)
		}
		lane.senderDone()
		return sendErr
	}
}

func (l *outboundLane) finishBarrier(tok *barrierToken) {
	l.mu.Lock()
	_, ok := l.open[tok]
	if ok {
		delete(l.open, tok)
	}
	l.mu.Unlock()
	if ok {
		close(tok.done)
	}
}

// waitBarrier blocks until all formal messages already registered on laneKey
// have finished (delivered, failed, or rejected), the caller's context ends,
// or the queue closes. No locks are held while waiting, so slow or saturated
// lanes keep making progress without deadlocking.
func (q *outboundQueue) waitBarrier(ctx context.Context, laneKey string) error {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return errOutboundClosed
	}
	lane := q.lanes[laneKey]
	q.mu.Unlock()
	if lane == nil {
		return nil
	}

	lane.mu.Lock()
	if len(lane.open) == 0 {
		lane.mu.Unlock()
		return nil
	}
	pending := make([]chan struct{}, 0, len(lane.open))
	for tok := range lane.open {
		pending = append(pending, tok.done)
	}
	lane.mu.Unlock()

	for _, ch := range pending {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-q.done:
			return errOutboundClosed
		}
	}
	return nil
}

// senderDone releases the sender's pending slot after its channel op
// finished (sent, cancelled, or rejected). When that leaves the lane empty
// it nudges the worker to re-check retirement — without this, a worker that
// skipped tryRetire while pending > 0 would sleep forever on an idle lane.
func (l *outboundLane) senderDone() {
	l.mu.Lock()
	l.pending--
	empty := l.pending == 0 && len(l.ch) == 0
	l.mu.Unlock()
	if empty {
		select {
		case l.wake <- struct{}{}:
		default:
		}
	}
}

// submitSync enqueues item and waits for the worker's send result, preserving
// synchronous semantics (and per-lane ordering) for callers that depend on
// the outcome — progress message IDs, git-report success markers, command
// responses. It always waits for the worker's single result signal: the
// queue context is only cancelled after the drain timeout, and the worker
// still reports the outcome, so callers never observe a torn result.
func (q *outboundQueue) submitSync(ctx context.Context, laneKey string, item outboundItem) error {
	if item.result == nil {
		item.result = make(chan error, 1)
	}
	if err := q.submit(ctx, laneKey, item); err != nil {
		return err
	}
	return <-item.result
}

// submitPush enqueues item with ctx and waits for either the worker result or
// ctx cancellation. Unlike submitSync, callers never wait past their deadline
// when the lane is backed up; the item's run closure is responsible for
// re-checking ctx before issuing transport calls so expired items are skipped.
func (q *outboundQueue) submitPush(ctx context.Context, laneKey string, item outboundItem) error {
	if item.result == nil {
		item.result = make(chan error, 1)
	}
	if err := q.submit(ctx, laneKey, item); err != nil {
		return err
	}
	select {
	case err := <-item.result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (q *outboundQueue) runLane(key string, lane *outboundLane) {
	defer q.wg.Done()
	for {
		select {
		case item := <-lane.ch:
			q.exec(item)
			if q.tryRetire(key, lane) {
				return
			}
		case <-lane.wake:
			// A sender finished and the lane may now be retirable.
			if q.tryRetire(key, lane) {
				return
			}
		case <-q.done:
			// Shutdown: deliver whatever is already queued, then exit. The
			// lane is retired under lane.mu once empty and no sender is
			// mid-flight, so a racing submit either lands before the check
			// (and is delivered) or sees dead/closed and fails fast instead
			// of stranding an item.
			for {
				select {
				case item := <-lane.ch:
					q.exec(item)
					continue
				default:
				}
				if q.tryRetire(key, lane) {
					return
				}
				// A sender holds pending but has not landed yet; yield so it
				// can complete its channel op instead of spinning hot.
				runtime.Gosched()
			}
		}
	}
}

// tryRetire marks a drained lane dead and removes it so the next submit
// creates a fresh lane. It only succeeds when the channel is empty AND no
// sender is between its dead-check and channel op (pending == 0); lane.mu
// serializes that check against submit's brief counter updates, and since
// senders never hold lane.mu while blocked on the channel, the worker can
// always make progress — no deadlock on a saturated lane.
func (q *outboundQueue) tryRetire(key string, lane *outboundLane) bool {
	lane.mu.Lock()
	defer lane.mu.Unlock()
	if lane.dead || len(lane.ch) != 0 || lane.pending != 0 {
		return false
	}
	lane.dead = true
	q.mu.Lock()
	if q.lanes[key] == lane {
		delete(q.lanes, key)
	}
	q.mu.Unlock()
	return true
}

func (q *outboundQueue) exec(item outboundItem) {
	activity.Touch()
	defer activity.Touch()
	var err error
	func() {
		if item.onDone != nil {
			defer item.onDone()
		}
		err = item.run(q.ctx)
	}()
	if item.result != nil {
		item.result <- err
	}
	if err != nil && !item.skipErrLog {
		q.logger.Warn("discord outbound send failed",
			"component", "discord", "desc", item.desc, "err", err)
	}
}

// close stops accepting new items and drains lanes: in-flight and queued
// sends complete first; only after outboundDrainTimeout are they cancelled,
// with a short grace period before stragglers are abandoned (logged).
func (q *outboundQueue) close() {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}
	q.closed = true
	close(q.done)
	q.mu.Unlock()

	finished := make(chan struct{})
	go func() {
		q.wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
		return
	case <-time.After(q.drainTimeout):
	}
	q.cancel()
	select {
	case <-finished:
	case <-time.After(outboundCancelGrace):
		q.mu.Lock()
		remaining := len(q.lanes)
		q.mu.Unlock()
		q.logger.Warn("discord outbound drain timed out; abandoning remaining sends",
			"component", "discord", "lanes", remaining)
	}
}

// waitIdle blocks until every lane has drained and retired or the timeout
// elapses. Test hook.
func (q *outboundQueue) waitIdle(timeout time.Duration) bool {
	finished := make(chan struct{})
	go func() {
		q.wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
		return true
	case <-time.After(timeout):
		return false
	}
}
