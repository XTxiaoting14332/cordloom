package discord

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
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

// outboundItem is one serialized Discord send. run executes the actual
// transport call with a queue-owned context, so an expired turn context can
// never drop a message that was already accepted into the queue.
type outboundItem struct {
	desc   string
	run    func(ctx context.Context) error
	result chan error // buffered(1); always signaled by the worker
}

// outboundLane serializes sends for one Discord thread: FIFO within the
// lane, parallel across lanes.
type outboundLane struct {
	mu   sync.Mutex
	ch   chan outboundItem
	dead bool // guarded by mu; set when the lane retires on an empty queue
}

// outboundQueue fans sends out to per-thread lanes. Lane workers are created
// lazily on first use and retire as soon as their queue drains, so goroutine
// count tracks active threads rather than total threads ever seen.
type outboundQueue struct {
	mu      sync.Mutex
	lanes   map[string]*outboundLane
	queueSz int
	done    chan struct{}
	closed  bool
	wg      sync.WaitGroup
	logger  *slog.Logger
	ctx     context.Context
	cancel  context.CancelFunc
}

func newOutboundQueue(logger *slog.Logger, queueSize int) *outboundQueue {
	if logger == nil {
		logger = slog.Default()
	}
	if queueSize <= 0 {
		queueSize = outboundLaneQueueSize
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &outboundQueue{
		lanes:   make(map[string]*outboundLane),
		queueSz: queueSize,
		done:    make(chan struct{}),
		logger:  logger,
		ctx:     ctx,
		cancel:  cancel,
	}
}

// submit enqueues item on the lane for laneKey and returns once it is
// accepted (not sent). A full lane blocks until space frees, the caller's
// context ends, or the queue closes — a rejected item is never silently
// dropped: the caller receives the error.
func (q *outboundQueue) submit(ctx context.Context, laneKey string, item outboundItem) error {
	for {
		q.mu.Lock()
		if q.closed {
			q.mu.Unlock()
			return errOutboundClosed
		}
		lane := q.lanes[laneKey]
		if lane == nil {
			lane = &outboundLane{ch: make(chan outboundItem, q.queueSz)}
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
		select {
		case lane.ch <- item:
			lane.mu.Unlock()
			return nil
		case <-ctx.Done():
			lane.mu.Unlock()
			return ctx.Err()
		case <-q.done:
			lane.mu.Unlock()
			return errOutboundClosed
		}
	}
}

// submitSync enqueues item and waits for the worker's send result, preserving
// synchronous semantics (and per-lane ordering) for callers that depend on
// the outcome — progress message IDs, git-report success markers, command
// responses.
func (q *outboundQueue) submitSync(ctx context.Context, laneKey string, item outboundItem) error {
	if item.result == nil {
		item.result = make(chan error, 1)
	}
	if err := q.submit(ctx, laneKey, item); err != nil {
		return err
	}
	select {
	case err := <-item.result:
		return err
	case <-q.ctx.Done():
		return errOutboundClosed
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
		case <-q.done:
			// Shutdown: deliver whatever is already queued, then exit. The
			// lane is retired under lane.mu once empty so a submit racing the
			// drain either lands before the check (and is delivered) or sees
			// dead/closed and fails instead of stranding an item.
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
			}
		}
	}
}

// tryRetire marks an empty lane dead and removes it so the next submit
// creates a fresh lane. Holding lane.mu serializes against submit's channel
// send, so no accepted item can be stranded on a retiring lane.
func (q *outboundQueue) tryRetire(key string, lane *outboundLane) bool {
	lane.mu.Lock()
	defer lane.mu.Unlock()
	if len(lane.ch) != 0 {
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
	err := item.run(q.ctx)
	if item.result != nil {
		item.result <- err
	}
	if err != nil {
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
	case <-time.After(outboundDrainTimeout):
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
