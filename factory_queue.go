package fancysauce

import (
	"container/list"
	"context"
	"errors"
	"os"
	"slices"
	"sync"
	"time"
)

const factoryQueueLimit = 512

type queuedRun struct {
	Batch
	file      string
	recovered bool
	seq       uint64
	boundary  bool
	ready     time.Time
}

type factoryQueue struct {
	ends          map[string]*list.Element
	endOrder      list.List
	client        *Client
	send          requestFunc
	endpoint, dir string
	owner         *os.File
	steps         int
	scanTimer     *time.Timer
	retryRemoval  map[string]string // Open record path keyed by attempt.
	attempts      map[string]*stepProgress

	mu                     sync.Mutex
	pending, active        []*queuedRun
	memory                 int // Waiting batches with no durable copy.
	last                   uint64
	changed, wake          chan struct{}
	cancel                 context.CancelFunc
	failure, paused, retry error
	stopped                bool
	warningCalls           int
	receipts               factoryReceipts
	records                []factoryRecord
}

func (q *factoryQueue) init(c *Client, send requestFunc, endpoint, dir string) {
	q.client, q.send, q.endpoint, q.dir = c, send, endpoint, dir
	if dir != "" {
		q.restore()
	}
}

// The caller owns the returned batch, including its nested links.
func (q *factoryQueue) enqueue(b Batch, progress bool, open string, saved chan struct{}) {
	b.Events = slices.Clone(b.Events)
	for i := range b.Events {
		b.Events[i].Observation.Links = slices.Clone(b.Events[i].Observation.Links)
	}
	b.Evidence = slices.Clone(b.Evidence)
	run := &queuedRun{Batch: b}
	if progress {
		run.ready = time.Now().Add(time.Second)
	}
	if q.dir != "" {
		if open != "" {
			run.file = finalPath(open)
		}
		saveErr := q.save(run)
		retireErr := removeOpen(open)
		if retireErr != nil {
			// Retry before storing a verdict, or at shutdown if none arrives.
			e := b.Events[0]
			id := observationKey(e.Scope, e.Observation, "finish")
			q.mu.Lock()
			if q.retryRemoval == nil {
				q.retryRemoval = make(map[string]string)
			}
			q.retryRemoval[id] = open
			q.mu.Unlock()
		}
		// Warn can call Outcome synchronously. Publish the result of both
		// filesystem operations before calling any user code.
		if saved != nil {
			close(saved)
		}
		if saveErr != nil {
			run.file = ""
			q.fail(saveErr)
		}
		if retireErr != nil {
			q.fail(retireErr)
			if run.file != "" {
				// Recovery will see the saved end before removing the open record.
				return
			}
		}
	}

	q.mu.Lock()
	if q.client.closed.Load() {
		q.mu.Unlock()
		q.fail(errors.New("fancysauce: factory run finished after shutdown began"))
		return
	}
	// Pack small updates into bounded batches, without crossing a flush boundary.
	if n := len(q.pending); progress && n > 0 && run.file == "" {
		last := q.pending[n-1]
		if last.file == "" && !last.boundary && !last.ready.IsZero() && len(last.Events)+len(last.Evidence)+len(b.Events)+len(b.Evidence) <= maxFactoryRecords {
			last.Events = append(last.Events, b.Events...)
			last.Evidence = append(last.Evidence, b.Evidence...)
			q.signal()
			q.mu.Unlock()
			return
		}
	}
	full := run.file == "" && q.memory == factoryQueueLimit
	if full {
		i := slices.IndexFunc(q.pending, func(r *queuedRun) bool { return r.file == "" })
		q.notify(factoryRecords(q.pending[i:i+1]), "dropped")
		q.pending = slices.Delete(q.pending, i, i+1)
		q.memory--
		q.failure = errors.New("fancysauce: factory queue full, dropped oldest in-memory batch")
	}
	q.queue(run)
	err := q.failure
	q.mu.Unlock()
	if full {
		q.warn(err.Error())
	}
}

// Caller holds q.mu. Wake an idle sender for newly claimed batches too.
func (q *factoryQueue) queue(run *queuedRun) {
	q.append(run)
	q.signal()
	if q.cancel == nil && q.paused == nil {
		q.start()
	}
}

func (q *factoryQueue) append(run *queuedRun) {
	if run.file == "" {
		q.memory++
	}
	q.last++
	run.seq = q.last
	q.pending = append(q.pending, run)
}

func (q *factoryQueue) fail(err error) {
	q.mu.Lock()
	q.failure = err
	q.mu.Unlock()
	q.warn(err.Error())
}

// Admit callbacks under the same lock as stop, but run user code unlocked.
func (q *factoryQueue) warn(msg string) {
	q.mu.Lock()
	if q.stopped {
		q.mu.Unlock()
		return
	}
	q.warningCalls++
	q.mu.Unlock()
	q.client.warn(msg)
	q.mu.Lock()
	q.warningCalls--
	q.mu.Unlock()
}

func (q *factoryQueue) start() {
	ctx, cancel := context.WithCancel(context.Background())
	q.cancel, q.changed = cancel, make(chan struct{})
	go q.run(ctx)
}

func (q *factoryQueue) signal() {
	if q.wake != nil {
		close(q.wake)
		q.wake = nil
	}
}

// A start, finish, flush or full request bypasses the progress window.
func (q *factoryQueue) delay() time.Duration {
	n := 0
	for _, r := range q.pending {
		n += len(r.Events) + len(r.Evidence)
		if r.boundary || r.ready.IsZero() || n >= maxFactoryRecords {
			return 0
		}
	}
	return time.Until(q.pending[0].ready)
}

func (q *factoryQueue) run(ctx context.Context) {
	// Give steps finishing together a short window to share a request.
	select {
	case <-time.After(5 * time.Millisecond):
	case <-ctx.Done():
	}
	q.mu.Lock()
	for len(q.pending) > 0 && ctx.Err() == nil {
		if delay := q.delay(); delay > 0 {
			wake := make(chan struct{})
			q.wake = wake
			q.mu.Unlock()
			select {
			case <-ctx.Done():
			case <-wake:
			case <-time.After(delay):
			}
			q.mu.Lock()
			continue
		}
		count := 0
		for len(q.pending) > 0 {
			r := q.pending[0]
			n := len(r.Events) + len(r.Evidence)
			if count > 0 && count+n > maxFactoryRecords {
				break
			}
			count += n
			if r.file == "" {
				q.memory--
			}
			q.active = append(q.active, r)
			q.pending[0] = nil
			q.pending = q.pending[1:]
			if r.boundary {
				break
			}
		}
		q.records = factoryRecords(q.active)
		q.mu.Unlock()
		err := q.deliver(ctx, q.active, q.records)
		q.mu.Lock()
		if err != nil {
			q.paused = err
			break
		}
		q.records = nil
		q.active = nil
		close(q.changed)
		q.changed = make(chan struct{})
	}
	if q.paused == nil {
		q.paused = ctx.Err()
	}
	q.cancel()
	q.cancel = nil
	close(q.changed)
	q.mu.Unlock()
}

// A flush marks a FIFO boundary so later arrivals cannot extend its wait.
func (q *factoryQueue) boundary() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	if n := len(q.pending); n > 0 {
		q.pending[n-1].boundary = true
		q.signal()
	}
	return q.last
}

func (q *factoryQueue) wait(ctx context.Context, target uint64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.paused == nil && ((len(q.active) > 0 && q.active[0].seq <= target) ||
		(len(q.pending) > 0 && q.pending[0].seq <= target)) {
		if err := ctx.Err(); err != nil {
			return errors.Join(err, q.failure, q.retry)
		}
		changed := q.changed
		q.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		q.mu.Lock()
	}
	return errors.Join(q.failure, q.paused)
}

func (q *factoryQueue) stop(ctx context.Context) error {
	err := q.wait(ctx, q.boundary())
	q.mu.Lock()
	q.stopped = true
	if q.scanTimer != nil {
		q.scanTimer.Stop()
	}
	q.releaseOwner()
	if q.receipts.callback != nil {
		q.notify(q.records, "waiting")
		q.notify(factoryRecords(q.pending), "waiting")
	}
	// Never reenter a warning callback that may itself be waiting on Shutdown.
	notify := q.cancel != nil && q.warningCalls == 0
	if q.cancel != nil {
		q.cancel()
	}
	q.mu.Unlock()
	if notify {
		q.client.warn("shutdown interrupted factory delivery")
	}
	return err
}
