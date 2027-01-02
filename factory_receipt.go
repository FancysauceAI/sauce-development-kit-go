package fancysauce

import "context"

// FactoryReceipt reports one automatic delivery outcome. RecordType is "event"
// or "evidence". Result is "accepted", "dropped" or "waiting" at shutdown.
type FactoryReceipt struct {
	JobID, EventKey, RecordType, Result string
}

type factoryReceipts struct {
	callback func(FactoryReceipt)
	pending  []FactoryReceipt
	running  bool
}

// The sender marks records under the same lock used to snapshot unresolved
// records at shutdown. A late response cannot generate a second receipt.
func (q *factoryQueue) resolve(records []factoryRecord, result string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if !q.stopped {
		q.notify(records, result)
	}
	clear(records)
}

// Caller holds q.mu. A slow receipt handler must not stall delivery or a worker.
func (q *factoryQueue) notify(records []factoryRecord, result string) {
	r := &q.receipts
	if r.callback == nil {
		return
	}
	for _, record := range records {
		if record != (factoryRecord{}) {
			id := record.identity()
			r.pending = append(r.pending, FactoryReceipt{id.JobID, id.EventKey, id.RecordType, result})
		}
	}
	if !q.stopped && !r.running && len(r.pending) > 0 {
		r.running = true
		go q.drainReceipts(false)
	}
}

// Shutdown takes over any callbacks that have not yet started. A callback
// already in progress can itself be calling ForceFlush or Shutdown.
func (q *factoryQueue) drainReceipts(shutdown bool) {
	q.mu.Lock()
	r := &q.receipts
	for len(r.pending) > 0 && (shutdown || !q.stopped) {
		item := r.pending[0]
		r.pending[0] = FactoryReceipt{}
		r.pending = r.pending[1:]
		q.mu.Unlock()
		r.callback(item)
		q.mu.Lock()
	}
	if !shutdown {
		r.running = false
	}
	q.mu.Unlock()
}

// A callback already running can outlive the deadline. Discard any callbacks
// that have not started, so they cannot run after Shutdown returns.
func (q *factoryQueue) finishReceipts(ctx context.Context) error {
	q.mu.Lock()
	if len(q.receipts.pending) == 0 {
		q.mu.Unlock()
		return nil
	}
	if err := ctx.Err(); err != nil {
		q.receipts.pending = nil
		q.mu.Unlock()
		return err
	}
	q.mu.Unlock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		q.drainReceipts(true)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		q.mu.Lock()
		q.receipts.pending = nil
		q.mu.Unlock()
		return ctx.Err()
	}
}
