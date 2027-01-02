package fancysauce

import (
	"context"
	"time"
)

// FactoryReceipt reports one automatic delivery outcome. RecordType is "event"
// or "evidence". Result is "accepted", "dropped" or "waiting" at shutdown.
type FactoryReceipt struct {
	JobID, EventKey, RecordType, Result string
}

type factoryReceipts struct {
	callback func(FactoryReceipt)
	pending  []FactoryReceipt
	workers  int
	idle     chan struct{}
	until    time.Time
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
	if result == "dropped" {
		for _, record := range records {
			if e := record.event; e != nil && e.Observation.Status != "running" {
				q.forgetEnd(*e)
			}
		}
	}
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
	if !q.stopped && r.workers == 0 && len(r.pending) > 0 {
		q.startReceipts(false)
	}
}

// Count the worker until its last callback returns, even when pending is empty.
func (q *factoryQueue) startReceipts(shutdown bool) {
	r := &q.receipts
	if r.workers == 0 {
		r.idle = make(chan struct{})
	}
	r.workers++
	go q.drainReceipts(shutdown)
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
	r.workers--
	if r.workers == 0 {
		close(r.idle)
	}
	q.mu.Unlock()
}

// Share one grace period across concurrent and reentrant Shutdown calls.
// Delivery may have used all of ctx before queuing the waiting receipts.
func (q *factoryQueue) finishReceipts(ctx context.Context) error {
	q.mu.Lock()
	r := &q.receipts
	if r.workers == 0 && len(r.pending) == 0 {
		q.mu.Unlock()
		return nil
	}
	if r.until.IsZero() {
		r.until = time.Now().Add(100 * time.Millisecond)
		if len(r.pending) > 0 {
			q.startReceipts(true)
		}
	}
	idle, until := r.idle, r.until
	q.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-time.After(time.Until(until)):
		q.mu.Lock()
		r.pending = nil
		q.mu.Unlock()
		return ctx.Err()
	}
}
