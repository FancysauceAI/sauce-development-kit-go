package fancysauce

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"time"
)

const (
	maxFactoryRecords = 250
	maxFactoryBytes   = 512 << 10
)

type conflict struct {
	IntegrationID, Host, JobID, EventKey, RecordType string
}

func (e *Event) identity() conflict {
	return conflict{e.IntegrationID, e.Host, e.Observation.JobID, e.EventKey, "event"}
}

// The receiver requires both arrays, including for event-only clients.
func (b Batch) payload() ([]byte, error) {
	return json.Marshal(struct {
		Batch
		Evidence [0]struct{} `json:"evidence"`
	}{Batch: b})
}

// A nil entry marks an event already resolved by a partial delivery.
func factoryRecords(group []*queuedRun) []*Event {
	var records []*Event
	for _, r := range group {
		for i := range r.Events {
			records = append(records, &r.Events[i])
		}
	}
	return records
}

func unresolved(records []*Event) Batch {
	var b Batch
	for _, e := range records {
		if e != nil {
			b.Events = append(b.Events, *e)
		}
	}
	return b
}

func (q *factoryQueue) deliver(ctx context.Context, group []*queuedRun, records []*Event) error {
	var err error
	for i := 0; i < len(records); i += maxFactoryRecords {
		if err = q.submit(ctx, records[i:min(i+maxFactoryRecords, len(records))]); err != nil {
			break
		}
	}
	for _, r := range group {
		n := len(r.Events)
		if err != nil {
			r.Batch = unresolved(records[:n])
		} else {
			r.Batch = Batch{}
		}
		records = records[n:]
		if r.file != "" {
			q.checkpoint(r, n)
		}
	}
	return err
}

func (q *factoryQueue) submit(ctx context.Context, records []*Event) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		b := unresolved(records)
		count := len(b.Events)
		if count == 0 {
			return nil
		}
		payload, err := b.payload()
		if err != nil {
			q.warn("could not encode factory records")
			return err
		}
		status := http.StatusRequestEntityTooLarge
		var conflicts []conflict
		if len(payload) <= maxFactoryBytes {
			status, conflicts, err = q.request(ctx, payload)
			if err != nil {
				return err
			}
		}
		rejected := &HTTPError{status}
		switch status {
		case http.StatusNoContent:
			q.resolve(records, "accepted")
			return nil
		case http.StatusConflict:
			if !q.dropConflicts(records, conflicts) {
				q.warn("factory conflict did not identify a submitted record, delivery paused")
				return rejected
			}
			q.fail(fmt.Errorf("%w: dropped conflicting factory records", rejected))
		case http.StatusBadRequest, http.StatusRequestEntityTooLarge:
			if count == 1 {
				q.resolve(records, "dropped")
				q.fail(fmt.Errorf("%w: dropped invalid or oversized factory record", rejected))
				return nil
			}
			mid := len(records) / 2
			if err := q.submit(ctx, records[:mid]); err != nil {
				return err
			}
			return q.submit(ctx, records[mid:])
		default:
			q.warn(rejected.Error() + ": factory delivery paused until next Init")
			return rejected
		}
	}
}

// A conflict within this request can name several attempts. Retry the first
// alone to find out whether it also conflicts with an already stored record.
func (q *factoryQueue) dropConflicts(records []*Event, conflicts []conflict) bool {
	first := make(map[conflict]int)
	for i, r := range records {
		if r == nil || !slices.Contains(conflicts, r.identity()) {
			continue
		}
		id := r.identity()
		if _, seen := first[id]; !seen {
			first[id] = i
		} else {
			q.resolve(records[i:i+1], "dropped")
			first[id] = -1 // Keep the first copy for the next request.
		}
	}
	for _, i := range first {
		if i >= 0 {
			q.resolve(records[i:i+1], "dropped")
		}
	}
	return len(first) != 0
}

func readConflicts(res *http.Response) ([]conflict, error) {
	data, err := io.ReadAll(io.LimitReader(res.Body, maxFactoryBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxFactoryBytes {
		return nil, nil
	}
	var body struct{ Conflicts []conflict }
	err = json.NewDecoder(bytes.NewReader(data)).Decode(&body)
	if err == io.ErrUnexpectedEOF {
		return nil, err
	}
	if err != nil {
		return nil, nil // A complete but invalid response cannot identify records.
	}
	return body.Conflicts, nil
}

func (q *factoryQueue) request(ctx context.Context, payload []byte) (int, []conflict, error) {
	backoff := time.Second
	for {
		res, err := q.send(ctx, "/v1/factory-runs", payload, false)
		delay := backoff
		warning := "factory network error, retrying delivery"
		if err == nil {
			var conflicts []conflict
			switch {
			case res.StatusCode == http.StatusConflict:
				conflicts, err = readConflicts(res)
			case res.StatusCode == http.StatusTooManyRequests || res.StatusCode/100 == 5:
				err = &HTTPError{res.StatusCode}
				warning = err.Error() + ": retrying factory delivery"
				if seconds, parseErr := strconv.ParseUint(res.Header.Get("Retry-After"), 10, 32); parseErr == nil {
					delay = max(delay, time.Duration(seconds)*time.Second)
				}
			}
			closeResponse(res)
			if err == nil {
				q.mu.Lock()
				q.retry = nil
				q.mu.Unlock()
				return res.StatusCode, conflicts, nil
			}
		}
		if ctx.Err() != nil {
			return 0, nil, ctx.Err()
		}
		q.mu.Lock()
		q.retry = err
		q.mu.Unlock()
		q.warn(warning)
		select {
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		case <-time.After(delay):
		}
		backoff = min(backoff*2, time.Minute)
	}
}
