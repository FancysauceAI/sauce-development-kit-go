package fancysauce

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

type outboxFile struct {
	Endpoint  string `json:"endpoint"`
	Batch     Batch  `json:"batch"`
	Recovered bool   `json:"recovered,omitempty"`
}

func (q *factoryQueue) restore() {
	if err := prepareOutbox(q.dir); err != nil {
		q.fail(errOutboxWrite)
		return
	}
	q.openOwner()
	q.scanOutbox(true)
	q.mu.Lock()
	if q.owner != nil {
		q.scanTimer = time.AfterFunc(scanInterval, q.rescan)
	}
	if len(q.pending) > 0 {
		q.start()
	}
	q.mu.Unlock()
}

func (q *factoryQueue) scanOutbox(initial bool) {
	entries, err := os.ReadDir(q.dir)
	if err != nil {
		q.fail(errors.New("fancysauce: cannot read factory outbox"))
		return
	}
	// Claim files under each old owner's lock. Our own lock protects them
	// until the entire scan has resolved competing records.
	var stored, recovered []*queuedRun
	claim := func(path string) {
		run := q.claimBatch(path)
		if run == nil {
			return
		}
		if run.recovered && len(run.Events) == 1 {
			recovered = append(recovered, run)
		} else {
			stored = append(stored, run)
		}
	}
	prefix := q.ownerPrefix()
	for _, entry := range entries {
		if q.client.closed.Load() {
			return
		}
		name := entry.Name()
		path := filepath.Join(q.dir, name)
		if entry.IsDir() && q.owner != nil && strings.HasPrefix(name, prefix) && path != q.owner.Name() {
			q.recoverOwner(path, claim)
			continue
		}
		if !initial || !entry.Type().IsRegular() {
			continue
		}
		if strings.HasPrefix(name, ".pending-") {
			if info, err := entry.Info(); err == nil && time.Since(info.ModTime()) > 24*time.Hour {
				if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
					q.client.warn("could not remove old factory outbox temporary file")
				}
			}
			continue
		}
		if isBatch(name) {
			claim(path)
		}
	}
	q.restoreBatches(stored, recovered)
}

func isBatch(name string) bool {
	return strings.HasPrefix(name, "factory-") && strings.HasSuffix(name, ".json")
}

// Distinguish obsolete usage-only files from corrupt or missing batches.
func legacyBatch(data []byte) bool {
	var f struct {
		Batch struct{ Evidence []json.RawMessage }
	}
	return json.Unmarshal(data, &f) == nil && len(f.Batch.Evidence) > 0
}

func (q *factoryQueue) claimBatch(path string) *queuedRun {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil // Another sender finished this file after ReadDir.
	}
	var f outboxFile
	if err != nil || json.Unmarshal(data, &f) != nil || f.Endpoint == "" || (len(f.Batch.Events) == 0 && !legacyBatch(data)) {
		q.fail(fmt.Errorf("fancysauce: cannot restore factory batch %q", filepath.Base(path)))
		return nil
	}
	if f.Endpoint != q.endpoint {
		q.warn("factory outbox contains batches for another endpoint")
		return nil
	}
	// Older versions also wrote batches with only usage records.
	if len(f.Batch.Events) == 0 {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			q.fail(errors.New("fancysauce: cannot remove empty factory batch"))
		}
		return nil
	}
	if q.owner != nil {
		// Claim the pending batch while the previous owner's lock is held.
		dst := filepath.Join(q.owner.Name(), "factory-"+rand.Text()+".json")
		if err := os.Rename(path, dst); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				q.fail(errors.New("fancysauce: cannot claim factory batch"))
			}
			return nil
		}
		path = dst
	}
	return &queuedRun{Batch: f.Batch, file: path, recovered: f.Recovered}
}

func (q *factoryQueue) restoreBatches(stored, recovered []*queuedRun) {
	// A scan can exceed the bounded end cache. Keep its decisions until
	// every synthetic cancellation has been checked, regardless of order.
	known := make(map[string]bool)
	q.mu.Lock()
	for _, run := range recovered {
		e := run.Events[0]
		id := observationKey(e.Scope, e.Observation, "finish")
		known[id] = q.ends[id] != nil
	}
	for _, run := range stored {
		for _, e := range run.Events {
			if e.Observation.Status == "running" {
				continue
			}
			id := observationKey(e.Scope, e.Observation, "finish")
			if _, recovering := known[id]; recovering {
				known[id] = true
			}
			end := q.endFor(id)
			record := &end.finish
			if e.EventKey == observationKey(e.Scope, e.Observation, "outcome") {
				record = &end.outcome
			}
			if *record == nil {
				*record = snapshot(e.Observation)
			}
		}
	}
	var discard []string
	for _, run := range recovered {
		e := run.Events[0]
		id := observationKey(e.Scope, e.Observation, "finish")
		if known[id] {
			discard = append(discard, run.file)
			continue
		}
		known[id] = true
		q.endFor(id).finish = snapshot(e.Observation)
		stored = append(stored, run)
	}
	q.mu.Unlock()

	// Remove stale cancellations before delivery can retire their winners.
	for _, path := range discard {
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			q.fail(errors.New("fancysauce: cannot remove conflicting recovered end"))
		}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.client.closed.Load() {
		return // The claimed files stay for the next owner.
	}
	for _, run := range stored {
		if q.scanTimer == nil {
			q.append(run)
		} else {
			q.queue(run)
		}
	}
}

var errOutboxWrite = errors.New("fancysauce: cannot persist factory batch, keeping it in memory")

func (q *factoryQueue) save(r *queuedRun) error {
	path := r.file
	if path == "" {
		dir := q.dir
		if q.owner != nil {
			dir = q.owner.Name()
		} else if err := prepareOutbox(dir); err != nil {
			return errOutboxWrite
		}
		path = filepath.Join(dir, "factory-"+rand.Text()+".json")
	}
	if err := writeOutbox(path, outboxFile{q.endpoint, r.Batch, r.recovered}); err != nil {
		return errOutboxWrite
	}
	r.file = path
	return nil
}

func privateDir(dir string) bool {
	info, err := os.Lstat(dir)
	return err == nil && info.IsDir() && (runtime.GOOS == "windows" || info.Mode().Perm() == 0700)
}

func prepareOutbox(dir string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if !privateDir(dir) {
		// Only tighten an empty directory. A concurrent writer may have
		// already secured it and published a file since the first check.
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		if len(entries) == 0 {
			info, err := os.Lstat(dir)
			if err != nil || !info.IsDir() {
				return os.ErrInvalid
			}
			if err := os.Chmod(dir, 0700); err != nil {
				return err
			}
		} else if !privateDir(dir) {
			return os.ErrPermission
		}
	}
	return nil
}

func writeOutbox(path string, data any) error {
	dir := filepath.Dir(path)
	if !privateDir(dir) {
		return os.ErrPermission
	}
	tmp, err := os.CreateTemp(dir, ".pending-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err = json.NewEncoder(tmp).Encode(data); err == nil {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

func (q *factoryQueue) checkpoint(r *queuedRun, original int) {
	// Shutdown can return before a cancelled HTTP request finishes. Once
	// the lock is gone, only the next owner may change these files.
	q.mu.Lock()
	if q.stopped {
		q.mu.Unlock()
		return
	}
	var failure error
	switch n := len(r.Events); {
	case n == 0:
		if err := os.Remove(r.file); err != nil && !errors.Is(err, os.ErrNotExist) {
			failure = errors.New("fancysauce: cannot remove completed factory batch")
		}
	case n < original:
		failure = q.save(r)
	}
	q.mu.Unlock()
	if failure != nil {
		q.fail(failure)
	}
}
