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
	prefix := q.ownerPrefix()
	for _, entry := range entries {
		if q.client.closed.Load() {
			return
		}
		name := entry.Name()
		path := filepath.Join(q.dir, name)
		if entry.IsDir() && q.owner != nil && strings.HasPrefix(name, prefix) && path != q.owner.Name() {
			q.recoverOwner(path)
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
			q.restoreBatch(path)
		}
	}
}

func isBatch(name string) bool {
	return strings.HasPrefix(name, "factory-") && strings.HasSuffix(name, ".json")
}

func (q *factoryQueue) restoreBatch(path string) {
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return // Another sender finished this file after ReadDir.
	}
	var f outboxFile
	if err != nil || json.Unmarshal(data, &f) != nil || f.Endpoint == "" || len(f.Batch.Events)+len(f.Batch.Evidence) == 0 {
		q.fail(fmt.Errorf("fancysauce: cannot restore factory batch %q", filepath.Base(path)))
		return
	}
	if f.Endpoint != q.endpoint {
		q.warn("factory outbox contains batches for another endpoint")
		return
	}
	if q.owner != nil {
		// Claim the pending batch while the previous owner's lock is held.
		dst := filepath.Join(q.owner.Name(), "factory-"+rand.Text()+".json")
		if err := os.Rename(path, dst); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				q.fail(errors.New("fancysauce: cannot claim factory batch"))
			}
			return
		}
		path = dst
	}
	if f.Recovered && len(f.Batch.Events) == 1 {
		if _, _, err := q.rememberEnd(f.Batch.Events[0]); errors.Is(err, ErrObservationConflict) {
			// The replacement already knows a verdict or another final end.
			// Discard the synthetic cancellation so it cannot replay later.
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				q.fail(errors.New("fancysauce: cannot remove conflicting recovered end"))
			}
			return
		}
	}
	run := &queuedRun{Batch: f.Batch, file: path, recovered: f.Recovered}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.client.closed.Load() {
		return
	} // The claimed file stays for the next owner.
	// The completion may already have been delivered before the crash.
	for _, e := range f.Batch.Events {
		if e.EventKey == observationKey(e.Scope, e.Observation, "outcome") {
			end := q.endFor(observationKey(e.Scope, e.Observation, "finish"))
			if end.outcome == nil {
				end.outcome = snapshot(e.Observation)
			}
		}
	}
	if q.scanTimer == nil {
		q.append(run) // Finish the initial scan before starting delivery.
	} else {
		q.queue(run)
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
	switch n := len(r.Events) + len(r.Evidence); {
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
