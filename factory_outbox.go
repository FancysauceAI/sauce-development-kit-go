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
	Endpoint string `json:"endpoint"`
	Batch    Batch  `json:"batch"`
}

func (q *factoryQueue) restore() {
	entries, err := os.ReadDir(q.dir)
	if errors.Is(err, os.ErrNotExist) {
		return
	}
	if err != nil || (len(entries) > 0 && !privateDir(q.dir)) {
		q.fail(errors.New("fancysauce: cannot read a private factory outbox"))
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() {
			continue
		}
		path := filepath.Join(q.dir, name)
		if strings.HasPrefix(name, ".pending-") {
			if info, err := entry.Info(); err == nil && time.Since(info.ModTime()) > 24*time.Hour {
				if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
					q.client.warn("could not remove old factory outbox temporary file")
				}
			}
			continue
		}
		if !strings.HasPrefix(name, "factory-") || !strings.HasSuffix(name, ".json") {
			continue
		}
		data, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue // Another sender finished this file after ReadDir.
		}
		var f outboxFile
		if err != nil || json.Unmarshal(data, &f) != nil || f.Endpoint == "" || len(f.Batch.Events)+len(f.Batch.Evidence) == 0 {
			q.fail(fmt.Errorf("fancysauce: cannot restore factory batch %q", name))
			continue
		}
		if f.Endpoint == q.endpoint {
			q.append(&queuedRun{Batch: f.Batch, file: path})
		} else {
			q.client.warn("factory outbox contains batches for another endpoint")
		}
	}
}

func (q *factoryQueue) save(r *queuedRun) error {
	path := r.file
	if path == "" {
		path = filepath.Join(q.dir, "factory-"+rand.Text()+".json")
	}
	if err := writeOutbox(path, outboxFile{q.endpoint, r.Batch}); err != nil {
		return errors.New("fancysauce: cannot persist factory batch, keeping it in memory")
	}
	r.file = path
	return nil
}

func privateDir(dir string) bool {
	info, err := os.Lstat(dir)
	return err == nil && info.IsDir() && (runtime.GOOS == "windows" || info.Mode().Perm() == 0700)
}

func writeOutbox(path string, data outboxFile) error {
	dir := filepath.Dir(path)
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
	switch n := len(r.Events) + len(r.Evidence); {
	case n == 0:
		if err := os.Remove(r.file); err != nil && !errors.Is(err, os.ErrNotExist) {
			q.fail(errors.New("fancysauce: cannot remove completed factory batch"))
		}
	case n < original:
		if err := q.save(r); err != nil {
			q.fail(err)
		}
	}
}
