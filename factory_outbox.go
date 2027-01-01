package fancysauce

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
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
	if err != nil {
		q.fail(errors.New("fancysauce: cannot read factory outbox"))
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		if !entry.Type().IsRegular() || !strings.HasPrefix(name, "factory-") || !strings.HasSuffix(name, ".json") {
			continue
		}
		path := filepath.Join(q.dir, name)
		data, err := os.ReadFile(path)
		var f outboxFile
		if err != nil || json.Unmarshal(data, &f) != nil || f.Endpoint == "" || len(f.Batch.Events)+len(f.Batch.Evidence) == 0 {
			q.fail(errors.New("fancysauce: cannot restore factory batch"))
			continue
		}
		if f.Endpoint == q.endpoint {
			q.append(&queuedRun{Batch: f.Batch, file: path})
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

func writeOutbox(path string, data outboxFile) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return os.ErrInvalid
	}
	if info.Mode().Perm() != 0700 {
		// Never change the permissions of an unrelated, populated directory.
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			// Another job may have just prepared the same directory.
			if current, err := os.Lstat(dir); err != nil || !current.IsDir() || current.Mode().Perm() != 0700 {
				return os.ErrPermission
			}
		}
		if err := os.Chmod(dir, 0700); err != nil {
			return err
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
