package fancysauce_test

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestFactoryOutboxCleanup(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "outbox")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	write := func(name, data string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	old := write(".pending-old", "")
	recent := write(".pending-new", "")
	then := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(old, then, then); err != nil {
		t.Fatal(err)
	}
	const foreign = `{"endpoint":"https://other.example","batch":{"events":[{}]}}`
	write("factory-a.json", foreign)
	write("factory-b.json", foreign)
	last := write("factory-c.json", "")
	var warnings []string
	warn := func(msg string) {
		warnings = append(warnings, msg)
		// Simulate another sender removing the last file after ReadDir.
		if len(warnings) == 1 {
			if err := os.Remove(last); err != nil {
				t.Error(err)
			}
		}
	}
	c, _ := deliveryClient(t, fs.Config{Endpoint: "http://127.0.0.1", FactoryOutbox: dir, Warn: warn})
	if err := c.Shutdown(t.Context()); err != nil || len(warnings) != 1 || !strings.Contains(warnings[0], "endpoint") {
		t.Fatalf("warnings %v, shutdown %v", warnings, err)
	}
	if _, err := os.Stat(old); !os.IsNotExist(err) {
		t.Error("old temporary file remains")
	}
	if _, err := os.Stat(recent); err != nil {
		t.Error("removed active temporary file", err)
	}
}

func TestFactoryCorruptOutbox(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	const name = "factory-broken.json"
	for _, data := range []string{"{", `{"endpoint":"http://127.0.0.1","batch":{}}`} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		var warning string
		c, _ := deliveryClient(t, fs.Config{Endpoint: "http://127.0.0.1", FactoryOutbox: dir, Warn: func(msg string) { warning = msg }})
		if err := c.Shutdown(t.Context()); err == nil || !strings.Contains(warning, name) {
			t.Fatal("missing corrupt filename", warning, err)
		}
	}
}

func TestFactoryWideOutbox(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows directories use ACLs")
	}
	dir := t.TempDir()
	if err := os.Chmod(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "unrelated"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) { w.WriteHeader(403) })
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint, FactoryOutbox: dir})
	runStep(t, f, "job")
	_ = c.Shutdown(t.Context())
	if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
		t.Fatal("wrote to a shared directory", err)
	}
	if info, err := os.Stat(dir); err != nil || info.Mode().Perm() != 0755 {
		t.Fatal("changed shared permissions", err)
	}
}

func TestFactoryLegacyOutbox(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	var got atomic.Int32
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		for _, e := range b.Events {
			got.Add(1)
			o := e.Observation
			if e.EventKey != "finish" || o.SessionID != "thread" || len(o.Links) != 1 || o.Links[0].Kind != "handoff" {
				t.Error("wrong migrated event", e)
			}
		}
		w.WriteHeader(204)
	})
	for i, events := range []string{`null`, `[{"eventKey":"finish","observation":{"status":"completed","links":[{"kind":"handoff","host":"other"},{"kind":"original_session","id":"thread"}]}}]`} {
		raw := fmt.Sprintf(`{"endpoint":%q,"batch":{"events":%s,"evidence":[{"kind":"request"}]}}`, endpoint, events)
		if err := os.WriteFile(filepath.Join(dir, fmt.Sprintf("factory-%d.json", i)), []byte(raw), 0600); err != nil {
			t.Fatal(err)
		}
	}
	c, _ := deliveryClient(t, fs.Config{Endpoint: endpoint, FactoryOutbox: dir})
	if err := c.Shutdown(t.Context()); err != nil || got.Load() != 1 {
		t.Fatal("legacy replay", got.Load(), err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatal("legacy files remain", files, err)
	}
}
