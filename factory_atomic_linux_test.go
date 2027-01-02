package fancysauce_test

import (
	"bytes"
	"net/http"
	"os"
	"syscall"
	"testing"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

// A reader must see the finished file arrive by rename, never by a direct write.
func TestFactoryAtomicPublication(t *testing.T) {
	dir := t.TempDir()
	fd, err := syscall.InotifyInit1(syscall.IN_NONBLOCK | syscall.IN_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) { w.WriteHeader(403) })
	_, f := deliveryClient(t, fs.Config{Endpoint: endpoint, FactoryOutbox: dir})
	dir = batchDir(t, dir)
	if _, err := syscall.InotifyAddWatch(fd, dir, syscall.IN_MOVED_TO); err != nil {
		t.Fatal(err)
	}
	runStep(t, f, "job")
	files, err := os.ReadDir(dir)
	if err != nil || len(files) != 2 {
		t.Fatal("missing outbox file", err)
	}
	var events [4096]byte
	n, err := syscall.Read(fd, events[:])
	if err != nil || !bytes.Contains(events[:n], []byte(files[0].Name())) || !bytes.Contains(events[:n], []byte(files[1].Name())) {
		t.Fatal("outbox file was not published by rename", err)
	}
}
