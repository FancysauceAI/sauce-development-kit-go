package fancysauce_test

import (
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fs "github.com/FancysauceAI/sauce-development-kit-go"
)

func TestFactoryRepeatedIdentity(t *testing.T) {
	// Hold one request so both attempts are in the next request together.
	ready, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var calls atomic.Int32
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		switch calls.Add(1) {
		case 1:
			close(ready)
			<-release
		case 2, 3:
			want := 6 - int(calls.Load())
			if len(b.Events) != want || b.Events[0].Observation.Attempt != 1 || len(b.Evidence) != 2 {
				t.Errorf("wanted %d events starting with attempt one and both evidence records", want)
				w.WriteHeader(403)
				return
			}
			w.WriteHeader(409)
			fmt.Fprintf(w, `{"conflicts":[{"integrationId":"scheduler","host":"worker","jobId":"job","eventKey":%q,"recordType":"event"}]}`, b.Events[0].EventKey)
			return
		case 4:
			if len(b.Events) != 2 || b.Events[0].Observation.Status != "completed" || b.Events[1].Observation.Status != "completed" || len(b.Evidence) != 2 {
				t.Error("second conflict should remove the remaining event only")
			}
		}
		w.WriteHeader(204)
	})
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint})
	runStep(t, f, "active")
	select {
	case <-ready:
	case <-time.After(time.Second):
		t.Fatal("no background request")
	}
	for attempt := 1; attempt <= 2; attempt++ {
		_, err := f.Job("job").Claude(t.Context(), fs.Step{Name: "build", LaunchID: "shared", Attempt: attempt}, func(context.Context, []string) (fs.Result, error) {
			return fs.Result{}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	unblock()
	if err := c.Shutdown(t.Context()); err == nil || calls.Load() != 4 {
		t.Fatal("expected two conflicts and a successful retry", err, calls.Load())
	}
}

func TestFactoryUnmatchedConflict(t *testing.T) {
	var calls atomic.Int32
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		if calls.Add(1) > 1 {
			t.Error("unmatched conflict did not pause delivery")
			w.WriteHeader(204)
			return
		}
		w.WriteHeader(409)
		fmt.Fprintf(w, `{"conflicts":[
			{"integrationId":"scheduler","host":"worker","jobId":"other","eventKey":%q,"recordType":"event"},
			{"integrationId":"scheduler","host":"worker","jobId":"job","eventKey":%q,"recordType":"event"}]}`,
			b.Events[0].EventKey, b.Evidence[0].EventKey)
	})
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint})
	runStep(t, f, "job")
	if err := c.ForceFlush(t.Context()); err == nil {
		t.Fatal("expected conflict error")
	}
	runStep(t, f, "later")
	if err := c.Shutdown(t.Context()); err == nil || calls.Load() != 1 {
		t.Fatal("expected pause", err)
	}
}

func TestFactoryOversizedRecord(t *testing.T) {
	var warned, accepted atomic.Bool
	endpoint := factoryReceiver(t, func(w http.ResponseWriter, b fs.Batch) {
		if len(b.Events) > 0 {
			w.WriteHeader(413)
			return
		}
		accepted.Store(len(b.Evidence) == 1)
		w.WriteHeader(204)
	})
	c, f := deliveryClient(t, fs.Config{Endpoint: endpoint, Warn: func(string) { warned.Store(true) }})
	runStep(t, f, "job")
	if err := c.Shutdown(t.Context()); err == nil || !warned.Load() || !accepted.Load() {
		t.Fatal("expected a reported oversized event and accepted evidence", err)
	}
}
