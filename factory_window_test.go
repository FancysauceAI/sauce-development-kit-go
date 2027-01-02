//go:build go1.25

package fancysauce

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"testing/synctest"
	"time"
)

func TestFactoryImmediateSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, err := Init(Config{APIKey: "fs_test", Name: "scheduler"})
		if err != nil {
			t.Fatal(err)
		}
		sent := make(chan Batch, 5)
		c.factory.send = func(_ context.Context, _ string, body []byte, _ bool) (*http.Response, error) {
			var b Batch
			if err := json.Unmarshal(body, &b); err != nil {
				t.Error(err)
			}
			sent <- b
			return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
		}
		f, err := c.Factory(Deployment{TenantID: "tenant", Host: "worker", Namespace: "pool"})
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.Job("job").Claude(t.Context(), Step{Name: "build"}, func(ctx context.Context, _ []string) (Result, error) {
			if err := c.ForceFlush(ctx); err != nil {
				return Result{}, err
			}
			<-sent // start
			ReportProgress(ctx, Result{SessionID: "session"})
			ReportProgress(ctx, Result{SessionID: "different"})
			time.Sleep(10 * time.Millisecond)
			synctest.Wait()
			if len(sent) != 1 {
				t.Errorf("got %d live updates, want one", len(sent))
			} else if b := <-sent; len(b.Events) != 1 || b.Events[0].Observation.SessionID != "session" || b.Events[0].Observation.Status != "running" {
				t.Error("missing live session")
			}
			return Result{}, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Shutdown(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}
