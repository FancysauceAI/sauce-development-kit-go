package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"time"

	fancysauce "github.com/FancysauceAI/sauce-development-kit-go"
)

func main() {
	// Print the automatically delivered requests without contacting a live receiver.
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var batch fancysauce.Batch
		if err := json.NewDecoder(r.Body).Decode(&batch); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		out := json.NewEncoder(os.Stdout)
		out.SetIndent("", "  ")
		if err := out.Encode(batch); err != nil {
			log.Print(err)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer receiver.Close()

	client, err := fancysauce.Init(fancysauce.Config{
		APIKey: "fs_test_offline", Name: "scheduler", Endpoint: receiver.URL,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.Shutdown(ctx); err != nil {
			log.Print(err)
		}
	}()

	factory, err := client.Factory(fancysauce.Deployment{
		TenantID: "tenant-a", Host: "pool-1",
		Namespace: "pool-1", InstallID: "install-1",
	})
	if err != nil {
		log.Print(err)
		return
	}
	job := factory.Job("job-42")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if _, err := job.Claude(ctx, fancysauce.Step{Name: "build", Attempt: 2}, buildWorker); err != nil {
		log.Print(err)
		return
	}
	if _, err := job.Codex(ctx, fancysauce.Step{Name: "review", ParentStepID: "build/1"}, reviewWorker); err != nil {
		log.Print(err)
	}
}

func buildWorker(context.Context, []string) (fancysauce.Result, error) {
	return fancysauce.Result{
		SessionID: "session-a",
		Requests:  []fancysauce.Request{{RequestID: "req-b"}},
	}, nil
}

func reviewWorker(context.Context, []string) (fancysauce.Result, error) {
	return fancysauce.Result{
		SessionID: "thread-c",
		Requests:  []fancysauce.Request{{TurnID: "turn-c", ResponseID: "resp-c"}},
	}, nil
}
