package main

import (
	"context"
	"encoding/json"
	"log"
	"os"

	fancysauce "github.com/FancysauceAI/sauce-development-kit-go"
)

func main() {
	client, err := fancysauce.Init(fancysauce.Config{APIKey: "fs_test_offline", Name: "scheduler"})
	if err != nil {
		log.Fatal(err)
	}
	factory, err := client.Factory(fancysauce.Deployment{
		TenantID: "tenant-a", Host: "pool-1",
		Namespace: "pool-1", InstallID: "install-1",
	})
	if err != nil {
		log.Fatal(err)
	}
	job := factory.Job("job-42")
	ctx := context.Background()
	build, err := job.Claude(ctx, fancysauce.Step{Name: "build", Attempt: 2}, buildWorker)
	if err != nil {
		log.Fatal(err)
	}
	review, err := job.Codex(ctx, fancysauce.Step{Name: "review", ParentStepID: "build/1"}, reviewWorker)
	if err != nil {
		log.Fatal(err)
	}
	batch := fancysauce.Batch{
		Events:   append(build.Events, review.Events...),
		Evidence: append(build.Evidence, review.Evidence...),
	}
	out := json.NewEncoder(os.Stdout)
	out.SetIndent("", "  ")
	if err := out.Encode(batch); err != nil {
		log.Fatal(err)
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
