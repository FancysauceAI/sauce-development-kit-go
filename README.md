# FancySauce SDK for Go

[![CI](https://github.com/FancysauceAI/sauce-development-kit-go/actions/workflows/ci.yml/badge.svg)](https://github.com/FancysauceAI/sauce-development-kit-go/actions/workflows/ci.yml)

Attribute OpenAI and Anthropic usage to the customers, products and features that drove it. Record billed provider batch results or connect Claude Code and Codex worker calls to jobs in your scheduler.

## Install

Use Go 1.24 or later. The SDK depends on OpenTelemetry. Choose the provider clients your application uses.

```sh
go get github.com/FancysauceAI/sauce-development-kit-go
```

## Instrument a provider

Initialize a client once per application configuration. The example below turns off prompt and response capture. The default is **full content capture**. Use separate keys for FancySauce and the model provider.

```go
package main

import (
    "context"
    "log"
    "net/http"
    "os"

    "github.com/FancysauceAI/sauce-development-kit-go"
    "github.com/openai/openai-go/v3"
    "github.com/openai/openai-go/v3/option"
    "github.com/openai/openai-go/v3/responses"
)

func main() {
    fancy, err := fancysauce.Init(fancysauce.Config{
        APIKey: os.Getenv("FANCYSAUCE_API_KEY"),
        Name: "support",
        Content: fancysauce.ContentNone,
        Attribution: fancysauce.Attribution{"environment": "production"},
    })
    if err != nil {
        log.Fatal(err)
    }
    defer func() {
        if err := fancy.Shutdown(context.Background()); err != nil {
            log.Print(err)
        }
    }()

    client := openai.NewClient(option.WithHTTPClient(&http.Client{
        Transport: fancy.InstrumentOpenAI(nil),
    }))
    ctx := fancy.Attribute(context.Background(), fancysauce.Attribution{
        "customer": "acme",
        "feature": "summarize",
    })
    _, err = client.Responses.New(ctx, responses.ResponseNewParams{
        Model: os.Getenv("OPENAI_MODEL"),
        Input: responses.ResponseNewParamsInputUnion{OfString: openai.String("Summarize this case.")},
    })
    if err != nil {
        log.Print(err)
    }
}
```

For Anthropic, use `github.com/anthropics/anthropic-sdk-go` and its `option` package.

```go
client := anthropic.NewClient(option.WithHTTPClient(&http.Client{
    Transport: fancy.InstrumentAnthropic(nil),
}))
```

Pass your existing transport in place of `nil` to preserve its settings. The [official client tests](integration/clients_test.go) exercise both providers using local HTTP endpoints. Each provider controls its own model credentials and retries. Instrumentation observes each HTTP attempt. It forwards the original request and response, including streaming bodies. Read the response to the end and close it so that usage is available. Request `stream_options.include_usage` for streamed OpenAI Chat Completions.

| Client | Observed operations |
| --- | --- |
| OpenAI | Responses, Chat Completions, Completions, Embeddings |
| Anthropic | Messages |
| Claude Code and Codex | [Agent execution with collector hooks](agent/README.md) |

The transport inspects up to 2 MiB per JSON document or server-sent event. Oversized records can lack attribution details or usage. It captures text and supported tool parts. Binary media and hidden reasoning are outside the content format.

## Attribution scopes

Pass the returned Go context to the operation. Each scope is independent and can be shared with child goroutines. From lowest to highest precedence, the layers are `Config.Attribution`, `fancy.Attribute(ctx, values)`, transport defaults and `fancy.Override(ctx, values)`.

```go
ctx = fancy.Attribute(ctx, fancysauce.Attribution{"member": "user-42", "conversation": "thread-9"})
ctx = fancy.Metadata(ctx, fancysauce.Attribution{"variant": "B"})
transport := fancy.InstrumentOpenAI(nil, fancysauce.Attribution{"product": "support"})
oneCall := fancy.Override(ctx, fancysauce.Attribution{"feature": "triage"})
```

Use `ReplaceAttribution` to change the scoped bag or `EndAttribution` to remove category keys. Returning to a parent context restores that scope. Calling `EndAttribution(ctx)` clears all scoped values. Initialization defaults remain in effect.

Keys are lowercased and underscores become hyphens. Valid category keys have 1–40 ASCII lowercase letters, digits or hyphens. Values are strings, finite numbers, integers or booleans. Duplicate normalized keys use the first valid key in lexical order. Values are limited to 200 UTF-16 units. Overlong identities are dropped. `member` maps to a lowercased email or a user ID and `conversation` sets both session and conversation IDs. Metadata stays separate.

## OpenTelemetry and privacy

The SDK uses a private tracer provider by default. Set `Config.TracerProvider` to attach to a host-owned Go SDK provider. FancySauce exports only spans from this client's tracer. `fancy.Tracer()` lets Go GenAI integrations create custom spans with the same attribution. Use `fancy.AITelemetry()` for libraries that also need explicit input and output recording flags. A parent span in the passed context supplies its trace and parent IDs. No global provider or context manager is replaced.

- Set `Config.Content` to `ContentNone` to suppress message content. With `ContentFull`, set `Config.Redact` to a function of type `func(value, key string) (string, error)`. It runs on serialized inputs, outputs and system instructions at export. An error or panic drops that attribute. Each surviving attribute is capped at 256 KiB on a UTF-8 boundary.
- Redaction applies to the FancySauce exporter. Other processors on a shared tracer provider can observe the original span. Keep sensitive data out of attribute names, identities, custom attributes and metadata.
- `Config.Warn` accepts a diagnostic callback. Warnings are deduplicated. Enable `Config.Debug` to log normalized key names without their values. The default uses Go's standard logger.
- `Config.Endpoint` defaults to `https://ingest.fancysauce.ai`. Traces use gzip-compressed OTLP JSON and bearer authentication at `POST /v1/traces`. Plain HTTP is limited to loopback. The exporter splits oversized multi-span requests on HTTP 413.
- Normal spans are queued asynchronously with a 512-span queue and batches of up to 64. Call `ForceFlush(ctx)` at a delivery boundary or `Shutdown(ctx)` on exit. Closing a client detaches its processor and leaves a host-owned provider running.

## Provider batch results

Call `RecordBatchResult` once per billed result. Use the provider's stable batch ID and your original custom ID. These produce the same trace and span identifiers as the [TypeScript SDK](https://github.com/FancysauceAI/sauce-development-kit). Only usage and attribution are recorded. Input tokens exclude cache reads and writes.

```go
err := fancy.RecordBatchResult(ctx, fancysauce.BatchResult{
    Provider: "anthropic", BatchID: batchID, CustomID: requestID, Model: model,
    Usage: fancysauce.BatchResultUsage{InputTokens: 1200, OutputTokens: 80},
    Attribution: fancysauce.Attribution{"customer": "acme"},
})
```

Batch results are buffered in groups of 64. Flush after the last result. A failed batch export is reported on subsequent recording and flushing calls. Keep the original results so your application can resume with a new client.

## Agent factories

```go
build, buildErr := (agent.Claude{}).Run(ctx, job, fancysauce.Step{Name: "build"}, prompt)
review, reviewErr := (agent.Codex{}).Run(ctx, job, fancysauce.Step{Name: "review"}, prompt)
```

The [agent package](agent/README.md) uses the CLI's normal login, settings, plugins, skills, MCP servers, model and tools in the current folder. The SDK passes a small environment. Provider keys in your process stay private unless you set `Worker.APIKey` or list their names in `Worker.Env`. Actions that need a human decision are declined. Sessions are saved by default. Set `Worker.Ephemeral` to opt out.

Create the job with your initialized client and registered host. The integration ID defaults to `Config.Name`.

```go
factory, err := fancy.Factory(fancysauce.Deployment{
    TenantID: tenantID, Host: host, Namespace: namespace,
})
if err != nil {
    return err
}
job := factory.Job(runID)
```

The SDK discovers the loaded collector's installation. `Deployment.InstallID` can override it. With no verified collector, the worker runs and the SDK warns once per CLI per client and reports the step without collector evidence. Set `Worker.RequireCollector` to require preflight checks before the prompt and session ownership checks after startup.

The `agent` package queues `running` when the launcher returns a process, before sending the prompt. Direct `job.Claude` and `job.Codex` calls queue it before invoking the callback. The SDK reports verified sessions and requests as they arrive. It groups progress updates for up to a second. Completion, failure or cancellation queues the final event. Delivery runs in the background. The returned `Batch` includes all records, including those already delivered.

Inside a custom launcher, call `fancysauce.ReportProgress(ctx, fancysauce.Result{InstallID: install, SessionID: session})` with the callback context. The SDK holds reports made inside `Worker.Start` until the process starts and discards them if launch fails. Send requests in later updates using `Result.Requests`. Report a Codex request live only with its final UUID. Otherwise return it at the end. Returning all IDs at the end still works. A configured installation queues launch evidence at startup. Set `Step.DeferLaunch` when the launcher must verify it first.

You choose the provider, concurrency and worker retry policy. Visit and attempt default to one and can arrive in any order. Omit the launch ID for a fresh one. Use `factory.Run` for a callback-scoped job. The [offline example](examples/agents/main.go) shows the lower-level `job.Claude` and `job.Codex` callbacks with synthetic worker results.

```sh
go run ./examples/agents
```

Factory evidence includes the launch, original session and exact provider IDs when available. A session on its own cannot establish request ownership. Keep application labels outside the factory payload. Choose one writer for each execution.

### Record a script or wait

```go
step := fancysauce.Step{Name: "approval"}
obs := fancysauce.Observation{Role: "human", Status: "running", StartedAt: started}
if _, err := job.Observe(ctx, step, obs); err != nil {
    return err
}
obs.Status, obs.EndedAt = "succeeded", finished
_, err := job.Observe(ctx, step, obs)
```

Supply the original start time and the same job, step, visit and attempt after
a restart. You can send the end alone, including `Role: "agent"` for a crashed
worker. Terminal statuses are `completed`, `succeeded`, `failed`, `cancelled`
and `skipped`. The job and step supply identities and handoff links. Replaying
the same input produces identical records. Each client remembers the latest
4,096 finished attempts across agent runs and observations. `Observe`
returns `ErrObservationConflict` for a different end. When a watchdog ends an
active agent attempt on the same client, the SDK saves that end and stops
reporting the attempt, even if the agent continues to run. A
rejected end leaves the cache so you can send a correction.

For crash recovery, save the agent's launch ID and supply it in
`Step.LaunchID` when calling `Observe`. That gives the end the same event key
as the agent's own end. After a restart or cache eviction the receiver can
then report a conflict through receipts and flush errors. Without a launch ID,
observed ends use a deterministic job, step and attempt key. They can conflict
with each other across processes, but cannot identify an earlier agent end.

### Report a verdict after completion

`completed` means the worker finished. After checking its answer, you can
report one verdict for the same attempt with `Outcome`.

```go
status := "succeeded"
if !checksPassed {
    status = "failed"
}
_, err := job.Outcome(ctx, step, fancysauce.Observation{Status: status})
```

The verdict can also be `cancelled`. Omit `EndedAt` to keep the worker's
completion time, or supply a later time to include the checks. To retry
after a restart, use the same step (including its parent and handoff),
status and optional end time. `Outcome` ignores `Role`, `StartedAt` and
`Links` on the observation. The receiver merges these from the worker's
events. A different verdict or a verdict after a known failure, cancellation
or skip returns `ErrObservationConflict`. Keep using `Observe` to end a
running step.

### Delivery and recovery

Call `fancy.ForceFlush(ctx)` to wait for records already queued, even during a step. Finish running jobs before calling `fancy.Shutdown(ctx)` on exit. Use a fresh context with a deadline so a canceled worker or a prolonged outage doesn't prevent a clean exit.

```go
defer func() {
    ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()
    if err := fancy.Shutdown(ctx); err != nil {
        log.Print(err)
    }
}()
```

The sender joins small batches and limits each request to 250 records and 512 KiB. It retries network errors, HTTP 429 and 5xx with exponential backoff. A `Retry-After` value in seconds can extend the delay. A canceled flush leaves the sender running. On HTTP 413 the sender splits the request. On 400 or 409 it drops invalid or conflicting records and sends the rest.

HTTP 401 or 403 pauses **all factory delivery on that client**. Shut down the paused client to release its outbox lock before a replacement can send its pending batches. A 403 for one unregistered host also blocks other hosts on the same client. Use a separate client per registered host, with a separate outbox for each, to isolate delivery failures.

- Up to 512 batches can wait without a copy on disk, including batches whose outbox write failed. When full, the queue drops the oldest of those batches.
- Set `Config.FactoryOutbox` to a dedicated private directory for restart recovery. The SDK saves the open step before queuing the start for delivery. Each batch and its endpoint are written with directory mode `0700` and file mode `0600` on Unix. On Windows, restrict access through the directory ACL. The SDK stores no API key. The next `Init` with that directory replays pending records only to the original endpoint using the current key. Use a separate directory per tenant. A failed write falls back to memory.
- `Config.FactoryReceipt` receives a `FactoryReceipt` for each automatically queued record with its job ID, event key, record type and result (`accepted`, `dropped` or `waiting` at shutdown). Keep the handler short and concurrency-safe. After delivery stops, `Shutdown` gives pending and running callbacks up to 100 ms to finish, even if its context has expired. It then skips callbacks that have yet to start. A callback already running may finish later.
- `Config.Warn` receives diagnostics. Recovered retries allow a successful flush. Dropped records, outbox errors and paused delivery remain visible in errors from `ForceFlush` and `Shutdown`. Only persisted data survives exit.

For manual imports, `factory.Send(ctx, batch)` still makes one request. Keep manual batches within the same limits. The receiver accepts an identical record again with HTTP 204, so resending an unchanged batch is safe.

### When a program dies during a step

With `FactoryOutbox`, each client locks a private subdirectory. At `Init`
and every 15 seconds after each scan, a client checks the same outbox for
other clients using its endpoint. It skips locked directories and recovers
pending batches from unlocked directories. This also works when a replacement
starts before the old program exits. For each unfinished `job.Claude`
or `job.Codex` launch, it records `cancelled` at the last saved activity,
keeping the original start, links and finish key. A saved final event always
wins. The step ends with the program, even if the agent survives briefly,
because the program can no longer read the result.

Open records contain the endpoint, launch ID, start event and activity time.
They are updated with progress and removed after the final batch is saved.
`Shutdown` retains the lock while an agent step is running. Empty directories
are removed when the lock is released. Pending batches stay for replay.

Increment `Step.Attempt` to record a retry. If this client has already
started or ended the attempt, `job.Claude` and `job.Codex` still run the
worker and return its result. They warn and skip duplicate factory records.
This also applies to attempts the client closed automatically.

The SDK never closes steps started with `Observe`. Another process can finish
them after a restart. Without an outbox, a killed program leaves an agent step
running. Use `Observe` with the original `Step.LaunchID` to close it manually.
Automatic closure requires a writable private directory and working directory
locks on Linux, macOS or supported BSDs. On Windows or when locks are
unavailable, the SDK warns and continues ordinary outbox delivery without
automatic closure.

### Run agents without SDK factory attribution

If another adapter owns attribution, disable it on the SDK client at initialization.

```go
fancy, err := fancysauce.Init(fancysauce.Config{
    APIKey: os.Getenv("FANCYSAUCE_API_KEY"),
    DisableFactoryAttribution: true,
})
if err != nil {
    return err
}
defer fancy.Shutdown(ctx)

factory, err := fancy.Factory(fancysauce.Deployment{})
if err != nil {
    return err
}
out, err := (agent.Claude{}).Run(ctx, factory.Job(""), fancysauce.Step{}, prompt)
```

The same call sites also work with populated deployment, job and step fields. The SDK ignores those fields, passes no factory environment additions to callbacks and returns an empty batch even on failure. Claude and Codex still return provider output and errors. On an open client, `factory.Send` returns nil without sending anything, including previously stored batches. Keep any queued records until you can deliver them through an enabled client.

The flag leaves provider tracing, provider batch results and independently configured worker hooks alone. To enable factory attribution later, initialize a new client with the flag omitted and configure the deployment and collector.

## Development

See [Contributing](CONTRIBUTING.md), [Security](SECURITY.md) and the [Apache 2.0 license](LICENSE).
