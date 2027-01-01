# Agent workers

The optional `agent` package wraps a single Claude Code or Codex invocation. Configure the SDK and create a [factory job](../README.md) first. With factory attribution enabled (the default), the factory's installation ID must match the worker's registered collector installation. Use a separate factory when installations differ.

```go
import "github.com/FancysauceAI/sauce-development-kit-go/agent"
```

## When another adapter owns attribution

With [`DisableFactoryAttribution: true`](../README.md#run-agents-without-sdk-factory-attribution), omit `Claude.PluginDir` and `Codex.PluginID`. The SDK skips Claude plugin staging, Codex hook checks and raw response subscriptions. It adds no factory references. The CLI can still run hooks already configured in the worker home. Use a clean home if you want no hooks. Provider credentials, worker isolation, timeouts and session validation still apply.

## Claude Code

```go
builder := agent.Claude{
    Worker: agent.Worker{
        Home: workerHome, Dir: checkout, Model: model,
        APIKey: os.Getenv("ANTHROPIC_API_KEY"),
    },
    PluginDir: pinnedCollectorDir,
}
out, err := builder.Run(ctx, job, fancysauce.Step{Name: "build"}, prompt)
if len(out.Batch.Events) > 0 {
    record(out.Batch)
}
if err != nil {
    return err
}
useAnswer(out.Text)
```

Supply a trusted immutable FancyTab Node release directory. The adapter stages only the supported collector commands. It requires SessionStart and UserPromptSubmit hooks, waits for the CLI's plugin acknowledgement before sending the prompt, then verifies the plugin and session in the initialization event. Only top-level assistant request IDs from that session count. This example runs one turn with tools and session persistence disabled.

## Codex

```go
reviewer := agent.Codex{
    Worker: agent.Worker{
        Home: reviewHome, Dir: checkout, Model: reviewModel,
        APIKey: os.Getenv("OPENAI_API_KEY"),
    },
    PluginID: installedPluginID,
}
out, err := reviewer.Run(ctx, job, fancysauce.Step{Name: "review"}, prompt)
```

Install the collector in the worker's Codex home and review its hooks using `/hooks`. Supply its exact plugin ID including the marketplace suffix. The adapter checks both the working directory and thread hook lists before sending the prompt. It requires completion of both collector hooks on the same root turn. The App Server thread is ephemeral and read-only with approvals disabled. Only raw response completion events supply exact response IDs. Set `DisableRawEvents: true` to retain the session link without request evidence.

## Runtime assumptions

- Use a dedicated worker home, a trusted executable search path with Node.js, and an externally isolated workspace. The caller provisions the CLI, provider credentials and the collector. Only the coordinator needs the FancySauce API key. Put the provider key in `Worker.APIKey`.
- The default executables are `claude` and `codex`. Pin them with `Worker.Executable`. The protocols were exercised against Claude Code 2.1.358 and Codex CLI 0.180.0 with local model responses and recording hooks. Recheck plugin support and experimental raw events when upgrading.
- The timeout defaults to 30 seconds, subject to the caller's context. Set `Worker.Timeout` to override it. Each protocol frame is limited to 4 MiB.
- Only `out.Batch` belongs in factory delivery. Keep `out.Text` and `out.Native` in the application. A runtime error can occur after the model receives the prompt and can return a partial batch. A successful hook does not establish collector upload or billing attribution.
