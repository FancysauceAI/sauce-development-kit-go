# Agent workers

The optional `agent` package wraps a single Claude Code or Codex invocation. Configure the SDK and create a [factory job](../README.md) first. With factory attribution enabled (the default), the factory's installation ID must match the worker's registered collector installation. Use a separate factory when installations differ.

```go
import "github.com/FancysauceAI/sauce-development-kit-go/agent"
```

## Automatic delivery

`Claude.Run` and `Codex.Run` queue each nonempty batch through the job's client, including partial results from failed or canceled turns. Use `out.Text` and `out.Native` in your application. Only `out.Batch` goes to the receiver. The lower-level `job.Claude` and `job.Codex` callbacks use the same queue.

Call `ForceFlush(ctx)` at a delivery boundary and `Shutdown(ctx)` on exit with a fresh, bounded context. Set `Config.FactoryOutbox` for restart recovery. See [delivery and recovery](../README.md#delivery-and-recovery) for warnings, retry behavior and manual imports.

## Collecting usage

Set `Worker.PersistSession: true` to let FancyTab read Claude transcripts or Codex rollouts. The CLI then retains local files that can contain prompts and responses. Use a private worker home and set a retention policy. The default keeps sessions ephemeral. Factory events and request IDs alone cannot establish usage delivery.

With SDK attribution enabled, both workers require `SessionStart` and `UserPromptSubmit`. Persistent workers also require `Stop`. A failed turn can end without a final hook, so usage can remain incomplete.

## Claude Code

```go
builder := agent.Claude{
    Worker: agent.Worker{
        Home: workerHome, Dir: checkout, Model: model,
        APIKey: os.Getenv("ANTHROPIC_API_KEY"), PersistSession: true,
    },
    PluginDir: pinnedCollectorDir,
}
out, err := builder.Run(ctx, job, fancysauce.Step{Name: "build"}, prompt)
if err != nil {
    return err
}
useAnswer(out.Text)
```

Supply the root of a trusted, immutable FancyTab release. The SDK mounts only recognized Go or legacy Node collector commands and checks the Go launcher and platform binary. It waits for Claude to acknowledge the plugin before sending a prompt and checks the plugin and session at initialization. Only top-level assistant request IDs from that session count. Claude runs one turn with tools disabled.

## Codex

```go
reviewer := agent.Codex{
    Worker: agent.Worker{
        Home: reviewHome, Dir: checkout, Model: reviewModel,
        APIKey: os.Getenv("OPENAI_API_KEY"), PersistSession: true,
    },
    PluginID: installedPluginID,
}
out, err := reviewer.Run(ctx, job, fancysauce.Step{Name: "review"}, prompt)
```

Choose one collector configuration.

- **Plugin** — Install FancyTab in the worker's Codex home, review its hooks using `/hooks` and pass its exact plugin ID including the marketplace suffix.
- **Managed** — If the operator already provisioned system hooks, replace `PluginID` with `ManagedHook: "/etc/codex/hooks/fancysauce.sh"`. Use the actual absolute wrapper path without arguments. Each command must run that path followed by its event name, for example `/etc/codex/hooks/fancysauce.sh Stop`. Codex must report a managed source and managed trust. A user, project or command-line hook cannot stand in for system policy.

The SDK checks both the directory and thread hook lists before sending the prompt, then checks completion on the root turn. It never grants trust. Test the wrapper with the dedicated worker home. A wrapper that only accepts a specific home or depends on parent environment variables can exit successfully without collecting anything. Workers inherit only the configured home, search path and explicit SDK variables.

Codex runs one read-only turn with approvals disabled. Raw response completions supply exact response IDs. When each response agrees with the corresponding cumulative usage update, the SDK also supplies FancyTab's `eventUuid`. Incomplete or contradictory counts leave the UUID absent for the whole turn. The SDK keeps valid native IDs. Set `DisableRawEvents: true` for session links only.

If you already run the CLI yourself, use `job.Codex` and return `fancysauce.Request{TurnID: turnID, ResponseID: responseID, EventUUID: verifiedUUID}`. Leave the UUID empty unless you can verify it. It never replaces the native IDs.

## When another adapter owns attribution

With [`DisableFactoryAttribution: true`](../README.md#run-agents-without-sdk-factory-attribution), omit `Claude.PluginDir`, `Codex.PluginID` and `Codex.ManagedHook`. The SDK skips Claude plugin staging, Codex hook checks and raw response subscriptions. It adds no factory references. The CLI can still run hooks already configured in the worker home. Use a clean home if you want no hooks. Provider credentials, worker isolation, timeouts and session validation still apply.

When switching to SDK attribution, stop the other writer for **new executions**. Let it finish runs it already owns. Keep the collector enabled.

## Runtime assumptions

- Use a dedicated worker home, a trusted executable search path with Bash for Go bundles or Node.js for legacy bundles, and an externally isolated workspace. The caller provisions the CLI, provider credentials and the collector. Only the coordinator needs the FancySauce API key. Put the provider key in `Worker.APIKey`.
- The default executables are `claude` and `codex`. Pin them with `Worker.Executable`. The protocols were exercised against Claude Code 2.1.358 and Codex CLI 0.180.0 with local model responses and recording hooks. Recheck plugin support and experimental raw events when upgrading.
- The timeout defaults to 30 seconds, subject to the caller's context. Set `Worker.Timeout` to override it. Each protocol frame is limited to 4 MiB.
- A runtime error can occur after the model receives the prompt. A successful hook does not establish collector upload or billing attribution.
