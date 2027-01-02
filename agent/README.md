# Agent workers

Use a [factory job](../README.md#agent-factories) with either local CLI.

```go
build, buildErr := (agent.Claude{}).Run(ctx, job, fancysauce.Step{Name: "build"}, prompt)
review, reviewErr := (agent.Codex{}).Run(ctx, job, fancysauce.Step{Name: "review"}, prompt)
```

Import `github.com/FancysauceAI/sauce-development-kit-go/agent`. Each call starts in the current folder with the user's home, CLI login, settings, plugins, skills, MCP servers, model and tools. Use a trusted workspace. Each CLI protocol frame is limited to 64 MiB. On Unix the SDK closes stdin and gives a successful CLI up to five seconds to finish hooks. On every exit it signals the process group and kills remaining members after 150 ms. Detached processes can escape the group. On Windows only the direct CLI process is stopped. Tools and hooks that already have permission can run. Claude disables interactive permission prompts. The SDK declines Codex approval requests and returns empty answers to input requests so the turn can continue.

**The process environment is filtered.** The SDK passes `HOME`, `PATH`, `USER`, `LOGNAME`, `SHELL` and `TMPDIR` when available. This preserves program lookup and the macOS keychain user. Linux also gets `XDG_RUNTIME_DIR` and `DBUS_SESSION_BUS_ADDRESS` for login services. Windows gets `USERPROFILE`, `SYSTEMROOT`, `PATHEXT`, `TEMP` and `TMP`. Each CLI gets its own config directory and the SDK's runtime and factory variables. Provider keys, proxy settings and variables needed by custom tools must be supplied explicitly. Keep the SDK key in the coordinator.

## Overrides

Set shared fields in the embedded `agent.Worker`. A CLI config directory from the program still applies when you change only `Home`.

| Field | Effect |
| --- | --- |
| `Worker.Start` | Provide a [custom launcher](#custom-launchers-and-one-off-tasks) for each CLI process. |
| `Worker.OutputSchema` | Supply a self-contained JSON Schema. The SDK validates the final JSON locally. Claude also receives the schema on the command line. |
| `Worker.Effort` | Select a reasoning effort supported by the model, such as `"low"`. |
| `Worker.AppendSystemPrompt` | Append Claude instructions using a private temporary file, or supply Codex developer instructions over stdin. |
| `Worker.Resume` | Continue a saved session by ID in the same CLI configuration. Incompatible with `Ephemeral`. |
| `Worker.Home` | Set the worker's home, including the collector's sign-in location. |
| `Worker.Dir` | Change the working directory. |
| `Worker.Executable` | Pin the executable instead of finding `claude` or `codex` on `PATH`. |
| `Worker.Model` | Select a model. Omit to use the CLI default. |
| `Worker.APIKey` | Supply a provider key. Codex uses a Responses provider with the key in the child environment. |
| `Worker.BaseURL` | Set the provider URL. HTTPS is required outside loopback. A URL alone keeps the CLI login. |
| `Worker.Env` | Inherit the named variables, for example `[]string{"HTTPS_PROXY"}`. Explicit SDK settings take precedence. |
| `Worker.MCPServers` | Map server names to CLI-native configs. Nil uses CLI settings. An empty map disables configured servers. Claude uses strict MCP config. Codex disables unlisted servers from `config/read` and merges per-server settings, including `enabled_tools` and `disabled_tools`. Plugins and apps can provide additional tools. |
| `Worker.Timeout` | Zero leaves the deadline to the caller’s context. A positive duration sets an additional limit. |
| `Worker.Ephemeral` | Disable local session persistence. This can prevent usage collection. |
| `Worker.CollectorData` | Select a collector folder name such as `fancysauce-savings-local` under the CLI configuration directory’s `plugins/data`. Paths are rejected. |
| `Worker.RequireCollector` | Require the available preflight checks and proof for the actual session. |
| `Claude.ConfigDir` | Override `CLAUDE_CONFIG_DIR`, normally `~/.claude`. |
| `Claude.SettingSources` | Choose setting sources such as `user`, `project` and `local`. Nil keeps defaults. An empty slice selects none. |
| `Claude.PluginDirs` | Add local plugins. The SDK stages only recognized hooks from a local collector bundle and skips it if a collector is already enabled. |
| `Claude.Tools` | Choose available built-in tools. Nil keeps defaults. An empty slice disables them. |
| `Claude.AllowedTools`, `Claude.DisallowedTools` | Apply CLI permission rules to the available tools. |
| `Claude.PermissionMode` | Choose a CLI permission mode, such as `"dontAsk"`. Interactive decisions remain unavailable. |
| `Claude.MaxTurns` | Set Claude's turn limit. Zero leaves it to the CLI. |
| `Codex.CodexHome` | Override `CODEX_HOME`, normally `~/.codex`. |
| `Codex.Sandbox` | Set the thread sandbox, for example `"read-only"` or `"workspace-write"`. |
| `Codex.AvoidProjectTrust` | Start or resume the thread read-only, then apply `Sandbox` on the turn. Defaults to false. See [project trust](#codex-project-trust). |
| `Codex.ServiceTier` | Override the service tier only for this turn. |
| `Codex.Config` | Pass TOML values as `-c key=value` in sorted key order. SDK settings win on duplicate keys. |
| `Codex.PluginID` | Require a particular collector plugin ID including its marketplace suffix for attribution. |
| `Codex.ManagedHook` | Pin an absolute, operator-provisioned wrapper path. The SDK discovers managed `fancysauce.sh` and known channel variants automatically. |
| `Codex.DisableRawEvents` | Keep session attribution and skip raw provider response IDs. |

Codex runs one app-server turn. Use `Config` for features such as the shell, web search, apps or individual plugins. These keys belong to [Codex](https://developers.openai.com/codex/config-reference/) and can change with its version. Claude receives MCP servers over stdin during initialization. Nonempty overrides require Claude Code 2.1.326 or later. Keep secrets out of command-line options.

## Codex project trust

A writable `thread/start` can cause Codex to trust a project and load its
`.codex/config.toml`. Set `AvoidProjectTrust: true` to start the thread
read-only and request `workspace-write` or `danger-full-access` only on
`turn/start`. An empty `Sandbox` keeps the turn read-only. The same option
applies on resume. In Codex CLI 0.169.0 this preserved `AGENTS.md` without
granting new trust. Already trusted projects can still load project settings.
Use a separate Codex home and OS isolation for untrusted workspaces.

With this option, set `Sandbox` explicitly if `Config` contains `sandbox_mode`.
For `workspace-write`, the SDK reads the effective `sandbox_workspace_write`
settings from Codex and forwards the writable roots, network access and both
temporary directory exclusions. If Codex omits the table or any field, the
SDK returns an error before sending the prompt.

## Structured turns

```go
worker := agent.Worker{
    OutputSchema: json.RawMessage(`{"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"],"additionalProperties":false}`),
    Effort: "low", AppendSystemPrompt: "Report whether the check passed.",
    Resume: previous.SessionID,
}
review := agent.Codex{Worker: worker, ServiceTier: "default"}
out, err := review.Run(ctx, job, fancysauce.Step{Name: "verify"}, prompt)
var failure *agent.TurnError
if errors.As(err, &failure) && failure.Kind == agent.SessionNotFound {
    // Decide whether to start a fresh conversation.
}
if err != nil {
    return err
}
return json.Unmarshal(out.Output, &answer)
```

Omit `Resume` to start a session. `Text` holds the final answer. With a schema,
missing or invalid JSON returns `agent.MissingOutput` and leaves `Output` empty.
Use `errors.As` for turn failures and `errors.Is` for cancellation and deadlines.
`TurnError.Message` and `Result.Native` can contain private provider output.
A zero `RetryAt` means no retry time was reported. A denied tool alone can
still lead to a successful turn.

`Result.Usage` is keyed by model and covers only the current turn. Input
excludes cache reads and writes. Cost is nil when unavailable. Claude reports
per-model deltas. Codex reports request counts separately from collector
identities, including when raw events are disabled. On resume, Codex has no raw-event switch. If no raw response IDs arrive,
the SDK uses the session rollout under the Codex home. It reads only the
bytes appended after the turn was prepared, after the process exits, with
an 8 MiB limit. It matches both thread and turn IDs. Missing or oversized
rollouts leave the turn usable without request evidence. Only matching
usage checkpoints permit an event UUID. `DisableRawEvents` also skips this
lookup.

## Custom launchers and one-off tasks

A zero job runs with collector discovery and no factory environment or records.
For example, pass a sandbox launcher with the same signature as `Worker.Start`.

```go
worker := agent.Worker{Start: sandbox.Start, RequireCollector: true}
out, err := (agent.Claude{Worker: worker}).Run(ctx, fancysauce.Job{}, fancysauce.Step{}, prompt)
// out.SessionID, out.InstallID and out.Requests identify the collected work.
```

The launcher receives `(context.Context, agent.Command)` and returns
`(agent.Process, error)`. Run `Program` with `Args`, exactly `Env` and `Dir`.
Keep the environment private. Honor cancellation during startup, and clean up
partial starts on error. Return independently closable stdin and stdout pipes.
`Wait` must reap the leader without closing the reader. `Stop` must terminate
the sandbox even after the leader exits. Both can run concurrently. Closing
a pipe must unblock I/O. After `Wait` returns or a write fails, the SDK reads
stdout for up to two seconds to receive the final frame. A launcher relaying
output must finish within that time. Cancellation during cleanup preserves
the completed turn. The SDK allows ten seconds for `Stop` and any remaining
wait. It records the turn's outcome once cleanup finishes or the limit
expires. Cleanup errors reach the caller alongside any turn error, and a
successful turn keeps its `completed` status. The worker may still be running
if cleanup fails. The SDK also uses the launcher for Claude plugin discovery. Make staged files and
collector data accessible at the same paths.

## Isolated workers

Use a private home, a clean working directory, a trusted executable search path and explicit config directories. Provision the collector and review its trust separately if you need attribution. The SDK never installs plugins or grants hook trust.

```go
worker := agent.Worker{
    Home: home, Dir: checkout, Model: model, APIKey: providerKey,
    MCPServers: map[string]map[string]any{}, Ephemeral: true,
    RequireCollector: true,
}
builder := agent.Claude{
    Worker: worker, ConfigDir: filepath.Join(home, ".claude"),
    SettingSources: []string{}, Tools: []string{}, MaxTurns: 1,
    PluginDirs: []string{collectorDir},
}

worker.Model, worker.APIKey = reviewModel, reviewKey
reviewer := agent.Codex{
    Worker: worker, CodexHome: filepath.Join(home, ".codex"),
    PluginID: installedPluginID, Sandbox: "read-only",
    Config: map[string]string{"web_search": `"disabled"`, "features.shell_tool": "false"},
}
```

Use a trusted, immutable Claude collector bundle. The SDK checks the Go launcher and platform binary or the legacy Node entry point before staging it. For Codex, provision a trusted collector in the selected home or use a managed wrapper. Each managed command must run that exact path followed by the hook event name. The CLI's own policy and system settings still apply. Use OS isolation for untrusted workloads.

## Collection and delivery

Trusted Codex collector hooks pinned through `Codex.Config` for this launch take precedence over plugin and managed hooks and still require session-folder proof.

Before sending the prompt, strict mode checks Claude's loaded collector or Codex's trusted directory and thread hooks. After session startup, the SDK checks for `state/sessions/<session id>` and reads the matching folder's `install.json`. It checks again at turn end if needed. With `CollectorData`, all checks use only that folder. Otherwise, when several folders match, a verified plugin ID can select its own folder. If the match remains ambiguous, the client warns with the folder names and omits collector evidence. Strict mode returns an error if proof is missing or ambiguous, even when the prompt has already been sent. `Deployment.InstallID` overrides the ID only. It cannot establish session ownership or grant hook trust.

On resume the SDK snapshots file metadata under the session folder before
launch. Proof requires a new or replaced regular file or a change in its size
or modification time, such as an updated transcript cursor. The SDK rejects
overlapping collection for the same session in one process. Serialize resumes
across processes so another writer cannot supply that change.

A missing, ambiguous or unverified collector triggers one warning per CLI per client. The SDK sends the step without launch evidence, session links or provider IDs. Failures in unrelated hooks do not invalidate the collector. Strict mode can also return a runtime error if the collector changes or fails after startup. Local transcripts and rollouts can contain prompts and answers. Set an appropriate retention policy.

`Result.Text` and `Result.Native` hold the answer and final provider frame. `SessionID` identifies the Claude session or Codex thread. `Plugins` lists Claude plugin names or Codex plugin IDs with enabled hooks. Only `Batch` goes to the factory receiver. The SDK uses top-level Claude request IDs and Codex response IDs. Claude reports request IDs live. Codex reports the session live and holds requests until turn completion, attaching UUIDs only if all raw and cumulative counts agree. On interruption the SDK keeps the observed native IDs without UUIDs. A completed hook alone cannot establish usage delivery.

Pass a context from `signal.NotifyContext` to `Run` so Ctrl-C cancels the CLI, which runs in a separate Unix process group.

When the launcher returns a process, the SDK records its start before sending any protocol frames. Claude plugin discovery does not start the step. If startup fails or is cancelled, the SDK queues the start and end together. A crash inside the launcher leaves no open step. The returned batch includes every record, even on failure or cancellation. Use `ForceFlush(ctx)` at delivery boundaries and `Shutdown(ctx)` with a fresh deadline on exit. See [delivery and recovery](../README.md#delivery-and-recovery) for durable storage and retries.

When [another adapter owns attribution](../README.md#run-agents-without-sdk-factory-attribution), `DisableFactoryAttribution` skips collector staging, verification, raw response subscriptions and factory reporting. Independently configured CLI hooks can still run.
