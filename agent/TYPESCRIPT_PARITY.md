# Agent features to port to TypeScript

Track the Go SDK work from [FAN-3307](https://linear.app/fancysauce/issue/FAN-3307) here until the TypeScript SDK has equivalent behavior. Use the same factory endpoint and keep one writer per execution.

| Go behavior | TypeScript acceptance check |
| --- | --- |
| Factory job, launch, attempt and session evidence | Replay [the existing wire fixture](../testdata/adapter.json) with the same request keys and no prompt content. Support disabling SDK attribution when an adapter owns the run. |
| Go and legacy Node collector bundles | Recognize standard, preview, nightly and staging releases. Check the platform binary and reject redirected files. For Claude, stage only the collector commands and verify plugin acknowledgement. |
| Managed Codex hooks | Accept either a reviewed plugin ID or an explicit managed wrapper. Verify trust, source, command, hash stability across startup and same-turn completion. Never install hooks or grant trust. |
| Optional session persistence | Default to ephemeral. Allow local transcripts for usage collection and check for a Stop hook when enabled. |
| Optional Codex request `eventUuid` | Match [the two-response vectors and negative cases](collector_test.go) and [request deduplication](../agents_test.go). Keep native IDs when counters disagree. |

For a fresh root Codex turn, reconcile ordered raw responses with per-response usage and cumulative deltas on the same thread and turn. Require unique response IDs. Hash the UTF-8 string `codex|threadId|cumulativeTotal|input|output|cachedInput` with SHA-256 using decimal counters. Format the first 16 bytes as a lowercase UUID without rewriting version or variant bits. Omit the optional field on any uncertainty. Never derive ownership from timestamps.

Before switching writers, verify collector delivery separately from factory batch acceptance for both providers, including a mixed job. The coordinator still owns non-agent steps, persistence, retries and recovery.
