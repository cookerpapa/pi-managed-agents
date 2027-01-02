# Pi Managed Agents documentation

[Run a local chat session](quickstart.md) or [follow one message through the runtime](ARCHITECTURE.md).

| Goal | Guide |
|---|---|
| Select computers, connect a tool-only device and approve changes | [Personal assistants and devices](devices.md) · [Debian client](device-client.md) · [Local MCP](device-client.md#local-mcp-over-stdio) · [Connection test](performance/device-links.md) |
| Build a native tool provider | [Node SDK](device-sdk.md) · [Android and Kotlin SDK](../android/README.md) |
| Set up sign-in, workspaces and live transcripts | [Web client and API](accounts.md) |
| Organize conversations, search history and compact context | [Session management](accounts.md#manage-sessions) |
| Connect BoxLite or CubeSandbox and persist files | [Sandbox setup](sandboxes.md) · [Stop compute and measure usage](sandboxes.md#sandbox-service-periods) |
| Open a running website in a private tab | [Application preview](tools.md#open-an-application-preview) |
| Use images, Skills or workspace MCP connections | [Tools](tools.md) |
| Delegate, send mail, schedule work or fork history | [Agent sessions and mail](agents.md) |
| Configure Workers, Kafka, recovery and upgrades | [Runtime operations](runtime.md) |
| Preview, schedule or pause log and history cleanup | [Maintenance](maintenance.md) |
| Embed the SDK with PostgreSQL | [Storage](storage.md) |
| Collect model usage and estimate internal costs | [Model gateway](model-gateway.md) · [Metering and reports](model-gateway.md#metering-and-reports) |
| Compare cold handoffs and grouped writes | [Sandbox handoff and projection timing](performance/wait-and-replay.md) |
| Measure the benefit of reusing a Worker | [Idle Harness reuse and claim routing](performance/idle-harness.md) |
| Compare batch claims and cold queue progress | [Cache-aware batch claim experiments](performance/claim-affinity.md) |
| Compare recovery latency and Worker expansion | [Projector catch-up and Worker admission](performance/catch-up-and-admission.md) |
| Investigate projection lag | [WAL placement, checkpoints and partition queues](performance/wal-placement.md) |
| Run integration checks or reproduce benchmarks | [Testing](testing.md) · [Mixed workload](../test/mixed-load/README.md) · [Lifecycle and recovery results](performance/lifecycle-mix.md) |

[Architecture decisions](adr/README.md) · [Roadmap](ROADMAP.md) · [Backlog](BACKLOG.md)
