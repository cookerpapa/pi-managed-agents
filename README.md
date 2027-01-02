# Pi Managed Agents

Self-hosted infrastructure for distributed coding agents built on [Pi Durable](https://github.com/earendil-works/pi/tree/v1.10.0/packages/durable). Start a task in the browser and close the tab. Your agents keep working, and another worker can resume a session after a failure.

Our goal is to run **[10K concurrent agent loops across multiple hosts](https://github.com/cookerpapa/pi-managed-agents/issues/55)**. In a [single-host write replay](docs/performance/tool-trace-and-soak.md#single-replica-replay-with-one-and-three-brokers) for **10,000 sessions**, PostgreSQL applied **40,464 records/s** over 15 minutes with one Kafka replica per partition.

- **Steer a running agent** or queue a follow-up. Fork a conversation from an earlier answer to try another approach.
- **Delegate work** to independently scheduled subagents. They can start fresh or inherit history, then exchange messages.
- **[Choose execution environments](docs/devices.md).** Keep your cloud project, work on paired Debian computers, copy files between them, use separately authorized [local MCP tools](docs/device-client.md#local-mcp-over-stdio) or add [native devices](docs/device-sdk.md) such as the [Android example](android/README.md).
- **Run tools in a sandbox.** BoxLite and CubeSandbox run shell commands and file operations. Workspace files persist when compute is replaced.

## Get started

Use Node.js 24 and npm. These checks run locally without a model key.

```sh
git clone https://github.com/cookerpapa/pi-managed-agents.git
cd pi-managed-agents
npm ci
npm run typecheck
npm test
```

[Run a local chat session](docs/quickstart.md) · [Connect a sandbox](docs/sandboxes.md) · [Browse the docs](docs/README.md)

## How it works

PostgreSQL holds messages, execution leases and conversation history. Workers run Pi. In distributed mode, Workers publish to Kafka and Projectors apply ordered batches to PostgreSQL. An interrupted shell command can have an unknown outcome and is never automatically repeated.

[Architecture](docs/ARCHITECTURE.md) · [Single-host measurements](docs/performance/tool-trace-and-soak.md) · [Run a benchmark](test/mixed-load/README.md)

The previous implementation is available on [legacy](https://github.com/cookerpapa/pi-managed-agents/tree/legacy). Use a fresh environment for this version.

[MIT License](LICENSE) · [Pi Durable notice](licenses/pi-durable.txt)
