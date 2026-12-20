# Pi Managed Agents

A self-hosted runtime for coding agents built on [Pi Durable](https://github.com/earendil-works/pi/tree/v1.10.0/packages/durable). Start a task in the browser, close the tab, and come back to the conversation later.

- **Steer a running agent** or queue a follow-up. Fork a conversation from an earlier answer to try another approach.
- **Delegate work** to independently scheduled subagents. They can start fresh or inherit history, then exchange messages.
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

PostgreSQL holds messages, execution leases and conversation history. Workers run Pi. In distributed mode, Workers publish to Kafka and Projectors apply ordered batches to PostgreSQL. A replacement Worker can resume committed work. An interrupted shell command can have an unknown outcome and is never automatically repeated.

[Architecture](docs/ARCHITECTURE.md) · [Single-host measurements](docs/performance/tool-trace-and-soak.md) · [Distributed test plan](https://github.com/cookerpapa/pi-managed-agents/issues/55)

The previous implementation is available on [legacy](https://github.com/cookerpapa/pi-managed-agents/tree/legacy). Use a fresh environment for this version.

[MIT License](LICENSE) · [Pi Durable notice](licenses/pi-durable.txt)
