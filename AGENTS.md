# Pi Managed Agents

The public project is Pi Managed Agents, maintained on `main` in `cookerpapa/pi-managed-agents`. The private npm name and `PMA_*` settings retain their technical meaning. See [the source transition](docs/adr/0012-managed-runtime.md) before using historical instructions.

## Before editing

Read [README](README.md), the [documentation index](docs/README.md), [architecture](docs/ARCHITECTURE.md), [roadmap](docs/ROADMAP.md), [backlog](docs/BACKLOG.md) and the [decisions](docs/adr/README.md) relevant to the change. Inspect the implementation and tests. State the intended behavior and acceptance checks. Work on one complete change at a time.

Record changes to ownership, invariants, protocols or security boundaries in a short decision before implementation. Evaluate maintained alternatives before adding infrastructure. Pin important dependencies and test their contracts and failure behavior. Use Pi's public embedded SDK.

## Runtime boundaries

- Keep the Harness in trusted Workers and untrusted file and shell operations in a separate managed sandbox. Never mount the host home, Docker socket or provider secrets into a sandbox.
- Each managed agent has an independent Session. PostgreSQL owns admission, Turns, leases and fencing. Notifications are hints. Preserve idempotency and the single active writer.
- In Kafka mode retain ordered publication, checked projection and atomic updates of native state and partition position. Test recovery after ambiguous outcomes. Never retry an uncertain unsafe external effect automatically.
- Enforce tenant and member access. Protect shared history references and persistent workspace bytes. Drain writers and confirm physical cleanup before discarding ownership. Preserve accounts, provider settings and credentials.
- Keep secrets, raw session transcripts and user repositories out of Git and logs.

## Delivery

Add relevant automated coverage and run the [verification steps](docs/testing.md). Update affected documentation and backlog entries. Report observed outcomes, failure behavior and remaining limits.

Push completed commits to the configured remote. For runtime changes, use a scoped release or a drained matched upgrade as the contract requires, then verify the affected live paths. Source-only changes do not require a service restart.
