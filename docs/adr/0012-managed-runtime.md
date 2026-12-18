# 12. Maintain one Pi Managed Agents runtime

Accepted 2026-12-18.

Use the Pi Durable 1.10.0 runtime developed in [pi-durable-managed-agents](https://github.com/cookerpapa/pi-durable-managed-agents/tree/20db4c606f20ab8edab31024c509f2219c5aa061) as the main implementation. Keep the original project at its existing GitHub address. Preserve both Git histories and keep the previous main on [legacy](https://github.com/cookerpapa/pi-managed-agents/tree/legacy).

Each managed agent has its own Session and scheduling boundary. PostgreSQL owns mail, Turns and leases. Kafka orders native commits in the distributed configuration. The Projector updates Pi state and its position together. See [agent ownership](0002-platform-turn-admission.md), [sandbox delivery](0009-sandbox-delivery.md) and [platform tools](0010-platform-commands.md). The earlier repository's ADRs, CI, installer and deployment rules apply only to its previous implementation.

This change publishes source. It does not convert a running installation. Keep old databases, credentials and volumes separate. Use a fresh database and topic for a new installation. A checkout of the legacy branch requires its matching environment.
