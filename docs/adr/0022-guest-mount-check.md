# 22. Verify mounts through the resident Guest

Accepted 2026-12-30. Amends [Decision 21](0021-resident-guest.md) for startup and verification. [Workspace ownership](0004-workspace-sandboxes.md) and [service periods](0020-sandbox-service.md) stay with the resource manager.

In a local BoxLite trial, a fresh Node probe spent about 52 ms returning the result of roughly 1 ms of checks. A separate Rust probe cut that to 4 ms, but both standalone probes passed while the tool process was suspended. A real PostgreSQL recheck then restored dispatch and opened a service period. Checking the resident stream kept both suspended until the Guest responded. Combining the first proof with hello saved about 0.25 ms over an explicit request in 24 trials per case and still required a separate recheck operation.

Open the existing Pi Env stream during verification. Require both `pma.tool.v1` and `pma.mount.v1`. After hello and on each recheck, send `pma.mount` with a fresh marker name, a skills flag and a timeout. Use the same pinned channel as tools. The Guest checks guest networking and reads the fixed mount points, requiring a read-only skills mount when present. The host compares independently generated values for the two directories. Never pass expected values to the Guest. A previous hello, heartbeat or proof cannot clear a new outage.

Keep the protocol reader available for cancellation and ping while one bounded check runs alongside tools. A timeout, disconnection, bad proof or unsupported Guest leaves verification pending. A subsequent check can open a new stream after channel loss. Never replay a tool or retire a VM because of a failed check. The manager retains its checked activation transaction. Probes cannot admit a tool or extend idle time.

Deploy the sandbox service and matching Guest images together after drain and confirmed allocation removal. Reverse that pair to roll back. No schema, Worker or Kafka migration.
