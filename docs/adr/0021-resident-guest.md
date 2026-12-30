# 21. Run one Guest tool process per sandbox connection

Accepted 2026-12-30. [Decision 22](0022-guest-mount-check.md) supersedes the lazy opening and separate mount check below. Extends [workspace ownership](0004-workspace-sandboxes.md) and [delivery](0009-sandbox-delivery.md). The Worker, its one-use command numbers, admission on the primary, reply deadlines and Turn settlement stay unchanged.

Two Sessions can both read the old file before either edit publishes it. Replacing a name atomically protects readers but cannot preserve both edits. In a local collision experiment on BoxLite, 52 of 60 pairs lost an edit. The resident prototype retained both in all 60 pairs. The model replies were deliberately synchronized. This does not estimate production incidence.

## Decision and alternatives

The sandbox service lazily opens a stream for one exact allocation and instance through [BoxLite 0.16.4](https://github.com/boxlite-ai/boxlite/tree/v0.16.4/src/guest) or [Cube 0.9.0 envd](https://github.com/TencentCloud/CubeSandbox/blob/v0.9.0/cube-envd/doc/cube-envd-api.md). The non-root Guest needs no listener, credentials, platform connection or independent storage. Keep the mount challenge and private preview separate. Neither keepalives nor reconnects grant a use or extend the platform idle deadline.

Use [Pi Env 1.10.0 Connection](https://github.com/earendil-works/pi/blob/v1.10.0/packages/env/src/connection.ts) with its public transport and the matching [Rust frame codec](https://github.com/earendil-works/pi/blob/v1.10.0/packages/env/daemon/src/frame.rs) under MIT. The upstream daemon has no public handler for a whole PMA edit. Pi's client-side edit read a file and wrote it back in separate calls. A short edit issued 13 protocol requests in the local trial, including eight overlapping reads. Host-side path queues cannot resolve Guest links. Starting Node for every command cost roughly 25 ms even for pwd. The custom Rust handler keeps a single operation inside the VM, including sync and atomic replacement. Use the pinned Pi image processor only for potential images.

Protocol 1 negotiates `pma.tool.v1`. One `pma.tool` request carries the frozen cwd, bounded command and remaining timeout. The server sends one result, using bounded base64 lines for the text-only output transport. Treat all replies as untrusted. New requests may open a new channel. Never replay an uncertain command. A disconnect, missing reply or unconfirmed cancellation can leave an unknown outcome. Drain or retire the channel on shutdown and before physical deletion. Only the resource manager can retire the allocation.

Each call has its own cwd. Holding a per-target mutex across read, old-text validation, temporary write, sync and rename serializes managed edits and writes. This provides no ordering across processes, external writers, changing link targets or hard links. Bash stays independent. A whole-file write can intentionally replace other content.

## Release

Build the pinned Rust guest for the target Linux architecture and ship it with each template. Drain active uses and confirm old allocations have been removed before switching the sandbox service and Guest images together. Preserve workspace bytes and credentials. To roll back, drain again and restore the preceding service and images. No database, Worker or Kafka migration is involved.
