# 40. Publish independent tool checkpoints together

Extends [Session storage](0001-session-leases-and-directed-wakes.md), [sandbox dispatch](0009-sandbox-delivery.md) and [platform commands](0010-platform-commands.md).

Pi Durable 1.10.0 already groups the commits admitted while its Session writer is busy. In a 2,048-slot experiment, four tools proposed together commonly produced a group of three execution checkpoints and another group of three operation memos. Serial publication of each part kept the entire group waiting. A KafkaJS send of several messages does not return every offset for a partition. Sending independent records concurrently could also leave a sequence gap on partial failure.

Keep the single-commit path. Within one Storage call, a Worker may send one version 1 `tool_group` record for two to eight independent updates to distinct loaded Tasks. Each part must contain exactly one running `pi.tool` at the execute checkpoint. All share a Session and epoch. Each part retains its own sequence, allocation high water mark and writes. There is no collection delay. The initial call, running transition, execution checkpoint and operation memo of a single tool keep their existing order and confirmations.

Prepare without exposing changes. If the whole call is ineligible, preflight fails or the encoded group exceeds the local limit before any send, use the ordered single-record path with its existing prefix semantics. After the one ACK, apply every part and issue Pi receipts in sequence. An uncertain send ends the writer. Never split and retry it.

Validate the physical position once. Apply each part and collect its platform commands in order within one projection transaction. A stale epoch discards the whole record. A failed transaction advances neither native state nor the partition cursor. Retain the limit of 128 logical commits or control records and the byte limit per projection batch. A group never straddles batches. No new database cursor is required.

Drain writers and project outstanding records before a matched upgrade. Upgrade all readers before enabling grouped writes. Prior readers reject the new kind. To roll back, stop grouped writes and keep a capable Projector and replay tooling until the last group is outside the replay horizon. Never skip a record to downgrade.
