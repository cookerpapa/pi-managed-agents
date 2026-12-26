# 18. Separate history collection from edit receipt expiry

Accepted 2026-12-26. Revises the PostgreSQL grace period in [decision 15](0015-scheduled-collection.md).

Repeated edits of one source used to postpone all its collection until seven days after its last release. The [collection study](../performance/runtime-study.md#collection-over-repeated-edits) reproduced indefinite postponement under daily clears.

The existing hourly collector can process a source as soon as a completed edit lists it. Keep the idle, lease and fence checks, repeatable-read snapshot, live reference checks and bounded deletes. Clear only the completed releases visible in that snapshot after draining the source. A later release schedules another pass. Keep the edit receipt for at least seven days from completion and until every member has drained its source list. The receipt supports retries. It offers no undo window.

The Projector commits the edit fence, visibility changes and next partition offset atomically. A subsequent synchronous GC write makes the WAL prefix it observed durable. Recovery uses that offset and the Session epoch. Preserve the retired fence, allocation guards and [independent Kafka retention](../runtime.md#session-log-retention). No additional timestamp, log or index is required.

Upgrade the history job alone between runs. Existing releases can qualify on the first run. An older collector can delay remaining work but cannot restore deleted rows.

## Concurrent settlement

Two partitions can advance fences for the same pair of edits in opposite orders. PostgreSQL collects the matching request IDs locally in each transaction and checks each request once in UUID order at deferred settlement. Keep the request row lock through commit. Under READ COMMITTED, the last arrival can then see the earlier arrival's committed epoch and finish the edit. Skipping a locked row could leave both cursors past the fences with the edit still pending. The Projector keeps its original record order and has no edit-specific queries.
