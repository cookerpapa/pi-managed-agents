# ADR-0384. Open a generation on real output and multiplex live Sessions

Accepted for the matched #52 installation. This decision supersedes the separate opening event in ADR-0379 and resolves the first-grant question in ADR-0383. Use one integrated branch and verify the actual serving binaries. Historical measurements retain their original protocol and record counts.

## Execution history

A successful PG claim supplies the trusted Worker with the immutable Session, Turn and fencing generation. Its first real publication can be a native commit, an interrupted stream or a terminal boundary. Activate that generation as part of handling the publication itself. There is no standalone Kafka start message, PG start/authorization receipt, or empty opening Turn. A Turn with no output still exists in control PG. An authorized loss/Stop before the first output can close the original generation. A replacement may continue the same Turn. The first valid seal closes its original generation; late output and competing seals cannot change the outcome. A higher generation arriving while an older one is still open requires reconciliation of the ordered seal.

Recover the open/closed view from source-stamped stable history and the retained Kafka suffix. Store the generation, writer and replay floor on the first otherwise-persisted real row of that generation in its ordinary projection transaction. Subsequent rows retain their source offsets. A pure live delta, including the first delta, makes zero PG writes. A later stable message in a different Session does not prove that an earlier draft is recoverable. An owner with a proven changelog prefix can restore the draft and consume the missing suffix; without that proof use an independently safe rewind floor and verify retention. Preserve an originally approved external operation during replay. Retirement covers the Worker producer, codec, admission, commit batching, handoff proof, GC, cold reads, schema, benchmark tape and tests that derived offsets from an opening marker.

## Public Session streams

Browsers retain the tenant-authorized SSE endpoint. Session API instances subscribe over one or a bounded few bidirectional connections to each involved Projector owner. Subscribe on first local viewer of a tenant/Session and unsubscribe on last departure. Share one upstream subscription; maintain per-viewer delivery progress and bounded buffers. Route only subscribed Sessions. A slow viewer, recovering partition or oversized snapshot must not hold unrelated streams. Protect owner routing and the internal transport with the existing authentication boundary.

Use a source cursor scoped to the authorized history incarnation, topic, partition, offset and event ordinal. Fresh viewers subscribe, capture and receive a snapshot. A reconnecting viewer with retained state may resume from its last applied cursor. A recovering owner reconstructs the draft first, suppresses duplicates, replays missing events and announces readiness even when no more text arrives. On socket loss or partition transfer, invalidate stale subscriptions and re-register the active local set. A late subscriber cannot reuse another viewer's delivery cursor. If a prune changes history or the suffix is unavailable, send a replacement snapshot for that viewer. Propagate backpressure and cap in-flight work per connection and subscriber. Keep per-tenant routing, authorization and logical message identity intact. Reuse the pinned fastify-websocket/WS transport on the existing private port. Browser Last-Event-ID advances only after applying the whole SSE value, including the last part of a large frame. [Fastify WebSocket](https://github.com/fastify/fastify-websocket) · [SSE Last-Event-ID](https://html.spec.whatwg.org/multipage/server-sent-events.html#the-last-event-id-header).

Guest output previews use the existing Tool completion HTTP observation path. The
partition owner forwards a preview only for the current observed work and uses
the adopted opening input to address the same tool card as the Session timeline.
The Session API uses its existing WebSocket subscription and emits `tool.progress`
only while the tool is running, including when it appears in the initial snapshot.
An unavailable preview may be dropped. The formal result and the source cursor
remain independent of preview delivery. [Ephemeral preview contract](0252-tool-receipt-and-ephemeral-preview.md).

Run the source and transport losses together on the serving path. Include mixed traffic, cold ownership, disconnect during the snapshot, duplicate and missing fragments, multiple events in one Kafka record, two viewers at unequal cursors, last-viewer cancellation and an idle viewer that receives no more tokens. Verify counted physical upstream sockets, logical subscriptions, bounded memory and visible messages/s separately. [Integrated plan](../reports/independent-session-cutover-plan-20261128.zh.md).

The independent Projector stores accepted public text in a Kafka compacted
changelog scoped to the broker-issued source topic identity. The partition
owner batches text chunks, replacements, removals and an inclusive source
position in one Kafka transaction under the existing group fence. A new owner
reads committed keys, validates their count and content digest at that position,
and attaches restored text only to the matching Flow, Turn and writer. The
changelog has no executable facts and contains no per-writer Pi commit counter.
Replay the retained native source for execution state, including quiet commits
and seals before the draft cut. Draft coverage alone cannot advance control
settlement or authorize an external effect.

Kafka provides keyed log compaction, transactional publication, producer epochs
and committed reads. The Node Projector already owns the source group member
used for dispatch fencing. Its cache transaction reaffirms that member's last
confirmed dispatch offset under the existing commit lock. A separate Kafka
Streams application would need another source assignment. Keep only the
application-specific public text, chunk and coverage encoding here.
[Kafka design and compaction](https://kafka.apache.org/41/design/design/) ·
[librdkafka transactions](https://docs.confluent.io/platform/current/clients/librdkafka/html/rdkafka_8h.html).

A removal following stable history waits on the same primary's observed WAL
flush position in the background before publishing the compacted replacement.
The check writes no PG data. Per-partition batching has a bounded pending and
in-flight buffer. A failed uncertain write retires that assignment's view.
A previously committed range of identical, already-effective seal deliveries
can certify a missing control interval only if the synchronous control cursor
already covers its left bound. Other source gaps retain the original safeguards.
