# 52. Keep progress checks scoped to outstanding work

2027-01-02. Extends [platform commands](0010-platform-commands.md), [Stop](0029-stop-settlement.md) and [Worker wakes](0037-bounded-wakes.md).

An accepted platform command can outlive Stop. It has no tool deadline. During cancellation preserve a saved result under the Session lock. Without a saved result report an unknown outcome. Stop cannot withdraw that command or send it a second time.

Expire leases in deadline order independently of scanning reserved fences in Session order. A short page of published candidates says nothing about the remaining expirations. Preserve the durable reservation, bounded outstanding publishes and recovery after a missed ACK. A timer-driven transition to queued uses the existing Turn wake trigger.

Keep the final mailbox check even without a hint. An empty yield under a live lease can finish with a snapshot read. Any actual reservation still checks the owner, Stop and pending mail under the Session lock. The settlement trigger covers a later arrival.

Use the lease's existing short-wait map to identify active Pi tools, including parked calls and approvals. Seed it from the opening inspection and follow commit publications. Check both the Task and operation IDs before offering a reply or signaling Pi. Standalone delivery can inspect Pi directly. The registration and lost-hint checks still consult durable state. On a local PG 17 trial with one live tool and 10,000 terminal receipts, querying through signal selection took 3.17 ms at p95 before and 0.20 ms after, across 100 timed reads. The test used Pi's Kafka storage view with simulated producer ACKs and stopped before writing the signal.

For agent commands, send only the claim identity to the scheduler and apply the mutation and settle the reply in one PG call. Keep the transaction and savepoint. A failure leaves the scheduler's scan position available to pass a broken command. Schedule calculation stays in the existing JavaScript library. Successful agent mail took six client queries including transaction boundaries, down from ten. With a synthetic 1 ms delay per query, median delivery fell from 14–15 ms to 10 ms in three local runs of 110 timed deliveries. Local runs without that delay were dominated by commit latency.

Drain before installing the updated functions and roles. To revert, restore the previous functions and matching services after another drain. No additional table, scheduler or message format.
