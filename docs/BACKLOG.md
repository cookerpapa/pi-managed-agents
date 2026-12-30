# Open work

The [December runtime study](performance/runtime-study.md) measured five open questions without changing the runtime. Follow up on them independently.

For the next schema change, compare the [fresh installation](adr/0016-postgres-bootstrap.md) with a populated upgrade from the preceding release. Check the claim, history and projection paths on both.

[Collection jobs](maintenance.md) cover the local systemd deployment. [Decision 18](adr/0018-history-collection-and-receipts.md) separates immediate eligibility of released history from receipt expiry. For the multi-host test, record retained bytes, projection lag, collection duration and whether history cleanup drains its backlog under sustained load. The [batch size experiment](performance/history-gc-batches.md) found slow final checks after large cuts. Test bounded gap lookups with fragmented references, concurrent forks and realistic Task populations. Track budget exhaustion and test fair continuation across large and small sources.

Extend the [search comparison](performance/history-search.md) to a bounded fallback that checks shared Entries once. Preserve per-Session results, snippets, permissions and cursors. Compare sparse matches and unshared histories before adding indexes.

[Model metering](model-gateway.md#metering-and-reports) and [sandbox usage](sandboxes.md#sandbox-service-periods) cover internal cost estimates. Track unpriced attempts, disputes, delivery failures and consumer lag. Define retention beyond the replay horizon and validate evidence of accepted work before any customer billing. Storage usage and detection of silent host outages remain open.

Exercise the [resident Guest](adr/0021-resident-guest.md) on a live Cube template under concurrent image and Bash requests. Measure connection recovery through the ingress, per-VM steady memory and the slowest command at sustained load. BoxLite integration covers live process loss, overlapping edits and replacement. The Cube test exercises the streamed protocol against a simulated envd. Validate the [mount check](adr/0022-guest-mount-check.md) through live Cube ingress with CephFS under load, including the two-second reply budget and recovery of service periods after a stalled Guest.

Validate [application preview](sandboxes.md#private-application-previews) against a live Cube cluster. The local checks cover Cube's process protocol and a real BoxLite Guest.

[Distributed load testing · #55](https://github.com/cookerpapa/pi-managed-agents/issues/55)

The [three-replica single-host retest](performance/tool-trace-and-soak.md#single-host-retest-on-2026-12-19) kept pace for nine minutes. The [isolated disk test](performance/tool-trace-and-soak.md#sustained-writes-on-the-kafka-drive) reproduced a sustained write slowdown. Give each broker its own drive, track overdue publications separately from broker lag, and measure device writes and replication latency through catch-up.

- The [one- and three-broker replay](performance/tool-trace-and-soak.md#single-replica-replay-with-one-and-three-brokers) found higher ACK latency with one broker even before the final stall. Hold broker count and storage fixed while varying network threads.
- Compare a multi-host replay with the [single-host run](performance/tool-trace-and-soak.md#fifteen-minutes-of-scheduled-writes-for-10000-sessions). Track sender delay as well as Kafka lag.
- Measure sustained active Pi loops with the [mixed workload](../test/mixed-load/README.md), including real scheduling and lease renewal. Include a burst of steers during handoff and compare the delivered IDs with the original mailbox order. Distinguish simulated and real endpoints.
- Repeat the local [cold projection](performance/cold-projection.md) handoff with separate hosts, network jitter, a paused member and mixed tool traffic. Test heartbeat cadence separately from failure detection. Reconcile external tool outcomes as well as mail.

[Swarm design · #56](https://github.com/cookerpapa/pi-managed-agents/issues/56) explores collaboration between independent roots. Keep family mail and pruning scoped to the tree. Before narrowing the root lock for ordinary mail, add regression tests for simultaneous edits of ancestors, member revocation, named delivery and newly created descendants. Preserve the family boundary and verify directory paging with retired siblings.
