# Open work

For the next schema change, compare the [fresh installation](adr/0016-postgres-bootstrap.md) with a populated upgrade from the preceding release. Check the claim, history and projection paths on both.

[Collection jobs](maintenance.md) cover the local systemd deployment. For the multi-host test, record retained bytes, projection lag, collection duration and whether history cleanup drains its backlog under sustained load. Include sources shared by forks with different release times.

Repeat the [search comparison](performance/history-search.md) on long-lived workspaces with many forks and large tool replies. Track rows scanned, temporary disk use and export times before adding history indexes.

Validate [application preview](sandboxes.md#private-application-previews) against a live Cube cluster. The local checks cover Cube's process protocol and a real BoxLite Guest.

[Distributed load testing · #55](https://github.com/cookerpapa/pi-managed-agents/issues/55)

The [three-replica single-host retest](performance/tool-trace-and-soak.md#single-host-retest-on-2026-12-19) kept pace for nine minutes. The [isolated disk test](performance/tool-trace-and-soak.md#sustained-writes-on-the-kafka-drive) reproduced a sustained write slowdown. Give each broker its own drive, track overdue publications separately from broker lag, and measure device writes and replication latency through catch-up.

- The [one- and three-broker replay](performance/tool-trace-and-soak.md#single-replica-replay-with-one-and-three-brokers) found higher ACK latency with one broker even before the final stall. Hold broker count and storage fixed while varying network threads.
- Compare a multi-host replay with the [single-host run](performance/tool-trace-and-soak.md#fifteen-minutes-of-scheduled-writes-for-10000-sessions). Track sender delay as well as Kafka lag.
- Measure sustained active Pi loops with the [mixed workload](../test/mixed-load/README.md), including real scheduling and lease renewal. Include a burst of steers during handoff and compare the delivered IDs with the original mailbox order. Distinguish simulated and real endpoints.
- Measure [cold projection](performance/cold-projection.md) during a real reassignment with mixed documents and fences. Verify takeover, catch-up and every tool outcome. Include a misrouted recovery fence on a second topic with the same partition number. Keep unexplained dispatches visible in the report.

[Swarm design · #56](https://github.com/cookerpapa/pi-managed-agents/issues/56) explores collaboration between independent roots. Keep family mail and pruning scoped to the tree. Compare the cost of disjoint deliveries within one large family against deliveries across many small families before changing the current root lock. Include directory paging with retired siblings and simultaneous history edits.
