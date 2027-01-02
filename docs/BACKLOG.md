# Open work

The [single-host lifecycle experiment](performance/lifecycle-mix.md) measured real Pi continuations and separate shared-topic replay. Correlate GC pauses, delivery callbacks and per-broker replication waits before tuning. Extend the [Worker admission trials](performance/catch-up-and-admission.md#how-fast-new-work-gets-a-worker) to independent arrivals and measured container startup. Include the oldest unclaimed Turn, time waiting after requeue and grants still pending at cutoff. Repeat the device sweep with real network delay.

Repeat the [smaller Kafka fetch trial](performance/catch-up-and-admission.md#recovery-trials) with three replicas, network delay, larger results and multiple stalled partitions. Include a healthy control, prefetch volume, queue composition and per-partition recovery latency. Verify [isolated partition recovery](adr/0053-partition-isolation.md) on multiple hosts with uneven traffic and frequent group changes. Measure pause duration and repeated fetching while keeping per-partition position checks. Retest [history release pages](adr/0054-history-release-pages.md) during sustained trimming, active branches and large expired groups. Test [publication from another backend](adr/0057-pool-publication.md) on physical hosts sharing a CephFS lock domain. Include lost replies and a concurrent workspace deletion.

Repeat the [gateway pool comparison](performance/device-links.md#mixed-projection-and-device-admission) across several checkpoints with realistic reply sizes and a slow device reconnect wave. Measure admission, result persistence and actual Worker wake latency separately. Check the operation lookup plan after a large Turn settles.

Exercise [device delivery](adr/0049-device-delivery.md) across hosts with realistic latency, slow responses, clock skew and churn. Track replay memory per gateway and fast results lost during Worker replacement separately from SDK execution counts. The local tests cover late duplicates, missed invalidation, handoff and reconnect.

[Native devices](device-sdk.md) share a delivery contract. Verify a physical Android device on an externally reachable WSS endpoint over mobile data. Confirm the foreground gate across lock, network changes and app switching. The emulator test covers only the in-app calculator and window and battery information.

[Local MCP](device-client.md#local-mcp-over-stdio) supports explicit native service enrollment and Pi search across large catalogs. The reference filesystem tests cover isolated scratch and a temporary host directory. Assess search quality across overlapping device names and consider image results when a target needs visual interaction. No physical device or desktop acceptance is claimed.

[Multiple execution environments](devices.md) now support selected cloud and Debian file targets, named actions on tool-only devices and direct copies between devices. Exercise calls and interrupted transfers on two physical hosts behind a TLS ingress. Measure change-notification fanout for large agent trees, upload backpressure and reconnect storms. Validate device-specific safety controls with a real instrument before using its actions. The integration suite uses a simulated instrument and independent local client processes.

In the multi-host trial, [separate idle Harness eviction from placement misses](performance/idle-harness.md). Measure time from the previous Turn's release to the next message, remote PG bytes, claim transactions and user-visible latency before changing cache limits or warm routing.

Repeat the [oldest-lockable claim experiment](performance/claim-affinity.md) with sustained cold arrivals and uneven Worker occupancy. Include handoff after grant, cache churn and locked rows. Check migration of the preferred ID parameter and draining with older Workers before any rollout.

Repeat the [WAL placement replay](performance/wal-placement.md) with a third device dedicated to WAL. Alternate placement order, equalize prior device load and check both per-partition queue time and publisher ACK latency. Keep periodic checkpoints enabled for operational trials.

Repeat the [sandbox handoff and projection measurements](performance/wait-and-replay.md) across hosts. Check preparation calls per replacement and how often a waiter misses the matching notification. Keep the physical record threshold until earlier logical readiness has a measurable effect on end-to-end latency.

During multi-host acceptance, measure time from claim acknowledgement to the next eligible offer, Stop settlement during delayed HTTP responses, and how often schedule delivery reaches the eight-page scan budget. Use the [wide read workload](../test/mixed-load/README.md) and production-like width distributions before changing the eight-part wire limit. Verify [local progress](adr/0041-local-progress.md) under sustained contention.

In the multi-host trial, compare single tools with parallel calls grouped by the number of tools per response. Record [shared Kafka publications](adr/0040-parallel-tool-commits.md), native commits, time to Guest dispatch and acknowledgement latency separately. Verify takeover after an uncertain group acknowledgement under sustained load.

During multi-host acceptance, record the number of empty candidate reads per successful claim, owner refresh frequency above 768 targets, background checks per allocation change and Stop time to actual settlement. Keep a long-reconciliation control for healthy paths and a separate lost-hint recovery test. Measure repeated delivery of the same pending fence during sustained projection lag before adding another retry policy.

Check [Cube retirement](adr/0035-cube-deletion.md) with an actual Cubelet losing its node registration. Verify that a lost route cannot release the allocation. Work with upstream on an explicit physical outcome. Run the optional two-mount CephFS lock test and inject a delayed remote create before production use.

Measure the [preparation budget](adr/0034-sandbox-budget.md) under sustained cold bursts across hosts. Track slot saturation, time from expiry to physical deletion and reply latency separately. Verify the [pause migration](adr/0032-pause-cleanup.md) on the source deployment before cutover.

Measure time to confirmed links for staggered viewers under slow projection. The [heartbeat check](adr/0056-preview-confirmation.md) now covers media evicted from the preview buffer. Keep the existing native order for previously accepted steers when testing recovery against a new Pi version.

The [December runtime study](performance/runtime-study.md) measured five open questions without changing the runtime. Follow up on them independently.

Measure [workspace number refills](adr/0031-tool-batches.md) with long tool bursts and multiple backends. Observe locked expiry windows exceeding 4,096 uses before adding persistent scan state. Exercise sustained multi-viewer sessions with slow projection and large outputs.

Repeat the [Stop handoff](adr/0029-stop-settlement.md) tests when changing Pi Inbox semantics. Exercise [deletion recovery](adr/0030-sandbox-recovery.md) with real Cube and CephFS outages. Track pool wait, creation latency and confirmed deletions awaiting a database commit separately.

The [Turn lease upgrade](adr/0026-turn-lease-invariant.md) was checked against a fresh installation and a populated database from 8c51b145. Repeat the claim, history, projection and failed-upgrade checks on future schema changes.

Exercise bursts of [large mixed inputs](adr/0028-bounded-mail.md) with production model context limits. Track local size refusals separately from uncertain publications.

The history fence and GC tests cover opaque model errors and tool output. Keep the same-partition follow-on and cold replay checks when changing native field extraction.

History trimming can use the stopped Turn index. Measure whole-Session retirement separately before indexing all completed Turns. Worker settlement, Stop, continue and manual compaction retries still read completed records.

Check [automatic compaction collection](adr/0027-compaction-collection.md) against long retained prefixes with real tool output. The sweep examines released sources. Old pairs on untouched Sessions wait for a future edit or retirement.

[Collection jobs](maintenance.md) cover the local systemd deployment. [Decision 18](adr/0018-history-collection-and-receipts.md) separates immediate eligibility of released history from receipt expiry. For the multi-host test, record retained bytes, projection lag, collection duration and whether history cleanup drains its backlog under sustained load. The [history job](adr/0024-history-sweep.md) now rotates sources within a run and checks gaps by ID. Track changes in remaining sources and oldest release age across hourly sweeps. Distinguish busy sources from limits on rows, time or transaction count. Measure before adding cross-run cursor storage.

The [search reader](performance/history-search.md#shared-history-2026-12-31) now checks shared Entries once per page. Measure temporary disk use and latency with many different cut points and larger unshared account histories before adding indexes.

[Model metering](model-gateway.md#metering-and-reports) and [sandbox usage](sandboxes.md#sandbox-service-periods) cover internal cost estimates. Track unpriced attempts, disputes, delivery failures and consumer lag. Define retention beyond the replay horizon and validate evidence of accepted work before any customer billing. Storage usage and detection of silent host outages remain open.

Compare the recovery hint query on four-slot and large Workers under sustained long Turns. Restrict reads by Session only if the query plans and pool queueing justify it.

Run the shared progress check across multiple Workers with real long histories on several partitions. Track the time between projection catch-up and view replacement, pool queue depth and renewal load.

Exercise the [resident Guest](adr/0021-resident-guest.md) on a live Cube template under concurrent image and Bash requests. Measure connection recovery through the ingress, per-VM steady memory and the slowest command at sustained load. BoxLite integration covers live process loss, overlapping edits and replacement. The Cube test exercises the streamed protocol against a simulated envd. Validate the [mount check](adr/0022-guest-mount-check.md) through live Cube ingress with CephFS under load, including the two-second reply budget and recovery of service periods after a stalled Guest.

Validate [application preview](sandboxes.md#private-application-previews) against a live Cube cluster. The local checks cover Cube's process protocol and a real BoxLite Guest.

[Distributed load testing · #55](https://github.com/cookerpapa/pi-managed-agents/issues/55)

Compare a sudden queue on an empty database with sustained claims on existing Sessions. Track the cost of selecting locked Turns and updating each batch as the queue grows. Record changes in PostgreSQL plans, statistics refreshes and the time spent waiting for a database connection.

Exercise [reversible Worker drains](runtime.md#drain-a-worker) during bursts. Measure time to free a replica, latency for new and warm Turns, and occupied Worker hours. Test removing the exact sealed instance and cancelling drains before removal. Keep automatic replica decisions outside the wake scheduler. Revisit active migration only if long-running Sessions prevent useful reclamation.

The [three-replica single-host retest](performance/tool-trace-and-soak.md#single-host-retest-on-2026-12-19) kept pace for nine minutes. The [isolated disk test](performance/tool-trace-and-soak.md#sustained-writes-on-the-kafka-drive) reproduced a sustained write slowdown. Give each broker its own drive, track overdue publications separately from broker lag, and measure device writes and replication latency through catch-up.

- The [one- and three-broker replay](performance/tool-trace-and-soak.md#single-replica-replay-with-one-and-three-brokers) found higher ACK latency with one broker even before the final stall. Hold broker count and storage fixed while varying network threads.
- Compare a multi-host replay with the [single-host run](performance/tool-trace-and-soak.md#fifteen-minutes-of-scheduled-writes-for-10000-sessions). Track sender delay as well as Kafka lag.
- Measure sustained active Pi loops with the [mixed workload](../test/mixed-load/README.md), including real scheduling and lease renewal. Include a burst of steers during handoff and compare the delivered IDs with the original mailbox order. Distinguish simulated and real endpoints.
- Repeat the [local handoff with jitter](performance/cold-projection.md#assignment-and-recovery-2026-12-31) across hosts with separate broker storage, a paused member and mixed external tool traffic. Reconcile external tool outcomes as well as mail.

[Swarm design · #56](https://github.com/cookerpapa/pi-managed-agents/issues/56) explores collaboration between independent roots. Keep family mail and pruning scoped to the tree. With [endpoint locking](adr/0023-agent-mail-locks.md) in place, measure many senders targeting one busy inbox separately from independent pairs. Preserve the family boundary and verify directory paging with retired siblings.
