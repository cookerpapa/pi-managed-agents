# Shared history, delivery, recovery and usage

Measured on 2026-12-26 at [6eb36a64](https://github.com/cookerpapa/pi-managed-agents/commit/6eb36a640743f1f3ff9fd59c1c3cbd4ee9f1295b). All alternatives ran in disposable databases or separate processes. Production settings and storage contracts are unchanged.

One Debian 13 host, Ryzen 9 7945HX, 32 GiB RAM, Node 24.18, PostgreSQL 17.12 with fsync on, 512 MiB shared buffers and 4 MiB work memory. Three local Kafka 4.1.1 processes shared the host and drive. The test topics used three replicas and minimum ISR two. Some workloads overlapped. Treat differences across repeated comparisons as local evidence. [Multi-host validation](https://github.com/cookerpapa/pi-managed-agents/issues/55) remains open.

## Independent deliveries within one family

The scheduler locks a pending operation with `SKIP LOCKED`. Inside [apply_agent_command](../../src/agent-routing.sql), different operations then lock the same family root for update even when neither endpoint is the root. The queue lock cannot eliminate this second wait.

Use 768 distinct sender/recipient pairs in one tenant and workspace. Enqueue one `send_message` per sender to a sibling UUID, with idle recipients. Spread adjacent senders over 128 families or put them all under one root. Start one or two [command executors](../../src/platform-executor.ts), wake four lanes per executor and drain. All grants, turn creation, notifications, result writes and synchronous commits remain enabled. In the comparison only, omit the additional root from the sorted fencing locks for ordinary mail. Keep the root for delegation and when it is an endpoint.

Medians over three runs with reversed order in the middle. Throughput includes connection startup and polling for an empty queue. Latency is BEGIN to COMMIT for the scan transactions, including empty final probes. It excludes time waiting in the queue.

| Families | Fencing rows for mail | 4 lanes, letters/s | p95 ms | 8 lanes, letters/s | p95 ms |
|---:|---|---:|---:|---:|---:|
| 1 | Endpoints and root | 250 | 17.33 | 246 | 34.99 |
| 128 | Endpoints and root | 468 | 11.98 | 455 | 21.08 |
| 1 | Endpoints | 453 | 12.00 | 453 | 21.63 |

Checked each delivered pair and result ID. In separate two-connection tests an unrelated root lock blocked only the original version. Both versions waited on an independently locked sender, target or addressed root. With a concurrent target retirement or membership revocation holding the lock first, both rejected delivery after commit. The narrower variant also passed 66 account and agent tests.

**Recommendation.** Narrow the lock for ordinary mail first. Keep the sender and recipient in UUID order, the membership and workspace checks, and the atomic result. Keep root locking for child creation. Before shipping, make the races permanent regression tests and exercise concurrent ancestor pruning, new descendants and named paths. This experiment says little about many senders targeting the same inbox.

### Endpoint locking follow-up, 2026-12-30

[Decision 23](../adr/0023-agent-mail-locks.md) implements the narrower mail locks. On the local Debian host, four executor lanes delivered 768 messages between 768 disjoint sibling pairs under one root. Each run started a disposable PostgreSQL 17 database, seeded the same Session IDs, one member and one workspace, then timed executor startup through draining the pending queue (5 ms polling). Every result ID matched the delivered message and every recipient had a queued Turn.

The preceding release (524cb8dc) handled 240, 238 and 229 letters/s. The new function handled 406 and 436 letters/s after upgrading databases that already had the commands, and 424 letters/s on a fresh install. These figures measure independent mail, not fan-in to one recipient or full Agent throughput.

## Forks and search

Use 4,096 physical Entries in one Session. Every eighth Entry is a synthetic Bash result with 8 KiB of hex text. The others are assistant answers. Fork at the last answer to create 16 or 64 visible Sessions including the source. Each view has the same history. Run ANALYZE and time [searchHistory](../../src/session-library.ts) on warm connections. The raw records total 6.55 MB. A returned page holds up to 30 visible hits.

| Search or read | 1 Session | 16 Sessions | 64 Sessions |
|---|---:|---:|---:|
| Common visible word `answer` | 16.0 ms | 72.5 ms | 96.2 ms |
| Absent substring | 12.8 ms | 13.0 ms | 13.0 ms |
| Metadata alone, `stopReason` | 53.5 ms | 620 ms | 5,453 ms |
| Same metadata, sort keys before fetching bodies | 50.2 ms | 325 ms | 1,189 ms |
| Same metadata, group shared candidates on fallback | 55.1 ms | 185 ms | 458 ms |

Each cell is a median of three calls. For 64 views the first SQL plan scanned 4,096 Entries once. A miss leaves nothing to expand. The metadata term passes the raw filter on 3,584 Entries, creating 229,376 potential display checks. Skipping the time spent in JavaScript or measuring only the first SQL would miss the problem. Plans varied with fan-out. At 16 views the first visible-hit query wrote 4,708 temporary blocks, at 64 it wrote zero.

The first experiment materialized matching source IDs and Entry IDs, applied visible ranges, sorted narrow keys and fetched the bodies afterward. The second kept the initial 96 candidates and tried grouping only for the fallback. It grouped authorized, cursor-filtered views by source Session and Entry ID, then rendered each shared candidate once. An ordered list of readers restores the individual hits. A top-30 merge kept the same addresses and order on five additional queries with eight partial forks and local suffixes. The grouped prototype only handled the fixture's answer and tool text and compared addresses. It still builds reader lists and needs limits before general use.

For a different shape, chain 1, 16 or 64 sources, splitting the same 4,096 visible Entries equally. The latest 50 rendered in 1.42, 1.91 and 2.71 ms respectively (eight reads each, median). Each export wrote 5,998,669 bytes to an in-memory counting sink in 30–41 ms (three reads each, median). HTTP and slow clients were excluded.

**Recommendation.** Keep the current page reader. Optimize the fallback before adding any write-time index. Test large reader lists, sparse unshared histories, snippets, mixed input, images and changing visibility including deleted parents. Never coalesce hits across visible Sessions in the response.

## Projector membership changes

Use four partitions, two independent [Projector](../../src/kafka-projector.ts) processes in the same range group, 512 synthetic Sessions and 60 records every 20 ms with acks=all. Messages include Entries, live document checkpoints, draft deltas and platform commands. Add a member, ask it to leave, add another and kill it. At each transition reserve eight newer epochs and publish their fences, stale commands and valid replacements. Vary the delay after each recovery across 260, 2,420 and 3,770 ms. The timings depend on heartbeat phase.

Sample PG offsets about every 16 ms. Measure the longest interval without cursor progress on any partition, and the time from the action to fresh assignment, a first committed batch on each partition and fewer than 600 acknowledged records left. This threshold represents 200 ms of offered traffic. Check the exact end offsets separately after drain.

| Session timeout / heartbeat | Graceful exit to threshold | Hard loss to threshold | Peak backlog after hard loss |
|---|---:|---:|---:|
| 10 s / 3 s, current | 0.72–2.91 s | 10.11–12.29 s | 14,768–18,057 |
| 10 s / 1.5 s | 0.69–1.36 s | 10.06–10.65 s | 14,877–15,762 |
| 6 s / 1.5 s | 0.70–1.35 s | 5.38–6.06 s | 8,092–9,132 |

On the current configuration, adding a member produced a maximum observed partition pause of 198 ms across six joins, even when group assignment took longer. On hard loss the twelve first post-assignment PG batches took 6.2–19.9 ms each. The long pause preceded cold writes. Across the nine runs, all 631,032 records reached their expected partition ends. Session sequences, next IDs, Entry and Task counts, document versions, partitions and epochs matched. Each run produced exactly its 32 expected letters after executing pending commands. A fence on a different topic with the same partition number was rejected without advancing that topic or consuming the reservation. The downstream check covers platform mail. No external shell command ran.

In a separate test pause the process for 7.5 seconds instead of killing it. With current settings the member resumed without reassignment. With 6 s / 1.5 s, the other process caught up in 4.95 seconds, then the returning process attempted an obsolete PG cursor update. The guard rejected it with `Kafka projection position changed`. The consumer rejoined and final checks passed. The rejection is a real recovery event, not a clean handoff.

**Recommendation.** Keep the 10-second failure timeout. A shorter heartbeat is worth testing during planned scaling under representative network jitter. The [Kafka consumer settings](https://kafka.apache.org/41/configuration/consumer-configs/) affect the group, independently of Worker leases. Keep the PG cursor check even on orderly revocation. These are same-host process failures, not broker or network failures.

## Collection over repeated edits

Run [the history collector](../../src/history-gc.ts) with the existing budget of 100 transactions per invocation and 512 counted deletes per batch. Advance a simulated hour every second by aging each completed edit cohort at hour 168. This exercises 528 invocations in 528 seconds, not 22 days of continuous real-time I/O. Create and retire ten Sessions of 16 Entries per hour for 14 simulated days, except for 275 at hour 192. Run eight more days without this stream. Include a source cleared daily and two Forks with different cutoffs and retirement times. The short fixture creates Entry rows without all native side tables.

- All 3,642 receipts drained. Of the runs, 330 processed ten sources and cleared ten receipts in a median 70 ms and p95 76 ms. The burst left 175, 85 then zero eligible sources after three invocations. A batch visits just one source, even if only a few rows need deletion.
- Retire a 2,048-Entry source at hour 0. Release a 1,024-Entry view at hour 48. All 2,048 Entries remained until hour 216. The other view still held 256 Entries. Releasing it at hour 288 freed the last 256 at hour 456.
- Clearing 512 new Entries every day for 14 days left all 7,168 in storage until hour 480. The collector waits for **all releases of the same source** to age. Continuous edits less than a week apart can postpone collection indefinitely.
- In a separate run give the lowest UUID 40,000 Entries plus their record IDs and pin the first 8,000 with a Fork. Add 24 small retired sources. All 100 batches of the first invocation went to the large source in 1.04 seconds. All 24 small ones waited for the next invocation. The retained 8,000 Entries and IDs survived until the Fork was retired and aged. Another live Session kept 2,048 ID reservations after a clear, then released them after retirement. Retired fences also survive. Counted deletes and bytes returned to the filesystem differ.

**Recommendation.** Keep hourly independent jobs and the reference checks. First record maximum age of due receipts, blocked sources, oldest eligible work and exhausted runs separately. On exhaustion, allow a bounded early continuation and rotate the starting source so one large source cannot monopolize the next window. Test restart with no cursor. Neither a larger batch nor faster wakeups resolves continuous releases. If that debt is material, investigate age per released range before changing the grace period. The [Kafka job](../maintenance.md) still guards both the recent week and unprojected data. Its real-broker tests ran separately.

### Follow-up on independent receipt expiry

After [decision 18](../adr/0018-history-collection-and-receipts.md), repeat the 528 invocations without a delay between simulated hours. Each daily clear drained before the next one. The shared source retained 1,024, then 256, then zero Entries as readers detached. All 3,642 receipts lasted through their retry window and drained by the end. The burst still took three invocations to clear.

Two runs with early collection differed in how they chose the next source. Joining the source list to the entire fencing table let PostgreSQL check pending edits even for unrelated Sessions. A lateral lookup by released source reduced calls to the pending-edit check across the fixture from 5,338,697 to 21,874. Both runs made 4,355 selection queries. These counts include different planner choices as the tables grew.

## Asynchronous metering and pricing

The [gateway](../model-gateway.md) reports upstream attempts. In the existing CLIProxyAPI test a failed attempt and its successful retry shared one request ID and produced distinct execution IDs. In another test a 110-token answer shared by 64 Sessions appeared as 7,040 tokens when adding up the visible usage counters. Clearing the original changed that sum to 6,930 without a new inference. Searchable history is unsuitable as a cost ledger.

Test a separate Kafka consumer with **one experimental PG table**. Key attempts by execution ID and interruptions separately by request ID. Store the event, price revision and integer estimate together. Commit a synchronous PG batch before committing Kafka group offsets. An identical replay adds nothing. A conflicting payload for a recorded ID aborts the batch. This choice needs a conflict handling policy before live use. No model or Session writer waits for the consumer.

Use 10,000 synthetic requests in an isolated topic. For each ten requests send five successes, one failed attempt followed by a success, one success missing usage, one success plus a cancellation marker in either order, one unpriced model and one missing request. Each measured answer reports 100 input including 30 cached and 10 output including four reasoning tokens. With arbitrary test weights of 2 for ordinary input, 1 for cached and 5 for output this is 220 units. This formula only applies to that schema. Neither a price list nor a customer charge is implied.

Publish the resulting 11,000 events twice. Disconnect after the fifth 256-event PG commit before acknowledging its Kafka position. Restart from the committed offset. In three runs the consumer replayed that batch and kept 11,000 facts from 9,000 observed requests, with 7,000 priced attempts, 1,000 measured but unpriced attempts and 2,000 missing usages. The 1,000 interruptions added no tokens. Each run recorded 880,000 known tokens and the same 1,540,000 test units. A deliberate same-ID counter change rolled back. Consuming the preloaded 22,000 records including replay took 1.33–1.34 seconds per run. This is a short correctness experiment with 50% duplicate input.

**Recommendation.** Start with internal cost estimates only. The existing gateway cannot detect all missing requests or establish which attempt the fenced Session accepted. A separate PG cursor table is unnecessary for this replay strategy. Retain deduplication keys for the replay horizon and keep price versions immutable. Customer balances need durable evidence that connects eligible accepted work to a priced attempt, with policies for missing evidence, retries and cancellations. Keep these decisions off the inference path.

### Consumer acceptance on 2026-12-26

The [Metering role](../model-gateway.md#metering-and-reports) now marks conflicts for review and excludes them from totals. In an isolated three-partition, three-replica run using the synthetic mix above, two replicas consumed two copies of the 11,000 observations. We stopped one replica, sent the same set again and checked all offsets. The remaining consumer reached 33,000 records. The report still showed 10,000 executions, 1,000 interruptions, 880,000 known tokens and USD 1.54 at the example rates. The 1,000 requests with no emitted event were invisible to the consumer. This checks replay and handoff under duplication.

The [consumer test](../../test/metering.test.ts) interrupts acknowledgement after PG commit and checks both partition positions on restart. Separately, the official CLIProxyAPI plugin and a local upstream stub produced one failed attempt and one successful retry. The container's report counted 110 known tokens and one missing usage. No live provider was called.
