# History GC batch sizes

Measured on 2026-12-26 at [30e29459](https://github.com/cookerpapa/pi-managed-agents/commit/30e294590a384dd78453f23c17ca9b6ceba7ea4d). Keep 512 as the shared default for now. A larger transaction saves some commits but holds a Session's fencing row longer. A separate cost appears when GC checks whether the last gap is empty.

## What varies

Run [collectHistory](../../src/history-gc.ts) on disposable copies. The test copy accepts 8,192 in addition to the maintained maximum of 4,096. No change to the service or schema was deployed.

- Use 16 idle Sessions with 2,048 retained Entries each. Prune the next 49,152 Entries of each Session using a completed history edit. One in eight rows is a synthetic tool result with 8 KiB of hex text. Other rows represent answers with roughly 500 characters. Each sweep removes 79,437,138 logical record bytes from one source. Verify the retained counts, drained sources and still-live receipts. Allocated IDs remain. There are no Tasks to delete on these GC sources.
- At each batch size, drain four sources, one per sweep. The four limits take 96, 24, 12 and 6 full batches per source, respectively. Include the final transaction that finds zero rows, merges gaps and clears the release. Compare equal work. A fixed 100-transaction invocation would allow different amounts of work.
- Approximate time holding the fencing row by the client interval from selection response to synchronous commit response. This includes return-path delay and misses any part of lock ownership before selection returns. Report full batches separately from final checks.
- Same Debian 13 host, Ryzen 9 7945HX, 32 GiB, Node 24.18, PostgreSQL 17.12, fsync and autovacuum on, 128 MiB shared buffers, 12 GiB max WAL, five-minute checkpoint timeout. Kafka 4.1.1 and PG used separate NVMe drives.

## Without the replay

| Limit | Mean sweep ms | Rows/s | Logical MB/s | Full batch hold p50 / p95 ms | Mean WAL MB |
|---:|---:|---:|---:|---:|---:|
| 512 | 886 | 55,461 | 89.6 | 8.5 / 10.5 | 93.41 |
| 2,048 | 601 | 81,816 | 132.2 | 23.5 / 27.4 | 93.07 |
| 4,096 | 590 | 83,376 | 134.7 | 48.3 / 52.1 | 93.58 |
| 8,192 | 557 | 88,226 | 142.6 | 91.3 / 96.3 | 93.87 |

Rates divide total rows or logical payload bytes by total sweep time. WAL is the cluster-wide insert LSN difference and includes any background writes. Doubling from 2,048 to 4,096 saved 11 ms per sweep here. Logical bytes do not measure filesystem space returned.

## With the 10,000-Session write replay

Use a new [mixed workload](../../test/mixed-load/README.md#sustained-continuations) with the baseline seed, simulated model and Guest, 256 real Pi slots, one Worker, two Projectors, growing histories, late replies, 20 seconds of warmup and 242 seconds of measurement. Capture the first 236 seconds and ramp. Expand the 270,999 parent records using the [prior replay protocol](tool-trace-and-soak.md#single-replica-replay-with-one-and-three-brokers), including the two-second stagger. Use 40 idempotent producers, 250 timelines each, three local brokers, 12 partitions and two Projectors. This is a single-replica write-path experiment. The 234-second steady interval scheduled 9,466,960 records, about 40,457/s. It does not establish sustained live loop capacity or replica fault tolerance.

In the replay database start one sweep per 11-second slot, beginning at second 11. Interleave limits with idle controls in the following order. Zero means no GC.

```text
   0   512  8192  2048  4096
2048  4096     0  8192   512
 512  8192     0  4096  2048
4096  2048  8192   512     0
```

Use a separate database on the same PG cluster for load probes. Send 100 ordinary letters/s to busy Sessions with the real mailbox API. Maintain 10,000 test leases via the real renewal path in groups of 16 every 16 ms. Pool the first five seconds of each slot starting at the scheduled sweep, including any quiet time after GC. Each condition covers 2,000 letters and 1,250 renewal calls. Match publish calls by partition and offset to the PG transaction that advanced each position. Publication to PG includes the Kafka send.

Separately send five new opening letters per slot at 800 ms intervals from 5.5 seconds after the scheduled sweep. Each targets a different idle, pruned Session on the same PG cluster, with 8,192 disposable Entries and 2,048 retained. Send as soon as GC takes that Session's lock and starts deletion. The control sends immediately. Verify that each letter queues one Turn and blocks further GC on that source. This deliberately forces contention 20 times per condition. It cannot predict how often a user will hit that lock.

| Limit | Mean sweep s | Logical MB/s | Full hold p50 / p95 ms | Same Session mail p50 / p95 ms | Other mail p95 ms | Renewal p95 ms | Kafka ACK p95 ms | Publish to PG p95 ms |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| No GC | — | — | — | 6 / 47 | 26 | 28 | 3.3 | 68 |
| 512 | 3.80 | 20.9 | 19 / 56 | 36 / 47 | 29 | 32 | 3.5 | 68 |
| 2,048 | 2.70 | 29.4 | 65 / 300 | 88 / 134 | 34 | 38 | 3.6 | 69 |
| 4,096 | 2.65 | 30.0 | 126 / 459 | 185 / 322 | 33 | 36 | 3.4 | 66 |
| 8,192 | 2.46 | 32.3 | 239 / 701 | 355 / 485 | 38 | 41 | 3.8 | 78 |

Raising the limit on the current query improved aggregate cleanup throughput by 41% from 512 to 2,048 and by a further 2% from 2,048 to 4,096. The largest full 512-row hold still exceeded one second. The limit bounds counted rows, leaving scan work and storage stalls unbounded. The clearest repeatable penalty was waiting for the same Session. Avoid attributing small differences in unrelated traffic to GC because throughput, checkpoints and storage latency varied within and between runs.

## Why even an empty transaction stalled

A large source can shrink faster than PostgreSQL updates its row estimates. We observed a sequential scan while looking for remaining Entries and further long waits checking whether the Session could merge its visible ranges. An indexed selection alone leaves the latter checks intact.

Reproduce in a separate database with one pruned source and a million unrelated Entries. Run ANALYZE before deleting the 49,152-row suffix. Leave the source pending with 2,048 retained Entries. Time its final 512-row collector call, rolling back after checking the merged range so every case sees the same rows. Alternate order over four calls per variant. Then refresh Entry statistics and repeat. Times include the same assertion and rollback. No WAL commit latency is measured here.

| Variant | Entry check ms | Gap merge ms | Median total ms | After ANALYZE ms |
|---|---:|---:|---:|---:|
| Current | 126.6 | 167.5 | 296.2 | 3.8 |
| Order Entry selection by ID descending before LIMIT | 0.9 | 167.6 | 170.8 | 3.4 |
| Also probe each missing interval by ID in both checks | 0.7 | 0.7 | 3.7 | 3.3 |

The last variant subtracts the retained multirange from its enclosing range. Both [the merge and its guard](../../src/history-gaps.sql) check each resulting internal gap with a lateral primary-key probe bounded by the gap endpoints, ordered by ID with LIMIT 1. It kept the other reference checks and passed 44 independent-agent tests. No new index or global planner setting was used. Still test fragmented histories, retained late suffixes, concurrent forks and the cost of large Task sets before adopting it.

We replayed the same timeline IDs and first mail IDs with both variants. All three write streams reconciled 10,584,980 positions each, including warmup and drain. Each had exactly 1,638,454 new Entries and 853,112 tool results, all 10,000 final sequences, epochs and first-mail states correct. The order-only trial hit a control traffic backlog guard after 18 of 20 slots. Exclude that trial from complete control comparisons. In the two complete runs, 24,900 mail admissions each succeeded and no probe lease expired.

Median hold for the final transaction fell from 784 to 46 ms in the combined trial. Only the isolated comparison controls for table statistics. Even the no-GC slots of the combined trial had a pooled 844 ms publish-to-PG p95. The combined trial cannot establish an overall latency gain. Its same-Session mail medians were 39, 113, 218 and 409 ms as batch size increased.

## Whole-Session retirement

Retire the 256 captured parents and their 26 managed descendants in the disposable cluster. Preserve the 15 independent forks and their links. Copy the affected native, mail, Turn, family, retirement and reference rows to a fresh database per trial. Run three trials per limit without foreground replay, using the original queries. Drain without the hourly wait. Every trial removed 208,699 rows, retained all 195 pinned Entries and their 195 IDs, and preserved all 282 retired fences and edit member rows.

| Limit | Source transactions | Invocations at 100 batches each | Median drain s |
|---:|---:|---:|---:|
| 512 | 551 | 6 | 3.28 |
| 2,048 | 282 | 3 | 2.13 |
| 4,096 | 282 | 3 | 2.14 |
| 8,192 | 282 | 3 | 2.12 |

One transaction visits at most one source. Here all 282 sources fit individually at 2,048. More rows per batch cannot reduce that count. If the number of waiting sources becomes the problem, measure bounded continuation of the hourly job before adding another limit.

Separately, publishing all 282 edit fences in a burst produced a deadlock on the history edit rows in the deferred settlement trigger and lock timeouts. The Projector recovered and every retirement settled before GC started.

## Cross-partition settlement

The [regression test](../../test/independent-agents.test.ts) sends two parent fences in order A, B and their children in order B, A. Hold the lower request UUID until both partition transactions are waiting to commit. On the old implementation one transaction has already locked the higher UUID. With [ordered settlement](../adr/0018-history-collection-and-receipts.md#concurrent-settlement) that row remains available. Releasing the lower UUID lets both commits complete and retires all four Sessions.

In a separate two-partition Kafka run, synchronizing opposite-order commits reproduced a deadlock in all three trials on 9da4aa8f. The updated triggers completed 20 synchronized and 20 unsynchronized trials, plus four single-request and four same-order controls, without lock retries or consumer restarts. We checked the cursors, receipts and member retirements, then redelivered the same fences. The selected orderings cannot estimate the frequency of deadlocks in ordinary traffic.

A six-partition check recreated the retirement counts with synthetic data. Each of 256 parents and 26 children had two answers. Fifteen independent forks retained the first answer of their respective sources. We published the 282 fences twice, checked that all 256 requests had completed and ran collection. All 282 retired epochs and the 15 referenced answers survived. The run needed no lock retries or consumer restarts.

## Rotating collection and final checks, 2026-12-30

[Decision 24](../adr/0024-history-sweep.md) keeps 512 rows per transaction and uses the bounded gap checks. With a six-batch budget, one 5,000-row source and five 30-row sources, the scheduled command removed 662 rows on the first invocation and the remaining 4,488 on the second. The result matched on a fresh database and one populated with the preceding installer. All six receipts and retired fences remained. The tests also exercise locked sources, an in-progress Fork and two gaps retained by different readers.

On four disposable PostgreSQL 17 clusters, put 51,200 root Entries in one Session and one million unrelated Entries in another. Run ANALYZE, release and remove the last 49,152 root Entries, and leave the first 2,048 in place. Disable autovacuum on the fixture's Entries to control the statistics refresh. Recreate the empty gap for each sample. Compare the old collector at 524cb8dc and the new implementation in the same database. Run three final checks per variant before and three after refreshing statistics. Each time GC has acquired the fencing row, start a second connection's user mail admission. Verify that it opens a Turn and roll that input back after timing the SQL result. Collection commits normally. Timings include local round trips.

| Metric, 24 samples per implementation | Previous median / p95 ms | Updated median / p95 ms |
|---|---:|---:|
| Final GC transaction | 13.08 / 132.20 | 5.91 / 8.84 |
| Same Session mail admission | 13.35 / 132.37 | 5.77 / 8.58 |

The old query also had fast runs. Execution plans and host load vary. These deliberately overlapping samples measure a specific empty-gap case, without a Kafka replay. They do not estimate the frequency or maximum delay of actual user mail.

A separate set of 20 calls with 4,096 terminal tool Tasks per fixture kept the 2,048 Tasks referenced by retained Entries. The new collector removed the rest in four full batches followed by a final check. Median GC transaction time was 11.19 ms and p95 was 13.02 ms.
