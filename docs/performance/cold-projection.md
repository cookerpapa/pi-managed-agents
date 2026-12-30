# Projector cache misses on reassignment

Measured locally on 2026-12-23 with PostgreSQL 17.12, Node 24.12.0 and one reused connection. Each batch carried 128 different Sessions, one Entry per Session and a 192-byte text field. The partition already had a PG cursor. Timings cover `PartitionProjection.apply` through PostgreSQL COMMIT with asynchronous projection enabled. Kafka fetch, model requests and remote tools are outside this measurement.

| Batch | PG calls before → after | Previous median range | Updated median range |
|---|---:|---:|---:|
| Reopened partition, all Sessions already bound | 135 → 8 | 36.1–37.8 ms | 4.1–5.5 ms |
| First binding for all Sessions | 263 → 9 | 55.2–60.3 ms | 6.9–8.3 ms |
| All Sessions cached | 6 → 6 | 3.1–4.3 ms | 3.2–4.4 ms |

Each range covers four runs of the same comparison against 95e091ee. In each run, initialize three groups of 128 Sessions with epoch 1, a matching Kafka topic and a native storage row. For the first case, pre-bind the partition and reopen the projection object before each of five batches per group. For the second and third, use new Sessions with no partition and keep the object through nine batches per group. Measure the first batch separately and use batches 3–9 for warm medians. Check each Session's next sequence and count calls at the PG client, including transaction control.

The Projector reads missing Session state in one statement, checks every topic binding and keeps tentative updates local to this transaction. The first commits bind their partitions as a group before the corresponding writes. A fence, park or non-batchable document operation still flushes earlier work. Unknown topics, conflicting bindings and failed writes roll back the cursor with the batch.

The gain applies to cold batches. A running partition with a warm cache already avoided those reads. Document creation and mixed control records can split a batch into smaller groups. Use the [mixed workload](../../test/mixed-load/README.md) to measure end-to-end capacity.

## Assignment and recovery, 2026-12-31

Keep the 10 s Kafka consumer session timeout. Change the Projector heartbeat from 3 s to 1 s and fetch all offered PG positions in one query. The heartbeat is per Projector replica. The batching change saves pool checkouts during a reassignment. It does not change the per-partition lock and offset comparison during projection.

Repeat the [four-partition membership study](runtime-study.md#projector-membership-changes) on Debian 13, PostgreSQL 17, Kafka 4.1.1 with three brokers and replication factor three, and two Projector processes. Add 1 ms of delay with 0.5 ms jitter to loopback inside a private network namespace. Use a Unix socket for PG. The preliminary 60-record sends at 20 ms intervals fell behind their schedule under jitter. Compare both variants with 120 records every 40 ms instead, keeping the 3,000 records/s target. Phase-level p95 send lateness stayed below 1 ms. Each run mixes 512 Sessions, versioned documents, drafts, Entries, Tasks, fences and platform commands.

Alternate the old and new builds with 260, 2,420 and 3,770 ms phase holds, then run a pause trial per build with a 1,380 ms hold. Measure from each action until all four partitions have a new committed batch and the remaining backlog is below 600 acknowledged records. Check exact end positions after drain. This includes startup for join. Active partitions can still make progress during a handoff.

| Event | Trials per version | Previous median | New median | Previous range | New range |
|---|---:|---:|---:|---:|---:|
| Join | 8 | 981 ms | 954 ms | 707–2,803 ms | 713–1,348 ms |
| Planned departure | 4 | 2,052 ms | 708 ms | 672–2,922 ms | 339–856 ms |
| Process killed | 3 | 11,600 ms | 10,009 ms | 10,033–12,287 ms | 9,674–10,184 ms |

In both 7.5 s pause trials, the member resumed without reassignment. From the pause start, backlog fell below the threshold in 7,828 ms before and 7,799 ms after. All 590,944 records across eight runs reached their expected partition ends. Each run delivered exactly 32 expected letters, rejected stale mutations, and rejected the wrong-topic fence without moving that cursor. No external shell commands ran. These local trials sample a few heartbeat phases. In particular, abrupt loss still depends on time since the last heartbeat. They do not establish a multi-host latency bound.

Separately, use eight warm PG connections, reversed partition order, a missing cursor every third partition and an unrelated topic. Compare 51 alternating reads after four warmups. Median time to load 4, 12 and 128 positions fell from 0.194, 0.266 and 1.966 ms to 0.134, 0.114 and 0.208 ms respectively. The 128-partition p95 fell from 2.778 to 0.302 ms. This measures PG reads only. Kafka bounds are still checked per partition.
