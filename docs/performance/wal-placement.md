# WAL placement, checkpoints and partition queues

January 1, 2027 · [Runtime 2b87ce9e](https://github.com/cookerpapa/pi-managed-agents/tree/2b87ce9eac583cf2cd99bb0ab6acf6acceb34934)

**Keep the current settings.** Long projection stalls occurred without a checkpoint. Moving WAL to the busy Kafka drive moved the strongest disk latency spikes with it. The two devices were shared and the same settings yielded different results across runs. This experiment cannot identify a hardware fault or establish the benefit of a third device.

## Controlled replay

We reused the [original single-host setup and capture](wait-and-replay.md#grouped-writes-and-the-10000-session-replay). Each run used a fresh PG 17 cluster and three local Kafka brokers with one test replica per partition. The 40 producer processes replayed the same Session IDs, first-mail IDs, serialized groups and scheduled timestamps into 12 partitions. Two Projectors applied the records. The workload excludes online inference and command execution. The retained fixture fingerprint starts with `3f509cd65800d362`.

Drive 1 held PG data and the host system. Drive 2 held Kafka. Both are NVMe devices. In test order:

- **A** repeated the original settings with WAL on drive 1, a 12 GiB WAL target and a five-minute checkpoint timeout.
- **B** moved only WAL to drive 2 using [initdb --waldir](https://www.postgresql.org/docs/17/app-initdb.html). This colocated WAL with Kafka.
- **C** put WAL back on drive 1. A 96 GiB WAL target and one-hour timeout kept both automatic checkpoint triggers outside the 15-minute experiment. PG logs show only the manual checkpoint before load and the shutdown checkpoint after drain.
- **A2** restored A to check for effects of test order.

All four kept fsync, full-page writes and autovacuum enabled, with 128 MiB shared buffers and 4 MiB WAL buffers. [Projection transactions](../../src/postgres.ts) used asynchronous commit. The earlier run, A and A2 give three observations at the same settings. The instrumented runs also split wait events by backend and recorded per-batch timings. Device state and other host writes could vary between runs.

| Run | Kafka ACK p95 ms | Publish to PG p95 / p99 ms | PG records/s | Pending at cutoff | Catch-up s | Checkpoints |
|---|---:|---:|---:|---:|---:|---:|
| Earlier | 4.02 | 1,087.5 / 3,446.1 | 39,132 | 1,307 | 0.076 | 6 |
| A | 3.65 | 177.2 / 662.9 | 39,117 | 2,408 | 0.143 | 6 |
| B | 4.65 | 538.4 / 1,287.6 | 39,123 | 1,506 | 0.070 | 6 |
| C | 3.71 | 182,224.1 / 210,880.8 | 32,663 | 5,859,258 | 211.221 | 0 |
| A2 | 3.67 | 3,307.2 / 6,402.0 | 39,110 | 1,379 | 0.065 | 6 |

Exactly 35,118,523 records were due in each 900-second window. Rates count actual returns including catch-up from warmup. The percentiles and cutoff counts follow the records due in that window even when they completed later. Catch-up ends at the last PG transaction return for those records. It excludes work deliberately staggered past cutoff. A return can precede WAL flush.

Each run drained to zero. Including ramp and drain, we matched 35,897,320 physical positions, 36,839,619 Pi commits by per-Session sequence deltas and 2,968,524 tool results. No projection errors or lock retries occurred.

## Where the time went

Pair each record with its successful application batch by partition and offset. Exclude the first minute to reduce startup effects. For records taking at least one second, intersect the interval from producer ACK to batch start with the non-overlapping execution intervals of earlier batches on that partition. If an ACK came after the batch started, count only the pre-start portion as waiting for ACK. Percentages divide summed time by total elapsed record time.

| Run | Minutes 2–15 p95 ms | Records ≥1 s | Before ACK | Earlier batches | Other gaps | Own batch |
|---|---:|---:|---:|---:|---:|---:|
| A | 167.0 | 70,475 | 0.052% | 90.9% | 3.1% | 5.916% |
| B | 510.0 | 521,144 | 0.175% | 79.1% | 18.4% | 2.293% |
| C | 183,720.2 | 19,062,144 | 0.001% | 90.3% | 9.7% | 0.049% |
| A2 | 3,546.2 | 3,232,684 | 0.043% | 68.9% | 30.4% | 0.733% |

In these four trials, 69–91% of the elapsed time for these slow records coincided with their partition applying earlier batches. In A2 a successful batch took 29 ms at p95 while individual records took 3.31 seconds at p95 in the full window. The rates and percentile populations differ. We computed overlaps record by record, without subtracting percentiles. The measured apply interval includes pool checkout, application code, network and PG. Gaps can include consumer scheduling, decoding and batching. Neither interval measures pure device service time.

## Storage signals

Compare consecutive one-second samples where lag grew by more than 10,000 records with the rest. For each device we averaged its mean write wait per interval. These are host counters, including traffic from other processes. The near-checkpoint column counts rapid increases between two seconds before and 15 seconds after a checkpoint count change.

| Run | WAL drive | Rapid increases | Near checkpoint | Drive 1 rapid / other ms | Drive 2 rapid / other ms | Mean WAL sync ms |
|---|---:|---:|---:|---:|---:|---:|
| A | 1 | 7 | 2 | 8.45 / 1.50 | 1.87 / 2.16 | 3.14 |
| B | 2 | 27 | 5 | 1.55 / 1.18 | 59.22 / 8.55 | 4.85 |
| C | 1 | 272 | 0 | 33.21 / 5.91 | 2.22 / 2.18 | 6.28 |
| A2 | 1 | 24 | 0 | 41.66 / 2.12 | 2.79 / 5.44 | 3.46 |

In C, lag rose sharply even though the checkpoint count and `wal_buffers_full` were unchanged throughout measurement. In A2 the first large post-warmup spike peaked at 287,172 records around second 148. The first automatic checkpoint began about six seconds later. Deferring checkpoints also changes full-page image generation and WAL segment reuse, so C does not isolate the checkpointer's own writes.

In A, B and A2 the PG clients issued roughly 34–36 million relation writes per run according to `pg_stat_io`, while the checkpointer issued fewer than 6,000. Those are buffer write counts. The OS can merge writes before they reach the device. In C the checkpointer issued zero relation writes during measurement.

The [PG 17 event names](https://www.postgresql.org/docs/17/monitoring-stats.html) matter. `LWLock/WALWrite` records waiters for the WAL write lock. `IO/WalWrite` and `IO/WalSync` identify file operations. We sampled background processes separately from database clients. In C, 205 of the 272 rapid increases coincided with at least one client waiting on the WAL write lock. None coincided with a sampled SQL lock wait. Short events can be missed. The mean WAL sync duration uses deltas of `pg_stat_wal.wal_sync_time` and `wal_sync`.

[Asynchronous commit](https://www.postgresql.org/docs/17/wal-async-commit.html) permits an early commit response. It does not remove the need to write WAL. For example, [flushing a permanent buffer](https://github.com/postgres/postgres/blob/REL_17_STABLE/src/backend/storage/buffer/bufmgr.c#L3659-L3677) can first require flushing its WAL. We did not trace individual flush calls to specific SQL statements.

For a further causal test, give WAL a dedicated device, keep Kafka and PG data on separate devices, alternate test order and compare time in earlier batches with actual WAL sync latency. Preserve the normal crash-recovery settings.
