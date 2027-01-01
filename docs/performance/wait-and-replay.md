# Sandbox handoff and projection timing

January 1, 2027. The reference build was [b4d357d1](https://github.com/cookerpapa/pi-managed-agents/tree/b4d357d151298a32c2841b5a864de0db8e48db28). The runtime change is local to sandbox preparation. The log format, Projector and database are unchanged.

## Sandbox handoff

On a local BoxLite 0.16.4 VM with one vCPU and 512 MiB, measure from requesting a workspace number until receiving one. Each Session then runs one real Bash `pwd`. The timer excludes command execution, model calls and Kafka. Both versions ran with the same cached image, local workspace storage, a pool of 18 PostgreSQL connections and a separate 256-slot synthetic capture running on the host.

| Scenario | Requests per build | Before p50 / p95, ms | After p50 / p95, ms | HTTP preparations | PG preparation calls |
|---|---:|---:|---:|---:|---:|
| Four Sessions sharing a cold workspace | 48 | 419 / 444 | 422 / 435 | 48 → 48 | 48 → 48 |
| Four Sessions requesting replacement immediately after release | 48 | 692 / 744 | 628 / 663 | 96 → 48 | 96 → 96 |
| Eight requests aligned to physical deletion | 120 | 434 / 474 | 435 / 474 | 154 → 120 | 154 → 151 |

In the second row, all four Sessions waited for the retiring allocation in each of twelve trials. The median from the first wake to starting the new VM fell from 78 to 13 ms. The service can now recheck admission once in the same request, without the client's randomized backoff. In the third row, other requests often started the new VM already. Removing a round trip had little effect on latency. The number of SQL calls can vary under contention.

No measured wait for an allocation change reached one second. A hint arriving before listener registration can still be missed. A timeout or a second busy result returns control to the client. See [allocation wakes](../adr/0039-allocation-wakes.md).

## Grouped writes and the 10,000-Session replay

The [previous single-replica run](tool-trace-and-soak.md#single-replica-replay-with-one-and-three-brokers) used a different capture and predates grouped checkpoints. A Kafka record can now carry several Pi commits. A control record advances the partition without adding a Pi commit. Compare the units before comparing rates.

One 256-slot Worker recorded a 910-second [mixed workload](../../test/mixed-load/README.md) with simulated model and tool endpoints, using `--history growing --late-replies --seed baseline --pace 1 --ramp 6 --warmup 12`. Other isolated checks shared the host during recording. The capture matched 77,111 proposed calls to results. We retained 918,990 records from 256 root timelines with their initial PG state, original send times and group boundaries. We spread start offsets over two seconds. Each of 40 processes shared one idempotent producer across 250 serial timelines. Only the capture ran Pi. The timed replay measured the write path, excluding live agent scheduling, model requests and tool execution.

The replay used a fresh cluster on Debian 13, Ryzen 9 7945HX, 32 GiB RAM, Node 24 and Pi Durable 1.10.0. Producers used logical CPUs 16–31, two Projectors used 12–13 and 14–15, and PostgreSQL 17 plus three Kafka 4.1.1 brokers shared 0–11. Kafka and PG used separate NVMe drives. PG used fsync, autovacuum, 128 MiB shared buffers, a 12 GiB WAL target and a five-minute checkpoint timeout. The 12 partitions used one test replica per partition, minimum ISR 1 and all acknowledgements. This topology has no replica redundancy. The deployed three-replica settings did not change.

| During 900 seconds | Result |
|---|---:|
| Scheduled records/s | 39,020.6 |
| Acknowledged records/s | 39,020.5 |
| Records/s returned by PG | 39,132.0 |
| Pi commits/s in those transactions | 40,162.3 |
| Scheduled to send p95 / p99 | 2.76 / 9.98 ms |
| Send to Kafka ACK p95 / p99 | 4.02 / 7.91 ms |
| Send to PG return p95 / p99 | 1087.5 / 3446.1 ms |
| WAL generated | 47.8 MB/s |
| Mean CPU cores, producers / brokers / Projectors / PG | 7.21 / 6.47 / 1.99 / 3.70 |

Rates count events as they happen. PG completions include the catch-up from warmup, which explains the higher return rate. Percentiles follow records due in the window, including late completions. A PG return can precede WAL flush. At the cutoff, 1,307 scheduled records were still awaiting projection. The final PG return for this cohort was 76.2 ms after the cutoff. This excludes work intentionally staggered past the cutoff. Lag peaked at 183,384 records in the one-second samples. The last sample after draining had 0 outstanding records.

Across 900 samples there were 5 with SQL lock waits and 144 matching the original case-sensitive `WAL%` filter for the test database. That filter included `LWLock/WALWrite` and missed `IO/WalWrite`, `IO/WalSync` and background processes with no database name. The [follow-up](wal-placement.md) separates those events. Sampling can miss short waits. The Projectors logged 0 lock retries and 0 errors. Across the entire replay including warmup and drain, we matched all 35,897,320 physical positions one-to-one against producer traces. We reconciled 36,839,619 Pi commits with the per-Session changes in `next_seq`, excluding the initial seed. All 10,000 matched. PostgreSQL gained 5,670,274 Entries, including 2,968,524 tool results.

### Averages hide the stalls

The PG return time had a median of 47 ms. Its per-minute p95 reached 4.10 seconds in minute six and fell to 87 ms in the last minute. The queue peaked 331 seconds into the window and next fell below 3,000 records about 25 seconds later.

An exploratory split by one-second lag growth gives a clue to the long tail. The device columns average the mean write time within each interval. Device counters include other host writes.

| Growth in sampled lag | Samples | PG device ms | Kafka device ms | Samples matching `WAL%` | Samples with SQL lock waits |
|---|---:|---:|---:|---:|---:|
| Above 10,000 records | 38 | 29.26 | 2.13 | 26 | 0 |
| Other intervals | 862 | 2.60 | 2.14 | 118 | 5 |

Six checkpoints started in the window. PG disk delays and WAL waits coincided with several large jumps. The measurements cannot separate checkpoint activity, competing writes and device behavior. Repeat with a dedicated PG disk and an identical capture before tuning WAL.

## When would an earlier flush help?

The Projector starts a batch at 128 records, 8 MiB or 50 ms. It then takes up to 128 logical parts without splitting any Kafka record. In an isolated build we recorded the queue length and time when a free partition elects to wait. At normal decode time we checked whether the earlier prefix already filled the logical limit or the next complete group would not fit. We counted only the delay up to the existing deadline and only the records in the affected batch. These estimates cannot predict how a different policy would change the following batches.

A separate 2,048-slot mixed trial with three replicas had no such opportunity in 11,527 batches. The replay showed 13,119 in 329,853 batches during complete measurement seconds (3.98%). Among those batches, window wait p95 was 14.82 ms. Weighted over all records, the measured exposure was 0.411 ms per record. For the 10% of seconds with the largest sampled backlog, the opportunity rate was 0.61%, compared with 4.34% in the other seconds.

Keep the current batch policy. The observed delay is too small to explain the long tail, and early decoding would put work on the input path of every partition.
