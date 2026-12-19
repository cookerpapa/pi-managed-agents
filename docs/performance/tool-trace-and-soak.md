# Tool accounting and sustained write-path checks

Runtime [11e2c3f](https://github.com/cookerpapa/pi-managed-agents/tree/11e2c3f62ced0f3673159204141baf7ffe4a0741) includes [post-commit hints and local partition retry](notification-locks.md). All runs used a single Debian 13 host with 16 physical cores, 32 threads, 32 GiB of RAM, Node 24.18, Pi Durable 1.10.0, PostgreSQL 17.12 and Kafka 4.1.1. Workload changes were confined to the test processes.

## Stop boundaries

The [original eight-Worker run](sustained-mixed-load.md#worker-scaling-on-one-host) recorded 56,638 proposals and 56,637 terminal tool results. Reading the original trace again reproduced the count failure and all three Stop timelines. That archive lacks per-Task and per-call identities, so it remains unverified.

The [identity checks](../../test/mixed-load/README.md#tool-acceptance) follow the synthetic proposal through the assistant Entry, pending Task, terminal Task and result Entry. The simulated Guest records the operation's unique fixture key. The counts include warmup and accelerated drain. The two eight-Worker measurements each used 2,048 parents, 256 fixed slots per process, two Projectors, a 12-second ramp, 15-second warmup and 60-second measurement. The simulated model and Guest share the host with the application.

| Trial | Proposed | Task created | Formal results | Platform tasks | Guest starts | Outcome |
|---|---:|---:|---:|---:|---:|---|
| Controlled Stop | 51 | 38 | 38 | 0 | 29 | Passed |
| Eight Workers, first retest | 56,463 | 56,463 | 56,463 | 408 | 56,054 | Failed, one unexplained dispatch |
| Eight Workers, dispatch instrumentation | 56,601 | 56,601 | 56,601 | 408 | 56,193 | Passed |
| 30-minute continuations | 152,184 | 152,184 | 152,184 | 52 | 152,132 | Passed |

In the controlled experiment, the synthetic driver sent real Stop requests to eight of ten inspection Sessions. Four received Stop while the simulated model held completion of a response with proposed calls for 800 ms. For another four, the benchmark held return of the confirmed pending-Task write to Pi for 800 ms. Thirteen proposals never became Tasks. Nine Tasks ended with errors before reaching the Guest. The remaining 29 had a single Guest start each. No timing data from this experiment contributes to the throughput comparisons.

The first eight-Worker retest caught an edit for which Stop was requested about 19 ms after the model finished. Pi created Task 77 for assistant Entry 76. It returned error Entry 78 with a completed Task and the run was interrupted. There was no Guest record. Completion of a tool function permits an error result, including a refusal before execution. The initial trace had no independent evidence of that decision. The report still fails it.

The final instrumented run added a dispatch observer in the benchmark. It saw no pre-Guest cancellations, so it cannot retroactively identify the missing decision. Automated tests exercise both refusal paths with SessionJobs. The two runs saw 8,063 and 8,067 publications/s respectively, with Guest start p95 of 231 and 225 ms. These short samples cannot establish a performance difference.

## 30-minute continuations

Use the [sustained command](../../test/mixed-load/README.md#sustained-continuations). Both runs used one Worker with 256 slots, identical seeded profiles and history order, late-reply injection, three Kafka replicas, two Projectors and the same device for PG and Kafka. The rerun tracked locks and WAL timing from startup. The write path depends on the actual disk conditions. The rates below exclude warmup and accelerated drain.

| Measurement | Prior run at 5426d55 | Retest |
|---|---:|---:|
| Publications/s | 1,028.9 | 1,031.3 |
| Pi commit p95 | 4.71 ms | 4.58 ms |
| Simulated Guest start p95 | 32.96 ms | 32.34 ms |
| Publication to PG return p95 | 62.65 ms | 62.49 ms |
| Publication to PG return p99.9 | 6,118.85 ms | 68.29 ms |
| Maximum publication to PG return | 11,180.42 ms | 385.26 ms |
| Sampled peak Kafka lag | 4,099 | 110 |
| PG lock timeout errors | 25 | 0 |
| Projector runtime error reports | 6 | 0 |
| Mean Worker CPU, logical cores | 0.839 | 0.843 |
| Peak Worker RSS | 2,992 MiB | 2,998 MiB |

The retest crossed six checkpoint starts and five completions. It recorded 2,088 compaction Entries. Across the whole run 282 Sessions completed 14,550 Turns. All 1,887,054 published positions matched, with no duplicate Guest keys, refused commits, local projection lock retries, unexpected handoffs or outstanding work after drain. Of 143 tool error results, 142 coincided with deliberately delayed Bash responses at the timeout boundary and one coincided with Stop. Timing alone cannot establish causality.

The original 15-second disturbance did not recur. The isolated [notification lock experiment](notification-locks.md) demonstrates the change in failure behavior under a controlled delay. One retest cannot establish an improvement of the same magnitude in production.

## Fifteen minutes of scheduled writes for 10,000 Sessions

**The host did not sustain the requested rate.** The first five minutes were close to the target. A backlog of almost three million records remained at the last sample inside the 900-second measurement. A further 3.8 million scheduled records had yet to be confirmed by Kafka. All writes eventually reached PG.

The isolated replay retained the initial native tables and the first 902 seconds after warmup from the 256 parents in the continuation run. It copied histories, changed the destination Session and first mail identity, and replayed 958,154 source records across 10,000 new Sessions. A stagger of up to two seconds separated copies. The steady interval covered seconds 2 through 902. Each of 40 sender processes owned a separate idempotent Kafka producer and serialized its own 250 timelines per Session, awaiting the preceding ACK. The two ordinary Projectors consumed 12 partitions. The brokers had replication factor three and minimum ISR two. The sender measured schedule slippage before issuing each write.

The test pinned senders to logical CPUs 16–31. Projectors used 12–13 and 14–15, on separate physical cores. PG and the brokers shared 0–11. The 32 GiB test machine hosted other processes. The two NVMe devices held the temporary PG data and Kafka data separately. PG used 128 MiB of shared buffers, 12 GiB max WAL, five-minute checkpoint timeout, fsync and autovacuum. Six checkpoints began during measurement.

Count each write by its scheduled time, observed delivery callback or PG transaction return for the respective rate. The lag column is a separate sampling of the broker and PG partition positions near the end of each interval.

| Minutes | Due/s | Kafka ACK/s | PG projected/s | Last sampled lag |
|---|---:|---:|---:|---:|
| 0–5 | 40,500 | 40,493 | 40,478 | 4,198 |
| 5–10 | 40,230 | 38,251 | 33,896 | 1,304,940 |
| 10–15 | 40,290 | 29,608 | 24,005 | 2,973,531 |
| Full 15 minutes | 40,340 | 36,117 | 32,793 | 2,973,531 |

The steady window scheduled 36,305,834 writes, about 65.7 MB/s. Kafka confirmed 32,505,432 and PG projected 29,513,541 during those 900 seconds. Latencies below include late completions for the whole scheduled cohort. Percentiles are calculated separately and do not add.

| Interval | p50 | p95 |
|---|---:|---:|
| Scheduled to actual publication | 324 ms | 143.83 s |
| Publication to producer callback | 42 ms | 626 ms |
| Publication to PG return | 42.78 s | 138.59 s |
| Scheduled to PG return | 47.79 s | 238.62 s |

Two host-level effects coincided with the slow periods.

- Between approximately seconds 310 and 391, the brokers received about 39,748 records/s while projection averaged 12,076/s. A spot check during this interval showed all logical CPUs near 1 GHz. Continuous frequency logging began around second 387. It recorded recovery to 3.56 GHz around second 391 and further periods below 2 GHz around seconds 641–739 and 858–930. In the recovery interval around seconds 391–517, PG projected about 45,699/s with 40,903/s arriving.
- Average device write time computed from the Kafka NVMe's cumulative counters rose from roughly 2 ms in the first five minutes to 183 ms in the last five. On the PG device it was roughly 2 ms in both periods. These counters include other host activity. Neither the reason for the clock changes nor the source of all device latency was established. There were no projection lock retries or Projector errors.

The final Kafka confirmation arrived 177.36 seconds after the window closed. It took a further 47.60 seconds to catch up. Lag peaked at 3,423,443 after the window. Including ramp and warmup, all 37,426,522 Kafka positions were matched individually to 311,661 projected batches. The final sequence, fence, partition and initial mail checks passed for all 10,000 Sessions. Recorded counts matched 5,755,504 new Entries, including 3,014,244 tool results.

This is a write-path test. Child timelines, ongoing lease renewal, later user mail admission, model inference, platform command execution and Guest work were outside the replay. The numbers characterize this shared host. They cannot set independent service limits or establish a safe production concurrency target.

## Single-host retest on 2026-12-19

The [retest revision](https://github.com/cookerpapa/pi-managed-agents/tree/a02e8ee9e51aa02645734cf3ddf18b8bba6ab6d1) kept the same Kafka writer, Projector and bulk projection SQL. We repeated the preceding two-drive experiment after cooling maintenance on the same computer. The observed CPU frequency limit also changed from 3.6 to 4.2 GHz. This comparison cannot isolate the effect of the maintenance.

### Source workload

Recreate the [sustained workload](../../test/mixed-load/README.md#sustained-continuations) with 910 seconds of measurement, the same seed, one 256-slot Worker and two Projectors. The original Kafka bodies were discarded, so this used a fresh trace. Across matching 900-second intervals the original and fresh runs produced 1,033 and 1,036 records/s respectively. Worker publication p95 was 4.22 and 2.90 ms, mean CPU temperature 61.4 and 50.9°C. The new run, including warmup and drain, settled 7,684 Turns in 282 Sessions. All 78,491 proposed tools matched their results.

### Replay

We captured 960,939 records from the parent timelines through second 902. We replayed them with the same process counts, CPU assignments, partitioning, source selection and staggering described above. The 15-minute target was 36,409,388 records at 65.93 MB/s. This represents 10,000 concurrent write timelines. The test did not run 10,000 Harnesses.

| Minutes | Due/s | Kafka ACK/s | PG returns/s | Due but not yet published at cutoff | Kafka device write wait |
|---|---:|---:|---:|---:|---:|
| 0–5 | 40,605 | 40,603 | 40,603 | 1,343 | 2.27 ms |
| 5–10 | 40,349 | 38,424 | 38,382 | 570,864 | 19.94 ms |
| 10–15 | 40,411 | 29,980 | 29,977 | 3,700,636 | 303.96 ms |
| Full 15 minutes | 40,455 | 36,336 | 36,321 | 3,700,636 | 84.36 ms |

The host kept pace for about nine minutes. At minute nine just 2,175 scheduled records had yet to start publication. By minute 15, 3,724,241 scheduled records still awaited projection. Of those, 3,700,636 had not been sent, 8,206 were awaiting ACK and 15,399 were acknowledged but awaiting the PG return. These are per-record timestamps for the scheduled cohort. The last partition sample inside the interval showed zero lag and missed this queue. Peak sampled lag was 444,844. The last ACK came 163.79 s after the window, with the last PG return another 46.52 ms later.

| p95 for the scheduled cohort | Previous | Retest |
|---|---:|---:|
| Schedule to publication start | 143.83 s | 134.48 s |
| Publication to ACK callback | 626 ms | 601 ms |
| Publication to PG return | 138.59 s | 5.64 s |
| Schedule to PG return | 238.62 s | 134.91 s |

The maximum CPU sensor reading dropped from 79.6 to 68.5°C. In the common frequency sampling period (replay seconds 387–902), 137 of 471 previous samples averaged below 2 GHz across 32 logical CPUs. None of 500 retest samples did. During seconds 310–391, projection rose from 12,076 to 40,229 records/s. The later throughput loss coincided with rising write wait on the Kafka device after about 126 GB of device writes, measured across the whole device from warmup. In the final five minutes PG device write wait averaged 1.55 ms. The measurements do not establish why the Kafka device slowed down.

All 37,535,256 positions including warmup and drain matched 332,643 projection batches, 5,771,859 new Entries and 3,023,494 tool results. All 10,000 final sequence, epoch and first-mail checks passed. No Projector errors or lock retries were reported. [Multi-host validation](https://github.com/cookerpapa/pi-managed-agents/issues/55) remains open.

### Sustained writes on the Kafka drive

A separate test on December 19 reproduced a drop in sustained write speed without the replay pipeline. The three Kafka replicas of a synthetic stream at 40,000 records/s needed about **209 MB/s** of log space on one NVMe. A single file on that device averaged **152 MB/s** over the slower part of a long write. This makes storage a plausible contributor to the replay slowdown. We could not isolate its contribution to producer latency.

**File test.** On the same SL7000 40Pro 2 TB system drive, fio 3.39 wrote a fresh 128 GiB ext4 file in 675.36 seconds. One job used direct sequential writes, libaio, 128 KiB blocks, queue depth 8, refilled buffers, POSIX preallocation and a final fsync. The rate limit was 224 MiB/s (234.88 MB/s). The test brokers were idle. There was no PG replay or projection workload.

| Elapsed seconds | Mean file write rate | Mean fio latency |
|---|---:|---:|
| 0–419 | 234.94 MB/s | 0.17 ms |
| 419–675 | 152.25 MB/s | 6.86 ms |
| Last 180 whole seconds | 158.59 MB/s | 6.60 ms |

We split the one-second samples at the first ten consecutive seconds under 210 MB/s. At that point the file contained about 98.4 GB. The [whole device](https://www.kernel.org/doc/html/latest/admin-guide/iostats.html) had received 113.8 GB of writes since monitoring started, including the preceding Kafka and short file tests. The SSD sensor stayed between 44.85 and 46.85°C during the long write. Media error and temperature warning counters did not increase. These measurements cannot identify a fixed cache size or a firmware mechanism.

**Kafka comparison.** On [the same writer revision](https://github.com/cookerpapa/pi-managed-agents/tree/5534a6512b3af02a11349fceaa8948056424c4f6), 40 Node processes each shared one idempotent producer across 250 serial timelines. Each timeline scheduled a padded record of about 1,635 bytes every 250 ms with staggered starts. Three local Kafka 4.1.1 brokers shared the drive, with 12 partitions, replication factor 3, minimum ISR 2, all acknowledgements, zero linger and no compression. Both runs used fresh topics without Projectors. We checked every returned position against partition ends and compared replica log lengths.

| Run | Duration | Confirmed positions | Three copies of log segments | Publish to callback p95, full run | p95 for records due at 10–50 s |
|---|---:|---:|---:|---:|---:|
| Before long write | 50 s | 2,000,000 | 10.42 GB | 26.92 ms | 4.26 ms |
| After long write and pause | 100 s | 4,000,000 | 20.88 GB | 5.32 ms | 4.95 ms |

A script error between completed stages left an 18-second pause after the long write. A 4 GiB test then reached its 805 MB/s cap, just as it had before the long write. Kafka started 3.6 seconds later. Both Kafka runs kept pace. Neither sampled publication while fio was in the slower regime. A follow-up aiming for a 200 ms gap stopped during preconditioning after 7.64 GB of a planned 36 GiB. The host I/O pressure guard tripped before those producers sent any records.

For [the distributed test](https://github.com/cookerpapa/pi-managed-agents/issues/55), place the brokers on separate devices. The observed log growth implies roughly 69.5 MB/s per broker with one copy per drive. Measure actual device writes and replication latency through sustained load and recovery before using that estimate for sizing.

### Single-replica replay with one and three brokers

On December 19, 2026, three brokers on a single NVMe kept up with **40,464 scheduled records/s for 15 minutes** when the test topic had one replica. One broker reached similar throughput in a repeat, with about five times the producer acknowledgement latency at p95. The three-broker result is useful as a local projection baseline. These single-replica topics cannot survive the loss of their only copy.

We used [revision 28dc1bd9](https://github.com/cookerpapa/pi-managed-agents/tree/28dc1bd9d0a4c9d3e71153ffb4aa7845f492e33d) with the CPU placement and PG settings above. A fresh 910-second capture from 256 Pi slots with simulated models and tools matched all 78,520 proposals to results. The write replay reused the same 961,085 parent records, initial PG image, 10,000 destination Session IDs, first mail IDs, per-partition counts and scheduled times in each trial. This exercised 40 independent producers, 12 partitions and two Projectors. The test clusters used one replica, minimum ISR 1, idempotent production and all acknowledgements. The maintained [runtime configuration](../runtime.md) still requires three replicas.

Each 900-second window scheduled 36,417,278 records at 65.95 MB/s. Rates count events during that window. Latencies and remaining work cover the records due in that window, including late returns. The final column measures time after the cutoff until the last of those records was projected. It excludes records deliberately staggered past the cutoff.

| Brokers, in test order | Kafka ACK/s | PG returns/s | Send delay p95 | ACK p95 | Publish to PG p95 | Pending at cutoff | Time to catch up |
|---|---:|---:|---:|---:|---:|---:|---:|
| Three | 40,464 | 40,464 | 2.31 ms | 2.92 ms | 109 ms | 1,602 | 55 ms |
| One | 40,462 | 40,225 | 54.31 ms | 16.34 ms | 2,103 ms | 215,970 | 7.53 s |
| One, repeat | 40,463 | 40,463 | 41.54 ms | 14.64 ms | 1,954 ms | 1,976 | 140 ms |

The first one-broker trial hit a late stall. In the last minute mean Kafka device write wait reached 144.77 ms and sampled projection lag peaked at 360,723. At the cutoff 214,199 of the 215,970 pending records already had producer acknowledgements. We removed the stopped test clusters, waited 100 seconds and repeated with a fresh copy of the same seed. Lag peaked at 160,213 and subsided before the cutoff. Both one-broker trials had substantial projection delays despite similar average throughput.

| Brokers | Kafka CPU cores | Kafka drive MB/s | Mean Kafka drive write wait | Mean PG drive write wait | ACK p95 over first 14 minutes |
|---|---:|---:|---:|---:|---:|
| Three | 6.72 | 74.03 | 1.89 ms | 2.00 ms | 2.87 ms |
| One | 3.74 | 72.75 | 10.31 ms | 4.63 ms | 14.55 ms |
| One, repeat | 3.79 | 72.93 | 7.43 ms | 6.09 ms | 14.62 ms |

The ACK latency gap preceded the late stall. In the repeat, the three broker network threads together used about 2.45 CPU cores. The eight request handlers each used about 0.15 cores. Network thread count is a candidate for a controlled test. Broker count also changes connection fan-out and the number of network threads across the cluster. Device conditions varied across these sequential trials, so attributing the gap to any one factor would require another comparison.

All 37,540,995 positions per trial, including warmup and drain, matched projected batches. Each trial added 5,771,937 Entries including 3,023,416 tool results. Final sequence, epoch and first-mail checks passed for all 10,000 Sessions. No projection errors or lock retries occurred. The previous three-replica test used a separate capture. [Multi-host validation](https://github.com/cookerpapa/pi-managed-agents/issues/55) still needs independent broker drives, replication and actual active Workers.
