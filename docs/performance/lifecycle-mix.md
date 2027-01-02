# Device delivery, scheduled mail and recovery under load

3 January 2027 · One Debian 13 host · Runtime c8be1cbb

## Thirty minutes of continuations

The [lifecycle mix](../../test/mixed-load/README.md#lifecycle-mix) started 512 roots on four Worker processes with 160 slots each and two Projectors. Pi Durable handled real commits, compaction, leases, scheduled mail and tool state. The API, scheduler, execution service, SDK and gateway ran over loopback. The model streamed synthetic responses. The simulated Guest and sensors used timers and generated outputs. This run started no physical device, external model request or per-Session VM.

PostgreSQL 17.12 and the three Kafka 4.1.1 brokers used separate physical NVMe drives. All brokers shared the Kafka drive. PG had 4 GiB shared buffers, 32 MiB WAL buffers, 12 GiB max WAL and a five-minute checkpoint timeout with fsync and autovacuum enabled. The topic used 12 partitions, three replicas, minimum ISR two and all-ISR acknowledgements. The experiment shared the host with development services. Small isolated checks, a cached image build and a scoped API release overlapped part of the first interval.

There were 153 change, 103 inspect, 77 build, 51 chat, 51 personal device, 51 team and 26 reminder roots. Each team created two independent Sessions. Team parents finished and reminder Sessions waited for timers. The **mean running Turn count was 432.6**. New work for ordinary parents depended on settlement. This closed workload cannot establish a ceiling for independent arrivals.

| Five-minute interval | Kafka records/s | ACK p95 | Tool start p95 | Tool start p99 | PG visible p95 | Renewal p95 | Peak sampled lag | Mean MiB/Worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 0–5 | 1,765 | 2.00 | 15.40 | 24.24 | 62.36 | 7.73 | 140 | 929 |
| 5–10 | 1,761 | 2.16 | 15.29 | 27.27 | 62.00 | 7.10 | 121 | 1,092 |
| 10–15 | 1,756 | 2.68 | 16.85 | 33.32 | 62.01 | 7.25 | 131 | 1,155 |
| 15–20 | 1,755 | 2.79 | 17.24 | 32.97 | 62.00 | 7.66 | 131 | 1,187 |
| 20–25 | 1,761 | 2.57 | 16.62 | 33.04 | 61.99 | 6.99 | 139 | 1,272 |
| 25–30 | 1,755 | 3.11 | 18.41 | 42.82 | 62.01 | 8.01 | 136 | 1,345 |

Latencies are milliseconds. Tool start runs from the simulator completing its model response to the Guest or sensor starting work. PG visibility runs from publication start to the Projector receiving the transaction response. It excludes WAL flush for asynchronous commits. Lag samples compare PG and broker cursors read separately about once per second.

- The measured window contained 3,166,184 Kafka records (1,759/s, 2.744 MB/s), 1,795 logical commits/s, 3,126 compactions and 254,768 execution starts. Six timed checkpoints began. No sampled lease was overdue. WAL averaged 1.99 MiB/s. All Workers together averaged 1.75 CPU cores and 4,654 MiB RSS. Peak measured CPU temperature was 61.5 °C.
- Including ramp, warmup and accelerated drain, 614 Sessions settled across 20,288 Turns. All 3,234,851 published positions reached projection and all 3,300,226 logical commits matched per-Session sequence growth. Drain took 17.1 seconds, with zero remaining lag. The driver releases synthetic waits during drain.
- All 261,978 proposed calls matched a result. Of those, 2,182 were platform or selection operations and 259,796 reached a Guest or sensor once per simulated key. Runtime errors were zero. Of 305 error results, 299 matched injections that outlived the 180 s Bash result deadline. Six coincided with Stop. There were 14 accepted Stops.
- The 26 reminder Sessions received three synchronized waves. All 78 letters were handed off with 78 subsequent claims. Due-to-claim p95 was 406 ms. This samples three scheduler phases.

## Delivery near 500 ms

The direct decision is taken at the gateway. A requested delay does not predict the decision at the boundary. The last column measures time from SDK handler completion to the Kafka acknowledgement of the native result. It includes handoff and Pi processing.

| Requested ms | Inline | Deferred | Result ACK p95 ms |
|---|---:|---:|---:|
| 450 | 1,922 | 0 | 5.59 |
| 490 | 1,921 | 0 | 5.86 |
| 499 | 1,578 | 339 | 11.67 |
| 500 | 281 | 1,634 | 18.57 |
| 501 | 0 | 1,918 | 17.89 |
| 510 | 0 | 1,914 | 18.68 |
| 550 | 0 | 1,913 | 17.79 |
| 3,000 | 0 | 1,911 | 18.15 |
| 15,000 | 0 | 1,915 | 18.36 |

The rows count complete calls during measurement. The Workers had ample slots, so most sleeping Tasks stayed resident. Pi reported 72,481 tool sleep updates but no measured work_parked publication. The SDK actions were small. Physical link loss, large results and remote round-trip times remain separate tests.

## Tail latency

The final five minutes had a higher tool start p99 despite steady throughput and PG visibility. Of 874 publications taking over 100 ms in the measured window, 869 could be joined to an in-window Worker sampling interval. In 691 of those, the same Worker recorded more than 50 ms of garbage collection in the interval. That association does not establish causality. A JS delivery callback measures time spent waiting for the event loop as well as Kafka.

A separate spike near second 1,477 affected all four Workers. All 55 slow publications in that burst went to partitions 1, 5, 7 and 10, led by broker 1. The longest wait was 690 ms. None of the four corresponding Worker samples reported over 16 ms of GC. Broker disk and replication latency were not captured separately. A follow-up should capture per-broker waits and individual Worker GC pauses against the same clock before changing the runtime.

## Shared write path with replay

A separate two-minute experiment kept the same 512 real roots and added 9,488 replay identities to **the same topic, two Projectors and PG database**. We switched to three brokers with one replica per partition and minimum ISR one. PG and Kafka used logical CPUs 0–11, the two Projectors split 12–15, and the clients and runtime shared 16–31. Replication and CPU placement differ from the half-hour trial. The latency difference cannot be attributed to replay alone.

The replay cloned 243 synthetic histories, excluding team actions. Each of 38 publishers used the normal writer for up to 250 replay identities. We scaled the recorded timings to 3.43 physical records/s per initial identity, based on the middle of the long run. There were 9,333 publishing replay identities and 506 emitting live Sessions, including children, in the measurement window. The replay side did not run models, leases, tools or real-time viewers. The two-minute sample cannot certify 10,000 simultaneous Harnesses or sustained replicated throughput.

| Seconds | ACK/s | Projected/s | Peak sampled lag | Last sampled lag |
|---|---:|---:|---:|---:|
| 0–30 | 34,077 | 34,754 | 12,334 | 1,594 |
| 30–60 | 34,531 | 34,535 | 2,088 | 1,729 |
| 60–90 | 35,063 | 35,068 | 2,595 | 1,479 |
| 90–120 | 33,595 | 33,587 | 2,103 | 1,024 |

The combined stream averaged **34,317 physical ACKs/s** and **55.0 MB/s**. Projectors consumed 34,486 physical records/s containing 35,416 logical commits/s. Early projections included records from warmup. PG generated 32.3 MiB WAL/s. The replay sender's p95 issue delay was 0.66 ms, measured against planned time.

The live side averaged 1,773 records/s. P95 was 4.63 ms for publication, 30.66 ms for execution start, 71.05 ms for PG visibility and 25.78 ms for renewal. All 78 scheduled letters reached the mailbox and had new claims. The 12 cursors matched the broker ends after drain. All 4,881,608 topic positions including warmup and drain were accounted for. The 4,724,218 logical replay commits matched PG sequence advances with zero stale epochs and zero unapplied initial letters. Entry and result deltas matched the replay fixture. The live side separately matched all 22,360 tool proposals and results.

## Isolated failure trials

Each [fault](../../test/mixed-load/FAULTS.md) ran alone in its own disposable cluster, with three replicas, two Projectors and 160 roots. Use the lifecycle command with `--sessions 160 --slots 52 --workers 4 --seed jan3 --history growing --late-replies --ramp 4 --warmup 8 --seconds 48 --fault-at 14`. Set `--fault` to the mode and allow 76 seconds for the Worker case. The separate analyzer checks contiguous observed offsets, same-Turn reclaims, fault scope, terminal state and unique simulated execution keys. A killed process can lose the tail of its own event log. These trials do not offer the full per-commit audit of an uninterrupted run.

| Injection | Other starts before / during / after, p95 ms | Other starts during | Affected executions already in flight | All executions |
|---|---:|---:|---:|---:|
| worker | 11.98 / 12.15 / 11.84 | 1,007 | 15 | 4,033 |
| partition | 12.90 / 11.57 / 11.95 | 211 | 5 | 3,197 |
| projector | 11.89 / 10.90 / 11.28 | 182 | 17 | 3,189 |
| partition-rebalance | 12.45 / 11.66 / 11.97 | 221 | 6 | 3,179 |

The other group excludes Sessions held by the killed Worker, partitions owned by the departing Projector, or only the locked partition in either lock trial. Its composition varies by run. All four trials ended with zero lag and no observed replay of a simulated key. External side effects may still be uncertain.

- The replacement Worker started in 616 ms. All 47 verified lost leases led to claims on the original Turn in epoch 2. Kill-to-claim p50 was 26.67 s and p95 was 28.69 s. Subtracting each lease's remaining lifetime as measured just after process exit gave an approximate 1.05 s p95. Start latencies exclude periods when a Session cannot run.
- During a graceful Projector replacement the six transferred partitions all committed under new owners within 558 ms, including time waiting for new traffic.
- Locking cursor 8 for five seconds produced a peak sampled gap of 356. Other partitions committed 2,799 records in the interval. The first commit on partition 8 came 3.62 ms after release.
- Locking cursor 2 for five seconds while replacing its owner produced a peak gap of 373. Other partitions committed 2,731 records. A new owner committed on partition 2 within 34.50 ms after release.

These small gaps establish progress during a lock. They do not exercise the consumer's global queue limit.

## What slot pressure hides

Run the same 160 roots for 48 s without fault flags. Change only the per-Worker slot count from 52 to 26. Four Workers serve a four-second ramp followed by eight seconds of warmup. Initial timings cover every root. Start metrics include only calls that reached an execution endpoint during measurement.

| Total slots | HTTP submit p95 | First claim p95 | First model request p95 | Tool start p95 | Starts/s | Mean queued Turns | Parks in window |
|---|---:|---:|---:|---:|---:|---:|---:|
| 208 | 11.35 ms | 47.20 ms | 130.76 ms | 11.65 ms | 50.15 | 0 | 0 |
| 104 | 10.06 ms | 23.44 s | 23.46 s | 12.78 ms | 40.96 | 32.60 | 343 |

With 104 slots, 30 initial roots had no first claim when measurement started. The last waited until 18.7 seconds into measurement. By that point there had been 432 claims for 224 distinct Turns. A claim on the same Turn can resume suspended work without repeating a tool. In the measurement window, 126 parks were followed by a claim on the same Turn in under 500 ms. All 160 roots eventually started, both trials drained, and the tool audits passed.

Capacity limits and the ordering of resumed versus new work both deserve attention. This comparison changes capacity alone. It cannot show how much delay a different scheduling policy would save. Compare fixed and expanding capacity under the same arrivals and track oldest unclaimed mail, first claim and runnable resumptions separately.

## Exercising the queue limit

In an initial high-rate run the driver received HTTP 409 during warmup, before fault injection. It had sampled an idle source and attempted a Fork just as an independent steer led to another Turn. The platform requires an idle source. This failed run contributes no timing data. The repeat used the original settings and checks. The final driver assigns independent timed mail and idle Fork probes to disjoint Sessions. It still fails on a conflict. This last adjustment can change Fork counts on reruns.

A 50 s repeat of the single-replica shared workload averaged 34,371 ACKs/s. The benchmark copy logged pause, seek and resume calls. We held partition 9's PG cursor from second 15 to 20. Twelve other pause cycles occurred during warmup. One occurred in the measured window.

After 1.081 s the assigned consumer reached 4,096 queued records. It paused partition 9 and dropped 3,638 uncommitted records from its local buffer, starting at offset 109,782. During the remaining 3.92 s of the lock its five sibling partitions projected 59,522 records. The other Projector processed 74,139. Across the five siblings, the longest interval with no batch completion anywhere in the group was 45.5 ms.

| Real workload during lock | ACK p95 ms | Publication to PG p95 ms | Tool start p95 ms |
|---|---:|---:|---:|
| Blocked partition | 3.99 | 4,891.80 | 24.17 |
| Five siblings on the same Projector | 3.92 | 66.51 | 23.11 |
| Six on the other Projector | 4.14 | 68.06 | 28.20 |

At unlock, 16,638 acknowledged positions on the blocked partition were awaiting projection. The in-flight batch completed after 21.6 ms. The consumer sought to offset 109,782 and resumed. All positions outstanding at unlock were projected within 1.945 s. The final audit matched 2,481,738 physical positions with no remaining lag, including warmup and drain. These results apply to this induced lock and traffic distribution.

**Catch-up still delayed unrelated Sessions.** In the five seconds after unlock, publication-to-PG p95 for the five siblings rose to 1,276 ms. Their aggregate sampled lag reached 18,161 before returning to 489 about 3.49 seconds after release. The other Projector stayed near 70 ms p95. Compare the same groups and time windows before changing how the consumer shares read capacity. A fast return to zero backlog alone would miss this cost.

| Real workload in first 5 s after unlock | ACK p95 ms | Publication to PG p95 ms | Tool start p95 ms |
|---|---:|---:|---:|
| Previously blocked | 4.12 | 1,708.16 | 18.13 |
| Five siblings | 4.11 | 1,275.99 | 30.49 |
| Other Projector | 4.11 | 69.55 | 26.61 |

The extra pause counters and replay sender ran in a disposable benchmark copy. They are not part of the production services. A final 64-root smoke test with the disjoint mail and Fork cohorts passed all 2,001 tool checks.
