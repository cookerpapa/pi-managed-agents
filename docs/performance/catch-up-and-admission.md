# Projector catch-up and Worker admission

3 January 2027 · [Runtime and load driver](https://github.com/cookerpapa/pi-managed-agents/tree/69040d4d)

This follows the [lifecycle experiment](lifecycle-mix.md). All instrumentation, client settings and alternative queue policies ran in disposable copies. Production behavior is unchanged. Each row is one trial on Debian 13 with 32 logical CPUs, about 31 GiB RAM, separate PG and Kafka NVMe drives, PostgreSQL 17 and three Kafka 4.1.1 brokers. Pi ran in the Workers. Model responses and Guest and sensor actions were synthetic. The trials ran sequentially. Session IDs, partition assignments and exact timing vary.

## When a partition catches up

We used 512 live roots and 9,488 replay identities on one 12-partition, single-replica topic. The replay rate target was 3.43 records per identity per second. Two Projectors served six partitions each. As in the earlier replay, the live and replay writers shared the same PG projection. The 50 s window followed a 10 s ramp and 20 s warmup. We locked partition 9's PG cursor from second 15 to 20. Every comparison uses the same fault location. The five siblings are partitions 6, 7, 8, 10 and 11.

Timing probes recorded each consumed offset range immediately after enqueue and the first call to apply a batch. After drain we matched broker positions to the publisher callbacks and the PG completion of each batch. The final enqueue time counts for a discarded and reloaded position. Each stage is measured with the same host clock. A JS callback can run after delivery to the consumer. We kept negative callback-to-enqueue deltas. In the default five-second recovery sample there were 50 such observations among 68,957 sibling records.

The default Projector saw sibling publication-to-PG p95 of 68.6 ms during the lock. It rose to 1,054 ms during the five seconds after unlock. For the slowest 5% of sibling records by ACK-to-PG duration, the mean was 1,102 ms. The matched records spent 1,064 ms before JS enqueue, 19 ms waiting to enter projection and 18 ms in application and PG work. This identifies the delay before enqueue. It does not isolate the broker, network, native fetch queue and JavaScript polling within that stage.

During the first two seconds after unlock, the local consumer spent 67% of its time waiting at the shared queue limit. Partition 9 occupied an average of 3,573 of 4,096 positions. In the 250–500 ms interval it received 2,276 new records and the other five combined received 52. The [existing stall rule](../adr/0053-partition-isolation.md) checks the age of an individual in-flight batch. A stream of successful short batches can keep the queue full without triggering it.

### Recovery trials

Each row below measures the first five seconds after release. Latencies are milliseconds at p95 for all sibling records whose publication ACK callback fell inside the interval. The columns use distinct distributions, so percentiles do not add. The live column includes only real Worker publications. The separate column covers all six partitions on the other Projector. The final column measures time after unlock to commit every blocked position already acknowledged at unlock.

| Configuration | ACK to JS | JS to apply | Apply to commit | Publish to commit | Live | Separate | Catch-up |
|---|---:|---:|---:|---:|---:|---:|---:|
| Default | 1,017.56 | 50.58 | 24.73 | 1,053.63 | 989.38 | 69.79 | 1.79 s |
| Low prefetch | 225.93 | 51.13 | 21.38 | 256.45 | 253.70 | 71.81 | 1.78 s |
| Pause on rejoin | 18.19 | 44.57 | 22.22 | 72.26 | 71.61 | 70.04 | 2.15 s |
| Low prefetch and smaller fetch | 74.58 | 47.10 | 20.76 | 115.22 | 116.15 | 68.81 | 1.71 s |
| Low prefetch and pause | 16.00 | 42.08 | 21.37 | 70.62 | 70.92 | 71.77 | 1.91 s |

| Configuration | ACK/s | P9 ACK/s | Pending at unlock | Mean P9 depth | Full wait | New pauses | Positions verified |
|---|---:|---:|---:|---:|---:|---:|---:|
| Default | 34,373 | 2,644 | 14,860 | 3,573 | 67.0% | 0 | 2,481,981 |
| Low prefetch | 34,369 | 2,945 | 15,736 | 3,470 | 68.2% | 0 | 2,482,412 |
| Pause on rejoin | 34,372 | 2,805 | 15,664 | 485 | 0.0% | 18 | 2,482,075 |
| Low prefetch and smaller fetch | 34,371 | 2,833 | 15,117 | 3,350 | 61.2% | 0 | 2,482,647 |
| Low prefetch and pause | 34,370 | 2,550 | 13,740 | 490 | 0.0% | 16 | 2,482,117 |

Mean depth and percentage of time stalled at the shared limit use the first two seconds after unlock. New pauses count the five-second recovery window. Position checks include warmup and drain.

- Low prefetch sets `queued.min.messages=1024` and `fetch.queue.backoff.ms=5` on the pinned consumer. Both the native byte threshold of 32 MiB and the JS limits of 4,096 records and 64 MiB stay in place. The lower native threshold makes the length of the shared queue matter earlier. These two knobs changed together.
- The smaller fetch arm also sets `fetch.message.max.bytes=131072`. This reduces the starting request per partition from 1 MiB to 128 KiB. The same batch byte and record checks remain in force.
- The rejoin experiment temporarily pauses fetching for a previously isolated partition after the JS queue holds a quarter of the record or byte budget for that partition. It finishes the queued prefix, seeks at the confirmed PG cursor and resumes. This is a soft threshold checked between reads. A consumer read can add up to 256 records first. The combined arm also sets the two low-prefetch options.
- The last three trials collected native receive counters every 300 ms. The first two trials had only the JS range probes. Native counters include data that never reached JS. A second fetch of an uncommitted record is distinct from applying it twice.

Pause on rejoin saw 126,859 native receives on partition 9 while the PG partition cursor advanced by 30,078 over a 5.426 s interval bracketing the first five seconds. The ratio is approximate because the native client can prefetch.

Low prefetch and smaller fetch saw 29,458 native receives on partition 9 while the PG partition cursor advanced by 29,517 over a 5.406 s interval bracketing the first five seconds. The ratio is approximate because the native client can prefetch.

Low prefetch and pause saw 41,576 native receives on partition 9 while the PG partition cursor advanced by 26,505 over a 5.405 s interval bracketing the first five seconds. The ratio is approximate because the native client can prefetch.

### Interpretation

Use the smaller-fetch configuration as the next replicated candidate. It brought sibling p95 close to a tenth of the default and needed no extra pause during recovery. It also had substantial full-queue time, so the fraction of time the queue is full alone is a poor proxy for sibling delay. The pause experiment reduced sibling latency further while invalidating prefetched records more often. Even with lower prefetch it took 16 extra pauses in five seconds. The offsets and accounting all reconciled, but the additional receives and recovery logic have a cost.

This is a one-host, single-fault comparison. The two low-prefetch changes were tested together. The supplied rate was about 34,370 records/s in every arm. This does not measure maximum throughput. Repeat the configuration comparison on a replicated topic with realistic network latency, unusually large tool results, several stalled partitions, membership changes and an ordinary no-fault control. Compare broker fetch volume and the tail for all partitions before adopting a runtime default.

## How fast new work gets a Worker

The [lifecycle mix](../../test/mixed-load/README.md#lifecycle-mix) used 160 roots, a four-second arrival ramp, eight more seconds of warmup and a 48 s measurement. This cluster used three replicas. The four initial Workers offered 26 or 52 slots each. The driver used the same seed, growing histories and late replies. We measured first claims for every root starting at its HTTP request, including the ramp. Tool starts per second cover the measured window only, so later starts produce fewer opportunities to execute tools.

A test-only PG trigger recorded Turn state transitions in an unlogged table. We joined the commit timestamps of each queued and running transition, pairing repeated claims by Turn. Queue wait excludes time spent asleep. The first HTTP request, PG eligibility, Worker claim and first model request are separate events. The instrumentation was present in every arm. Absolute times can differ from the uninstrumented runs.

| Capacity | First claim p95 | First model p95 | First roots queued ≥5 s | Starts/s | Tool start p95 | Worker RSS MiB |
|---|---:|---:|---:|---:|---:|---:|
| Fixed 104 | 23.10 s | 23.11 s | 36 | 40.65 | 12.3 ms | 1,342 |
| Local growth | 1.13 s | 1.19 s | 0 | 50.50 | 11.8 ms | 1,493 |
| Add four processes | 615.7 ms | 811.2 ms | 0 | 50.38 | 11.9 ms | 2,296 |
| Fixed 208 | 54.0 ms | 141.2 ms | 0 | 50.15 | 11.7 ms | 1,484 |

The 104-slot control took 23.10 s at p95 from HTTP send to first claim and 23.09 s from enqueue commit to claim commit. Its HTTP submit p95 alone was 12.6 ms. The last 40 roots in the ramp saw 24.10 s at p95. Of 160 roots, 36 spent at least five seconds in the queue. A low tool-start p95 can coexist with long waits before Pi begins.

- Local growth used the existing [Worker capacity policy](../../src/worker-capacity.ts). Near the limit, three consecutive cool samples allow 16 more slots within a hard ceiling. The first new slot was used after 3.645 s. Total targets reached 168 at 5.398 s and 208 at 8.811 s. All roots got a first claim within 4.841 s of the start of arrivals.
- For the process expansion test the driver launched four more Workers with 26 slots each at second three. It took 644 ms from launch to the first new grant. The test includes Node and service startup. It excludes autoscaler detection time, machine provisioning, container placement and image pulls.
- Starting with 208 slots on four Workers had the lowest first-claim p95. The three groups with ample capacity converged near 50 tool starts/s. Average aggregate Worker RSS was 1,484 MiB with preallocated capacity, 1,493 MiB with local growth and 2,296 MiB with eight processes. Empty slots do not reserve individual Harnesses. This comparison used fixed synthetic traffic and no OS memory cap.

### Queue order under sustained pressure

[Worker claim SQL](../../src/claim-turns.sql) can claim one preferred Session first. It then orders lockable candidates by Turn creation time, retaining local exclusions and session fencing. A Turn that slept retains its creation time when it becomes runnable again. In the stressed control, 189 resumed claims became eligible later than a waiting root and still obtained a lease before it. This affected 51 distinct roots. All 4,317 such pairs involved a resumed Turn created earlier. None of the 189 claims used a matching preferred ID. Another 45 later root Turn claims overtook at least one initial root. All 45 matched the preferred ID.

We counted each overtaking claim once even if it passed multiple roots. The waiting root must have committed its enqueue over 10 ms before the later enqueue, and its lease over 10 ms after the competing lease. These are observed orders across concurrent transactions. Individual row locks can affect eligibility. The isolated ordering comparisons keep the same 104 slots.

| Policy | First root | Resumed Turn | Later root Turn | Child Turn | Resumptions ahead | Later roots ahead | Starts/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Fixed 104 | 23.09 s | 3.47 s | 1.87 s | 33.43 s | 189 | 45 | 40.65 |
| No preferred ID | 15.23 s | 783.8 ms | 19.65 s | 21.28 s | 150 | 0 | 42.67 |
| Order by current enqueue | 4.13 s | 6.67 s | 6.56 s | 6.64 s | 0 | 0 | 42.85 |

The four delay columns are PG queue p95 for claims observed by the end of ordinary execution. Resumptions and later roots ahead are counts of claims that passed at least one waiting first root. The no-preference arm suppresses the preferred ID on Worker claim while preserving warm routing. The enqueue arm additionally timestamps each transition to queued and orders discovery and actual claims by this timestamp and Session ID, with a matching partial index in the test database. SKIP LOCKED and concurrent claims still apply. The temporary timestamp is set by a trigger, so its order can differ slightly from commit order.

At measurement cutoff, the fixed 104 arm still had 15 resumed and three later root claims pending. The no-preference arm had one resumed and 15 later root claims pending. The enqueue-order arm had no claim pending at that instant. Those queued waits are excluded from the p95 table. For events queued in the first 24 seconds, all received grants before cutoff. In this cohort the later root p95s were 1.51 s, 21.14 s and 6.94 s respectively.

Changing to enqueue order brought the median resumed wait from 177 ms to 4.28 s while reducing its p99 from 28.07 s to 7.04 s. That cost can recur during a long tool sequence. With capacity available, prefer enough ready slots for the desired first response and enable [local growth](worker-capacity.md) within tested CPU and memory limits. Let a deployment controller add Workers for sustained demand. Measure queue age and time to first claim alongside tool starts. Evaluate enqueue order for installations that cannot expand and prioritize the worst waits. None of these trials estimates multi-host provisioning time or establishes an optimal replica count.

## Reproduction and checks

Start from the [isolated lifecycle driver](../../test/mixed-load/README.md#lifecycle-mix) with seed `jan3`, 160 Sessions, four Workers, 26 slots per Worker, 4 s ramp, 8 s warmup, 48 s measurement, growing histories and late replies. For local growth use `--initial 26 --slots 52`. For preallocation use `--slots 52` without a lower initial limit. The process launch and priority experiments need the temporary driver and database changes described above. All six runs settled their Turns and reconciled scheduled mail, tool traces and PG sequence advances. Synthetic model and tool activity depends on earlier completion, so total requests vary across trials.

For the projection trials use the [shared replay](lifecycle-mix.md#shared-write-path-with-replay) settings with seed `baseline`, a 10 s ramp and 20 s warmup. The replay and stage probes are research scripts outside the runtime. The shared replay uses 512 roots, four Workers with 160 slots each, two Projectors, 38 replay senders, growing histories and late replies. The standard failure switch selects a busy partition, so these trials fixed the lock on partition 9. At drain the 12 partition positions matched the broker ends. Every trial checked logical sequence growth, tool results and actual coverage by offset. No measurement used a real model, a user workspace or an external device.

Across all six capacity runs we matched 231,795 Kafka positions, 234,354 logical commits and 17,995 tool proposals and results. No simulation key was executed twice. Eleven error results were observed within 17 ms of Stop in their respective Sessions. No run reported a runtime error or residual lag.
