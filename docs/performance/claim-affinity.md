# Cache-aware batch claims

January 1, 2027 · [Tested revision 32051862](https://github.com/cookerpapa/pi-managed-agents/tree/3205186231ac16a614f0a0d66922fa678dcb8901)

This follow-up to [idle Harness reuse](idle-harness.md) changes only isolated benchmark copies. Every run keeps the eight-Turn claim limit, five-minute TTL, 32 idle Harnesses and 64 MiB estimated budget per Worker.

**Keep the default policy pending a multi-host test.** Choosing the rest of a batch from the oldest lockable item improved hit rates in all three workloads. It also required more transactions. Only the two-Worker burst test showed a clear numerical reduction in p95 relative to both controls. The other two differences were under a millisecond.

## Why one warm hint misses

The scheduler names one preferred Session in a wake. PostgreSQL can fill the remaining slots from the global queue. We recorded each decision's candidate page and the Workers offering slots **before** sending any wakes. Turn IDs distinguish a fresh successor from its predecessor. At WebSocket claim confirmation we compared the granted Turns with that earlier page.

- Current 1 had 318 misses. 97 were on the page and 221 were outside it. In 316 misses another Worker had advertised a warm copy and free capacity at the start of that decision.
- Current 2 had 309 misses. 98 were on the page and 211 were outside it. In 306 misses another Worker had advertised a warm copy and free capacity at the start of that decision.

An offer is a hint, and may be consumed by other work. An absent ID alone does not establish whether its mail committed before or after the wake. The next claim can see more work than the page used for routing.

## A candidate that keeps the current wake frame

1. For a warm wake the Worker supplies the preferred ID and its unexpired local cache IDs to one claim transaction. Ordinary wakes stay FIFO.
2. PG takes the oldest eligible, non-excluded Turn it can lock using the original checks and SKIP LOCKED.
3. If the first Session is on that list, fill only from the list in queue order, even if the batch is short. Otherwise fill in ordinary queue order. A successful claim still needs a fresh lease, and actual reuse still requires matching epoch and projected sequence.

The proposed change affects the Worker and claim function. The scheduler gains no per-Session reservations or new timer. This remains a prototype. A release would need an explicit migration from the scalar preferred ID to a UUID array, coverage of direct mode and mixed-version drains, and repeated fairness and throughput checks under sustained arrivals.

## Mixed trials

Two Worker processes with 256 slots each unless marked Eight, which uses eight processes of 64 slots each. The total is always 512 slots. Each process has a separate producer and PG pool. Tests ran on one Debian 13 host with Node 24, Pi Durable 1.10.0, PostgreSQL 17, three Kafka 4.1.1 brokers with three replicas and two Projectors. The model and Guest were simulated.

Use the [mixed workload](../../test/mixed-load/README.md) with seed `baseline`, 512 primary Sessions, 8 s ramp, 12 s warmup and 60 s measurement. Its driver sends follow-ups to idle roots approximately every 250 ms in bursts. Spread variants add independent 0–224 ms delays to those follow-ups before posting. Timings start at the actual HTTP call. These synthetic patterns cannot predict human return intervals.

| Policy | Hits / returns | Hit rate | Claims per 100 grants | Post to model p95 ms | Worker PG calls/s | Worker PG RX MiB/s | Pi commits/s |
|---|---:|---:|---:|---:|---:|---:|---:|
| Current 1 | 558 / 876 | 63.7% | 33.1 | 83.2 | — | — | 2,118 |
| Current 2 | 570 / 879 | 64.8% | 35.5 | 97.6 | 202 | 1.66 | 2,116 |
| Count only | 636 / 877 | 72.5% | 49.4 | 87.8 | — | — | 2,120 |
| Local first | 853 / 876 | 97.4% | 49.3 | 70.9 | — | — | 2,118 |
| Targeted page | 875 / 880 | 99.4% | 60.8 | 62.6 | 153 | 0.28 | 2,119 |
| Oldest then local | 809 / 877 | 92.2% | 45.4 | 74.4 | 159 | 0.59 | 2,118 |
| Router checks head | 843 / 880 | 95.8% | 48.0 | 64.1 | 155 | 0.34 | 2,118 |
| PG checks head | 755 / 876 | 86.2% | 44.7 | 71.7 | 170 | 0.71 | 2,119 |
| Spread, current | 814 / 867 | 93.9% | 87.2 | 57.6 | 170 | 0.50 | 2,112 |
| Spread, PG head | 866 / 871 | 99.4% | 93.4 | 56.8 | 163 | 0.27 | 2,114 |
| Eight, current | 460 / 878 | 52.4% | 50.5 | 55.7 | 226 | 2.15 | 2,125 |
| Eight, PG head | 555 / 880 | 63.1% | 69.9 | 55.4 | 214 | 1.58 | 2,123 |

Count a return when a resume request in the window opens a new Turn after normal settlement and the corresponding letter is reserved at startup. Match the actual message ID. Count a hit only if the Worker rebinds the cached Harness. This differs from the prior study, which matched by time and excluded missing model timings from its hit denominator. Latency excludes unmatched or accelerated drain requests. All claim calls in the window count, including empty calls. PG client calls and socket bytes are sampled across the Worker pools, including transaction commands. Dashes denote uninstrumented pools. The trials measure throughput at the offered load. Saturation was not tested. The second current run and the PG-head run both have Worker pool instrumentation. Their PG traffic fell from 1.66 to 0.71 MiB/s received while claim calls rose from 329 for 927 items to 414 for 926 items.

The count-only variant limits warm claims to visible demand. Local first prefers the whole local list and stops if it gets any match. Targeted page assigns specific IDs on short warm pages, with a global fallback for a full page. Oldest then local takes one oldest item and tries the local list even when that first item was cold. Router checks head decides when to use local-first based on the first visible candidate.

## Fairness checks

A real PG 17 instance and scheduler served controlled WebSocket clients. The cases below start with 12 cold Turns, while hot Sessions requeue after each batch. Each of three builds ran 11 scenarios three times, including a Worker without a free slot, disconnect before claim, a locked Turn, and a locked Session fence. No fault after a successful grant was simulated.

| Policy | Batches to clear all 12 with cold head | Warm head | Locked warm head |
|---|---:|---:|---:|
| Router checks head | 2 | 3 | Still queued after 16 |
| Oldest then local | 12 | 13 | 12 |
| PG checks head | 2 | 3 | 2 |

The router cannot tell which locks PG will skip. With the warm head locked, the router-only version took 128 hot Turns in 16 batches and skipped all 12 cold ones. With PG deciding from the first lockable row, the cold items completed their claims in two batches. If the original Worker was unavailable or disconnected before claiming, a different Worker claimed the waiting item. Releasing a lock after the bounded retry can still require another hint or reconciliation.

The targeted-page prototype has a separate fairness risk. With one free slot and an older cold item followed by a warm item, it assigns the warm item first. Repeated hot arrivals can keep moving ahead of the cold item. A separate PG-only check also reproduced this behavior for local-first.

Every mixed trial drained its partitions and verified the sequence delta for each Session against Storage receipts and Kafka publications. None reported duplicate Guest calls or runtime errors. Each had two tool errors close in time to deliberate Stop requests. Most policies had only one trial. Prefer comparing the same arrival pattern and Worker count, including claim overhead and cold work, before changing defaults.
