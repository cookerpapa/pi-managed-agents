# Outbound device acceptance

2027-01-02 · Debian 13 amd64 · PostgreSQL 17 · Node 24 · ws 8.23.1

## Connection capacity

On one host, two gateway processes each accepted 5,000 loopback WebSocket connections. A separate driver used synthetic device records in a disposable database to exercise the connection path independently of enrollment quotas. We opened sockets 100 at a time and waited for each batch of ready frames. The driver used an isolated account and an in-memory test credential. It recorded client-side time to ready and sampled each gateway process's RSS. No model, VM, TLS handshakes, Agent scheduling or tool calls were in this load.

| Observation | Result in one run |
|---|---:|
| Open 10,000 sockets | 3.25 s |
| Time to ready p50 / p95 | 18.2 / 62.0 ms |
| Gateway RSS before connecting | 127 / 129 MiB |
| Gateway RSS after idle window | 191 / 187 MiB |
| Ping frames in 33 s | 10,000 |
| Device table updates during those heartbeats | 0 |
| Reconnect 1,000 clients to the opposite gateway | 2.12 s |
| Reconnect p50 / p95 | 109.8 / 200.0 ms |
| Distinct live routes after old connections closed | 10,000 |
| Remaining PG routes after mass disconnect and clean shutdown | 0 |

Pair and reconnect use the same conditional identity update. The driver waited for PG statistics to show all initial updates before comparing the counters. A previous baseline sampled too early. In that run simultaneous disconnection also exhausted database checkouts and left 8,441 stale routes. The gateway now combines up to 256 disconnected IDs per update, tests their current connection and gateway, and only broadcasts a close hint for replacement or revocation. A PG outage can still leave stale routes. Discovery checks the actual socket and admission never sends to a replacement.

## Separate functional checks

- A separate KVM guest with Debian kernel 6.12, Node 24 and Bubblewrap 0.12.0 initiated WSS through restricted networking to a loopback TLS proxy. Its temporary disk image was in RAM. No host directory was mounted into the VM. One synthetic Personal root used a real model to discover its one explicitly granted export, read a random test string, write a prefixed copy and read back the exact result. The default grant was Full Access. Revocation removed access. The model requests used direct PG storage and synthetic data only.
- The [automated suite](../../test/device-link/README.md) separately exercises the three-replica Kafka path with a deterministic model, BoxLite, two Worker instances and a real foreground client. It also covers a two-gateway replacement with a test peer and a stale approval. The browser test exercises the user interface against the real gateway and rejects a pending write before anything reaches the peer.

These results give a connection baseline. A second kernel on the same physical machine does not exercise failures across physical hosts, real Internet latency or production TLS throughput. Measure active writes, slow readers and repeated failovers separately before choosing fleet limits.

## Mixed projection and device admission

One isolated run on 2027-01-02 used PostgreSQL 17.12 with the [32 GiB development profile](../../deploy/postgresql/32gb-dev.conf), 12 partitions on three single-replica Kafka brokers, two Projectors and four gateways. Kafka and PG used separate NVMe devices on one Ryzen 9 7945HX host. The same captured Pi timelines drove 10,000 Sessions. Synthetic device calls used distinct Task IDs on 1,992 Sessions that retained their leases. A real Node SDK returned short replies immediately or after 650 ms (10%). No live model or physical device was involved.

For each gateway, ten pooled connections were either shared or [split between admission and other work](../adr/0050-device-query-budget.md). Each group had two gateways in the same run. At 2,500 calls/s overall, eight pauses of about 250 ms were introduced in a test backend observed waiting for WAL sync. Each pause ran inside the disposable database's isolated PID namespace. Start latency runs from the scheduled request time to the device callback.

| p95, milliseconds | Shared 10 | Admission 3, other 7 |
|---|---:|---:|
| Start outside pauses and the next 250 ms | 5.35 | 5.33 |
| Start during a pause | 130.51 | 4.68 |
| Get a connection for admission during a pause | 125.90 | 0.02 |
| Store a delayed result during a pause | 276.03 | 276.29 |

The 120-second measurement and 20-second warmup delivered all 350,000 calls with no duplicates. All 35,000 delayed results matched. Both Projectors together applied 5,451,837 records with all 12 positions aligned, no lock retries and no projection errors. The 120-second window had 38,973 scheduled records/s. This short run did not span a checkpoint. Do not extrapolate it to replicated brokers, multiple hosts or 10,000 complete Harnesses.

Splitting the pool alone performed poorly in an earlier run with 128 MiB shared buffers. The primary can still block readers on page access and WAL pressure. Earlier tests also found a plan selected on an empty operation table scanning 17,000 rows before statistics caught up. The [lookup test](../../test/scheduling-liveness.test.ts) now prepares the lookup before inserting 17,000 rows into one Session and checks both keys and the scan counters. Use the [PG monitoring views](https://www.postgresql.org/docs/17/monitoring-stats.html) to distinguish pool wait from execution time and database waits.
