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
