# Turn claims on PostgreSQL 17

On 2026-12-31 a single Debian 13 host ran one scheduler with 40 simulated Worker connections, 250 slots per connection and at most eight claims per batch. PostgreSQL 17.12 ran locally on a Ryzen 9 7945HX with 32 GiB RAM. Each connection used the real claim function and registration protocol. The driver added 120 empty Turns every 20 ms, held each slot for 250 ms and released it with the matching Turn and lease IDs. The test ended injection early if more than 18,000 Turns were outstanding.

## Continuous arrivals

The fixture started with 50,000 completed Turns, 5,000 background leases and an empty Pi Session table. Every new Turn belonged to a new Session. On [8c51b145](https://github.com/cookerpapa/pi-managed-agents/tree/8c51b1459f923811db26669d4555cafd0cad9943), the pre-insert existence query sometimes scanned the growing Session table once per batch. One sampled plan estimated 2,176 rows and scanned 211,320. With only the Turn table vacuumed every 15 seconds, arrivals still outpaced claims.

| Trial at 6,000 Turns/s | Injection time | Turns claimed and released | Queue peak | Enqueue to claim p95 |
|---|---:|---:|---:|---:|
| Previous release | 34.9 s, stopped early | 209,400 | 18,072 | 3,935 ms |
| Previous release with 5,000 matching Pi Session rows and current statistics | 60 s | 360,000 | 360 | 31.2 ms |
| Remove only the existence query | 120 s | 720,000 | 360 | 30.7 ms |
| Release check with both changes in [decision 26](../adr/0026-turn-lease-invariant.md) | 60 s | 360,000 | 312 | 27.3 ms |

All submitted Turns finished. The measurement includes waiting after injection stopped. The release check used a fresh database without execution plan sampling. Initial data and statistics materially affect the result. The test omits model inference, sandbox execution, Kafka projection and full Pi settlement.

## Simultaneous arrivals

With 10,000 Turns queued up front and no active leases, omitting the repeated cross-Turn lease queries under the stronger constraint raised median throughput from 2,935 to 12,855 claims/s over three trials. With 5,000 existing leases and matching Pi metadata the corresponding rates were 12,712 and 12,884. These are short queue drain measurements. The [distributed capacity study](https://github.com/cookerpapa/pi-managed-agents/issues/55) covers sustained concurrent agent loops separately.
