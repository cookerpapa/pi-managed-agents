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
