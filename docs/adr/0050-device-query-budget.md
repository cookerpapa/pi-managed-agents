# 50. Isolate device admission from synchronous replies

2027-01-02. Extend [device delivery](0049-device-delivery.md). The devices role uses two ordinary node-postgres pools against the same primary. Reserve three connections for the single fresh admission query and seven for the remaining requests. The existing listener and batched notification connection are separate. Both pools close after draining the gateway. Embedded callers can supply their own admission pool.

In a single-host 10,000-Session replay with 2,500 calls/s, 10% slow calls and eight induced 250 ms WAL stalls, the 4 GiB shared buffer and 32 MiB WAL buffer trial measured 125 ms start p95 with a shared pool during stalls and 4.84 ms with the split. Small PG caches still blocked readers inside PG. Keep synchronous receipts and primary authorization. Do not add a second queue, delayed authorization cache or read replica.

An operation can conflict on either the Session Task or the operation UUID. A generic plan prepared on an empty table scanned subsequent inserts. Even an index scan on just the Session prefix can visit a long Turn's entire history. Use one stable PG function for both keys. Seek to the first candidate in each existing ordered index and check equality. Discourage sequential scans only inside that function. Preserve the caller's snapshot, locks and one SQL round trip. There is no new index, durable record or recurring maintenance job.

Drain affected services and migrate the functions before starting the matching gateway and sandbox. Reverting requires the prior application and admission and reply functions together. The local PG settings are a host-specific experiment. Restore the previous settings during a drained restart to roll them back.
