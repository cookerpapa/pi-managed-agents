# 34. Reserve database capacity for ready sandbox commands

Accepted 2026-12-31. Extends [sandbox delivery](0009-sandbox-delivery.md) and [sandbox recovery](0030-sandbox-recovery.md).

A workspace row lock can block preparation before it reaches the slow operation limit. Nine blocked preparations and a listener filled the default pool. A ready command then lost its one-use number waiting for a connection.

Admit preparation **before** checkout. With ten connections, allow four slow operations and three preparation queries, leaving one listener and two connections for short queries including expiry and ready command admission. Smaller pools reduce concurrency. With three or two connections, slow operations and preparation share one slot, one connection remains available for short queries and only the three-connection pool listens. Each queue allows 32 waiters. Preparation waits up to 250 ms for a slot and slow jobs retain their eight-second limit. A full queue, expired wait or 150 ms PostgreSQL lock timeout during preparation lets the Worker retry without sending a command. Concurrent tools on one lease share a randomized retry time. Release preparation capacity before forwarding, waiting for change or reconciling an allocation. Ready commands retain one fresh authorization statement.

The periodic scan advances expiry even when a provider stalls. Start background jobs only in free slow slots, coalesce by allocation or deleted workspace and revisit skipped rows on later scans. PostgreSQL retains the work. An explicit sweep still waits for its jobs. Shutdown stops scans, drops queued work and drains active jobs before closing the provider.

A stopped tool leaves its wait for the shared preparation immediately. Other tools on that lease can still use the response. No operation has been recorded or sent at that point. Keep the existing memo and single-send rules once a tool obtains a number.

Install the updated preparation function and drain sandbox services and Workers before replacing them. The wire format and persistent data are unchanged. A rollback can restore the earlier function and binaries after a drain.
