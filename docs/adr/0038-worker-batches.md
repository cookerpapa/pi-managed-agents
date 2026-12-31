# 38. Make Worker renewal batches explicit and share projection reads

The Worker timer already picks up to 16 due leases and admits two batches at a time. Pass each selected batch directly to one synchronous PostgreSQL renewal. Previously a second queue assembled the SQL arguments from calls that happened to reach it in the same microtask. Keep the staggered schedule and measure each lease from the start of its batch.

Apply committed results by input slot. A busy lease retries under its old deadline. A missing row, invalid refresh proof or late reply loses that owner. A failed statement fails the whole batch. Cleanup waits for any outstanding renewal before expiring a lease. Only a successful renewal can supply the sequence and deadline for [view replacement](0001-session-leases-and-directed-wakes.md).

On one Worker and topic, combine projection checks requested before the next event loop turn into a single read of distinct partitions. Start a fresh batch once that query starts. Each [Stop](0029-stop-settlement.md), empty Turn or summary cleanup checks its own acknowledged offset with its existing progress hints and 100 ms to 2 s fallback. Stalled views keep their one-second timer. A read failure still interrupts settlement and leaves stalled views eligible for another check. PostgreSQL checks the owner at settlement. Fence publication and recovery are unchanged.

This is a Worker-local change. Deployment and rollback require no database or log migration.
