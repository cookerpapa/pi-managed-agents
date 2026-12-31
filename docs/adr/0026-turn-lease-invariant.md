# ADR-0026. Only a running Turn may hold a lease

A Session can have at most one queued, running or sleeping Turn. Every non-running Turn must have a null lease ID and deadline. Together these rules prove that a queued Turn's Session has no outstanding lease. Direct PostgreSQL mode can still recover a running Turn with no lease.

Validate this rule on stored rows in the migration transaction before replacing the claim function. An invalid row aborts the upgrade and retains its original ownership. Do not repair a lease by clearing it during installation. Keep the unique lease index and the existing rule that the ID and deadline are set together.

The scheduler and the two candidate selections in the claim function can now omit the repeated search for a lease on another Turn. PostgreSQL still locks the Session and Turn, guards the storage binding and reserved epoch, and checks access. Direct recovery rechecks expiry after locking. In Kafka mode, even a completed Turn's successor must wait for any pending recovery fence.

Create missing Pi metadata by inserting the claimed IDs with conflict handling on the Session primary key. The earlier existence check could [scan the growing Session table](../performance/turn-claims.md) on each batch when starting with an empty database. Existing rows keep their counters. The subsequent read of the projected sequence stays inside the claim transaction.
