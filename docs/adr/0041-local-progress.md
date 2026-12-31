# 41. Use available capacity and stop local waits

An in-flight claim can cover a different Session from the latest queue page. Reconsider that page when a claim completes. A local exclusion affects only the Worker that still owns the previous Harness. Keep PostgreSQL in charge of the grant and keep the existing bounded retry and reconciliation for contention and lost hints.

[Stop settlement](0029-stop-settlement.md) may abandon the local wait for a sent tool request. An unconfirmed command may still execute. Do not return its number, resend, release compute or claim a physical cancellation. Preserve the operation memo, observe late transport failures, and let Pi finish aborting. The original result lookup, projection boundary and lease checks still decide what gets saved. A subsequent Turn can overlap previously admitted work.

Scan schedules in due order with a bounded amount of work per sweep. Advance by examined candidates even if another transaction holds their Session locks. Recheck ownership and the original schedule under lock before delivery. Keep the cursor local to the sweep and restart from the oldest due item on the next tick.

An initial reservation may consume a mail hint only if it accounts for all mail the hint could represent. Preserve any concurrent hint and the final yield check. Read-only control requests authorize the caller and read their data in one committed snapshot. Mutations keep their membership and ownership locks.

These changes need no persistent state or new services. The [tool group](0040-parallel-tool-commits.md) format and single-tool confirmations are unchanged.
