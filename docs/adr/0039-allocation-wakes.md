# 39. Separate allocation hints from sandbox expiry

Accepted 2026-12-31. Extends the [sandbox budget](0034-sandbox-budget.md).

A change on `pma_allocation` wakes waiters for that exact allocation or workspace immediately. The same hint can announce pending work on a backend or make a deleted workspace eligible for cleanup. Check both sets of rows after a fixed 50 ms window starting with the first hint. Later hints cannot postpone that check. Keep one background scan in flight and at most one follow-up, giving a full scan precedence. Keep the existing page limits, alternating priority and slow operation budget.

Only startup, the one-second reconciliation clock (including listener recovery) and explicit sweeps check for expired uses. These passes also discover both kinds of work, so skipped, missed or disconnected hints need no durable queue. Explicit sweeps still wait for their jobs. Shutdown cancels scheduled checks and drains active work. PostgreSQL retains unfinished work.

A failed deletion used to update an already retiring allocation to the same values, publishing a hint on every attempt. For an unchanged retirement, lock and check the same identity without updating it. A background pass revisits an attempted ID on a matching hint or the next clock tick. Unrelated traffic cannot continually retry that operation. Direct requests and explicit sweeps bypass this local limit.

Each listening manager still checks its own backend and storage pool. This adds up to one window of intentional delay to background discovery. No change to the notification payload or database is required.

For a `wait` route, release the preparation slot and wait for the exact allocation. A matching change permits one more lookup under the same admission and connection limits. The original request can then proceed without an extra client round trip. Return `preparing` on timeout, unavailable capacity or another `wait`. Never retry a command on a hint.
