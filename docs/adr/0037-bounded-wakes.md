# 37. Separate queue discovery from owner hints

Extends [Worker wakes](0001-session-leases-and-directed-wakes.md) and [post-commit hints](0011-post-commit-session-hints.md). Twenty spaced inputs to a running Session produced twenty empty candidate reads. A batch of 97 targets on one simulated Worker sent a refresh to all eight connected owners.

Keep the existing PG channel. The empty payload means there may be claimable work. Target arrays, Stop, settlement and mail-refresh only prompt current owners. They convey no scheduling or write authority. PostgreSQL emits the empty hint for requeues including sleeping Turns woken by mail, replies or Stop, and for automatically opened Turns. First user mail, explicit Continue and manual compaction use the sender's post-commit queue hint. A queue hint and several targeted frames can coexist in the same SQL call. Never infer eligibility from the presence of a Worker socket.

Deduplicate owner targets across the sender's 25 ms window. Send up to eight chunks of 96 pairs in a single round trip. Above 768 distinct pairs, prompt all owners to repair their own mail and replies. Keep any queue hint even on overflow. A lost publish is covered by the existing periodic checks, registration and reconnect.

If a claim returns empty, the router remembers only those candidate IDs still owned by that socket. A previous Harness can still be closing when its successor is queued. Recheck eligibility when an excluded ID is released or its socket closes. Other releases do not cause this check.

A second Continue request can hold the Session lock while the first request's queue hint reaches a Worker. If an empty claim leaves candidates outside the Worker's own Sessions, allow one shared check after 25 ms for the latest queue hint or listener startup. SKIP LOCKED stays in place. A retry cannot rearm itself. Prolonged contention uses the normal reconciliation clock.

Keep the Worker's scheduling socket, platform command loop and local timers in the same deployment. The scheduler's PG listener owns the subscriptions, reconnect and startup checks. The router handles owner addresses and available capacity. The platform command loop and timer host retain separate state and transaction boundaries.

Install the queue trigger and sender and scheduler together. Drain old writers and project the log before replacing roles. To roll back, restore the prior function and roles together. The set of payload shapes is unchanged.
