# 51. Keep streams and device links valid over long sessions

2027-01-02. Extend [control reads](0036-control-reads.md) and [device delivery](0049-device-delivery.md).

- Deleting a Better Auth login emits the existing revocation hint in the same PostgreSQL transaction. Every accounts replica also checks distinct login IDs in batches on the existing SSE heartbeat. An unavailable check closes affected streams. Admission still checks the login, membership and assignment.
- Each device call has one immutable ID, route and absolute deadline. Both SDKs keep spent IDs across reconnects for the entire admission window, reject expired frames even after wall-clock rollback and track active jobs separately. A receipt only acknowledges a reply. It cannot authorize another execution. An old or delayed receipt can be ignored. Keep the existing gateway deadlines of 60 seconds for ordinary commands and 310 seconds for transfers.
- Disconnect cleanup retries only the conditional update for the original connection. A single in-memory batch loop serves the gateway. A lost gateway cannot deliver to a replacement socket. Reconnection installs a new route and retires outstanding approvals for the previous one.
- Device lists use a read-only snapshot. Approval decisions and grant changes retain their locks. A failed automatic Skill lookup can leave discovery empty for this lease. Explicit refresh, a successful mutation or a new lease enables discovery again.

Verify cross-replica logout and a missed hint, late and duplicate frames, more than 65,536 calls, reconnects, cleanup failure, list concurrency and Skill discovery during an outage. Reuse PostgreSQL triggers, the existing heartbeat and pinned SDK transports. No additional queue or authorization store is needed.

Install the login trigger before updating accounts replicas. Older senders may publish a redundant revocation during rollout. Roll back accounts first before removing the trigger. Drain outstanding device work when replacing a gateway or SDK. Preserve enrollments and grants.
