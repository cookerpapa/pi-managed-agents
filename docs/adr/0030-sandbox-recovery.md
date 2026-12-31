# 30. Bound sandbox reconciliation and retain deletion evidence

Accepted 2026-12-31. Extends [workspace ownership](0004-workspace-sandboxes.md), [service periods](0020-sandbox-service.md) and [mount verification](0022-guest-mount-check.md).

Nine blocked creates exhausted a ten-connection service pool with one listener in an isolated HTTP test. A ready tool could no longer check admission. A separate test lost the final PostgreSQL write after a simulated Cube deletion and after removing a real directory. Subsequent checks could no longer prove deletion.

## Protect the shared pool

Limit slow work before its first database checkout. Direct preparation, background reconciliation, mount verification, retirement and volume cleanup share up to four slots per manager. Leave capacity for LISTEN and at least one short query. A two-connection pool uses polling alone. One connection cannot support both a slow operation and admission. Keep a bounded FIFO of 32 waiting jobs for up to eight seconds. Overflow and expired waits leave the reservation in PostgreSQL for retry. Shutdown drops queued work and drains running operations. An HTTP caller giving up cannot release the slot of a running operation.

Keep coalescing by allocation and the session advisory lock by workspace across processes. Releasing that lock during a provider call would let another process race it. A separate pool would add connections without bounding work. Ready command admission keeps its single statement.

## Recover after physical deletion

Use the existing trusted storage pool and its marker and sync operations. Only the service can write the pool root. Never mount that root in a Guest. After a confirmed Cube or BoxLite deletion, record the pool, workspace, backend, allocation and instance. For a directory or CephFS subvolume record the pool, workspace and original volume receipt. Use private files outside all volumes. Keep credentials out of these files. Keep the same trusted service identity and storage mount across restarts.

Under the same workspace lock, exact evidence lets a still-retiring allocation or a deleted workspace without an allocation retry only the conditional PostgreSQL settlement. Remove evidence and any private Cube creation receipt after synchronous commit. A lost commit acknowledgement or crash after commit may leave an inert file. Inspect it against the primary before manual removal. Never reuse identities.

Retain the existing identity checks and physical deletion rules on first execution. A reservation cancelled before initialization may have no volume or receipt. If preparation created a volume before PostgreSQL recorded its identity, validate and save the recovered receipt before removing it. A missing initialized volume, absent provider record, timeout or HTTP 404 cannot stand in for evidence. Mismatched or damaged evidence blocks cleanup.

PostgreSQL still owns admission and resource records. Another table on the same unavailable primary would leave the same failure window. Provider deletion and a local durable write cannot commit atomically. If success is lost before evidence is durable, keep ownership until an operator obtains independent confirmation and reconciles the exact resource. Never infer success from a missing target.

Drain sandbox requests before replacing the service. No Guest, Worker or database change is required for this decision. Before rollback, settle outstanding deletions with the new manager or reconcile them under drain. Preserve the pool and provider receipts.
