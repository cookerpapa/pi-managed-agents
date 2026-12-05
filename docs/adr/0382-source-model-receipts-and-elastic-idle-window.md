# ADR-0382. Gateway-owned model receipts and approximate elastic idle retention

Accepted for the integrated #52 candidate. Supersedes the Session usage report in ADR-0355, the CLIProxyAPI HTTP receiver in ADR-0298 and the one-minute rounding rule in ADR-0381.

CLIProxyAPI uses its existing bounded bbolt journal and upstream pgx driver to append sanitized receipts directly to PostgreSQL. The gateway SQL role can execute a single source ingestion function. An acknowledged synchronous commit is the journal deletion boundary. Retries preserve request and attempt IDs. Equality conflicts roll back the batch. Model execution, Projector admission and historical chat visibility are independent of retry and valuation. Workspace capacity delivery retains its existing route. Keep historical priced facts. The existing accounting role may value pending source facts separately.

Remove the per-conversation usage command, HTTP route and SDK method. Keep model context status and account-level source evidence. User billing query optimization and admin incremental aggregation are deferred.

[ADR-0394](0394-observed-compute-and-session-defaults.md) supersedes the following tool-driven idle policy on the v49 independent installation.

For ordinary managed elastic tool admission, use the configured idle window as the maximum reservation. With a 30-minute window, retain the VM for approximately 20–30 minutes after admitted activity. The reusable coverage is one third of the window capped at ten minutes. PG grants the deadline from its own clock after locking the allocation. A later call within coverage can use the executor cache. On a miss confirm against the resource owner. This spreads renewals with actual activity and requires no common minute boundary. The scanner may reclaim later. A deadline is not proof of continuous service or a charge. BYO and dedicated machines keep their lifecycle. First allocation, revocation and positive destruction evidence keep their existing authorities.
