# 20. Measure shared sandbox service and release idle compute

Accepted 2026-12-26. Extends [workspace ownership](0004-workspace-sandboxes.md) and [internal estimates](0019-model-metering.md).

One allocation can serve several Turns in one private workspace. Count its provisioned capacity once from verified readiness, including the shared idle grace period. Keep the rates and observed capacity with the service interval. Read the existing provider inspection result. Unknown capacity or price stays unpriced. This measures platform availability as observed by the manager. It cannot prove physical uptime before an outage is detected.

Keep intervals in the platform database. PostgreSQL observes readiness, rechecks and retirement in the existing allocation transaction. A recheck closes the interval. Verified recovery can open another. Automatic retirement uses the last effective deadline when expiry wins. Manual release and workspace deletion cut service at acceptance or an earlier expired deadline. Destruction retries never extend an interval. The resource manager remains responsible for physical cleanup. History and workspace cleanup retain the intervals.

An owner may release one exact idle allocation. The workspace and allocation locks serialize release with admission. A live Turn use, including a sleeping use, blocks release. Only compute retires. The next tool can obtain new compute after confirmed cleanup. An old page cannot stop a replacement.

Calculate overlap, CPU hours, GiB hours and estimated cost at read time. The existing lifecycle already writes PostgreSQL, so a second Kafka publication would create a failure window without adding information. Keep Kafka, the Projector and periodic billing jobs out of this path. An interval write failure rolls back its lifecycle transition. No customers are charged.
