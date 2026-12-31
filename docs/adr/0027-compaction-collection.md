# 27. Collect completed automatic summaries with their write receipts

An idle Session can lose an automatic summary during a history edit. Pi Durable 1.10.0 can complete a threshold compaction with a Submission ID. The completed write receipt points to the summary Entry. The existing collector checks direct Entry results and platform mail, so neither record in this pair was eligible.

Extend the [idle source sweep](0024-history-sweep.md) in its existing snapshot. Require the matching root Task, request key and completed write receipt. Keep the pair while its Entry exists, including when a Fork retains it, or if another Entry attributes work to the Task or a stopped Turn references the receipt. Preserve manual compaction results for the usage view, other outcomes, direct Entry results and the Session's allocation guards.

Delete a pair in the same transaction and charge two rows against the limit. Leave the source pending when the next pair does not fit. A rollback retains both records and the work marker. No changes to projection, Kafka retention or edit receipts are needed.

The next collection of a released source also examines older pairs on that source. There is no scan of unrelated Sessions. Rolling back the collector stops future pair removal and cannot restore previously collected metadata.
