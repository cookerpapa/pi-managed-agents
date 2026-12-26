# 15. Schedule independent history and Session log collection

[Decision 18](0018-history-collection-and-receipts.md) replaces the PostgreSQL source grace period with a retry window for edit receipts.

Run the existing maintenance commands hourly as separate systemd oneshots on one designated host. [systemd timers](https://www.freedesktop.org/software/systemd/man/latest/systemd.timer.html) coalesce missed calendar events and leave a running service alone. A slow history sweep cannot delay log retention. Neither job requires a Worker slot, a new scheduler or a new table. Sandbox expiry stays in the resource manager.

Keep the latest seven days of Session log timestamps and every unprojected record. For each partition choose the earlier of the PostgreSQL recovery cursor and the first offset at or after the time cutoff. Use the pinned Kafka admin client's timestamp lookup and [DeleteRecords](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/admin/Admin.html). Keep [broker time and size expiry](https://kafka.apache.org/41/configuration/topic-configs/) disabled. Timer downtime can increase disk use. Time alone cannot prove projection. Prefer broker append timestamps to avoid producer clock skew.

Preserve the [synchronous WAL confirmation](https://www.postgresql.org/docs/17/wal-async-commit.html) in decision 1. An uncertain outcome, missing time result or invalid recovery range prevents deletion. A partition without a PG cursor remains untouched. A retry recalculates each boundary. The separate seven-day PG grace period begins on completion of a history edit. Retained branches still protect their Entries.

Stop the timers before rollback or restoring a backup. Already removed log positions require an independent matching backup. The time window does not guarantee recovery of arbitrary older database snapshots.
