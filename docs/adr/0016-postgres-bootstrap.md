# 16. Install the managed Session schema directly

A new database starts with one platform address per Session, Turn leases, Session fencing and retained history ranges. Create those objects directly. Installing a prototype schema first used to move authority between tables, convert mail and rewrite history even on a fresh installation.

Keep the transaction, migration lock and upgrade checks for the tenant-aware Pi Durable runtime, including all versions published on [main](0012-managed-runtime.md). No live storage or Kafka format changes. Refuse an older prototype before DDL. Its conversions need the assumptions and drain checks in [the previous installer](https://github.com/cookerpapa/pi-managed-agents/tree/47a17f8198e625b261299aa1102d2ece3c7afd23). Use that installer first on a drained, backed-up prototype. The separate legacy project has no in-place upgrade path.

Check fresh schema equivalence, repeat startup with existing rows, refusal of partial schemas, and the supported migrations. The previous installer can read a database initialized here.
