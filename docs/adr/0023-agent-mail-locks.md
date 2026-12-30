# 23. Lock the endpoints of an Agent message

Accepted 2026-12-30. Refines [platform commands](0010-platform-commands.md) within the existing [family boundary](0017-agent-directory.md).

Ordinary delivery previously took the root fencing row even for two siblings. That serialized unrelated pairs and made a root history cleanup delay their mail. The [comparison](../performance/runtime-study.md#independent-deliveries-within-one-family) found contention even with independent command claims.

Resolve the address once within the family. Hold membership, lock the sender and resolved recipient fencing rows in UUID order, then check current availability, retirement and workspaces. A root addressed as a participant is still locked. Creating a child still locks the root and parent. An absent address fails that delivery. A later creation cannot retarget it.

This relies on immutable parent and name assignments. An ancestor edit locks and rechecks all affected members before accepting the edit. An affected recipient awaiting deletion cannot accept mail. Delivery to a surviving recipient during a history change retains the existing mailbox and wake semantics. Preserve atomic command claims, delivery and result recording. Revisit locking before introducing moves or name reassignment.

Refresh the SQL functions on existing installations as well as fresh databases. For rollback, reload the preceding function definitions after draining pending commands. No history or message migration.
