# 24. Rotate released sources during a history sweep

Accepted 2026-12-30. Extends [history eligibility](0018-history-collection-and-receipts.md).

The hourly job keeps its 512-row cleanup batches. Start each invocation at a randomly selected source to avoid always favoring low UUIDs when the budget runs out. After each committed batch, try higher UUIDs first and wrap around. Keep the cursor in that process only. The next transaction still discovers eligible sources from completed edits and skips locked and active Sessions. Losing the cursor changes only the order. No cross-run starvation bound is promised.

Use the existing Entry primary key for descending candidate selection and for checking the bounded intervals between retained ranges. Both the merge and its trigger must see no root Entry in any gap. Preserve the other-source overlap check, live-reader references, Task and Submission rules, idle checks, repeatable-read isolation and synchronous commit.

Refresh the SQL helpers and replace the history job between invocations. To roll back, restore the earlier job and helper definitions. No schema data conversion, new service, index or change to the seven-day receipt and Kafka policies.
