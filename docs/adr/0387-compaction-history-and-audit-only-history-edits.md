# ADR-0387. Observe manual compaction through Session history and retain history edits for audit

[ADR-0390](0390-serial-manual-compaction.md) supersedes the concurrent manual-summary placement behavior described below for the #52 serving candidate.


Accepted for the integrated #52 candidate. This revises command status reads in [ADR-0386](0386-queued-session-compaction.md) and the use of physical collection evidence in [ADR-0380](0380-session-history-retirement.md). The deployed behavior and the acceptance gates are tracked in the [cutover plan](../reports/independent-session-cutover-plan-20261128.zh.md).

## Manual compaction

Mailbox commit acknowledges delivery under the command ID. The committed native admission links that ID to the task and establishes adoption. Project the task's execution transitions into internal `messages` records under their original native and Kafka coordinates. Keep the native commit sequence and next object ID with the transition. On takeover Pi can resume selection or recognize the original terminal outcome. Reuse existing instruction, selected range, retry and summary records. Preserve their original identities and avoid duplicating the summary body. Ordinary text deltas continue to make zero PG writes.

An observer reports application only after the summary has entered the conversation. A task that finished generating a summary may still be waiting for placement. No-op, failed, cancelled and stale outcomes can resolve a command without a summary. The Session API supplies the command state in the opening snapshot and sends subsequent committed changes on the existing multiplexed stream. Use the command ID to correlate acceptance and outcome. Internal task transitions stay out of model input and chat navigation. A manual Fork can inherit a summary while the original Session retains ownership of the command.

Switch the duplicate-command check, maintenance completion, Worker recovery, command reads and Web together. Remove `turns.root_compacts` and the Web status polling when those paths consume the replacement facts. Independent control settlement observes the effective seal. Compaction adds no fields to the seal. The other consumers of `history_head`, including Fork and warm continuation, have their own migration and verification.

Recovery assumes the ordered committed history survives ordinary failures and legal collection. Reject an adopted command with no retained task and a selected checkpoint with malformed range or retry fields. An operator independently deleting the entire newest transition can expose an earlier, valid-looking state. The owner accepts this corruption boundary. No second copy of task progress is required to detect this intervention.

## Physical collection and Projector recovery

The edit transaction keeps its independent administrative record, changes the visible Flow and queues unreferenced data for collection after the existing grace period. Session reads use their visible segments. The Projector calculates ordinary recovery from the surviving projection and recoverable draft state and the broker's actual lower bound. It does not query `session_history_edits`. Remove the collector's maintenance of Kafka progress solely for that query. This accepts the operational assumption that loss or backlog lasting beyond Kafka retention is detected and addressed within the retention window.

The original draft-only fast-forward proposal used `max(brokerLow, min(P, S) + 1)`. Both P and S are inclusive source-log positions with coverage for their respective state. If no usable draft state survives, follow the existing retained-source rebuild for drafts. An independently known missing prefix of a still-needed draft remains a recovery error. Replaying retained records must preserve retired histories, fencing and external dispatch deduplication. Verify both an empty retained suffix and an overlap where physical collection precedes broker segment deletion.

[ADR-0384](0384-first-output-and-session-stream-multiplexing.md) and the [integrated cutover plan](../reports/independent-session-cutover-plan-20261128.zh.md#12-月-2-日统筹实施顺序) retain native execution replay from the broker floor. A shared text changelog may cover a quiet native commit without recording that writer’s Pi sequence. Whole-partition fast-forward is deferred.
