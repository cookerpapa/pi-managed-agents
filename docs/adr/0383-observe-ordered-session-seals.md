# ADR-0383. Observe ordered Session seals from the control plane

Accepted for the #52 matched cutover. This revises the coupled boundary transaction in ADR-0378 and the corresponding part of ADR-0379. PostgreSQL remains the authority for mailbox admission, leases, claims, schedules and resource authorization. These control transactions retain synchronous durability.

The v64 implementation follows this decision. [ADR-0397](0397-session-observation-and-dispatch.md) defines the next #52 target for observation ownership, progress and tool dispatch.

## Projection and presentation

All PG transactions materializing the ordered Session Kafka log use transaction-local asynchronous commit. The Projector awaits logical commit and preserves partition order. A pure stream delta makes zero PG writes. A display description, empty coverage marker, tool result or cancellation description does not select a PG durability mode. The Kafka dispatch grant remains a separate prerequisite for an external effect. Reconstruction cannot reissue that effect.

An effective seal appends one immutable history row per Turn and writer. Freeze any uncovered visible assistant text for an interruption in the same transaction. The first valid boundary in source order wins under the existing Stop and cancellation rules. Late boundaries can be recorded separately for diagnosis. The Projector immediately fences the sealed writer, even while its control lease is still open. A cold view must enforce the same cutoff and retain the ability to reconstruct earlier accepted history.

A seal addresses the original fencing generation. Closing generation 7 never allocates generation 8. Both normal finish and forced closure can target 7; only the first valid seal can change its state. A resumed Turn can span generations. Admission of ordinary output after takeover is reconstructed from logical Session history, including closed state, without a live lease lookup. [ADR-0384](0384-first-output-and-session-stream-multiplexing.md) selects implicit activation on the first real output of the trusted, claimed Worker.

A browser subscribes before reading a PG snapshot. Give one Kafka record's successive presentation events distinct source coordinates (topic, partition, offset and event ordinal); preserve logical message/block identity and any replacement or coverage boundary. Duplicate replay and reconnect must neither repeat a visible fragment nor discard uncommitted text. A presentation cursor is not a browser receipt. Switch snapshot, SSE resume, stream-cache reconstruction and their readers together before retiring the old display numbering.

## Observing and settling

An assignment may advertise an inclusive `throughSealOffset` only after every required earlier source effect on PG has completed in order in the current recovery epoch. A new assignment or uncertain database connection invalidates its previous proof. An observed maximum row, the broker end and a Kafka group commit each answer a different question. None alone certifies this prefix.

Reuse the current management/wake path. The hint carries topic, partition, an assignment identity unique across process boots and reassignments, and the inclusive seal position. Coalesce same-assignment hints by partition. An initial 200 ms window starts with the first hint and is not postponed by subsequent offers. At startup and roughly every 1–2 seconds the control component independently pulls current bounds from the ready owners, including quiet partitions. The last hint may be lost and the producer may stop immediately afterwards. Reconstruct the latest certified seal on cold ownership so this pull still works with no new traffic.

The private Projector management read returns the assignment ID, inclusive retained replay floor, inclusive effective seal offset (nullable), and the PG postmaster start time in epoch microseconds. A pull validates that PG incarnation once for all local partitions. A receiver must verify the same incarnation in its settlement transaction and must not bridge a gap between its settled position and the advertised replay floor. A new or returning owner rebuilds this bound by encountering effective seals in source order.

For each advanced partition, use the existing partial index on effective seals to read `(lastSettled, throughSealOffset]` in source order and bounded pages. Read tenant, logical Session, Turn, sealed writer, fencing token, seal ID/outcome and source position. The existing history uses the physical Flow in `pi_session_id` and the logical Session in seal content. Validate the original writer and generation while locking the control rows. Normal termination settles the Turn; fault handoff releases the old lease and makes the same Turn claimable. Claims grant the new epoch in their own synchronous transaction. Duplicate and stale notices cannot release the successor. Preserve Stop semantics, mailbox settlement and next-Turn eligibility across the observer delay.

The observer records control progress per topic and partition in the **same synchronous PG transaction** as the lease, Turn and mailbox changes. Serialize concurrent sweeps for that partition. Advance only through successfully settled or definitively already-applied seal rows, never past a skipped lock, failure or an unproved hole. Preserve an unobserved seal across prune and physical GC. This cursor advances on control settlement, independently of ordinary history writes. No extra event broker or per-message outbox is required.

## Recovery and implementation order

PostgreSQL redoes its own durable WAL. After PG is writable the existing Kafka partition owner revalidates PG state, captures a fixed recovery target and restores missing projections and fencing views. The process may remain alive across a network interruption. Invalidate hints on uncertain connections, including idle disconnects; regaining a Kafka assignment or a PG socket alone does not establish readiness. Release dependent scheduling and new external effects only after the required partition is safe. The durability argument for an observer committing after an async insert assumes the same PG WAL history; splitting these stores or promoting a replica that lost acknowledged control writes needs a separate failover contract.

Integrate from the #52 serving entry. First establish cold fencing and ordered-prefix proof across loss of PG and partition ownership. Replace native handoff and terminal readers that currently require a mutable Turn or an already-released lease. Then switch async projection, control settlement, claim/readiness and GC together; remove the former settlement path. Test the matched installation, browser reconnection and on-disk PG crash before rollout. [Implementation and verification matrix](../reports/independent-session-cutover-plan-20261128.zh.md) · [PG recovery semantics](https://www.postgresql.org/docs/17/wal-async-commit.html) · [LISTEN startup reconciliation](https://www.postgresql.org/docs/17/sql-listen.html) · [Controller workqueue coalescing](https://pkg.go.dev/k8s.io/client-go/util/workqueue).

Before the independent observer cutover the serving candidate projected a terminal history head from the accepted Pi state while the Turn is still open. It inserts the effective seal before releasing the lease. Through v30 the synchronous boundary transaction committed both phases together. A cold Worker obtains its sequence from the effective seal and reconstructs presentation and model-task positions from applied Pi storage commits. v30 replaced the native handoff package; v31 splits history projection from control settlement.

The v18 collector defers a due Flow while its current writer has an effective seal without matching control settlement. A settled fault detaches its old writer. A terminal Turn that retains its writer must match the recorded seal identity and position. This guard is also applied when selecting the next due Flow.

The serving scheduler observes the certified bounds of its colocated partition
owner through the existing management read. Each owner has a scheduler. A seal
hint schedules a sweep; the independent timer recovers missed hints on a quiet
partition. Only the observer changes control ownership. The v31 candidate holds the logical
Session lock while choosing between Stop and the effective boundary. A Stop
arriving after effective normal termination cannot cancel that Turn. A Stop
between fault closure and settlement still targets the successor of the same
Turn. Both the projected outcome and its original source coordinate are
immutable during the observation delay.

The #52 cutover requires Session fencing for projection admission and closure, including cold recovery. The control observer owns Turn and lease checks at settlement. The [work-scoped Stop and receipt contract](0391-session-mail-adoption-and-work-scoped-stop.md) extends range observation to input placement and control intents. Removing the remaining control reads and locks from the Projector is tracked in the [cutover plan](../reports/independent-session-cutover-plan-20261128.zh.md#projector-按会话代际投影待实施).
