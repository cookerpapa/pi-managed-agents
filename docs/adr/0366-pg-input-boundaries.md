# ADR-0366. Adopt Session mail at execution boundaries

[ADR-0391](0391-session-mail-adoption-and-work-scoped-stop.md) revises the follow-up selection boundary and the public read receipt for the matched cutover. The paths and measurements below describe the earlier candidate.

[ADR-0390](0390-serial-manual-compaction.md) retires the physical native Inbox payload in the serving candidate.

[ADR-0367](0367-worker-steer-hints.md) supersedes the unconditional PG check at ordinary tool boundaries.

The #52 candidate keeps pending human and agent input exclusively in PostgreSQL. Editing, promotion, withdrawal and ordering are Session transactions. A boundary selects at most one eligible message in queue order. Native initialization or idle continuation admits the first input directly. A normal completed tool round may place a steer. After Pi settles the current native run, an idle continuation may adopt either kind of pending mail. Stop, reset, terminal tool controls and ordered writer closure retain their existing semantics.

Reuse Pi Durable 1.0.0's public generation hooks and transaction API. Append the canonical user entry, create its placed submission with the original request ID, and attach it to the active generation's inputs in one commit for a steer. At idle use Pi's direct submission path. Never publish a native queued submission for external mail. Preserve Pi's own maintenance writes. Represent an empty native Inbox by its document coordinates on the existing Flow, retaining a PG payload row only while Pi has internal items.

PG reserves a selected message before native publication. Projection of the formal entry and its request ID confirms placement. A withdrawal during a reservation waits for its outcome. The ordered fault seal releases any unplaced reservation, honors requested withdrawal, and makes the Session eligible for a successor in the same transaction. A placed steer retains its generation boundary so that recovering the same generation cannot adopt a second steer there. PG notifications direct the scheduler to wake a Worker for a ready Session. An active Worker checks the indexed PG queue at its native boundary, even if an arrival raced a management connection outage. Late arrivals after the final check remain eligible through the existing Session close transaction.

Verify withheld and withdrawn messages never reach Kafka, one ordered steer per tool round, follow-up after final, normal and fault cutoffs, restored model context, queue editing, and empty-document recovery. Preserve the production release gate under #48.


Pi source verified at the pinned 1.0 commit: [tool and final boundaries](https://github.com/earendil-works/pi/blob/a13d35a742c6ef8462812a28fbe1d8c8b7431c32/packages/durable/src/harness/generation.ts#L598-L641), [native placement and maintenance ordering](https://github.com/earendil-works/pi/blob/a13d35a742c6ef8462812a28fbe1d8c8b7431c32/packages/durable/src/harness/inbox.ts#L65-L109), and [idle admission](https://github.com/earendil-works/pi/blob/a13d35a742c6ef8462812a28fbe1d8c8b7431c32/packages/durable/src/harness/submissions.ts#L148-L206). The adapter uses public hooks, documents, entries and transactions. Pi still publishes its own empty document identity at initialization and its internal queued maintenance writes. Cloud mail produces no native queue document or queued submission.

[Candidate acceptance and performance evidence](../reports/pg-input-boundaries-20261126.md).
