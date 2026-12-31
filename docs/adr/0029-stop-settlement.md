# 29. Let the lease owner settle an accepted Stop

A deferred terminal callback could release the writer before Pi finished aborting. Pi also deliberately retains queued inputs submitted with `onAbort: "keep"` and leaves queued writes alone. Waiting for all receipts then exhausted the Worker's cleanup deadline even if no work was running.

Serialize Stop with ordinary settlement under the Session lock. Once Stop wins, terminal triggers still record adoption and interruptions. Only the current owner can finish that running Turn, after the Harness has no active tasks or wake, cancellation writes have reached PostgreSQL and the Turn, epoch and unexpired lease still match. An unclaimed Turn can stop immediately only without tasks, reservations or outstanding receipts. A failed owner leaves the same Stop for fenced recovery.

Cancel an unplaced automatic summary with Pi's public submission abort while the writer still holds its lease. Require the completed root threshold compaction Task, its result and request key and the matching queued Inbox write. Preserve placed summaries. During a drained upgrade requeue a paused Session's last stopped Turn if a matching legacy summary still needs cancellation. This preserves the original Stop and continuation identities. A Worker checks idle inherited summaries before starting new work as well.

For each remaining receipt check the root queued input, matching Inbox steer, keep flag, request and message IDs, source and sender against the actual non-user mail. Return sending reservations to pending, withdraw unadopted user mail and keep the original Pi receipt for adoption on continuation. No unknown or placed submission qualifies. Use the same checks for idle history edits and collection. Trimming preserves the pending mail and Inbox, while retirement releases both for collection.

Upgrade the settlement functions, Workers, history API and collector together. Drain before rollback. Older code can strand retained submissions again. No Session log format change is needed.
