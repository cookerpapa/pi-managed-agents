# ADR-0390. Run manual compaction at a settled chat boundary

In the #52 serving candidate a manual command stays in the Session mailbox until the Worker reaches the end of the current tool round, the end of a text answer, or an idle Session. The management hint only marks pending work. After a tool round the Worker lets Pi settle the foreground generation, including its original tool results. It then runs the native manual compaction on the idle conversation before accepting more chat. Completing compaction ends this Turn. New input may start another Turn. An explicit Stop takes precedence.

Pi CLI 1.0 stops its foreground operation before manual compaction. The cloud contract lets an already dispatched tool round finish first. This supersedes the concurrent command admission in ADR-0386 and the pending-summary path in ADR-0387. The SDK's native idle write commits the summary to the ordered Session log. The Worker retains the original command ID, selection and retry evidence for takeover. A command reserved before Pi adopts it returns to the mailbox on ordered writer loss. A replacement can recognize an already adopted command in native history.

The native compaction task checkpoint owns the selected range. History projection keeps it with the task transition. A drained #52 upgrade retires the earlier separate range record and its corresponding column and index.

External input remains in the Session mailbox. Empty native Inbox document coordinates are enough to reconstruct Pi's storage shape. A drained upgrade requires all previous pending native writes to have settled. The serving projection rejects a nonempty Inbox rather than acknowledging an unsupported write.
