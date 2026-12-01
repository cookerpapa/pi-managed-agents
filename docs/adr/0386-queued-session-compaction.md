# ADR-0386. Accept manual compaction before Turn allocation

[ADR-0390](0390-serial-manual-compaction.md) specifies when a running Session may adopt the queued request.


[ADR-0387](0387-compaction-history-and-audit-only-history-edits.md) defines how the mailbox receipt, native transitions and applied summary reach Web, takeover and completion readers in the matched revision after v19.

The independent Session API commits a manual compaction command synchronously in the existing Session mailbox. Its tenant, logical Session and idempotency key determine a stable command ID. An idle command returns queued with null Run and Turn IDs. Claiming the mailbox head allocates its maintenance Turn. An active Session takes the command as a native manual compaction in its current Turn. A command arriving behind a writer that has already finished can be carried forward by the existing late-mail settlement.

Command mail is excluded from chat history, input placement, editing and navigation. The existing management connection nudges a running Worker; reconciliation repairs missed notifications. A started native command is identified by the same request ID. Projection of its native receipt marks command adoption in the same transaction. Only native compaction performs summarization. A command-only Turn ends on its native maintenance outcome, without a synthetic user prompt or model chat answer. Status reads track the stable command ID throughout allocation, native progress, Stop and takeover.

Stop on an unclaimed command withdraws it under the same Session row lock as claim. If a claim won that race the response identifies the actual Turn; the client may stop the dedicated maintenance Turn. A queued compaction withdrawal cannot cancel another user’s chat Turn. The native Task receipt also supplies the cold reattachment identity for a maintenance Turn without a chat submission.
