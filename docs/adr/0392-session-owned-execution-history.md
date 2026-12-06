# ADR-0392. Keep execution history in Flows and scheduling in Turns

Accepted for the #52 candidate. A Session has at most one unfinished Turn and one open writer generation. Its visible history is a set of physical Flow ranges. The coordinates of a Pi entry and the source log position identify history independently of its producer's scheduling ticket.

The Projector accepts a Session generation, appends its native records and records its first effective seal. A fault closes the generation; the next generation can continue the same work. A terminal seal ends that work. The control observer resolves adopted input by its stable input ID and resolves a seal by its logical Session and fencing generation. It updates the matching work, lease and observed partition position in one synchronous transaction. A stale or repeated fact cannot settle different work.

Recovery uses the fault seal as its upper bound. The preceding terminal seal in the same Flow separates an earlier completed execution from the interrupted one. Other fault seals within this interval preserve multiple handoffs. Read the visible compaction marker, its retained entries and the native facts needed by active objects. Worker configuration belongs to the claim. Projector admission and history reads do not derive authority from a Turn row.

A Web history position addresses a visible record in a Session's history. A manual Fork needs a quiescent source Session after normal completion or Stop and a committed, visible, eligible anchor. Inherited entries keep their physical coordinates. A branch subagent created by an active parent freezes the model-request cutoff and has a separate admission rule. A Session history edit does not create schedulable work.

The cutover removes the scheduling column from the physical messages table. Renaming it, copying it into each payload or introducing a per-message mapping would preserve the old dependency. Upgrade, source replay, duplicate seals, active tool handoff, Stop, cold loading, shared history and GC require combined acceptance through the serving entrypoints.

During cold assignment, a retained source suffix and the shared draft log must cover any draft-only first publication. If both prefixes are unavailable and a Session still exists in that partition, recovery reports the gap. An empty partition namespace can resume at its broker floor.

## Session and Flow identifiers

For the independent schema, `session_id` denotes the logical Session used by the client and the mailbox. `flow_id` denotes the physical history branch. Keep `user_or_agent_messages.session_id`. Rename the existing `turns.session_id` and `messages.pi_session_id` columns to `flow_id` when migrating their readers and writers together. The former records the Flow bound at claim. The latter identifies where the record was written. The decision preserves the existing foreign-key targets and requires no additional Session column on each Turn or message. Native Pi and wire identifiers require their own consumer review. The v39 matched installation applies both physical column renames.

## Continuation-only forks and source record positions

The matched Session API addresses a visible row by source Flow, Kafka topic, partition, offset and a deterministic slot within the record. Bind a browser cursor to the logical Session and current writable Flow. Native visible entries use their original ordinal. Frozen interrupted text uses a reserved slot at its effective seal. A manual Fork inherits up to the clicked row; a managed branch inherits up to the original Pi request cutoff entry. Ranges pin these positions and copy references to ancestor segments. Pi object IDs used during reconstruction remain native. Managed children retain their originating call Flow, entry and tool block. Manual Forks are independent roots. Their history, receipt idempotency and lifetime survive removal of the product source link. Retain one title on the public Session, one encoded position on a pending prune, and the existing operation receipts. Stop closes user admission until observation; Session locking serializes delivery order changes with its mail cutoff.

## Web history positions

The historical v39–v51 positions bind the logical Session and its current writable Flow to a record on a visible source Flow. Native records use their commit sequence and ordinal. Frozen interrupted text uses its seal's source topic, partition and offset. Manual Fork checks quiescence at mutation time and pins the visible prefix, including a selected interrupted reply, independently of scheduling identifiers. Stop and fault seals retain uncovered text under the existing rules.

## Elastic compute and tool completion

The control-side Turn freezes the logical Workspace, directory and allowed tools. The physical environment follows [binding-time selection](0394-observed-compute-and-session-defaults.md#environment-selection-at-binding). Execution selects the currently authorized physical instance for each fresh command. Completion carries an opaque identity of the instance that actually handled the command. A confirmed change is included in the canonical tool result on both success and command error. The initial model context describes the selected directory and sandbox type.

Cancellation uses an operation-specific target, including its original Guest boot. A cold cancellation requires evidence of that exact operation before sending a cancel. A transport failure after submission leaves the outcome unknown and never starts the operation on another Guest.

## Independent Session transport

The control admission issues a single Turn ID. A Worker claim or handoff carries that same ID. A Session publication identifies its tenant, logical Session, Turn, writer incarnation and fencing generation. Native object IDs, command IDs, operation IDs and original Guest cancellation targets keep their own identities. Only typed addressing metadata is compacted. Model content, tool arguments and Pi Storage writes are opaque to this change. The maintained family SDK can use its own internal attribution structures at the adapter boundary. The independent wire rejects the preceding duplicate-address format.

The matched cutover drains all writers and settles history before removing the old source prefix. Kafka source offsets already present in retained history continue to identify the same partition and position. Personal directory authority belongs to the installation and MCP connection records. History can reconstruct the declarations and prompt sections shown at a model request. The live account directory can also change while every Session is idle.

### In-process execution identity

An independent Session's work is identified by its Turn throughout the in-process execution path. A family publication can additionally have a distinct root Run. Shared code that needs the owner of a family operation selects the family Run when supplied and otherwise uses the Turn. The independent decoder, claim and tool-origin records never manufacture a second work ID. The original operation UUID, return address, Session fencing generation and source log position retain their separate roles.

### Skill reads at the original request

The assistant proposal preserves the arguments returned by the model. Before Pi commits a Skill read intent, the Worker resolves its name against the Skills shown at that generation's request cutoff. An explicit version must also occur in that selection. A replacement Worker uses the same native history and cutoff. The executor checks the named version's tenant and publication when reading its package. Subsequent model requests render the current installation directory. These rules use existing Pi history and require no Turn snapshot.

## v48 independent execution scopes

The independent installation exposes one work identity, `turn_id`, in `public.active_execution_scopes`. Shared readers select the identity of the configured installation. The family installation still has separate Run and Turn identities. Both retain tenant, Session, physical writer, fencing and workspace checks. Drain writers for the matched view change and retire the disabled `public.subagent_supervisor_requests` table with RESTRICT. The independent Session command service owns child registration and delivery.
