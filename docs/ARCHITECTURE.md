# How a message becomes work

A Session represents one managed agent. A Turn is the unit of scheduling. One Session has at most one active Turn, and a single Turn can handle several messages. A child agent has an independent Session.

1. **Accept mail.** The API stores the message in PostgreSQL. An idle, eligible Session gets a queued Turn in the same transaction. A busy agent can pick up steer and follow-up mail in [bounded batches](adr/0028-bounded-mail.md) at Pi's input boundaries. Each lease tracks one root mailbox. A native receipt releases only the reservation with the matching request ID.
2. **Claim work.** The scheduler prefers a warm Worker, then [packs claims](adr/0025-worker-drain.md) onto occupied Workers with available slots. Only a [running Turn may hold a lease](adr/0026-turn-lease-invariant.md). A Worker locks the Session and Turn in PostgreSQL. Changing the Turn from queued to running triggers the lease grant. Missed notifications are recoverable from durable state.
3. **Run Pi.** The Worker drives Pi Durable. Direct mode writes to PostgreSQL. In Kafka mode, each Worker shares a producer across its Sessions. Acknowledged text can appear as a provisional preview. Viewers of the same Session on one API replica share [bounded preview refreshes](accounts.md). A Session blocked on [local storage growth](runtime.md) can request an earlier batch renewal to check whether it can replace its view. During a prolonged stall, waiting Sessions share partition progress reads and stagger their subsequent renewals.
4. **Project commits.** In Kafka mode a Projector checks the Session’s topic binding and writer epoch and applies ordered batches to PostgreSQL. Native state and the partition cursor commit together. A replacement Projector [reads all newly assigned positions together](performance/cold-projection.md#assignment-and-recovery-2026-12-31) and resumes each partition from its own cursor. The database can recover a lost asynchronous tail while those records remain in Kafka.
5. **Settle.** A receipt with an Entry marks mail as read. On normal completion a deferred trigger clears the lease and can open the next Turn once native tasks and reservations finish. After [Stop](adr/0029-stop-settlement.md), a running Turn keeps its lease through native cleanup and projection. Only the current owner can settle it and return the unadopted reservations. [Pause identity and failure cleanup](adr/0032-pause-cleanup.md) also cover membership restoration and a queued background summary left by a failed generation.

## Agent discovery

The [directory](adr/0017-agent-directory.md) uses the existing sibling index to read direct children. A live Worker checks family membership when resolving the requested parent. The web client reads only its own roots, selected path, expanded pages and referenced agents. Tree expansion never grants delivery rights or changes which descendants retire with a history edit.

## Recovery and external effects

A [planned drain](runtime.md#drain-a-worker) withdraws a Worker's capacity while its active Sessions keep running. A sleeping Session can hand back its lease through the existing parking path. Until the operator seals an empty Worker, it can resume taking claims.

When a Kafka Worker loses its lease, the fence publisher orders a newer epoch in the same partition. Projecting the fence retires the old writer and requeues unfinished work. A replacement Worker can recover the accepted history. A preview alone can disappear after failure.

[Platform commands](adr/0010-platform-commands.md) such as creating a child are staged during projection. The scheduler applies the database change and records its reply in one synchronous transaction. [Agent mail](adr/0023-agent-mail-locks.md) locks the sender and recipient in UUID order. Delegation still locks the family root.

[Sandbox commands](adr/0009-sandbox-delivery.md) have a separate delivery path. The execution service consumes a one-use number and checks admission for each command. The resource manager [checks the mounts](adr/0022-guest-mount-check.md) through the [resident Guest process](adr/0021-resident-guest.md) before activating or restoring service in PostgreSQL. The same connection handles all four workspace tools. It serializes managed mutations of the same file across Sessions. A lost reply can leave the result unknown. Recovery cannot infer that a shell command never ran. Persistent workspace files live outside disposable compute.

[Application previews](adr/0013-application-preview.md) open from a confirmed tool result on an isolated origin. Browser requests use the authenticated sandbox channel to reach the original allocation. They never renew compute or enter Pi history.

[Session management](adr/0014-session-management.md) reads the retained history ranges for search, export and usage. [Search](performance/history-search.md#shared-history-2026-12-31) checks each shared Entry once per page, then restores the individual visible Session hits in the same snapshot. Manual compaction uses an ordinary leased Turn. The Worker calls Pi's compact API once or resumes an active native Task after handoff. A terminal Task triggers settlement and pending mail can start the next Turn.

For a history edit spanning multiple Sessions, PostgreSQL waits for all their fences before changing visibility. At commit it [checks each affected request once in UUID order](adr/0018-history-collection-and-receipts.md#concurrent-settlement), even when partitions receive the fences in different orders. Edits require idle Sessions. Trimming history clears interrupted input references through the existing index on completed stopped Turns and retains the Turns for retries. For native IDs and tags, SQL reads a metadata projection that tolerates escaped control characters in unrelated text. The original serialized records remain intact.

[Scheduled collection](maintenance.md) runs outside the request path. Kafka protects the recent week and the unprojected tail. PostgreSQL can collect unreferenced history on the next idle pass after settlement. The job [rotates among released sources](adr/0024-history-sweep.md) between short transactions and checks internal gaps by Entry ID. Small releases can use more transactions within the default sweep time and row limits. It [keeps edit receipts](adr/0018-history-collection-and-receipts.md) for at least seven days for retries. The resource manager independently expires each Turn's sandbox use.

The same sweep removes [automatic compaction Tasks and their write receipts](adr/0027-compaction-collection.md) together after the last reader releases the summary. The Session keeps its allocated ID guards.

## Internal usage estimates

The private model gateway publishes observations on a separate Kafka topic. An optional [Metering role](model-gateway.md#metering-and-reports) stores upstream attempts and interruption markers in its own PostgreSQL schema. It commits the batch before acknowledging Kafka offsets. Workers and Projectors never wait for it. Forks and history edits leave these estimates unchanged.

[Sandbox preparation and reconciliation](adr/0034-sandbox-budget.md) bound database checkouts separately. Expiry scans keep running while slow operations wait. A [workspace lock](adr/0033-storage-coordination.md) protects initialization, file publication and removal at the storage pool. [Cube retirement](adr/0035-cube-deletion.md) also requires exact physical confirmation. Keep deletion evidence until settlement commits. The resource manager commits allocation transitions to the platform database. A trigger records [sandbox service periods](adr/0020-sandbox-service.md) in those transactions. Reports multiply the requested time overlap by the capacity and rates captured at activation. Releasing an idle sandbox stops shared compute while keeping the workspace.

[Runtime settings](runtime.md) · [Design decisions](adr/README.md) · [Repository transition](adr/0012-managed-runtime.md)
