# ADR-0397. Observe and dispatch by Session

Accepted for the #52 target on December 7, 2026. The v64 implementation still uses the existing dispatch and control observation paths. This decision revises the ownership and progress rules in [ADR-0383](0383-observe-ordered-session-seals.md) and [ADR-0385](0385-sender-tool-admission-and-schedule-execution.md). The [implementation plan](../reports/independent-session-cutover-plan-20261128.zh.md#按-session-统一观察与派发) inventories the cases and defines the matched cutover.

## Ownership and order

Deploy one Session observer role with multiple replicas. Each replica hosts bounded, independent loops. A loop serves one logical Session at a time. Partition ownership routes work to a replica. Slow delivery for one Session can occupy its loop while other Sessions on the same partition advance. Idle loops release capacity. The replica retains a bounded execution-side binding cache keyed by tenant and Turn.

The Projector admits writer generations, appends ordered history with transaction-local `synchronous_commit=off`, and advertises recoverable observation bounds after commit acknowledgement. Its notification carries the logical Session and source position. The observer uses the notification to wake promptly and reconciles against committed facts after missed notifications, restarts and partition changes. The current Projector assignment and database incarnation certify an inclusive upper bound for PG observation.

The observer owns a durable progress position per logical Session and source log incarnation, expressed as Kafka partition, offset and a stable within-record ordinal. One partition ownership term is shared by its Session loops. The term changes on observer takeover. Worker writer fencing continues to govern output admission in the Projector. An observer transaction holds a shared lock on its ownership row through commit so takeover and cursor movement serialize. Cursor movement also requires the stored position to equal the expected predecessor and be strictly less than the next eligible fact.

Observer replicas advertise their short-lived membership in PG and deterministically assign the source partitions over that live membership. The owner lease and its term grant admission during membership changes. A replica that no longer has a partition stops reading new facts for it and drains accepted handoffs while renewing the lease. Periodic discovery scans certified pending facts independently of notification delivery.

The shared PostgreSQL notification channel carries one advisory position per tenant and Session in each 25 ms Projector batch. The batch keeps the greatest offset for each Session. Observer replicas discard hints outside their owned partitions before doing database work. The owner coalesces hints over 100 ms and wakes the named Session when a certified projection bound covers the hinted position. It refreshes the bound as needed. Membership renewal and partition-wide discovery run on the 1.5 second periodic sweep. Bounded hint buffers and a full Session pool may defer work to that sweep. The Session cursor and the ownership check still govern admission.

When Kafka retention advances the replay start, observation still scans retained PG facts between the cutover position and the certified upper bound. Each Session continues from its own durable position. Kafka retention defines the replay window for facts still awaiting projection.

The loop dispatches workspace tools and MCP calls through in-process execution handlers. It also handles Session commands, input adoption, terminal seals, Stop and prune through in-process control handlers. Keep untrusted file and shell work in the fixed Guest. Resource management owns physical sandbox allocation and retirement. The HTTPS completion endpoint delivers Guest results to the original Worker reply Topic for Pi settlement.

## Durable decisions and external effects

For PG-only control effects, apply the mutation, retain its existing operation receipt where applicable, and move the cursor in one synchronous transaction. Use stable operation IDs for repeated commands. Observing an adopted input and observing a terminal seal retain their existing ordered business semantics.

For hosted external effects, including MCP, commit the dispatch decision and cursor synchronously before sending. The Session loop waits through the handoff boundary or a classified dispatch failure. The accepted command runs and returns its result through the original reply route.

The observer runs the current ordinary tool handlers and MCP client locally. A current ordinary handler crosses its boundary when the registry invokes it. The MCP boundary is the transport sending the `tools/call` request body. A retained ordinary version can still run at its immutable HTTP endpoint. Its handoff is the transport sending that one request. Final results and failures use the original operation and Worker reply topic. Transport loss after submission preserves the unknown-outcome rule.

While the reply deadline remains open, a transient Kafka publish failure can resend the encoded result on the same operation and topic. Reply publication retries never invoke the tool again. An observed Session command with a definite mail-admission refusal records the tool error with its cursor. A reserved fault-seal identifier leaves earlier admitted commands eligible until the observer settles the seal.

A synchronous observation commit covers the earlier projected fact on the same PG WAL history. Discard observation bounds when PG reconnects or the Projector changes assignment, then obtain fresh proof before releasing dependent effects.

On graceful handoff, the outgoing replica stops claiming and finishes the in-flight dispatch boundary before relinquishing its ownership. On abnormal handoff, the new term prevents the old replica from claiming further work. A hosted dispatch whose cursor already committed remains unknown on recovery. The successor resumes after that decision. The previous request may still have been sent or may reach its destination.

A workspace handoff already sent by the observer can reach resource management after the original Session has switched Flows. When preparing its first binding, the resource manager uses the original Turn's frozen grant. For a retired Flow, the retained workspace intent's delivery scope establishes the relationship between that Turn and Session. The original operation keeps its reply and cancellation identities.

The v76 observed workspace execute path advances its Session cursor after the Guest acknowledges admission or a bounded failure has been reported. One pending handoff row records the source position, original operation, attempt count and the pinned physical Guest before submission. The successor can retry the same operation on that Guest. Guest admission retains a receipt through the original deadline, including after the process exits. Observer term and replacement completion credentials can change on retry while the execution identity and payload remain fixed. A missing pinned Guest or ambiguous exhausted handoff reports an unknown outcome. A known pre-submission failure reports that execution did not start. A maximum of three attempts, thirty seconds per attempt and the original deadline bound the wait. Final tool results remain asynchronous.

The fixed Guest keys ordering by logical Session and source log, checks the full source position, and records the highest observer term it has admitted for that Session. A valid command from the new term establishes that term at its target. A subsequent command from an older term is rejected there. This permits the old command to arrive first, or to reach a target that has yet to observe the new term. External MCP servers may lack this platform fencing mechanism, so uncertainty after dispatch remains governed by the same best-effort policy. Keep the original operation and physical boot identities for exact tool cancellation.

## Matched installation

Qualify admitted fact retention, observer ownership, Guest admission, reply routing and control settlement together. The drained cutover proves the old route and observation work through a fixed source boundary before enabling the new observers. Retire direct Projector dispatch and the displaced standalone Tool host and Session command executor after that boundary. The observer role takes over the existing command, maintenance and catalog publication ports used by the cutover.

The installation records one cutover position per source partition. Projector, command and tool processes read that same installation decision at startup. The matched installer takes it only after old writer and dispatcher drain, checks the old Projector's processed positions and the old control observer's pending facts, and verifies the source identity and ends again before commit. An empty topic starts at zero. After cutover the Projector continues serving its existing history and transport ports, with unified delivery and control settlement owned by the observer role.

Starting with v67, a completed cutover is required for serving. Migration uses the old checkpoints once to validate a previously drained installation. It then retires the partition settlement functions and their checkpoint table. Historical Agent inputs below the recorded cutover remain visible, and newer inputs use their Session observation position. The command manifest and durable reply publisher run in the observer process. The cutover regression starts the predecessor from a matching v66 image. Source for earlier loopback studies is available through their recorded Git revision.

From v67 through v81 the Projector stored the delivery descriptor on a separate
admitted tool intent row in the same commit as the native task. The descriptor
retains the original delivery scope, reply route and version selection. The task
owns the arguments. Native cancellations and delegation recovery references have
their own source positions. Intents admitted before observer cutover have no
delivery descriptor. The enabled observers start after the verified drained
boundary.

The v82 Session projection stores ordinary Tool admissions alongside the matching
Task updates in the `pi.native` row for that commit. Each admission retains its
native write ordinal, operation identity and original delivery descriptor. An
indexed metadata header identifies candidate commits for observation. Within a
commit the observer compares the cursor with each action's ordinal and advances
one action at a time. The original native writes, arguments and dispatch
guarantees retain their separate meanings. The drained upgrade moves existing
ordinary admissions into their native commits and removes their physical rows.
It preserves the original position and the absence of a delivery descriptor on
historical admissions.

## Projector batching and native fetch

The independent Projector image builds the existing partition-queue binding against the pinned upstream librdkafka sources. The image verifies the official client's transport capabilities, the native queue interface and the Node ABI before enabling partition-local reads. The same native consumer continues to own group assignment and recovery. The upstream Node binding and the other serving roles retain their existing installation contract.

Group consecutive history appends inside the existing projection transaction. Each row retains its Flow, native commit and ordinal, and Kafka source position. Split a group before an operation that inspects written history or changes other state, and before another append uses the same tenant, Flow and commit sequence. The existing conflict and replay rules apply to every row. Keep asynchronous acknowledgement on the Projector and the observer's synchronous admission transaction. Verify the native reader and SQL changes separately on the same preloaded workload before accepting the combined candidate.
