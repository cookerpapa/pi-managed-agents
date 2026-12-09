# Architecture

The #52 target after v64 gives each logical Session one ordered observation loop inside a replicated observer service. Projector history remains asynchronously committed. The observer owns synchronous control settlement and external dispatch admission, while the fixed Guest owns sandbox execution. [Session observation and dispatch](adr/0397-session-observation-and-dispatch.md).

The v82 Projector stores ordinary Tool admissions in the `pi.native` row for the same Pi commit. Partial indexes find commits with delivery metadata. The observer reads each action by its original source offset and native ordinal. Session history and Worker recovery derive the same admitted calls from the native rows. [Session observation and dispatch](adr/0397-session-observation-and-dispatch.md).

Guest Tool previews pass through Tool Completion to the #52 Projector that owns the Session partition. The Projector matches the current writer's work and routes the preview to the tool card under its adopted opening input. Session API relays it over the existing multiplexed connection and browser SSE. Previews are disposable HTTP observations. Formal Tool results retain their existing Kafka and PostgreSQL path. [Session streams](adr/0384-first-output-and-session-stream-multiplexing.md#public-session-streams).

The v80 candidate reconciles the independent Session history page and the live draft by Kafka source position. Seal payloads retain the terminal event sequence for presentation and handover. Ordinary history writes carry no display coverage counter. [Native Flow history](adr/0398-native-flow-history.md).

The v79 candidate accepts fresh upload tickets and retires the saved-attachment reuse operation. Downloads and collection use attachment references keyed by the native message position. Physical history deletion releases those references. [Native Flow history](adr/0398-native-flow-history.md).

The v78 candidate retains mail identity, input presentation and attachment references inside message content. Projection appends this metadata with the original Pi value. Navigation extracts previews from visible input history, and attachment downloads and collection use the retained references. [Native Flow history](adr/0398-native-flow-history.md).

The v77 candidate records the admitted Session fencing generation on each history row. Projector cold admission uses effective history boundaries. The control observer settles a seal against the original lease by Session and generation. [Native Flow history](adr/0398-native-flow-history.md).

The v76 candidate advances a Workspace execute position after Guest admission or a reported bounded failure. The pending handoff pins the original Guest, and the Guest retains the admission receipt through the reply deadline. Hosted external dispatch continues to commit its observation position before sending. [Session observation and dispatch](adr/0397-session-observation-and-dispatch.md#durable-decisions-and-external-effects).

The v75 candidate recognizes late first sandbox bindings by the original Turn's workspace intent and delivery scope after a history cut. The resource manager applies the frozen workspace grant. [Session observation and dispatch](adr/0397-session-observation-and-dispatch.md#durable-decisions-and-external-effects).

The v74 candidate locates context boundaries by the stored compaction and reset roles and decodes the original Pi head. Retained world document addresses are derived from native creation and retirement history. [Native Flow history](adr/0398-native-flow-history.md).

The v73 candidate derives the next Pi object ID from retained history at the seal. The model still loads its context from the latest visible compaction or reset. [Native Flow history](adr/0398-native-flow-history.md).

The v72 candidate stores the Pi Agent Document ID with the configuration text in `pi.agent` history. Configuration lookup uses the Flow and native position through a partial index on the role. [Native Flow history](adr/0398-native-flow-history.md).

The v71 candidate addresses independent history by Flow and message position. Projector admission checks the native root before writing, and Fork ranges share that position without a conversation column. Model retry deadlines stay with their native Pi Task transition. [Native Flow history](adr/0398-native-flow-history.md).

The v69 candidate removes the standalone compaction selection record from history. The native compaction Task checkpoint carries the selected range through Worker handoff. [History schema review](reports/independent-session-schema-review-20261203.zh.md#v69-正文表审查).

The v68 candidate enables native partition queues in the verified Projector image and groups adjacent history appends in one PostgreSQL statement. Each row keeps its native and Kafka coordinates. The batch splits at dependent operations and repeated commit identities. [Implementation and measurements](reports/independent-session-cutover-plan-20261128.zh.md#v68-原生分区队列与历史合批).

The v67 independent installation uses the unified observer for all serving dispatch and settlement. The old Projector dispatch, standalone command intake, partition settlement functions and partition cursor are retired from the serving roles. The matched migration reads the previous cutover and preserves the remaining Session observation positions. [v67 retirement](reports/independent-session-cutover-plan-20261128.zh.md#v67-退役旧派发与结算).

The shared PostgreSQL channel wakes named Sessions in the observer replica that owns their partition. Each Projector batch retains the latest hint for each Session, and each observer verifies the projection bound before waking that Session. The periodic sweep renews ownership and discovers missed or deferred work. [Session wake and recovery](adr/0397-session-observation-and-dispatch.md#ownership-and-order).

The v66 candidate can start the unified role from a shared installation cutover. Its tool process hosts the Session observer, command manifest, command replies and schedule maintenance. The Projector publishes history, browser events and optional wake hints. Ordinary tools execute in the observer process, while HTTP MCP releases the Session loop when its request body has been submitted. [v66 serving contract](reports/independent-session-cutover-plan-20261128.zh.md#v66-统一观察器配套运行).

The v65 candidate materializes the delivery reference in each newly admitted tool intent. An observer can recover the arguments from the original native task and obtain the reply route without rerunning the Worker. Adoption, terminal settlement and pruning reuse the same PG transitions for partition and Session callers. A serving test runs the Session observer with the partition control cursor locked. The serving installation still uses the v64 dispatch roles. [v65 acceptance](reports/independent-session-cutover-plan-20261128.zh.md#v65-工具意图与按-session-补查).

In #52 v64 confirmed dedicated-machine faults retain their effect evidence in the Tool Result and end the active Turn after that result commits. Admission derives the need to rebind from the existing machine row. Rebinding preserves waiting inputs and the original machine allocation. [Machine-fault recovery](adr/0395-development-machine-system-disk.md#session-recovery-after-a-confirmed-machine-fault).

In #52 v63 an elastic Session can select a directory on its Workspace volume. A confirmed missing directory commits the tool error and ends the Turn. The control observer clears `cwd` before admitting the next Turn. Rebinding supplies a directory and reopens eligible work. [Directory selection and recovery](adr/0396-session-workspace-authority.md#working-directory-selection-and-recovery).

In #52 v62 the founding native tool call ID stays in the assistant's committed tool block. The child Session stores the source position and can be located with it. [Delegation call identity](adr/0396-session-workspace-authority.md#delegation-call-identity).

In #52 v61 the Session row holds 24 columns. The public reader derives work state from the current Flow's Turn and maps activity to the existing timestamp response. Hidden Session registrations retire through the same Flow detach path as deletion. [Session state and visibility](adr/0396-session-workspace-authority.md#session-state-and-visibility).

In #52 v60 a Session has one physical row in `pma_segments.sessions`. The public projection derives product fields from that row. Workspace owns its name and storage ID, and environment versions reference Workspace. Child Agents receive a Workspace grant at creation. [Ownership and matched upgrade](adr/0396-session-workspace-authority.md).

In v57 independent tool authorization identifies the Agent by Session and checks its Pi root conversation number at the call boundary. The public Session row omits the native conversation column. [v57 review](reports/independent-session-schema-review-20261203.zh.md#v57-公开-session-的-pi-对话编号退役).

In v56 the independent Session uses the Pi SDK and Harness shipped with the Worker release. A matched upgrade preserves Session identity and history. The independent Session row carries no Agent revision selector. [Upgrade contract](adr/0394-observed-compute-and-session-defaults.md#matched-pi-and-harness-releases).

In v55 the sidebar orders Sessions by the last accepted human chat input, with creation as the initial time. The existing mailbox admission transaction advances activity. Projection and history maintenance do not drive this list. [Scope and database inventory](reports/independent-session-schema-review-20261203.zh.md#v55-侧栏排序与-session-字段总览).

The v54 candidate routes Session configuration to the Session management controller. Its atomic child admission references the submitted directory and enqueues the opening input. The Worker tracks Session-local Skill selections and the MCP executor checks live delegation. All file entry points resolve the effective logical workspace. Turns freeze the file and compute grant; resource management publishes releases and records the actual environment with a new physical reservation. [v54 integration](reports/independent-session-cutover-plan-20261128.zh.md#v54-会话目录工作区与沙箱选版).

In the v53 independent Session installation, the Session API joins committed history to live display events using coverage from the writable Flow's messages. Inbox rows supply letter positions. Control admission orders Turns within a Flow. [Session counter audit](reports/independent-session-schema-review-20261203.zh.md#公开-session-的两个计数).

The v52 independent Session installation pins history by original Flow and Kafka topic, partition, offset and row slot. The Worker resolves a branch delegation at the model request’s original Pi cutoff entry. The segment directory has no stored upper Entry ID. Managed child Sessions record the founding call’s Flow and block. Manual Forks own their continuation without a product source link. The public Session owns the display title. [Matched field retirement](reports/independent-session-schema-review-20261203.zh.md#v52-已完成的字段清理).

In #52 v51 a prune reserves the destination Flow and its retained prefix at intake. The Projector records the cut on that Flow. Control observes the ordered fact, changes the Session’s writable Flow, retires the reserved descendants and releases queued Agent mail. A cold Projector reads the closed maintenance generation from current Flow history. Whole-Session deletion requires quiescence and withdraws the Session address. The collector visits queued Flows and checks surviving references. [History retirement](adr/0380-session-history-retirement.md#destination-history-and-intake-during-pruning).

The independent Session target for mutable settings, managed routes and resource cleanup is [ADR-0394](adr/0394-observed-compute-and-session-defaults.md).

The v48 independent installation exposes a single Turn identity on the active execution scope and removes the retired supervisor request table. A model-stream retry within a live Worker can retain an error Entry while retrying the original model input. [Schema and retry checks](reports/independent-session-schema-review-20261203.zh.md#v48-执行视图和模型断流).

The v47 independent timeline carries position-addressed entries and observed Agent inputs. Control fixes a management subtree and admits its actions in one synchronous transaction. A Worker whose cancelled execution stalls drains healthy slots and exits under a bounded deadline. [Contracts and isolation](reports/independent-session-cutover-plan-20261128.zh.md#v47-历史agent-已读管理子树及-worker-回收).

The #52 Session client submits the applied position of the writable Flow when the user presses Stop. A snapshot pairs the running state and the Session source offset. Control resolves the work under the Session lock, coalesces its Stop and publishes one logical command in the Session partition. The observer settles mail and work independently of Worker cleanup. [Position and recovery contract](adr/0391-session-mail-adoption-and-work-scoped-stop.md#停止当前工作).

The #52 v44 candidate opens one Turn on the control side when an idle Session has eligible mail. Control freezes the model, logical workspace, directory, compute type and project environment version at that point. Workers claim existing Turns and attach leases. Settlement of a predecessor and releasing paused Agent mail can make the next input eligible. [Serving contract and migration](reports/independent-session-cutover-plan-20261128.zh.md#v44-控制面建轮与配置冻结).

The #52 v42 candidate supports Cube and BoxLite workspaces. The matched schema retires device registrations, executor bindings and Turn device snapshots. [Decision and upgrade conditions](adr/0393-managed-execution-only.md).

The v40 candidate keeps accepted input text and attachment references in Session mail. The opening input ID links the claimed Turn to that mail. An accepted ordinary opener is fixed even while waiting for a Worker. A user can still take back later queued messages, and Stop returns unread user inputs. [Input admission and recovery](adr/0391-session-mail-adoption-and-work-scoped-stop.md).

In the #52 v39 candidate, mailbox recipients use a logical Session ID, while Turns and messages identify their physical Flow. Web history positions bind a source record to the current visible branch. A manual Fork can inherit frozen interrupted text through a segment reference. [History position contract](adr/0392-session-owned-execution-history.md#web-history-positions).

In the #52 v38 candidate, the independent Session wire uses one Turn ID. A tool operation has its own operation ID across dispatch and completion. Effective Skill selections are read from the scoped installation directory. Market changes wake interested Workers; an Agent's personal install or uninstall returns a directory revision with the result. [Session transport and directory ownership](adr/0392-session-owned-execution-history.md#independent-session-transport).


In the #52 v37 candidate, the database role used for Kafka history projection can append Flow history and has no scheduling-table privileges. The Session command service observes projected ranges, settles mail and leases, and makes work claimable. The sandbox execution service resolves the physical instance at dispatch. A confirmed instance change travels with the tool result. [History and scheduling ownership](adr/0392-session-owned-execution-history.md).


The #52 serving candidate admits mail to a Session. Its Worker reserves a follow-up at Pi's onYield boundary and adopts that input after the answer commits. The partition control observer synchronously settles adopted input and seal evidence, then the public API can report read receipts. In v42 Stop still takes a Turn argument and can affect mail before the observer sees the winning seal. The planned Session API supplies the Stop target with running status in SSE and snapshots. A delayed first click must identify the work the user saw, including when an unread opener becomes eligible again after an explicit resume. Control publishes Stop in the Session partition and the observer settles it in order. The Worker aborts Pi and releases its local waits. An already granted Guest command can finish after chat stops. [Stop audit](reports/independent-session-schema-review-20261203.zh.md#12-月-4-日复核-stop) and [cutover and acceptance](reports/independent-session-cutover-plan-20261128.zh.md#12-月-4-日-stop-实施与验收).

The v43 candidate keeps four input states and a Session pause flag. The scheduler, Worker mail reader and wake queries select eligible mail through the same database view. Settling a user cancellation pauses Agent delivery. A human opener clears the pause without rewriting queued Agent messages. A chat interrupt ends the local wait while an admitted Guest command can still complete. The v45 candidate adds ordered single-work publication. The v47 management endpoint supplies explicit resume and sidebar subtree operations. [Mail and subtree contract](adr/0391-session-mail-adoption-and-work-scoped-stop.md#侧栏操作的范围).

The v36 candidate retains the closed Session generation on a change of writable Flow. A cold ordinary admission resolves the Flow and its message boundaries without a Turn or lease lookup. The ordered prune publication and broker-floor gate for physical reclamation remain release work. [Prune and collection contract](adr/0380-session-history-retirement.md#accepted-52-amendment-for-pruning).

On schema v35, the transcript and shared attachment reader use the same visible Flow coordinates. Image-bearing Guest results travel as tenant-scoped object references. Pi receives verified image bytes on cold load and keeps model-ready entries in the Worker cache. Fixed read, write, edit and bash use the frozen Turn capabilities. Execution addresses cancellation by original operation and Guest boot. [Guest and image acceptance](reports/independent-session-cutover-plan-20261128.zh.md#固定文件工具图片与真实-guest).

#52 Projectors now restore public drafts from the broker, verify the committed source coverage, and replay the original Session records for native execution progress. The cache stores no per-writer Pi submission counter. [Changelog and recovery](reports/independent-session-cutover-plan-20261128.zh.md#kafka-共享草稿的安装与接手).

In candidate v32 the independent Projector projects a logical workspace tool intent and forwards its Kafka dispatch grant to the Tool host. The execution service prepares the frozen target through resource management and hands the original operation to the fixed Guest. The candidate has retired its physical route-span table. [Binding and acceptance](reports/independent-session-cutover-plan-20261128.zh.md#v32-首次沙箱绑定移到执行侧).

In the v31 independent Session installation the Projector appends an effective seal and uncovered visible text using asynchronous commit. Its scheduler observes certified partition bounds and uses the control connection pool to synchronously settle the matching writer and Turn. A new owner can claim only after that settlement. The control cursor advances with decisions on effective seals. [Serving and failure acceptance](reports/independent-session-cutover-plan-20261128.zh.md#v31-控制侧观察封口).

In v30 the independent Session Worker cold-opens the same Turn from the accepted Pi records up to the effective predecessor seal. The Projector freezes uncovered text and stops the old writer; it retains no family snapshot for the replacement. The winning seal is the native sequence boundary. External effects use their original tool contracts. [PG-only recovery](reports/independent-session-cutover-plan-20261128.zh.md#v30-从封口前的历史接手).

In the v29 #52 candidate, accepted task and submission writes share their source commit with entries in PG. Internal rows retain Pi object IDs, including a generation cancelled before its first model request. Continuation uses the effective seal, visible compaction marker and indexed native IDs. The Worker, Projector, scheduler and Fork functions use the physical Turn table. The candidate has neither a Turn history-head column nor a `runs` SQL view. [Storage and read contract](adr/0388-reading-visible-session-history.md).

The #52 independent Worker takes its runtime binding from the claimed Turn. A pending child proposal retains its source assistant identity through Pi. Once admitted, the command has its original request cut, and the registered child reads its own Flow. [Worker binding and original proposal](adr/0388-reading-visible-session-history.md).

The #52 candidate resolves the preceding Turn on fault takeover from its settled control row, matching effective seal and visible compaction marker. Fork and prune use the frozen publication ceiling and retained Entry range. Ordinary continuation and the active native task image still have separate storage dependencies. [Recovery and allocation checks](reports/independent-session-cutover-plan-20261128.zh.md#v27-故障接手和分叉的历史边界).

The #52 v25 Session API pages visible messages across frozen and writable Flow ranges, with native coordinates and byte limits. The API obtains adopted input and schedule provenance from the shared entry, and closure from effective history. Queue and execution controls retain their separate authority. [Web history](adr/0388-reading-visible-session-history.md).

The #52 candidate reuses Worker memory and SSD history after an accepted user Stop. The claim returns the preceding effective seal ID together with the previous Workspace. A forced closure, a different winning seal, or interrupted text saved only by the Projector selects a cold read. [History reader and cache contract](adr/0388-reading-visible-session-history.md).

In #52 v23 a manual compact waits for the current tool round or final text response. The Worker settles foreground chat before native compaction. A successful summary enters the Session log directly. [Serial manual compaction](adr/0390-serial-manual-compaction.md).

The matched #52 release retires the built-in GitLab, SSH and Web terminal entry points. [ADR-0389](adr/0389-retire-gitlab-and-interactive-workspace-access.md).

The #52 target resolves visible history from the current Flow and frozen source ranges. Web pages may reach the start of that history. Worker cold reads locate a visible compaction or reset marker first, and a warm read can reuse an exact accepted history version. [ADR-0388](adr/0388-reading-visible-session-history.md).

The #52 v22 candidate records manual compaction transitions in Session history. Web observes the durable receipt and application through the existing stream. Administrative history edits preserve prune and deletion evidence for operators. Ordinary Projector recovery uses the retained source and Kafka lower bound. [ADR-0387](adr/0387-compaction-history-and-audit-only-history-edits.md).

In the #52 v19 candidate, manual compaction enters the Session mailbox under a command ID. A Worker claim supplies a maintenance Turn to idle work; a management hint marks the command pending for the next boundary under ADR-0390. [Compaction admission](adr/0386-queued-session-compaction.md).

The #52 Session command executor owns schedule commands and due mailbox delivery. Candidate v18 projects the original call and operation before dispatch, using the existing pending reference or delegation fact where available. [Sender admission and command ownership](adr/0385-sender-tool-admission-and-schedule-execution.md).

[ADR-0384](adr/0384-first-output-and-session-stream-multiplexing.md) sets the #52 target for first-real-output fencing and multiplexed Session API subscriptions. [Implementation status and retirement order](reports/independent-session-cutover-plan-20261128.zh.md).

[ADR-0383](adr/0383-observe-ordered-session-seals.md) defines the #52 target for asynchronous Kafka projection and independent, synchronous control settlement. The v17 Projector exposes each ready partition’s inclusive seal bound on its authenticated management port. A PG restart or change of partition owner requires fresh source replay. v31 moved lease settlement to the scheduler. [Serving evidence and retention limit](reports/independent-session-cutover-plan-20261128.zh.md#控制侧读取已处理的封口位置).

The independent Session cutover follows [ADR-0381](adr/0381-tool-driven-elastic-retention.md) for Turn binding, tool-driven elastic retention and usage ownership. Its release checks distinguish retained capacity from observed service minutes and actual model usage from customer eligibility.


[ADR-0380](adr/0380-session-history-retirement.md) makes history edits durable and reclaims unreferenced segmented history after its grace period.

[ADR-0379](adr/0379-independent-session-cutover.md) defines the next independent Session cutover. The [first serving checks](reports/independent-session-claim-settlement-20261128.md) record the terminal ordering failure and the owner-approved decision.

[ADR-0378](adr/0378-independent-turn-references.md) assigns the isolated installation’s schedule, device binding, validation, issue-job and Skill references to Turns. Pending attachment tickets belong to mailbox inputs.

The independent Session prototype now projects ready native prefixes, serves gateway usage and dispatches named children through a dedicated executor. [Integration and remaining conflicts](reports/independent-session-reconciliation-20261128.md).

Pi Managed Agents hosts Pi Durable 1.0 in trusted Workers and runs untrusted file/shell
operations in separate KVM guests, with CubeSandbox as the default provider. The Control Plane never hosts
the Pi Harness. Conversations and retained attachments outlive a particular Worker
or Workspace; Workspace files belong to the configured persistence backend.

This document describes the current runtime, not its release chronology.
[ADRs](adr/README.md) explain decisions, [delivery reports](reports/README.md)
record evidence at named revisions, and [BACKLOG](BACKLOG.md) lists unresolved
limits. Historical migrations and reports are not alternate production modes.

The segmented Session candidate has [separate serving processes](adr/0375-independent-session-serving-entry.md) in a dedicated installation. Its [integration audit](reports/independent-session-serving-20261127.md) tracks the ports still required for a production cutover.

The isolated Worker now grants a selected Session batch with set-based SQL while retaining separate leases. [Claim timing and contention](reports/session-claim-cost-20261127.md).

The candidate selects unsettled Turns using a partial index and probes the per-Turn mailbox index for input presence. Existing candidate installations can build the index while accepting writes. [Installation and measurements](reports/session-claim-selector-integration-20261127.md).

The segmented candidate now claims ready Turns directly, immediately routes continuations and imports verified cached Fork ranges. [Decision](adr/0376-direct-turn-claims-and-fork-locality.md) · [Acceptance](reports/turn-queue-fork-receipts-20261128.md).

Cube and BoxLite share fixed Guest tools and workspace attachment checks. The BoxLite native SDK runs in its trusted node. [Managed sandbox boundary](adr/0393-managed-execution-only.md).

## One message

```text
Browser -> Session API -> PG Run admission -> Pi Worker
Pi Worker <-> local Model Gateway <-> CLIProxyAPI <-> model provider

Pi Worker -> shared Worker producer -> Kafka -> Session Projector
                                                        +-> PG native state/history
                                                        +-> live view / browser SSE
                                                        +-> independent ordinary Tool host (HTTP)
                                                        `-> execution adapter / fixed Guest or device
Guest -> HTTPS completion -> original Kafka reply destination -> authorized Pi Harness
Control Tool completion -> Kafka replies -> authorized Pi Harness

PG control mutation + Outbox -> same Session Kafka partition -> Projector
Workspace bytes -> independent persistence backend
Retained attachment originals -> private S3 objects; Kafka and PG carry references
```

1. The API admits an idempotent root Run in PG, freezing the conversation's model
   capabilities, Workspace and execution grants. A commit-time notification hints
   that work is available; polling covers missed hints.
2. An available Worker claims work in a short PG transaction. One physical Pi
   Session receives one renewable execution lease, one writer and one family slot.
   Native child Conversations share that ownership.
3. The Worker opens the pinned Harness using bounded cold storage reads, restores
   active native work and calls the model through its local Gateway. Pure chat
   does not activate a VM.
4. Pi commits through the public Storage port. The Worker stamps one ordered
   batch, publishes directly with its shared Worker producer and waits
   for Kafka acknowledgement before Pi adopts the committed state.
5. One Session Projector group materializes native state, updates live views and
   routes committed Tool intent. It confirms dispatch admission durably before
   issuing an external-effect command.
6. The Guest posts its finalized result to a scoped HTTPS endpoint, which packs
   image references and publishes to the original Kafka reply destination. A new
   authorized Worker can resume that original wait. Pi processing still produces
   the canonical Tool Result through the normal Session commit path.
7. Native family settlement leads to ordered completion and retirement of the
   idle owner. Forced replacement first closes the old writer; recovery uses a
   newly authorized Session lease, with no RunAttempt or automatic unsafe replay.

`session-api` owns authentication, admission/read APIs and browser connections.
It has no Session consumer, Worker membership or allocator. It authorizes and
relays a private live stream assembled by the single execution owner with the
existing PG/history coverage rules. Browser credentials never cross that port.
`session-runtime` owns Worker membership/control, HTTP observations, the Session
Projector and execution-side maintenance. `control-plane` owns resource admission,
recovery and lifecycle policy; it has no Session consumer or ordinary dispatcher.
`tool-completion` receives bounded HTTPS callbacks and publishes replies; it
cannot start commands or authorize physical cleanup. See [ADR-0306](adr/0306-runtime-decoupling-and-continuation.md).

[ADR-0316](adr/0316-role-configuration-and-artifact-boundaries.md) gives API,
Session runtime and management separate configuration loaders. The API has no
Worker enrollment settings; execution has no public registration/SCM settings;
management has no Kafka dispatch settings. The sandbox module separately loads
execution transport or resource lifetime settings. Helm environment and secret
mounts follow these consumers, retaining existing credential identities.

With PG, Kafka, the Worker and its existing Cube binding available, stopping
management leaves commits, projection, bound Tools and reads running. Image, Skill and preview data access uses recorded physical data channels
at the Session partition owner. They do not adopt resource ownership. New VM
activation, pause/release and physical recovery require management. The API can
persist new Run/configuration intent while that work waits; admission is not a
promise that execution resources exist. There is no independent Broker, Worker
append HTTP ingress or second canonical/live/Tool group.
See [RUN_LIFECYCLE](RUN_LIFECYCLE.md).

## Durable input and scheduling

The human intake endpoint accepts a `whenBusy` preference. PG/native receipts,
not a browser-selected old Turn, decide whether it becomes native steer/follow-up
or a new root Run. Immediate sending feedback is local; successful submission
still waits for durable acknowledgement. Initial input stays in the transcript,
including before Worker claim; only native steer/follow-up appears in the composer
queue. Initial edit/withdraw and native queue controls share one controller and
retain server revision checks. See [ADR-0290](adr/0290-human-input-boundary-and-feedback.md).

PG owns root Run admission, execution ownership and resource intent. A Run covers
the root native input and its child Conversations; children are not independent
cloud queue rows or leases. Queue rows carry bounded command references, not
transcripts, image bytes or Workspace archives.

Steer and follow-up belong to the current native Conversation. The API routes
edits, cancellation, reordering and promotion to its current Worker. Pi's detached
transaction commits the Inbox and input metadata. Exact post-PG-projection
confirmation then allows the API to acknowledge the human operation. Notifications
use the existing Session HTTP/SSE server; lost notifications use native receipt
lookup rather than normal-path PG polling. [ADR-0328](adr/0328-projected-native-input-confirmation.md)
keeps ordinary streaming Storage commits free of projection round trips.
An unreachable Worker leaves the message as a retryable draft. Consumption adds
the actual user Entry in the same native transaction as queue removal.

Stop aborts the native Conversation. Unconsumed queued inputs return to the
composer for editing; they do not silently become new Runs. Accepted input,
displayed text and an HTTP request's success are distinct facts.

Scheduled plans are authoritative PG current values. A due occurrence admits one
ordinary Run when the conversation is idle. One nearest-deadline timer, PG hints
and a fallback scan wake the existing admission logic; there is no second workflow
scheduler. Manual plan deletion changes PG; a plan changed by a Tool also retains
that Tool's normal native history. See [SCHEDULES](SCHEDULES.md).

`/status` reads the active context estimate and model window. This read also works during execution. `/compact` creates Pi's exported CompactionTask with an idempotent receipt.
It uses the current Run when active and a maintenance Run through existing admission
when cold. It does not fabricate a chat message or start a sandbox.
See [ADR-0243](adr/0243-native-input-current-state.md) and
[ADR-0277](adr/0277-model-event-waiting-and-conversation-commands.md).

## Publication and execution log

The physical Session ID determines the Kafka key/partition. One long-lived
idempotent producer per Worker boot transports complete native commit records.
Projector admits the PG-issued Session identity and ordered pre-seal prefix before
state, display or external effects. There is no dedicated writer-opening PG check
or Session producer takeover. Shared transport uncertainty revokes local families
and retires the Worker boot; uncertain records are never automatically resubmitted.
Claims, direct renewal, local expiry and cold context reads retain their authority.
See [ADR-0329](adr/0329-worker-producer-and-projector-admission.md).

Control changes commit PG state plus immutable Outbox references and use the same
Session partition. Binding close consumption acknowledges stopped dispatch in
the Outbox before management can perform physical retirement. PG admission gates
also prevent late binding registration. Projector
membership and the partition publication queue retain their transaction guards.

Under [ADR-0331](adr/0331-bounded-partition-prefetch.md), the native consumer keeps
bounded prefetched records while processing one record per partition at a time.
It pauses transport for pressure, seek or explicit failure isolation, with
hysteresis; ordinary successful records do not purge native prefetch. Processed
EOF and confirmed dispatch remain separate from the fetched cursor. Periodic
progress requests can share one native offset commit after acquiring their own
partition publication guards; external effects still await confirmation.

[ADR-0332](adr/0332-projector-memory-lifetimes.md) bounds coherent identity snapshots
by recency and estimated bytes. Cache misses reload PG, and closure/reset cannot
install a stale pending read. The default metadata estimate is capped at 32 MiB
and 65,536 entries. Empty covered display holders retain at most 4,096 entries /
4 MiB of estimated metadata and expire after inactivity. Pending native live
documents and visible text retain their Kafka/checkpoint recovery lifetimes;
they are measured separately and are not discarded under the identity LRU.
These budgets are not a hard total-process RSS limit.

Native sequence preserves batch/write identity and replay validation; Kafka
positions describe transport order. Native Entry IDs can be reserved before commit
and are not interchangeable with commit positions. All are allocated by their
existing authority, never by a second active Session writer.

Incomplete local Tool calls remain in Worker memory until a complete successful
model response. The public Models adapter enforces this before native Storage
commit. Committed batches are not stripped or rewritten to hide partial calls.

A definite pre-enqueue publication rejection can restore the affected Lane's
draft without consuming sequence. Lost acknowledgement or failed adoption after
acknowledgement retires the whole Session writer. Kafka acknowledgement, PG
projection and native result settlement are separate boundaries.
See [ADR-0247](adr/0247-session-work-and-tool-dispatch.md) and
[STREAM_DURABILITY](STREAM_DURABILITY.md).

## Logical tool environments and resource closure

`GET /v1/conversations/:sessionId/environment` is a tenant-scoped, bounded resource
read. It returns Workspace/directory, stable development-machine selection and the
current writer's immutable Tool binding/allocation, or `binding: null`. Open/closed
means routing admission; neither it nor an absent binding diagnoses VM health or
checks whether a directory still exists. No provider endpoint or credential is
exposed. Physical observations remain disposable and separate from this read.

In the ADR-0356 candidate, an absent user-selected Guest directory returns a typed, pre-execution failure. The Worker ends the native Run after confirming the result on the Session writer. The ordered terminal marks the Session for reselection, holds queued work and exposes unconsumed input for return. Idle rebinding updates the public window. The isolated Flow experiment gives each window a writable flow and a head Run and keeps predecessor edges on Runs. [Decision and scope](adr/0356-run-flow-head-and-directory-stop.md).

In the #52 prototype the Projector routes a live Stop from its admitted pending operation and the cached Guest binding at that operation's original offset. Cache misses and replay use the durable operation lookup. [Stop routing](adr/0344-execution-owned-operation-routing-study.md#stop-routing-on-an-active-partition)

On the #52 candidate, the model sees an interrupted Bash wait with an unconfirmed remote outcome. Kafka retains mailbox records for seven days. The daily collector checks retirement and empty broker bounds. The projector no longer calculates a database retention floor for replies. [Decision](adr/0361-stop-context-and-mailbox-retention.md)

On #52, Workers may retain the settled, read-only Entry prefix, including images. The Session queue gives an eligible cached Worker first access to a large continuation, then permits an ordinary claim at the recorded ready time. The new Turn still establishes its own lease and model/environment binding. [Warm continuation](adr/0370-large-history-warm-continuation.md). A Worker can also retain versioned Entry bodies in a local SQLite file. Reconnects advertise RAM and SSD availability with their individual expiries. [Incremental disk cache](adr/0371-worker-local-ssd-history.md).

In the #52 candidate, ordinary Tool-host calls carry a generation selected for the model round. The old host remains an eligible destination during the configured grace period, which defaults to seven days from supersession. Explicit disable revokes all generations through the disable decision. See [retained Tool implementations](adr/0374-retained-tool-implementations.md).

On #52, independent root Sessions consume the scoped Kafka catalog and submit HTTP MCP tools to the existing Tool host. [Dispatch and recovery](adr/0373-independent-session-mcp.md).

On #52, the navigator reads one Session’s retained inputs and a bounded page of its direct children at each input. Child creation records the model request’s visible input and the founding call. History pruning checks that call against the retained range and requires affected writers to settle before removing their windows. [Delegation navigation](adr/0372-delegations-in-input-navigation.md).

On #52, a queued Turn owns its frozen model, Workspace and directory. Model selection on an active Session applies at its next Turn admission. An ordered Worker handoff resumes the existing Turn. [Decision](adr/0368-session-defaults-and-turn-snapshots.md). The conversation navigator reads adopted inputs from canonical history within each Fork’s retained range. A stopped Session holds unread Agent mail for the next human Turn. [Read contract](adr/0369-placed-input-navigation.md).

In #52 a ready row identifies one logical Session. After a tool round its Worker checks a lease-local steer hint. A positive hint selects from the PG mailbox. Native settlement always checks the mailbox. The Session API exposes the current Worker acknowledgement before showing a steer as queued. [Worker hints](adr/0367-worker-steer-hints.md). Queue edits commit in PG. Pi records each adopted input with its request ID and the Projector confirms it along the ordered prefix. Fault sealing resolves any remaining reservation before takeover. Delegation acknowledges creation and agents report explicitly. [Boundary-owned input adoption](adr/0366-pg-input-boundaries.md).

The #52 Fork candidate uses per-Flow ancestor ranges for shared history, separate from Session management ancestry. [Storage and rollout boundary](reports/segmented-session-forks-20261125.md).

On this candidate, each attached child is an independently claimable physical Session. The stable Session key owns the lease and its current Flow owns new messages. The named executor returns the independently settled Turn to its parent. [Ownership and failure evidence](reports/independent-child-leases-20261126.md).

The candidate routes committed queue notifications through the Session runtime to available Workers. PG grants the lease when the chosen Worker claims. [Directed wake and recovery](reports/segment-worker-wake-20261126.md).

The [ADR-0360 append-layout experiment](adr/0360-bash-intent-log-study.md) derives outstanding ordinary Bash operations by pairing immutable intents and canonical results. It tests root display coverage on the same records, an indexed window for history reads, and the existing checkpoint as an admission proof. [Experiment and scope](reports/bash-intent-log-20261125.md).

The #52 sealed-family experiment can return an unknown native Bash result on takeover for an admitted ordinary sandbox operation still awaiting its canonical result. The original native task owns settlement, and the candidate keeps its ordinary projection, writer and cancellation boundaries. [ADR-0359](adr/0359-sealed-bash-unknown.md) and [process-loss results](reports/sealed-bash-unknown-20261125.md).

In the #52 candidate, exact Entry seeks retain Run and Conversation membership. In a matching native frame the guarded Run display update can also admit the message, or update the durable Tool waiter. [Decision and limits](adr/0358-candidate-projection-cost.md).

ADR-0357 also tests a frozen `base_run_id` on the Session. The current flow's last root Run supplies the latest history, with the base as the fallback for an empty branch. Admission still locks the Session to serialize queue edits. It inserts one Run without updating a Session column. The cleanup job captures the tip before detachment and stops at live flows, protected bases or remaining successors. [Comparison](reports/flow-base-admission-20261123.md). The isolated API now uses physical flow ranges to retrieve inherited Turns and authenticate cursors against the currently visible history. [Browser and Projector acceptance](reports/flow-tree-and-paging-20261123.md). The candidate page selector visits physical ranges in display order and stops when the page plus its lookahead is full. Its plan setting is scoped to this read function. [Selector measurements](reports/flow-page-selector-20261124.md). A separate experiment supplies an older-page reader backed by an asynchronous PG standby. Latest history, validated mutations and live bootstrap remain on the primary. [Read split study](reports/physical-history-read-split-20261124.md).

In #52, the context-status reader uses the existing native estimator over the visible projected Entry ranges and the selected model in a repeatable-read snapshot. Shared Fork ranges retain their source commit cutoffs. The former directory layout exposed an admission conflict after pruning. [Read and admission evidence](reports/candidate-context-and-prune-20261123.md).

In #52, model receipt aggregation is independent of conversation history and Fork. [ADR-0355](adr/0355-provider-usage-outside-session-projection.md).

The root-only Session experiment represents a delegated invocation in the existing Run table and pins each explicit continuation to the previous child transcript. It is isolated from serving storage. [ADR-0349](adr/0349-delegated-runs-prototype.md). A cold Worker first loads the root transcript. An explicit child continuation reads its frozen source and the visible portion of its ancestors. [ADR-0350](adr/0350-lazy-delegated-history.md). The earlier #52 storage prototype retains confirmed child state, commit sequence and the original answer Entry on the child relationship. [ADR-0348](adr/0348-candidate-child-outcomes.md). It separately validates execution-owned original operation routing. Its Worker-facing protocol and experiment boundaries are described in [ADR-0344](adr/0344-execution-owned-operation-routing-study.md). In the candidate continuation path, human Run admission can extend an existing elastic allocation and freeze the outcome for the first model request. [ADR-0346](adr/0346-elastic-retention-at-run-admission.md).

The Worker uses public Pi Tool hooks to prepare a reply waiter and an immutable
logical environment (Workspace, compute scope, requested binding ID and execution
identity). Native intent and dispatch share one Session commit. The execution
partition owner prepares an absent binding through the resource management API,
outside the Kafka consumer callback. The callback remains free to consume its
later binding change, cancellation or writer closure. Already-bound routing uses
memory; ordinary tool resource calls carry the frozen assignment, not another
binding SQL lookup. Whole-tool provider submit/cancel and failure classification
are behind `SandboxToolExecutor`.

On writer retirement, `session_leases.tool_bindings_closed_at` permanently closes
new binding registration for that incarnation, in the same PG transaction as its
existing binding closures. A delayed VM creation must recheck that gate and physical
allocation admission before registering. Each binding remains tied to one physical
allocation; a rejected late registration never redirects the original Tool.

Physical retirement first closes PG resource/binding admission and publishes the
existing Outbox change. The Session owner consumes it, closes its memory view,
retires pending dispatch and acknowledges `outbox.applied_at`. Management waits for
that acknowledgement before calling Cube. The ACK proves stopped routing admission,
not process exit; quota still requires verified physical absence. If Projector or
Kafka is unavailable, resource retirement stays pending. At native work_finished
or seal, the consumer closes its own view and the PG writer gate directly, without
waiting for a later message on its own partition. Reassignment bootstraps closed
PG state before admitting effects. No per-tool operation ledger is added.

Input-image preparation uses an execution-side logical-resource endpoint. It
shares the coordinator and returns observed continuity; the Worker never creates
or releases a VM. Images, fixed-tool replies and ordinary tool replies update
WorldState only at the next clean native sampling boundary.

## Unified projection and recovery

Each assigned partition has one ordered Projector handler and rebuildable memory
views. Committed bindings and capability changes populate those views, allowing
ordinary Tool/probe routing to avoid a per-Tool PG lease or binding query. Bootstrap,
lifecycle admission and control publication still use PG.

Projection transactions have PG lock/statement budgets and a dedicated bounded
connection pool. Failure rolls back and retries in partition order without advancing
the offset or dispatching the Tool. Reassignment reconstructs required live/control
state; replay for presentation never reissues committed external effects.

Worker cold reads and lease/control publication have separate bounded pools.
A stalled Session can still block another Session on the same Kafka partition;
other partition handlers can proceed. This is an explicit tradeoff.

Workers renew Session leases directly in PG, independently of registration and
resource management. Cold admission reads PG; active local authority advances
only from committed renewal acknowledgements, with no parallel periodic SELECT.
An independent monotonic deadline and synchronous model-admission check prevent
late timers or acknowledgements from extending an expired owner. Silent PG
revocation is learned at the next renewal, normally twenty seconds; a stalled
renewal cannot exceed the last confirmed lifetime, normally sixty seconds.
Known uncertain Kafka transport failure immediately aborts the Worker's local
families/model transports and retires that boot. Projector rejects obsolete
incarnations independently. ADR-0307 adds a bounded Session resource-use declaration about once
per minute through that same writer, including silent model waits. Execution
uses its resource view without polling Worker ownership or PG leases. Full probes
are on-demand and register the caller waiter before Kafka publication. Already accepted provider
requests may still finish or bill. See [ADR-0303](adr/0303-direct-renewal-and-local-execution-authority.md).

After Worker loss, PG authorizes closure, the old writer is sealed through Kafka,
and Projector confirms native closure before a replacement becomes eligible.
The new Harness restores native Tasks, Inbox and the active context suffix.
Unsafe interrupted effects become uncertain outcomes, not repeated Bash commands. Environment
recovery selects a fresh logical binding address when the previous one may already
have been closed and removed. Retries retain that new address; original accepted
operations keep their own target, reply topic and deadline. This cannot reopen an
old binding or redispatch a Tool.

Worker-local duplicate execution and cancellation outcomes are scoped to the
existing ExecutionReference. The same Run may resume on the same still-running
Worker under a new authorized lease. Older requests remain fenced before cache
lookup; late cleanup only touches its original execution. Settled superseded
incarnations can be reaped while the logical Run continues, retaining its current
family epoch. See the recovery mapping in [ADR-0229](adr/0229-native-durable-runtime.md).

Reply destinations keep their original boot name. Pending fixed-Tool Tasks retain
small transport references in native commit metadata and current indexes: topic,
replay floor, immutable operation and original deadline. A replacement restores
waiters before reading the old suffix and following its live tail with an independent
consumer identity. It never executes the command again. Kafka/attachment retention
follows native settlement, not receipt into Worker memory or the old boot's exit.
Explicit Stop can cancel an adopted operation using its original physical target.
Ordinary control operations retain their own native recovery policies; direct
subagent creation still locates its original receipt and child. No raw-result PG
ledger or second child scheduler is introduced.

A physical result records its environment identity in a small current-only native
document before returning to Pi. An authoritative binding withdrawal also notifies
the current Worker through the existing reply transport. After handoff or a known
execution failure, the same Run can wait for verified environment/reply readiness.
A reset entry and recovery-gate settlement commit together before the next Agent
model request. A stale readiness result cannot clear a newer withdrawal. Pure chat
does not create a VM; compaction does not wait for the sandbox; model-request permits
are not held during environment recovery.

## Browser view

`@pi-cloud/session-client` supplies public HTTP methods, snapshot-first streaming,
submission identity and the Session reducer to the web application and independent
clients (ADR-0321). DOM layout and platform-local drafts remain application-owned.
Disconnecting a reader does not stop a Run or create another Session consumer.
See [Session clients](SESSION_CLIENT.md).

The browser combines paged canonical history with snapshot-first SSE. Native
commit coverage prevents a complete PG message and its earlier live fragments
from being rendered twice. Text/Tool display descriptions reference the native
commit's content rather than publishing another transcript body.

History is windowed within long Runs as well as between Runs. Native-position
cursors, virtual rows, bounded client residency, direct navigation, cancellable
search and streamed export keep a large conversation from becoming one browser
allocation. Live-tail intent and measured row geometry survive window changes.
Manual disclosure, upward gestures and native text selection suspend end following.
Selection pins only the selected rows/lines in the current bounded window and
pauses history pagination and text animation. Known Tool results may settle in
place when no selection is active. Returning to live displays buffered text at
once. These are browser reading policies, not execution or history mutations.
Normal history paging is automatic at the reading edge. A failed page offers a
retry of that same query; a speculative later-page flag is not a user notification.
Copies on settled answer fragments and final footers share the answer action style.
Execution terminal state remains current during historical reading and selection,
including after an SSE snapshot reconnect. A frozen streaming fragment keeps its
rendering identity and does not gain a complete-answer copy action until canonical
content replaces it.
See [ADR-0278](adr/0278-windowed-conversation-presentation.md).

Model phase observations, child progress and running Tool previews are disposable.
They use HTTP/SSE, not Kafka, PG or model context. Tool previews carry bounded
revision-based edits and periodic resets; the guest interprets terminal output
before producing the view. Completion replaces the preview with the canonical
result and wins over late updates. Missing previews never prove execution failure.

Each Tool call has its own virtual timeline row. Large inputs and results can be opened on that row. Image presentation comes from canonical
attachment parts. Preview navigation uses the Agent's named answer link; the Web
does not parse answers to invent missing links or add a second application card.

## Native Pi state and Harness

Pi owns Conversations, Tasks, Submissions, Inbox, model retries, compaction and
native cancellation. Its public Storage, Models and tool/extension ports connect
those semantics to cloud infrastructure. No Agent loop is patched, and only
code-owned trusted extensions run in the Worker.

The active owner keeps acknowledged state in memory. PG materializes:

- immutable semantic history and indexed shared bodies;
- authoritative latest Inbox, input metadata, Submission and conversation usage values;
- native document metadata/checkpoints needed for cold reads;
- live-state checkpoints at settlement or ordered writer handoff.

Streaming `pi.live` deltas stay in Kafka, not as repeated PG text histories.
[ADR-0336](adr/0336-kafka-live-progress.md) allows a fully admitted owner to deliver successive protected live-only changes directly from Kafka. At the next stable or handoff transaction it materializes the contiguous integrity receipts in bulk. The first replay pin and mixed native commits stay transactional. During partition recovery, an exact, fully covered root message can be verified read-only before the earliest outstanding document that needs it. An unrelated Session’s higher partition checkpoint never proves an unseen native commit.
Protected replay references retain the suffix needed after a Projector restart or
writer handoff. Rebuilding views does not allocate sequence, dispatch Tools or
create a second execution authority. Native batch atomicity is retained.
See [ADR-0243](adr/0243-native-input-current-state.md),
[ADR-0244](adr/0244-kafka-backed-native-live-state.md) and
[ADR-0245](adr/0245-native-commit-text-presentation.md).

The storage adapter compares the latest indexed local commit with the single inherited base when opening a Session and validating a stable write. For a new root prompt, the Worker accepts the first environment observation in the same Pi transaction as the Run and Agent configuration. [ADR-0338](adr/0338-initial-world-and-run-binding.md).

Under [ADR-0337](adr/0337-native-usage-and-chat-presentation.md) the presentation selector excludes native system context before allocating a page or frozen frame. Mixed batches keep their visible Entries and Task events. Native context and Forks still resolve the original system Entries. [ADR-0342](adr/0342-context-status-and-gateway-usage.md) uses provider receipts for the public lifetime usage total. Native `pi.usage` retains its separate storage/recovery contract; the context estimate uses the active assistant response and later messages. Model charging uses its own eligibility evidence.

Frozen history paging fixes a bounded set of visible positions before resolving
their immutable record/body IDs. Body loading does not reopen the shared history
view. Ordinary empty Sessions avoid history expansion only when the same PG
snapshot has neither an owned Run nor a shared presentation root; child views
retain their native lineage. Projector skips presentation capture for native
Task phases without display content, while persisting every native write.
Retry checkpoints and terminal Tool/compaction Tasks retain transactional capture.

Cold open loads the latest applicable Compaction and active suffix, plus state
for active native Tasks. It does not replay lifetime JSONL or all historical
subagents. Image references reconstruct native image content with tenant,
metadata and integrity checks.

Manual Fork captures only the selected Conversation path. Shared immutable native
and presentation roots preserve that point's commit visibility and document
selection; later commits, old child runtimes and pending inputs are not inherited.
A Fork has its own future writes and is a peer conversation with source provenance.
Source pruning/deletion preserves independent Forks, retained images and live
references. Collection removes bodies only after their final retained reference.
Forks inherit the Workspace/directory/machine binding; they do not copy files.
No automatic fork-identity instruction is added to model context.
See [ADR-0287](adr/0287-single-path-shared-forks.md) and
[ADR-0288](adr/0288-peer-forks-and-independent-deletion.md).

User-facing partial wording is conversation state: an interruption must not erase
what the user's next correction refers to. The
[streaming rationale](STREAM_DURABILITY.md#why-partial-assistant-output-is-durable)
also records this requirement for future spoken interaction, including the
distinction between generated and actually played content.
Cancelled visible assistant wording is retained through Pi's public context-only
edits, with an interruption marker. The original aborted Entry and usage remain;
reasoning, unfinished Tool structures and provider replay signatures are not
promoted. Cold and active context preparation use the same rule.
See [ADR-0283](adr/0283-interrupted-assistant-text-context.md).

In the isolated #52 storage candidate, the same physical message stream also holds typed agent-configuration versions at native commit coordinates. The branch directory retains an immutable reference selected at the anchor. Fork creation also copies the source Conversation’s latest confirmed compute allocation for first-request continuity. [ADR-0347](adr/0347-conversation-compute-continuity.md). [ADR-0345](adr/0345-ordered-agent-configuration.md).

## Tools and Cube

Whole fixed file/shell Tools execute in Cube. The guest has the fixed Tool code,
not a Harness, extension loader, model credentials or PG/Kafka credentials.
The fixed Guest launcher submits the bounded result over HTTPS. An independent
trusted completion service externalizes images and publishes replies after
validating its scoped capability. Cubelet contains no Kafka/PG/S3 completion client.
Only the Worker's Pi processing makes a result canonical.
Worker inventory retirement revokes routing without cancelling accepted Guest
work. A reachable old management endpoint has the same continuation semantics as
an unreachable one; explicit chat Stop retains its ordered cancellation path.

The Control Plane lazily prepares an immutable binding to an authorized VM/node/
boot and working directory. Projector checks its ordered view, confirms its
monotonic dispatch commit, then submits to Cube. It waits for bounded acceptance,
not the full Bash duration. The fixed Guest service fences boot/position/operation
identity without querying PG on each Tool. The adapter invokes its small control
client through ordinary envd process/stdin APIs; accepted operations outlive that
connection and the service process. Guest SQLite retains only position boundaries
and outstanding operation metadata, not final results. See [ADR-0307](adr/0307-guest-execution-and-session-activity.md).

The provider boundary is divided by responsibility:

| Port | Responsibility |
| --- | --- |
| `SandboxLifecycle` | Allocation, observation, adoption, pause/resume and confirmed cleanup |
| `SandboxExecution` | Execution identity, attachment description and readiness probes |
| `SandboxWorkspaceFiles` | Current Workspace reads, directory operations and streaming uploads |
| `SandboxImages` | Bound image normalization and placement |
| `SandboxTerminals` | Human-operated PTY transport |
| `SandboxPreviews` | Service discovery and application connections |
| `SandboxSourceCredentials` | Workspace-scoped Git credential operations |

`SandboxProvider` composes these ports at construction. Management receives lifecycle
consumers. Session execution receives only existing-binding data consumers and
direct native Tool/retention transport. Encrypted immutable data capsules stay in
private PG binding metadata and disposable provider caches; they are never a new
allocation journal, VM owner or native history body.
`WorkspaceFileAccess` receives only file operations and callbacks to the existing
owner's admission checks. It cannot allocate or destroy VMs through its interface.
These are code-dependency boundaries, not separate security principals. Optional
capabilities retain explicit unsupported errors, not silent runtime fallbacks.

The management controller retains resource ownership and closure coordination. Native SDK
objects and management credentials do not cross to Workers. Source-side bounded
reads, output truncation, image normalization and attachment handling remain in
their existing locations. See [CUBESANDBOX_PROVIDER](CUBESANDBOX_PROVIDER.md).

Permanently lost controller ownership withdraws management readiness and retires
that process within a bounded cleanup window. Session-runtime readiness is independent. Kubernetes restarts it and existing
PG ownership recovery applies. Transient renewal errors before the confirmed
deadline remain retryable; an expired local owner cannot revive itself. This
failure never constitutes physical VM absence or permission to delete a Volume.

Chat Stop requests native abort at the Worker and co-commits operation cancellation
on the Session log. Projector delivers cancellation to the Guest, which signals the
unfinished Tool's process group. It does not retroactively terminate completed
background launches or destroy the VM. Native abort settles independently of late
physical replies; no cancellation acknowledgement proves process exit.

A lost reply can mean the external effect happened. UNKNOWN does not authorize
automatic replay or VM deletion. Health probes provide disposable evidence; only
the lifecycle owner, with the required recorded-node evidence, can retire compute
or release quota. Arbitrary shell effects have no exactly-once guarantee.

## Workspaces and development machines

The configured persistence backend is the sole Workspace byte authority. There is no
per-Run archive head, platform-managed Git tree or second filesystem synchronized
with PG. Uploads stream through the Volume Gateway or fixed machine helper with
existing authorization, staging locks and atomic publication. Reads do not create
Volumes or prove safe deletion.

[ADR-0318](adr/0318-workspace-persistence-and-native-mounts.md) gives the existing
Volume Gateway/storage helper explicit initialization, inspection and deletion
ports. PG records initialization intent and generation. An uncertain first send
is inspected, never resent automatically; missing retained data is not recreated.
The local XFS pool identity is verified at initialization and attachment. Cube's
supported plugin only registers/mounts existing bytes; BoxLite has no Cube API
dependency. Exact holds still gate deletion. The contract also represents vendor
retained sandboxes, but no hosted provider is enabled by this abstraction.
This source stage requires cold adoption and matched provider acceptance.


Ordinary elastic Sessions can share a Workspace's compute scope, files, ports and
processes. Subagents may use separate temporary Linux compute on the same Volume.
Human terminals have independent product authority. Pure chat creates no VM.

The resource manager owns elastic idle expiry under [ADR-0314](adr/0314-platform-owned-elastic-expiry.md).
Existing allocation rows store the deadline; fresh Session declarations through
Kafka and authorized terminal/preview use extend it in coalesced PG updates.
No sandbox timeout API is called during renewal, and managed Cube native expiry
is disabled. Original timestamps prevent stale replay from granting extra time.
Missing compute is never created by maintenance. The existing cleanup loop
claims due allocations atomically, closes dispatch admission and uses ordinary
provider deletion. Quota release still requires positive deletion evidence.
An unfinished old Tool is not an indefinite expiry veto. Dedicated machines do
not expire. Management/PG or required closure-path outages may delay physical
cleanup; recovery retains the stored deadline and allows a bounded activity
reconciliation grace. Diagnostic probes do not renew resources.

PG stores a dedicated machine's stable identity, desired running/paused/released
intent and lifecycle completion. Cube supplies disposable physical observations.
The controller can reattach to the original instance after its own restart.
A failed dedicated instance retains its allocation record and is shown as
failed. Automatic replacement applies to elastic instances. Direct lifecycle management uses the Cube API; Session
binding changes still travel through Kafka.
See [ADR-0273](adr/0273-resource-intent-and-machine-recovery.md).

Volume deletion closes attachment admission and requires the supported Volume
Plugin to release its exact persisted attachment receipts. Missing/late replies,
unknown holders or a missing Master route do not prove storage is unused. Elastic
Workspace bytes survive compute replacement. The dedicated instance keeps its
writable disk over its supported pause/resume operation. Machine Release deletes
the instance and its Workspace; conversation history has its own lifetime.

The #52 Worker supplies the selected directory and the actual retained volume
scope in its model context. The fixed Guest Tool Result identifies the retained
directory after an observed allocation change. The dedicated system disk
contract is tracked in [ADR-0395](adr/0395-development-machine-system-disk.md).

Rebinding after resource deletion is allowed only while no Run is active and
freezes the new Workspace/machine/directory together. The next model context
describes an actual environment change. Forking a conversation preserves its
Workspace binding but does not snapshot or roll back that environment.

Application Preview checks a listening service and returns an authenticated
platform URL. Each request resolves current authorization and owner; HTTP and
WebSocket traffic pass through the existing relay. Port numbers are guest ports.
The matched #52 revision retires browser SSH and the workspace terminal. Agent tools continue through the Guest.

The backend registry in [ADR-0319](adr/0319-dynamic-resource-backends.md) extends
PG resource domains with private adapter configuration, public templates and
revisions. Known Cube/BoxLite backends instantiate existing lifecycle controllers
behind management's one listener; execution maintains separate data clients keyed
by the binding's original endpoint. Notifications plus revision reconciliation
update both roles without a release. Registration and physical placement are
different operations; it creates no VPN or shared storage. The
[backend contract](RESOURCE_BACKENDS.md) describes backend registration and quiescence. Dynamic
registration, resource-page selection and local Cube/Box storage independence are
[live-verified](reports/decoupling-delivery-20261113.md).

## Models, Subagents and integrations

Workers call native Pi Models through their local Model Gateway. CLIProxyAPI owns
provider credentials/account selection and upstream transport. Run admission
freezes the validated model catalog capabilities; discovery alone does not publish
a selectable model. The native Harness owns semantic retry.

The maintained provider adapter targets CLIProxyAPI v8. Its native compatibility
extension preserves Responses messages and hosted-tool events; operator
configuration and management use the v8 layout. One-time conversion and provider
publication are specified by [ADR-0296](adr/0296-provider-v8-and-model-accounting-boundary.md).
[ADR-0297](adr/0297-model-metering-receipts-and-statements.md) adds a provider-local
receipt buffer before asynchronous usage callbacks. Worker/model and image callers
supply per-invocation ownership; provider execution IDs distinguish attempts.
Authenticated receipt batches commit to PG independently of native Session leases,
Projector and chat history. PG owns deduplicated usage, immutable rate versions and
simulated amounts. Model/Tool retry authority stays with the existing runtime.
Missing receipts remain unconfirmed; unsupported tariffs remain unpriced. Neither
real payments nor balance deductions are enabled; sandbox service/storage have
their own informational accounting. Under [ADR-0355](adr/0355-provider-usage-outside-session-projection.md), provider-reported tokens remain visible across writer handoff. The Projector performs no model settlement or financial closure writes. New customer charge eligibility stays unconfirmed.
The provider has no live fencing view. See [Model billing](MODEL_BILLING.md).

Under [ADR-0289](adr/0289-provider-owned-model-continuation.md), HTTP/SSE carries the
full effective context inside the cluster. The provider adapter reuses a compatible
upstream connection/response across Run and Worker changes and transmits only the
new suffix. Cache expiry, provider restart or changed context can require a full
request. Cache state is disposable and never restores missing semantic history.

Cancellation revokes active model access. Completed idle transport retains no
Run authorization. A pre-output WebSocket failure can fall back once to HTTP;
post-output retry belongs to Pi. Bounded short-term HTTP preference avoids
repeated failed WebSocket uploads. Transport and decoded-size budgets are distinct
from context-token compaction and physical memory capacity.

Ordinary Control Tool definitions and handlers have one execution-side registry.
The independent `tool-host` process publishes complete credential-free snapshots
to `pi-cloud.tool-catalog.v2` (compacted, one partition, RF=3). Each Worker has its
own boot consumer group and restores all PG-selected scope generations before claiming
work. Generation and digest checks reject stale/conflicting updates; Kafka fences
old catalog publishers. Deployment activation, not process startup, selects a new
release. Pi applies changed definitions to later model requests in the same loop.
The management WebSocket no longer sends a second catalog. Ordinary Tool RPCs
fix the selected implementation release and do not retry uncertain effects.
Fixed guest Tools retain the matched protocol. See
[ADR-0305](adr/0305-execution-owned-tools-and-bindings.md).

[ADR-0325](adr/0325-http-mcp-tools.md) adds personal/organization HTTP MCP
connections. PG owns settings and encrypted credentials; only API and Tool host
receive the credential key. Tool host uses the pinned Pi MCP client and publishes
one scoped catalog per connection. Workers filter root tool definitions by the
accepted Session tenant/actor. They register native proxies without MCP clients
or credentials. The same Session intent, dispatch and reply path applies. The
original reply offset/deadline is indexed on the native task; a replacement can
wait for it, including after withdrawal, without another HTTP invocation. An
admitted MCP call survives recoverable Worker closure but native task cancellation
still closes it. Projector/Tool-host loss can settle UNKNOWN; no external-effect
ledger or automatic operation replay is added. See [MCP](MCP.md).

Under [ADR-0315](adr/0315-control-tool-dispatch-authority.md), ordinary control
Tool dispatch does not read Worker lease expiry. The ordered consumer supplies
admission and cancellation/closure; the exact native intent/task remains readable
from PG. Cold restoration excludes closed or superseded Run/writer identities
for re-executable control work; MCP recovery only returns an uncertain outcome to
the still-pending task's original reply destination.
Concrete handlers retain their own tenant, resource and business transaction
checks. A confirmed effect can retry its original reply without repeating it.

Worker Tool availability and Skill requirements use the same effective-capability
resolver, including child grants, depth, roles and accepted device targets.
Availability is independent of the prompt policy controlling proactive delegation.

The #52 candidate reads addressed child history across invocations under one root Session and narrows Workspace capabilities on continuation. Its API and browser composition are opt-in. [Candidate contract](adr/0351-serving-delegated-history.md). In this composition one native delegation task names one child Run across Worker and Projector replacement. [Task identity](adr/0353-native-task-delegation-identity.md).

The root-only storage candidate can run a dedicated subagent executor. Its PG
transaction owns a named child and its per-request reply addresses. Projector
offers are bounded and asynchronous after dispatch authorization. The executor
places work through Worker management and publishes the result to Kafka. The
parent's native Harness settles its tool. [Named delegation contract](adr/0354-named-subagent-executor.md).

Subagents are native child Conversations in the same Session family. Their identity
and creation receipt survive parent interruption. Direct delegation recovers that
receipt; management operations are unsafe for automatic replay.
Workspace selection, context inheritance and working directory are separate choices.
Ultra enables proactive delegation. Model permits are local and fair and are not
held while waiting on another Agent or Tool. See [SUBAGENTS](SUBAGENTS.md).

Long text pastes become editable browser file drafts. Conversation attachments retain
immutable originals in the existing S3/PG reference authority; Workspace files are
mutable working copies. Upload confirmation requires original and placement
completion, while input confirmation retains PG/Pi's existing admission boundary.
History/Fork references preserve originals independently of Workspace deletion.
Edited queue attachments and promotion to steer co-commit through Pi; reuse shares
an original and creates a new Workspace placement. See
[ADR-0294](adr/0294-retained-user-attachments.md).

Explicit Workspace-only uploads from the composer/file panel use tus continuation
over existing file ports ([ADR-0295](adr/0295-workspace-file-transfers.md)). PG
retains bounded transfer grants; the actual receiver owns byte offset, staging and
publication. These files have no S3 original or native attachment reference.
Browser drafts persist before sending; reconnect queries progress and existing
input receipts without automatically resubmitting. Only completed files are
described to the model. Historical paths are not implicitly restored after
Workspace changes. See [working-file uploads](WORKSPACE_UPLOADS.md).

User image uploads enter Pi as visual content directly. Retained originals and
canonical Tool images use private S3 objects, independent of mutable Workspace
paths. `generate_image` and `show_image` use ordinary Tool dispatch and existing
bound image I/O; the Worker still owns canonical settlement. See
[CHAT_ATTACHMENTS](CHAT_ATTACHMENTS.md).



The organization-only [Skill market](SKILLS.md) stores immutable packages in S3,
installations and frozen Run selections in PG. At Run bootstrap, installed metadata
reaches Pi's public system section; instructions are read on demand. `skill(action=read)`
automatically prepares execution resources through the existing Workspace binding;
pure instructions and textual references need no VM. Ordinary Sandbox Tools run
scripts. `publish_skill` exports a Workspace directory through the fixed guest
file transport, while `skill(action=inspect)` resolves publication uncertainty from the
existing catalog. The Web creates an editable Agent request or imports local files.
Neither Tool loads user extensions into the Worker. Automatic project scanning,
mid-Run catalog reload and executable user extensions remain outside this slice.
See [ADR-0293](adr/0293-cloud-skill-runtime.md).

[ADR-0317](adr/0317-skill-actions-and-installation-identity.md) adds exact personal
installation removal through `skill(action=uninstall)`. PG revisions never reset
on reinstall. Published packages, frozen Run selections and Workspace copies
retain their independent lifetimes; no Agent receives organization-owner rights.

Worker preparation measurements use the existing stdout operational logger.
Public Harness/Models/Storage boundaries provide stage timings and aggregate
read/image counts. They do not enter native history, add reads for measurement,
or change cancellation/admission. See [OBSERVABILITY](OBSERVABILITY.md#worker-startup-and-request-preparation).

## Authorities and scaling

| Concern | Authority |
| --- | --- |
| Accounts, configuration, Runs, leases and resource intent | PostgreSQL |
| Native continuation, Inbox consumption, model retry and abort settlement | Pi Harness |
| Active Session publication | PG-authorized owner + transactional Kafka producer |
| Ordered acknowledged commits and retained live suffix | Kafka |
| Long-term native state, semantic history and query indexes | PostgreSQL materialization |
| Live views and routing observations | Rebuildable Worker/Projector memory |
| Workspace files and physical attachment references | Storage backend / exact mount receipts |
| Guest processes | Provider runtime and fixed Guest |
| Elastic idle deadline and expiry admission | PostgreSQL and resource management |
| Provider credentials, account selection and upstream continuation | CLIProxyAPI |
| Retained conversation attachments | Private S3 objects with PG/native references |

Worker replicas add Session-family slots; Projector replicas divide Kafka
partitions; Cube nodes add execution capacity. Cold Sessions do not require
dedicated processes or OS threads. Independent authorities are not duplicated by
an extra Actor framework, cache, scheduler or per-Step projection receipt.

The [ordered projection experiment](reports/ordered-projection-tail-20261118.md)
compares one and two Session Runtime partition owners with the same total
projection-pool capacity. [ADR-0334](adr/0334-ordered-projection-round-trips.md)
describes reducing PG calls inside each native commit, including atomic cursor
updates. This source candidate is under review and has not been released.

## Intentional coupling and unverified boundaries

- API and Projector are separate processes, but live SSE still needs the execution
  owner. A persistently failing record blocks its Kafka partition. Physical
  Session Lanes share one Worker and writer.
- Cold history waits for the necessary PG projection. Native live recovery also
  requires its protected Kafka suffix.
- Cube acceptance is not durable cross-boot process/result recovery. Missing
  physical evidence remains unresolved rather than being converted to success.
- The current single-host K3s deployment is not node-level HA. PG failover,
  independent Cube-node loss, multi-node Volume handling and fleet-scale capacity
  remain acceptance work.
- Very large cold visual-context uploads can still fail on the upstream network.
  Ordinary cross-Worker delta continuation does not prove that case.
- Shared-history Fork performance has measured read/write/collection tradeoffs;
  single-host timings are not fleet SLAs.

See [BACKLOG](BACKLOG.md), [EVALUATION](EVALUATION.md) and
[ASSET_RECOVERY](ASSET_RECOVERY.md) for open work and the scope of verified recovery.
Conversation deletion removes its owned family after quiescence; independent
Forks, referenced images and Workspace resources retain their own lifetimes.

## Self-hosted deployment boundary

All runtime services use K3s and stable Kubernetes Services. Docker is a build and
test dependency. PostgreSQL/Kafka/S3/provider infrastructure starts before platform
migration and application rollout. Native Cube/guest and application contracts
remain pinned.

[Scoped releases](COMPONENT_RELEASE.md) handle supported independent components.
Under [ADR-0327](adr/0327-workload-build-inputs.md), pinned Turbo prune derives
workload-specific dependency inputs from the single npm lockfile. Docker, CI and
release identities consume the same generated bytes. Worker imports/copies its
runtime modules without the Projector/history barrel. Test-only dependencies do
not become Guest build inputs; relevant production/Guest changes retain the gates.
Other runtime changes use the [matched release](MATCHED_RELEASE.md): build and
scan immutable artifacts, drain writers, confirm physical cleanup where required,
then verify native recovery and relevant real Luna/Cube behavior. Accounts,
configuration, credentials and retained Workspace assets are preserved.

[ADR-0324](adr/0324-registered-templates-and-matched-publication.md) keeps the
registered backend directory authoritative across Guest publication. The cold
operator advances its owned template mapping before controllers recover machines.
Confirmed early Cube creation receipts remain usable for exact cleanup after
native creation completion; missing/unfinished creation does not authorize deletion.

## Independent usage accounting

The #52 gateway journals provider receipts and commits batches directly to PostgreSQL with a restricted login. Metering values these facts asynchronously. Workspace capacity intervals retain their receiver. [ADR-0382](adr/0382-source-model-receipts-and-elastic-idle-window.md). Under ADR-0323 resource management records
platform-provided service availability and cutoff facts in PG; independent
metering settles complete service minutes with immutable receipts and prices.
Cube and BoxLite share that contract.
User-provided devices/backends are exempt from compute charges. Physical
observations are not relabelled as continuous uptime, and uncertain gaps remain
unpriced. Reclamation request/adapter/confirmation times are bounded diagnostics,
not authorization to release resources. Accounting has no lifecycle authority.
See [resource accounting](RESOURCE_BILLING.md).

Workspace bytes stay in the configured persistence backend. PG capacity/revision/pending
fields represent requested grow-only policy; the storage helper acknowledges
kernel enforcement. Ordinary Bash/file writes consult neither PG nor another
quota service. The VM's disposable system disk is not the Workspace capacity.
