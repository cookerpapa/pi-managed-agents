# Maintained backlog

## Minimal Session storage feasibility

- [ ] Qualify the unified #52 roles in the production matched release, including resource allocation, provider-specific acceptance and retirement of the old dispatch roles. Compare same-partition isolation, visible messages per second and synchronous PG cost. [Observation and dispatch plan](reports/independent-session-cutover-plan-20261128.zh.md#按-session-统一观察与派发).
- [x] Store ordinary Tool intent metadata in the same native commit row in v82. Preserve source positions, original parameters, delivery eligibility, and pending Tool presentation across a drained upgrade. [Session observation and dispatch](adr/0397-session-observation-and-dispatch.md).
- [x] Connect the existing Guest output preview to the owning #52 Projector and multiplex it through Session API. Verify a mid-command snapshot, replacement output, and dismissal on the formal Tool result. [Session streams](adr/0384-first-output-and-session-stream-multiplexing.md#public-session-streams).
- [x] Install the Pi Durable 1.0.0 SQLite-shaped PostgreSQL task comparison table in v81. Match the task columns and secondary index key order. [Native Flow history](adr/0398-native-flow-history.md).
- [x] Retire the per-message display coverage column in v80. Match the live draft to PostgreSQL by source position and carry the seal event sequence in the seal payload. Qualify snapshot races, Projector handoff and frozen Fork history. [Native Flow history](adr/0398-native-flow-history.md).
- [x] Retire saved-attachment reuse and store attachment ownership at native message positions in v79. Verify single-use upload tickets, source deletion with a retained Fork, and removal of object bytes after the last physical message reference. [Native Flow history](adr/0398-native-flow-history.md).
- [x] Embed input and attachment metadata in v78 message content. Retire the two message triggers, extra mail uniqueness index and copied navigation captions. Preserve read receipts, native bodies, visible Fork attachment references and collection. [Native Flow history](adr/0398-native-flow-history.md).
- [x] Store fencing on every message in v77. Recover the Projector fence from Flow history and resolve the original lease by Session and generation on the control side. Remove the three copied writer columns in the drained upgrade. [Native Flow history](adr/0398-native-flow-history.md).
- [x] Advance observed Workspace execute positions after Guest admission or a bounded failure in v76. Verify the original boot pin, acknowledgement recovery, durable attempt limits and delivery to the original reply topic. [Session observation and dispatch](adr/0397-session-observation-and-dispatch.md#durable-decisions-and-external-effects).
- [x] Preserve best-effort first workspace binding after a Flow cut in v75. Verify retained workspace intent ownership, the original frozen grant, and refusal of another Session or an ungranted tool. [Session observation and dispatch](adr/0397-session-observation-and-dispatch.md#durable-decisions-and-external-effects).
- [x] Retire the context head and world address columns in v74. Verify role-indexed context selection across a Fork and reconstruct world document retirement from native history before upgrading v73. [Native Flow history](adr/0398-native-flow-history.md).
- [x] Retire the per-commit native object maximum column and index in v73. Verify derivation at compaction and seal boundaries, the inherited ID floor, and a drained v72 upgrade. [Native Flow history](adr/0398-native-flow-history.md).
- [x] Move the native Agent Document ID into the `pi.agent` payload in v72. Verify cold configuration lookup, preserved Fork references, retirement records and replay across the v71 upgrade. [Native Flow history](adr/0398-native-flow-history.md).
- [x] Retire redundant conversation columns from independent Flow messages and Fork ranges in v71. Verify non-root refusal, stable Fork cutoffs across upgrade, browser pagination, cold context loading and history reclamation. [Native Flow history](adr/0398-native-flow-history.md).
- [x] Retire the duplicate model retry record in v70. Verify native backoff for generation and automatic or manual compaction, conflicting same-coordinate replay and the drained v69 upgrade. [Native Flow history](adr/0398-native-flow-history.md).
- [x] Retire the standalone compaction range record, column and index from v69 history. Verify clean install, drained v68 migration and native task recovery. [History schema review](reports/independent-session-schema-review-20261203.zh.md#v69-正文表审查).
- [x] Enable native partition queues in the matched #52 Projector image after verifying transport feature parity. Group adjacent Flow history appends and preserve replay conflicts and dependent-operation ordering. [v68 measurements](reports/independent-session-cutover-plan-20261128.zh.md#v68-原生分区队列与历史合批).
- [x] Route Projector notifications to individual Session loops in the owning replica. Verify same-batch hints, stale ownership and periodic discovery after missed or deferred wakes. [Directed wake acceptance](reports/independent-session-cutover-plan-20261128.zh.md#按-session-定向唤醒).
- [x] Retire the old dispatch and settlement paths from v67 serving. Preserve historical Agent mail visibility and retry the original encoded reply after a temporary Kafka send failure. Keep deterministic command refusals ordered with their Session cursor. [v67 retirement](reports/independent-session-cutover-plan-20261128.zh.md#v67-退役旧派发与结算).
- [x] Remove the retired dispatch and settlement fixtures from the checkout. Keep previous-version migration verification image-based and run the remaining acceptance against the current schema.
- [x] Verify the v66 Workspace handoff with a disposable Cube VM, including actual Guest admission, mounted file tools, five scoped HTTPS replies and cleanup. [v66 serving acceptance](reports/independent-session-cutover-plan-20261128.zh.md#v66-统一观察器配套运行).
- [x] Compose the v66 observer with Workspace and hosted tool dispatch, Session commands, and control settlement. Verify an independent Bash reply and an MCP request that advances the loop while its final result is held. Bind role selection to the matched installation's cutover. [v66 serving contract](reports/independent-session-cutover-plan-20261128.zh.md#v66-统一观察器配套运行).
- [x] Continue Session observation over retained PG facts when the Kafka replay start advances. The PG-backed routing regression covers replica transfer and settlement of pending work before the new Kafka replay start. [Retention boundary](reports/independent-session-cutover-plan-20261128.zh.md#v65-工具意图与按-session-补查).
- [x] Persist the original tool delivery route with its admitted intent, reconstruct the Pi arguments, and test Session-scoped polling and replica transfer against PG. On the v65 serving fixture, return a Bash result through its original Kafka reply route and settle the seal while the legacy observer is held. [v65 acceptance](reports/independent-session-cutover-plan-20261128.zh.md#v65-工具意图与按-session-补查).
- [x] Establish Session observer cursor transactions, bounded Session loops, Guest term and ordinal checks, and transaction-aware Session command handlers. [Initial acceptance](reports/independent-session-cutover-plan-20261128.zh.md#观察器基础的首批验收).

- [x] Integrate confirmed dedicated-machine fault settlement and rebinding in #52 v64. Verify v63 upgrade, unknown tool effects, unchanged allocation ownership, queued input preservation, Worker handoff, and Chrome recovery. [Session recovery after a confirmed machine fault](adr/0395-development-machine-system-disk.md#session-recovery-after-a-confirmed-machine-fault).

- [x] Integrate elastic directory selection and ordered missing-directory recovery in #52 v63. Verify v62 upgrade, ordered Worker stop and handoff, Chrome selection and rebinding, and reopening eligible mail. [Working directory selection and recovery](adr/0396-session-workspace-authority.md#working-directory-selection-and-recovery).

- [x] Retire the duplicate native call ID from the child Session in v62. A drained v61 upgrade preserves the call position and reader grants. Serving checks cover navigation, subtree pruning and retained Fork history. [Delegation call identity](adr/0396-session-workspace-authority.md#delegation-call-identity).

- [x] Retire four redundant columns from the independent Session relation in v61. Verify the drained v60 upgrade, derived work state, hidden Session retirement, reader grants and preserved Fork history. [Session state and visibility](adr/0396-session-workspace-authority.md#session-state-and-visibility).

- [x] Consolidate the two Session rows and retire Project identity from Workspace ownership in the v60 candidate. The v58 upgrade preserves Session, Flow, Workspace and environment IDs. Isolated serving checks cover child admission, Fork, prune, Workspace rebinding, first Tool dispatch and deletion. [Session and Workspace ownership](adr/0396-session-workspace-authority.md).

- [x] Retire the dedicated allocation generation from the database and provisioning and resource contracts. Keep the allocation identity immutable and verify v57 upgrade after an older instance is released. [Dedicated identity](adr/0395-development-machine-system-disk.md#allocation-identity-after-automatic-replacement).

- [x] Keep the original dedicated development machine instance through pause and resume, quarantine confirmed faults without replacement, and prevent implicit deletion during matched maintenance. [Dedicated lifecycle](adr/0395-development-machine-system-disk.md).

- [x] Describe the actual retained directory in the independent Worker system context and in a confirmed Guest allocation-change result. Exercise both compute-mode switches and a directory-only change. [Workspace contract](adr/0395-development-machine-system-disk.md).

- [ ] Qualify dedicated pause and resume on the original Cube and BoxLite instances, then migrate existing dedicated home volumes and retire the old mount. [Storage decision and acceptance](adr/0395-development-machine-system-disk.md).

- [x] Retire the independent Session's public native conversation column and validate the calling Agent's root at Skill and MCP admission. [v57 review](reports/independent-session-schema-review-20261203.zh.md#v57-公开-session-的-pi-对话编号退役).

- [x] Retire the independent Session Agent revision column. Preserve the title, Flow and surviving view grants through the drained upgrade. [v56 review](reports/independent-session-schema-review-20261203.zh.md#v56-会话级-agent-修订列退役).

- [x] Move sandbox version selection from Turn creation to the resource owner's first allocation. Qualify new versus reused bindings across a V1/V2 rollout, concurrent tool requests, Worker replacement and seal-before-allocation reclamation. [Binding-time decision](adr/0394-observed-compute-and-session-defaults.md#environment-selection-at-binding).

- [x] Route Session configuration commands to the Session management controller. Create the child, its initial directory reference and its opening input atomically. Qualify delegated MCP access and keep remote calls and sandbox file operations on their execution endpoints. [Agreed division](reports/independent-session-cutover-plan-20261128.zh.md#会话管理控制器的分工).

- [x] Make Agent Skill installs and uninstalls Session-local, with selected-Session and user-wide installation choices in the market. Qualify next-request refresh, Worker replacement and isolation between sibling Sessions. [Scope decision](SKILLS.md#52-session-installations).

- [x] Align workspace file access, Fork receipts, workspace statistics, deletion counts and execution-scope project attribution with the effective Session or frozen Turn grant. The public identity columns still have foreign keys. [Workspace ownership audit](reports/independent-session-schema-review-20261203.zh.md#v53-工作区归属).

- [ ] Include immutable directory snapshots and their referenced Skill versions in the existing Skill retention review. A submitted delegation can still need its snapshot before a child Session references it.

- [x] Advance sidebar activity on successful new human chat mail and preserve it through pruning. [v55 field review](reports/independent-session-schema-review-20261203.zh.md#v55-侧栏排序与-session-字段总览).

- [ ] Review retirement of the public Session edit timestamp and the obsolete prune visibility marker. Account for existing hidden rows, public response fields and the activity index. [Timestamp audit](reports/independent-session-schema-review-20261203.zh.md#v53-的创建修改活动与裁剪时间).

- [ ] Move Session bootstrap and authorization to one source for model defaults, owner and native identity before retiring the public aliases. Review the remaining Project and Workspace keys separately from the resource catalog. [v55 field follow-up](reports/independent-session-schema-review-20261203.zh.md#v55-模型所有者与-session-身份复核).

- [ ] Review replacing the public Session state in list, detail and composer reads, and retiring the public row-version trigger's queue notifications on update and deletion. [v53 findings](reports/independent-session-schema-review-20261203.zh.md#下一组的审查结论).

- [x] Retire the two public Session counters in the independent installation. Preserve Flow-local display coverage, SSE resume, mailbox ordering and prune observation through the matched upgrade. [v53 schema](reports/independent-session-schema-review-20261203.zh.md#v53-公开-session-的展示与信箱计数).

- [x] Retire the reviewed 13 columns in the independent installation. Qualify the within-record cutoff, child origin, Stop cutoff and original receipt replay through the matched serving roles. [v52 schema](reports/independent-session-schema-review-20261203.zh.md#v52-已完成的字段清理).

- [x] Keep the closed prune generation in destination Flow history, reserve retiring descendants, and reopen Session intake after observation. Verify old-writer rejection and whole-Session retirement on the [v51 serving path](reports/independent-session-cutover-plan-20261128.zh.md#v51-裁剪记录与整会话删除).
- [x] Qualify observed elastic reclamation and Turn-scoped bindings across takeover.
- [ ] Decide final execution-side revocation before enabling hot route caching. Track the three deferred decisions in [ADR-0394](adr/0394-observed-compute-and-session-defaults.md#deferred-review).

- [x] Remove the independent active-scope Run alias and the retired family supervisor request table. Qualify fresh/drained installation, surviving column privileges, scope checks and child delivery. [v48 evidence](reports/independent-session-schema-review-20261203.zh.md#v48-执行视图和模型断流).
- [x] Align the independent Session list, detail and environment readers with the model selector and the next Turn after workspace rebinding. [Serving acceptance](reports/independent-session-cutover-plan-20261128.zh.md#v49-默认设置与弹性计算回收).

- [x] Publish single-work Stop into the Session partition and settle it by observation. Qualify a Stop before adoption, a preceding normal finish, a preceding fault with no replacement Worker and interruption text in the next model request. [Candidate gate](reports/independent-session-cutover-plan-20261128.zh.md#v45-单会话有序-stop).
- [x] Qualify fixed subtree Stop/resume targets and partial batch retries before matched release.
- [x] Qualify adopted-only Agent mail with both the live stream and refresh while the control observer is delayed.
- [x] Remove Turn-based presentation grouping and the active-opener lookup from the independent timeline after the rendering and stream consumers agree on message positions.

- [x] Move Turn creation and metadata freezing into control admission, settlement and mail resume. Retire Worker mailbox claims and their database fields. Exercise concurrent intake, stopped unread openers, lease-only claims, immutable settings and handoff. [v44 cutover](reports/independent-session-cutover-plan-20261128.zh.md#v44-控制面建轮与配置冻结).

- [x] Remove personal Linux and Android executors, their public and private ingress, device catalogs, bindings and frozen snapshots. [ADR-0393](adr/0393-managed-execution-only.md).

[December 2 implementation order and combined acceptance](reports/independent-session-cutover-plan-20261128.zh.md#12-月-2-日统筹实施顺序).

- [x] Isolate a demonstrably inactive Session at the first authority read of a batch; verify healthy claims execute and takeover still requires the ordered fault boundary.
- [x] Move pending ordinary mail to Session ownership, enforce the seven sender/mode combinations and migrate all first-input paths including fresh child creation.
- [x] Remove manual withdrawal of the accepted ordinary opener and the six Turn input copies. Keep subsequent queue actions and Stop returns. [v40 acceptance](reports/independent-session-cutover-plan-20261128.zh.md#v40-普通首信与-turn-字段).
- [ ] Qualify the Projector’s operation grant through Cube and BoxLite binding. Qualify first dispatch after writer loss, resource revocation, exact cancellation, and closure of direct Worker admission. [Agreed authority boundary](adr/0381-tool-driven-elastic-retention.md#52-decision-after-the-v40-schema-review).
- [x] Retire the five disabled public legacy tables and the independent installation's obsolete `prefix_finish`. Migrate live readers and check restrictive drops on fresh and upgraded installations. [v40 dependency inventory](reports/independent-session-schema-review-20261203.zh.md#v40-复核与退役顺序).
- [x] Reserve a follow-up at onYield and adopt that exact input after the answer commits and Pi is idle. Qualify crash recovery before and after both publications.
- [x] Settle adopted inputs and seals in partition ranges with the control cursor in the same synchronous transaction. Expose read receipts after the control commit and reconcile after PG restart. [v34 checks](reports/independent-session-cutover-plan-20261128.zh.md#v34-控制侧结算已读).
- [x] Address independent Stop by the applied Session history position, including the seal before new work and the empty-flow origin. Preserve unread mail on repeated opening and cross-worker recovery.
- [x] Migrate v42 held rows to pending under the Session pause flag in v43. Apply the same eligibility to claim, hot reads and notifications; retain user draft returns and the attachment pins. Qualify normal closure after a Stop request, user continuation ahead of paused Agent mail and upgrade rollback. [Candidate evidence](reports/independent-session-cutover-plan-20261128.zh.md#12-月-4-日-stop-实施与验收).
- [x] Qualify both mail/resume lock orders through the explicit resume API with the range-based Stop contract.
- [x] Implement sidebar subtree Stop and resume using fixed, authorized management descendants. Verify empty-mailbox resume, independent Forks, partial retries and a later user pause. [Product contract](adr/0391-session-mail-adoption-and-work-scoped-stop.md#侧栏操作的范围).
- [x] Clear the node-tar high-severity finding. Install the digest-pinned Confluent release module with the fixed extractor on the host and in both Kafka runtime images. Keep the audit gate active.
- [x] Coalesce two authorized clients stopping the same work. Verify both clients' retries preserve the original receipt and leave a newer Turn unchanged.
- [x] Exercise lost abort notifications and a wedged Worker alongside healthy sibling Sessions. Verify local slot release across process supervision. [Acceptance matrix](reports/independent-session-cutover-plan-20261128.zh.md#12-月-4-日-stop-实施与验收).
- [x] Protect prepared objects while their physical Turn is unfinished and give matched Session timers and attachment collection one owner each.
- [x] Retain the closed epoch on the logical Session across a Flow change and GC. Reject a late old publication under a cold reader denied Turn, lease and edit-audit access.
- [x] Order prune in the Session partition and gate physical collection on the actual broker floor. Exercise the equality boundary, cold takeover, late old writers and a surviving Fork. [Accepted design](adr/0380-session-history-retirement.md#accepted-52-amendment-for-pruning).
- [x] Verify physical removal of the v37 Turn tool-wait column on a fresh database and a drained v36 upgrade. Both installed schemas expose the resource authorization view with message-based display coverage.
- [ ] Keep model startup scoped to the selected working directory and sandbox type. At dispatch, resolve the current authorized instance for a fresh operation. Carry a confirmed replacement notice in its canonical tool result, including command errors. Exercise a same-Turn replacement, lost admission ACK, delayed cancellation and concurrent tool results before cutover.
- [x] Remove Turn and lease mutations from the #52 Kafka projection path. The history role is denied scheduling-table privileges. A separate control process observes seals and releases leases. Real PG acceptance covers Bash, normal completion, fault and takeover.
- [x] Address independent Session history pages, navigation and manual Fork/prune by visible message position. Preserve an interrupted reply across source collection and cold continuation.
- [x] Apply the [accepted Session and Flow naming decision](adr/0392-session-owned-execution-history.md#session-and-flow-identifiers) to the independent schema and its callers. Exercise claim, Fork and pruning with distinct logical Session and writable Flow IDs.
- [x] Consolidate independent Session addressing across Kafka, Tool grants and callbacks, command offers, model source receipts and Session input responses. Retire the old Session-log prefix at a drained matched cutover and preserve Kafka offsets and retained PG history.
- [x] Keep the independent Turn identity through the in-process claim, native origin, projection, Pi binding, model permit and sandbox operation. Preserve a different root Run in the family runtime and the persisted identity of an existing resource reservation.
- [x] Remove `capture_turn_skills` and `run_skill_catalogs` from the matched independent installation. The Skill Tool and model now resolve the scoped installation directory, and personal install/uninstall results carry the revision hint.
- [x] Resolve name-only Skill reads at the original model request. Kill the Worker after the proposal, replace the selected package version, and verify both the recovered read and the next request against their native intents and returned package contents.

- [x] Ship and cold-restore the shared draft changelog in the independent Projector. Verify an asynchronous suffix, source execution replay, interrupted text, fresh Web subscription and the previously expired duplicate-seal range. [Integrated evidence](reports/independent-session-cutover-plan-20261128.zh.md#kafka-共享草稿的安装与接手).

- [x] Retire Projector-side sandbox binding on the independent path. Verify a delayed first Bash leaves the partition free, the resource owner authorizes the frozen compute identity, and Stop addresses the original operation. [v32 evidence](reports/independent-session-cutover-plan-20261128.zh.md#v32-首次沙箱绑定移到执行侧).
- [x] Historical claim-time version pin (superseded for the target by the binding-time decision above). Verify project rollover before the first Bash, the next Turn selecting the new version and takeover retaining the prior claim.
- [x] Cache original Guest targets only for exact operation cancellation. Verify a warm Stop with zero binding lookups and a revoked route rejecting a new execution.
- [x] Run granted read, write, edit and bash in the fixed Guest. Verify a lost write is not sent again, packed image transport and a cold Fork on another Worker.
- [x] Reconstruct active #52 bindings from the current execution scope on resource-manager adoption, preserving the original address for outstanding cancellation after explicit closure.
- [ ] Qualify first allocation and management takeover through the deployed execution/management roles; the real-Guest transport test supplies the physical binding.

- [x] Remove built-in GitLab credentials and issue intake, Web SSH and workspace terminals in the v20 candidate. Verify retired routes and bounded viewport navigation, including its 20 marks, child links and Flow changes. [v20 checks](reports/independent-session-cutover-plan-20261128.zh.md#v20-候选进展).
- [ ] Repeat these acceptance checks on the final matched release with the revised transcript paging, Worker recovery and compaction readers. [ADR-0389](adr/0389-retire-gitlab-and-interactive-workspace-access.md).

- [x] Use the effective predecessor seal for cache locality on the #52 serving Worker, including a settled user Stop. Verify cold, memory and SSD context equality, Fork range checks, expired snapshots and fault-winning closure. [Candidate results](reports/independent-session-cutover-plan-20261128.zh.md#v24-用户-stop-后的续聊).
- [x] Bound transcript selection and proposal reads on long Turns. Exercise the actual latest and mid-history query plans with unrelated seals and a sparse frozen-text index. [Read measurements](reports/independent-session-cutover-plan-20261128.zh.md#v26-长-turn-的分页代价).
- [x] Authorize shared attachment reads against visible message coordinates. Exercise public upload and Fork access as an invoker denied SELECT on physical Turns, including the v34→35 read-only upgrade.
- [x] Page #52 Web transcripts by visible committed message coordinates, preserve adopted input and schedule provenance across Fork/source deletion, and qualify reads with no access to Turn control relations. [v25 checks](reports/independent-session-cutover-plan-20261128.zh.md#v25-网页读取会话历史).
- [x] Use effective seal history for previous-Turn fault reads, Fork and quiescent history retirement; validate empty compaction, old model failure, Stop, late IDs and nested branches. [v27 evidence](reports/independent-session-cutover-plan-20261128.zh.md#v27-故障接手和分叉的历史边界).
- [x] Remove the native platform Run document on the independent serving Worker. Recover a child proposal across loss before admission and qualify Fork cache reads without a source Turn header. [v28 checks](reports/independent-session-cutover-plan-20261128.zh.md#v28-独立-worker-的绑定与原生编号).
- [x] Project original Pi task and submission records and remove the terminal history head and the candidate `runs` view. Verify Stop between input adoption and the first model request, handoff, warm continuation, Fork and a drained upgrade. [v29 acceptance](reports/independent-session-cutover-plan-20261128.zh.md#v29-原生记录与-turns).

- [x] Serialize manual compaction at the tool or answer boundary and retire native Inbox payload storage on the #52 candidate. [ADR-0390](adr/0390-serial-manual-compaction.md).
- [x] Switch manual compaction projection, admission, Worker recovery, maintenance completion and Web observation in candidate v22. Drop the Turn aggregate, keep original selection and backoff on takeover, and observe command outcomes over the snapshot and SSE. [Candidate evidence](reports/independent-session-cutover-plan-20261128.zh.md#v22-手动压缩).
- [x] Remove the history-edit audit and GC offset trigger from ordinary Projector recovery. Repeat the retained-Kafka overlap, shared Fork, source deletion and rotated-prefix checks on the v26 serving images. [GC and cold-start evidence](reports/independent-session-cutover-plan-20261128.zh.md#v20-候选进展).
- [ ] Combine retention-floor recovery with the shared draft changelog on the final installation and verify active draft coverage and external-effect deduplication.

- [x] Accept a public independent Session compact command before idle Turn allocation. Connect claim, active Worker wake and repair, Pi placement, Stop, command-ID lookup and the Web pending status; exercise a maintenance-only takeover. [v19 contract](adr/0386-queued-session-compaction.md).

- [x] Replace the synthetic start and per-viewer internal SSE on the v17 serving paths under [ADR-0384](adr/0384-first-output-and-session-stream-multiplexing.md). Verify draft-first, terminal-only handoff, shared subscriptions and independent resume cursors. [v17 evidence](reports/independent-session-cutover-plan-20261128.zh.md#v17-集成状态).

- [x] Recover ordinary Session writer admission from effective history boundaries, including an open control lease behind an already closed epoch. Verify cold replay and subsequent in-memory fencing with restricted PG permissions.
- [x] Expose the ready owner’s inclusive seal position on the private management port. Exercise blocked lower SQL, late and duplicate seals, cold reassignment, idle PG restart and LISTEN disconnect. [Serving evidence](reports/independent-session-cutover-plan-20261128.zh.md#控制侧读取已处理的封口位置).
- [x] Preserve the original command catalog publication when its retained definitions round-trip through PostgreSQL JSONB during activation. Verify a genuine command revision still rejects stale confirmation.
- [x] Exercise cold readiness after retention removes an already-processed duplicate beyond the last PG fact using the broker floor under ADR-0387. The v31 Projector recovered at 17 and its observer held the subsequent fault until it could prove the missing control prefix. Track an incomplete active draft under the separate shared-changelog gate. [Original reproduction](reports/independent-session-cutover-plan-20261128.zh.md#留存边界的复现).
- [x] Project the effective boundary before control settlement in the serving transaction. The v29 native-history layout supersedes the earlier terminal history head. Verify rollback after the seal insert, exact-position retry and real takeover with Stop and follow-up.
- [x] Persist missing admitted call and operation IDs for sender recovery. Keep the existing MCP, Guest and child delegation references. Verify opposite parallel admission orders with no destination receipt.
- [x] Route the versioned schedule Tool to the Session command executor, sharing its scheduling service and co-committing the original command reply. [v18 contract](adr/0385-sender-tool-admission-and-schedule-execution.md).
- [x] Hold due Flow collection while its current writer has an effective seal without matching control settlement. Verify release and retry on the actual collector.
- [x] Switch the #52 serving Projector to asynchronous history and seal writes. Observe certified ranges on the existing scheduler, re-poll quiet partitions, protect active leases and settle the control cursor with the decisions. [v31 failure and capacity evidence](reports/independent-session-cutover-plan-20261128.zh.md#v31-控制侧观察封口).
- [ ] Qualify the observer with the shared changelog across an expired source suffix, long-running writers and the final retained-history and SSE gates before production cutover.

- [x] Verify the provider Dockerfile and the #52 Session Worker together with a local Responses upstream and no Metering receiver. Preserve source, attempt and writer attribution.
- [x] Reuse the source-message INSERT plan on fresh and existing #52 installations. Verify repeated and conflicting rows and compare the same mixed trace. [Measurements](reports/session-projection-handoff-20261130.md).
- [x] Exercise native librdkafka partition queues in the #52 Projector, including cooperative reassignment and old-owner SQL. [Trial and measurements](reports/projector-native-queues-20261130.md).
- [x] Compare ordinary message and seal latency by Kafka position and replay the same 960-Turn load with 256 and 1,024 local records per partition. [Message timings](reports/projector-native-queues-20261130.md#普通消息与同分区排队).
- [ ] Ship the selected native partition queues in the matched #52 Projector image, preserve its Kafka authentication and compression capabilities, and repeat cooperative handoff, actual controller dispatch and terminal-latency acceptance. [Cutover sequence](reports/independent-session-cutover-plan-20261128.zh.md).

- [x] Restore takeover after a failed predecessor Turn and expose projected manual compaction status to the Session API. [Serving checks](reports/independent-session-cutover-plan-20261128.zh.md#前一轮失败后的交接与压缩状态读取).

- [x] Settle the original Turn when the predecessor committed its final native answer and lost its Worker before publishing finish. Verify normal takeover, Stop and new follow-up through the same serving roles. [Failure and recovery measurements](reports/independent-session-cutover-plan-20261128.zh.md#原生回答已完成时的-worker-交接11-月-30-日).

- [x] Remove the Session usage command and wire the #52 gateway journal to PostgreSQL through a receipt-only login. Keep context status and source facts. Apply the approximate elastic idle window in the same candidate. [Decision](adr/0382-source-model-receipts-and-elastic-idle-window.md).
- [ ] After #52, optimize tenant-scoped personal statements and assess idempotent daily and cumulative administrator summaries over model receipts and sandbox service intervals. Benchmark batch minute settlement independently of report reads. [Scale evidence](reports/elastic-retention-and-usage-200k-20261129.md).

- [x] Measure 200,000 elastic renewals, minute settlement and tenant statement reads on the integrated #52 schema. Compare [batch sizes, query plans and collector limits](reports/elastic-retention-and-usage-200k-20261129.md).

- [ ] Deliver [Turn binding and tool-driven elastic retention](adr/0381-tool-driven-elastic-retention.md) through the #52 serving and resource roles. Verify renewal/expiry races, warm and cold cache behavior, physical target continuity.
- [ ] Integrate [#49 direct source receipts](https://github.com/cookerpapa/pi-managed-agents/issues/49) with ADR-0355 on this candidate. Verify source records, minute settlement, late writer attribution and Metering downtime on the matched deployment.

- [x] Preserve selected native model retry deadlines across Worker takeover. Verify the remaining summary attempt uses the original selected history.
- [x] Exercise the 4 MiB independent Session log transport through the shared Session API and the projection database. Verify warm and transferred SSE ownership using two Projectors.

- [x] Remove the serving partition cursor and retain proof of physically collected offsets on the existing Flow retirement records. Rebuild only reassigned partitions during cooperative Kafka handoff.
- [x] Retire the native handoff package in v30. Verify the actual next model request after a fault, interrupted text and Stop, original compact range and backoff, exact MCP reply waits and Bash unknown without shell replay. [Serving and native checks](reports/independent-session-cutover-plan-20261128.zh.md#v30-从封口前的历史接手).

- [x] Move stable display coverage and the accepted writer cutoff to their source facts on the #52 serving path. Remove the physical Turn display counters and verify the late-transaction case after closure. [Cutover and pending recovery evidence](reports/independent-session-cutover-plan-20261128.zh.md).
- [x] Restore a previously selected manual summary range from its ordered history record. Verify a later chat answer, a provider retry and a crash before selection.
- [x] Retain an accepted manual compaction as an internal command and resume its original task with the same instructions on a cold #52 Worker.

- [x] Stop writing the per-Turn Projector checkpoint and replay pins in the independent Session consumer. Verify cold reassignment and Worker handoff with PG rejecting any nonempty checkpoint.

- [x] Record the first ordered publication per writer in message history and remove the three mutable Turn start-position columns on the #52 serving path. [Integrated cutover](reports/independent-session-cutover-plan-20261128.zh.md).

- [x] Record segmented history edits, delay physical collection for seven days, and verify final-reference collection through the serving maintenance role. [Recovery comparison](reports/retained-source-cursor-20261128.md).

- [x] Package the candidate serving entrypoints in the matched Dockerfiles and rehearse inventory-bound legacy retirement with transactional rollback and reference-checked attachment cleanup. Production traffic still uses its prior deployment. [Cutover plan](reports/independent-session-cutover-plan-20261128.zh.md).

- [x] Route versioned subagent, send_message and schedule commands through the Session command executor. Verify selection before any intent, takeover, hard disable, expiry and duplicate delivery with the matched images.
- [ ] Recheck ordinary-message Turn writes with the final fencing and ordered-Stop layout.

- [x] Reconcile scoped Skill and MCP directories over existing Worker management connections. Verify two Workers, per-tool MCP refresh, immutable text-only Skill reads before and after uninstall, takeover and a single remote execution.
- [ ] Connect workspace-backed Skill materialization through the execution endpoint and qualify its frozen package version on the final serving image.

- [x] Compare duplicate final-answer projection in both commit orders and after sealing, with and without the stored partition cursor. [Handoff matrix](reports/independent-session-cutover-plan-20261128.zh.md#两任-projector-重放同一条回答).

- [ ] Qualify the shared draft changelog and recovery bounds on the cursor-free #52 installation under PG crashes, delayed SQL after reassignment and history collection. Preserve the already tested interrupted text and snapshot-first subscription.

- [ ] Complete the remaining #52 storage and cutover gates, including sustained settlement latency after ordered terminal arbitration. [Serving race, regression fixes and upgrade measurements](reports/independent-session-claim-settlement-20261128.md).

- [ ] Deliver the [#52 integrated cutover plan](reports/independent-session-cutover-plan-20261128.zh.md) through the serving images and the matched release operator. Include Turn creation on claim and the scheduled-input/steer race in the public API regression suite.

- [x] Move candidate business references to physical Turns and mailbox inputs. Exercise a scheduled Turn, attachment lifetime, frozen Skills and execution bindings on the segmented installation. [Ownership changes](adr/0378-independent-turn-references.md).

- [x] Connect mixed native ready-prefix projection, receipt-based usage and named child creation to the independent Session images. [Serving audit](reports/independent-session-reconciliation-20261128.md).

- [x] Claim Turns directly, promote late input on closure, render delivered/read receipts and reuse a verified source prefix on a Fork’s first Turn. [Acceptance](reports/turn-queue-fork-receipts-20261128.md).

- [x] Use a point mailbox lookup and an unfinished-Turn index in the serving candidate. Verify online upgrade, recovery from a cancelled build, and index maintenance cost. [Results](reports/session-claim-selector-integration-20261127.md).

- [x] Profile the exact Session selector under short and long histories, compare an unfinished-Turn index and measure backpressure at fixed arrival rates. [Evidence](reports/session-claim-selector-20261127.md).

- [x] Measure and batch independent Session lease grants; preserve ownership and rollback under concurrent claims. [Claim timings and remaining load tail](reports/session-claim-cost-20261127.md).

- [x] Serve authenticated text from the segmented queue through separate API, Projector and Worker images, then read the result through Web and continue on a replacement Worker. [Evidence](reports/independent-session-serving-20261127.md).
- [ ] Connect a real Guest round through these images and measure mixed traffic with batched projection. Reconcile the remaining read, recovery and deployment gates in the [integration audit](reports/independent-session-serving-20261127.md).

- [x] Pin ordinary Tool implementations during model sampling. The independent candidate routes pending calls to [retained Tool implementations](adr/0374-retained-tool-implementations.md) for seven days by default and applies explicit disable at execution admission.

- [x] Connect independent root Sessions to the [HTTP MCP execution path](adr/0373-independent-session-mcp.md) and verify directory changes and Worker handoff against a real server.

- [x] Navigate direct delegations at their adopted inputs. Prune children founded in a removed suffix and preserve independent Forks. [Delegation navigation](adr/0372-delegations-in-input-navigation.md).

- [x] Reopen settled histories from Worker SSD after RAM expiry or restart, account for delta writes, and verify rollback, quota and PG fallback. [Evidence](reports/worker-ssd-continuation-20261127.md).

- [x] Reuse verified image-bearing histories across normal Turns, give their cache holder bounded scheduling preference, and verify cold fallback after pruning, expiry and missed wakes. [Acceptance](reports/warm-image-continuation-20261127.md).

- [x] Freeze the model and authorized Workspace on Turn admission, including the successor after late mail. [Turn semantics](adr/0368-session-defaults-and-turn-snapshots.md).
- [x] Read adopted inputs from retained Entries, keep unread Agent mail across Stop, and resume delivery on explicit human input. [Recovery and Fork acceptance](reports/turn-input-navigation-20261126.md).

- [x] Skip PG lookups at clean tool boundaries and confirm pending steers on the current Worker. Exercise races, dropped acknowledgements, reconnect and lease rotation. [Decision](adr/0367-worker-steer-hints.md).

- [x] Keep pending inputs and edits in PG. Place one eligible input in native history at each boundary, retain only nonempty native maintenance payloads, and reconcile at the ordered writer seal. [Decision](adr/0366-pg-input-boundaries.md).

- [x] Direct new inputs to the independent Session owner, confirm take-back at the Pi boundary, and acknowledge named delegation at registration. Children report explicitly through their family mailbox. [Candidate evidence](reports/session-mailbox-20261126.md).
- [ ] Deferred — define `wait_for_input` and durable wake conditions if a workload requires suspended Sessions to release their slots.

- [x] Wire the directed readiness router into independent Session claiming and measure PG selection attempts with 1,000 management sockets. [Acceptance](reports/segment-worker-wake-20261126.md).

- [x] Give independently scheduled child Sessions their own Worker leases on the segmented candidate. Verify competing claims, parent/child loss, ordered sealing, cold Pi continuation and result delivery. [Acceptance](reports/independent-child-leases-20261126.md).

- [x] Implement and measure frozen segment Forks, clipped public paging, attachment retention, and guarded collection on the candidate. [Results](reports/segmented-session-forks-20261125.md).

- [ ] Deferred — evaluate independent Session scheduling under slot exhaustion. Reproduce parents occupying all execution slots while their children are ready. Check how a child can run if a future explicit waiting tool parks the parent, including completion racing with the wait or Stop. Choose a scheduling strategy when revisiting this item. The current [Fork study](research/session-fork-design-review-20261125.md) assumes sufficient execution slots.

- [x] Reuse the admitted operation and its cached binding for live Stop. The [PG routing check](../scripts/experiments/minimal-session-storage/workspace-routing-recovery.mjs) observed zero routing reads on a warm Stop and recovered the same Guest with one locator and one binding read after revocation.

- [x] Explain remote Bash Stop in subsequent model context and give reply records a seven-day broker retention window. Verify truncated, missing and still-readable mailboxes. [ADR-0361](adr/0361-stop-context-and-mailbox-retention.md).

- [x] Compare immutable Bash intent, derived waits and record-local root display coverage on the candidate primary. [Write, read and recovery study](reports/bash-intent-log-20261125.md).

- [x] Exercise proposal, execute-intent, reply-only and canonical Bash-result boundaries across one or two Worker losses. [Sealed Bash experiment](reports/sealed-bash-unknown-20261125.md).

- [x] Validate exact Entry paging, combine Run updates with matching display coverage, and test partition handoff and memory-only Tool waits. [Candidate page and write measurements](reports/candidate-page-and-write-cost-20261124.md).
- [ ] Decide on the matched storage cutover after fleet-representative peak tests. The Bash log experiment supplies a cold pending reader. The candidate broker now owns reply record expiry. Other tool kinds and the default layout still use durable Run references.

- [x] Audit single-primary history load using actual Chrome wheel events, indexed page plans, separate backend CPU counters and a controlled projector replay. [Scroll and IO evidence](reports/scroll-demand-and-primary-cost-20261124.md).

- [x] Exercise physical PG read splitting with paired Kafka projection, lagged history, primary SSE recovery and a stopped standby. [Study](reports/physical-history-read-split-20261124.md).

- [x] Compare and simplify the visible-Run page query, verify a scoped plan on the public reader and test early stopping across 128 physical history ranges. [Experiment](reports/flow-page-selector-20261124.md).

- [x] Measure database CPU per complete page and replay the same Kafka workload with direct, ordinary Flow and nested Flow reads. [Matched benchmark](reports/matched-paging-cpu-20261123.md).

- [x] Distinguish row locking from CPU and WAL contention during public paging using same-Run open transactions and paired CPU quotas. [Evidence](reports/flow-tree-and-paging-20261123.md#do-history-reads-block-projection-writes).

- [x] Check generated branching histories and shared-prefix collection against an independent reference. Exercise public Flow history requests from Chrome while the candidate projects Kafka records. [Measurements](reports/flow-tree-and-paging-20261123.md).

- [x] Compare a frozen branch base with a moving Session head on identical admission workloads. Check deletion in both orders, WAL, recent pages and bounded collection. [Results](reports/flow-base-admission-20261123.md).

- [x] Verify directory loss, native abort, returned drafts, Chrome reselection and cold continuation. [Candidate acceptance](reports/directory-recovery-and-flow-20261123.md).
- [x] Exercise the two-table Run-boundary Flow layout on the combined delegated schema, plus isolated PG and 50 ms Kafka throughput studies. [Decision](adr/0356-run-flow-head-and-directory-stop.md) and [measurements](reports/directory-recovery-and-flow-20261123.md).

- [x] Validate candidate context estimates for ordinary Sessions, frozen history, fresh and continued children. [Read and admission report](reports/candidate-context-and-prune-20261123.md).
- [ ] Connect the verified Flow storage port to the serving Fork, prune and cold Session APIs and the existing cleanup outbox. Match ordered-writer routing and retained attachment/child ownership before the #48 cutover.

- [x] Compare 50 and 100 ms sandbox acceptance on identical 20-tool Kafka replays under paced and preloaded input. [Paired results](reports/provider-only-visible-throughput-20261123.md#sandbox-acceptance-delay-50-vs-100-ms).

- [x] Keep provider usage outside Session log projection and count completed user-visible Kafka records in the 20-tool load. [Decision](adr/0355-provider-usage-outside-session-projection.md) and [measurements](reports/provider-only-visible-throughput-20261123.md).
- [ ] If customer charging is introduced, design independent correlation in metering for retries, handoff and interrupted output.

- [x] Register named children and independent waiters atomically; return results from a separate executor. Verify process loss on both sides of Kafka delivery, delayed admission, supervisor questions and reply-independent replay floors. [Acceptance](reports/named-subagent-executor-20261123.md).

- [x] Adopt the measured Conversation Entry index on the candidate. Verify the child directory, two invocations of one child after root compaction, projected control reads, and intersected Workspace grants through a cold owner.
- [x] Reattach a direct delegation by native task before and after child Run admission, across two owner replacements and on Projector-only replay. Verify the original branch cutoff after parent compaction and suppress a stopped caller. [Decision](adr/0353-native-task-delegation-identity.md) and [acceptance](reports/task-keyed-delegation-20261123.md).

- [x] Retire the built-in workflow tool and guest control callbacks in the candidate. Keep native child delegation and its recovery path. [ADR-0352](adr/0352-retire-workflow-tool.md).

- [x] Exercise root-only Session identity, delegated admission, sibling inputs, explicit continuation and loss of a Worker holding the original child waiter. [Isolated Run design](reports/delegated-runs-20261122.md).
- [x] Read the root at cold start and the addressed child on continuation. Compare compaction, Worker replacement and the 1/100/500-child fixture. [Cold-read study](reports/lazy-delegated-history-20261122.md).
- [x] Compare the Conversation Entry index against the existing schema under saturated and paced Projector replay, isolated PG appends, and cold reads. [Index cost experiment](reports/conversation-entry-index-cost-20261122.md).

- [x] Project confirmed child outcomes and the original answer reference into the candidate relationship. Verify early Stop, failure, cancellation, reopening, handoff, status/list/wait and distinct answers. [Delivery](reports/child-outcome-delivery-20261122.md).
- [ ] For the previous relation-based candidate, decide whether its list must retain the original task caption before Pi accepts the first input, including children stopped before placement. Both status and ID are already available. [Caption boundary](reports/child-outcome-delivery-20261122.md).
- [ ] Compare end-to-end write overhead before adopting an index for latest answers of sparse, long-idle child conversations. [Read plans and latency](reports/child-outcome-delivery-20261122.md#长历史读取).
- [x] Route child transcript pages and tool anchors through the candidate, preserve child coverage on stable commits, measure keyset pagination and isolate the task-ID scan. [SQL audit](reports/candidate-read-audit-20261122.md).
- [x] Recover an interrupted second Run after a settled root, with a retained or compacted predecessor, original child reply, and no legacy native writes. [Results](reports/later-root-handoff-20261122.md).

- [x] Verify two consecutive Worker losses during the first root Run with a real parent compaction, original child Bash wait, and both an edited Inbox and a claimant lost before native open. [Repeated family handoff](reports/repeated-family-handoff-20261122.md).

- [x] Verify atomic elastic retention on candidate chat admission, including expiry races, duplicate input and the first provider request on preferred and cold Workers. [Decision and evidence](adr/0346-elastic-retention-at-run-admission.md).

- [x] Retain each Conversation’s latest confirmed compute allocation, freeze it on Fork, and compare it during elastic admission. [Decision](adr/0347-conversation-compute-continuity.md) and [paired Cube check](reports/ordered-agent-configuration-20261122.md#修复后的同一组对照)。

- [x] Persist ordered `pi.agent` versions in the candidate message table and confirm native Fork state after source removal. [Decision](adr/0345-ordered-agent-configuration.md) and [matched evidence](reports/ordered-agent-configuration-20261122.md).

- [x] Verify Stop after the root Worker is killed, with both a still-running tool and an original reply that arrives before reclaim. [Browser results](reports/stopped-root-inputs-20261122.md#stop-after-losing-the-worker).

- [x] Under #52, Stop a running root with accepted steer and follow-up input. Reload a modified draft before its return acknowledgement and explicitly continue on a cold Worker. [Stop and draft acceptance](reports/stopped-root-inputs-20261122.md).

- [x] Under #52, interrupt a root Worker immediately after Chrome confirms steer or follow-up. Verify one placement, the original tool result, queue visibility through handoff and cold history. [Confirmed busy input](reports/root-input-handoff-20261122.md).

- [x] Under #52, verify a normal root from the browser through a real Guest, reload and a second cold Worker using the candidate history only. [Ordinary root acceptance](reports/normal-root-message-store-20261122.md).

- [x] Under #52, make the recovery checkpoint and release to the queue atomic for the first active child Bash handoff. Cold-restart the actual Projector and verify the replacement Worker Session host with the legacy native tables denied. [Failure acceptance and remaining scope](reports/atomic-family-handoff-20261122.md).

- [x] Under #52, compare the daily average and peak loads for one million 20-tool Runs. [Daily-load study](reports/tool-loop-capacity-20261121.md#每天百万-run每个-run-20-次工具调用).

- [x] Under #52, measure verified projection throughput for 200-call Runs with native tool intents, results, compaction and closure. [Mixed long-Run capacity](reports/tool-loop-capacity-20261121.md).

- [x] Under #52, measure the post-PG delivery of a matching native Tool start, full-trace batch coverage and the throughput of wider dispatch grants. [Width and traffic-mix measurements](reports/display-tool-batching-20261121.md).

- [x] Under #52, compare individual PG projection against one transaction per admitted Tool prefix at the same Kafka grant width. Verify middle-row rollback, lost acknowledgements and a captured native waiting Task. [PG batching results and serving boundary](reports/pg-tool-intent-batch-20261121.md).

- [x] Compare partition-local grants of up to 1, 8 and 32 admitted tools, including real consumer loss after a partial send. Measure separate 32/64-partition topic generations and compare 12/24 Projector PG connections at 64 partitions. [Projection, routing, pool and crash evidence](reports/partition-tool-grants-20261121.md).

- [x] Under #52, isolate the distribution cost across 4,000 lightly loaded destinations using real Kafka/PG, per-operation offset grants, bounded receipt waits, and a network simulator. [Fan-out measurements](reports/projector-fanout-20261121.md).

- [x] Under #52, measure matched short root Runs while stepping the proportion of real Cube Bash operations. Verify physical execution counts and attribute PG, dispatch ACK, shell startup and reply delays. [Results and capacity limits](reports/guest-tool-mix-20261121.md).

- [x] Under #52, run the first Bash after an idle directory or Workspace change against real Cube Guests on warm and cold Workers. Compare the first model input, relative read and canonical result. [Guest acceptance](reports/workspace-continuation-rate-20261121.md#真实-guest-的续聊验收).

- [x] Check preferred Worker continuation after an idle directory, compute or Workspace change, including cold fallback and the provider-facing native context. Compare execution-side history batching with single-record projection on real Kafka. [Study and remaining load boundary](reports/workspace-continuation-rate-20261121.md).

- [ ] **P0 · first implementation milestone.** [#52](https://github.com/cookerpapa/pi-managed-agents/issues/52) — the first active child Bash handoff is verified. Extend the same entry points to successive writer epochs and compacted, multi-tool families. Check the native-state memory cost and serving-history independence before cutting over or evaluating the [#51 database placement alternatives](https://github.com/cookerpapa/pi-managed-agents/issues/51).

- [x] Route prototype Workspace execution, Stop and reply recovery by operation identity. [Execution-owned routing](adr/0344-execution-owned-operation-routing-study.md).

- [x] Identify and verify the PG fields for a single fixed Bash task and its waiting generation under #52. [Field comparison](reports/pg-family-handoff-20261121.md#单次-bash-等待具体用到哪些字段).

- [x] Compare candidate-only PG reads with a seal-time state capture, including native input identity and original Guest reply recovery. [PG-only study](reports/pg-family-handoff-20261121.md).

- [x] Verify HTTP admission, real expiry and ordered reclaim, late or missing Guest replies and Stop on the candidate with separate parent/child history. [Integration evidence](reports/serving-family-handoff-20261121.md).

- [x] Exercise read-only cold handoff under #52 with two Worker processes, a gated Cube Guest and the original RF3 mailbox. Check both reply orders and retained versus expired native state. [Evidence](reports/retained-family-handoff-20261121.md).

- [x] Under #52, isolate native parent and child Inboxes and verify Projector replay during their active waits. [Evidence and remaining Worker gap](reports/minimal-family-recovery-20261120.md).

- [x] Separate on-demand gateway usage and native context status in the Session API/client and web composer. Measure PG contention with both writers. [Results](reports/status-usage-contention-20261120.md).

- [x] Compare row-wise and multi-row cumulative usage writes, relation footprint and compaction inputs in the isolated prototype. [Evidence](reports/minimal-usage-bulk-20261120.md).

- [x] Measure the projection cost of retaining native cumulative usage in the admitting batch. Verify a streamed two-tool trace separately from the complete-message capacity study. [Evidence](reports/minimal-projection-usage-20261120.md).

- [x] Measure ordinary stable projection with shared message Forks, existing descendants and simultaneous Fork creation. Validate independent history after source prune/delete and measure first-page, nested and concurrent Fork performance. [Evidence](reports/minimal-projection-fork-20261120.md).

- [x] Compare synchronous and asynchronous PG projection in complete messages per second with 200 entries per Run, paced arrivals and a preloaded Kafka backlog. Count verified message rows separately from Run lifecycle records. [Throughput and recovery conditions](reports/complete-message-capacity-20261120.md).

- [x] Measure moving recovery positions, single/ready-prefix transactions, and transaction-local asynchronous PG commits in the prototype. Recover an acknowledged tool intent, its original reply and a lost normal Run completion after an actual PG crash. [Measurements and fault evidence](reports/moving-projection-recovery-20261120.md).

- [x] Compare synchronous and asynchronous PG acknowledgements with the same four writes per Run. Independently check acknowledged rows after a database crash. [Asynchronous commit measurements](reports/pg-async-commit-20261120.md).

- [x] Measure native PG group commit with zero and positive leader delays on an isolated instance, retaining independent synchronous transactions and Kafka dispatch protection. [Group-commit study](reports/pg-native-group-commit-20261119.md).

- [x] Compare shared and disjoint guest cores for PG and the Session Projector under a fixed total budget, verify the granted CPU sets during load, and repeat both trace replay and the full Run lifecycle in reversed order. [CPU placement study](reports/projector-cpu-placement-20261119.md).

- [x] Replay identical ordered records and SQL bindings directly into PG and through the real Projector. Match query, implicit transaction and client-return timing in fast/slow windows, then validate the full Run lifecycle with admission and Workers. [PG baseline and timing](reports/projector-pg-path-baseline-20261119.md).

- [x] Batch immediately available Session-log records while bounding admitted buffers, preserving offset confirmation and measuring full-Run latency. Compare PG connection counts separately. [Batch-read measurements](reports/session-projector-batch-read-20261119.md).
- [x] For #48, measure synchronous same-partition batching with a PG checkpoint and the original Kafka dispatch boundary. Include input placement, transaction failure, lost replies and consumer replacement. [Measurements](reports/synchronous-ready-prefix-20261120.md).
- [ ] Measure sustained mixed workloads with real tools and full native child conversations. Verify serving API, scheduler, cleanup and failover behavior during catch-up before adopting moving checkpoints or relaxed acknowledgements in the serving Projector.

- [x] Attribute terminal delay before and after native Kafka delivery and measure predecessor PG work on the same partition. Verify the actual minimal projection statements and distinguish fresh admission from chained Session waits. [Attribution](reports/session-tail-attribution-20261119.md).

- [x] Integrate 32-row claims and version-checked readable history on successive root Runs. Compare complete native throughput, cold fallback, cache-aware wake-up and projection transaction cost with independent arrivals and fixed-concurrency loads. [Throughput report](reports/session-continuation-throughput-20261119.md).

- [x] Compare 8–64 row claims and 64–256 resident root Sessions. Measure the separate costs of preferring one Run and reusing immutable text history across fresh Harness instances. [Prototype results](reports/worker-claim-sizing-20261119.md).

- [x] Compare waiting Worker connections, batched PG claims and a 200 ms safety wake with broadcast delivery. Verify lost hints, connection replacement, admission before joining and draining with actual Pi Workers and exercise 1,000 lightweight connections separately. [Prototype evidence](reports/directed-worker-wake-20261119.md).

- [x] Measure Run admission/claim, completed messages, native Inbox changes and separate ordered completion using real Kafka, PostgreSQL and Pi. Verify placement, late input, notification contention, peak/drained lag and whole-document write amplification. [Controlled report](reports/minimal-session-storage-load-20261119.md).
- [ ] Evaluate coalesced wake-ups against mixed production admissions with durable queue rediscovery, and single-statement one-row projections independently of any native recovery redesign. [Issue #48](https://github.com/cookerpapa/pi-managed-agents/issues/48).

## Projection queue and native head lookup

- [x] Attribute waiting on previous Sessions, SQL callbacks, pool checkouts and ordinary control records in the synchronized 192-Run workload. Compare 12, 32 and 12 projection connections. [Queue diagnosis](reports/terminal-projector-queue-20261118.md).
- [x] Use one bounded latest-receipt selector in stable projection and cold reads. Co-commit the first root environment observation and Run configuration. Verify replay, Fork and crash boundaries and compare the two changes independently. [Storage and cost review](reports/projector-pg-review-20261118.md).
- [ ] Compare frame capture using accepted native write results, then evaluate deferred frozen history for ordinary unbranched Sessions. Measure writes, paging, Fork, prune and deletion before changing the synchronous contract. Test the overlapping Run indexes on admission and settlement separately. [Issue #48](https://github.com/cookerpapa/pi-managed-agents/issues/48).

## Native usage and system context projection

- [x] The [#48](https://github.com/cookerpapa/pi-managed-agents/issues/48) candidate retains current Conversation usage and excludes system Entries from the chat index. Native reconstruction, public usage, Forks, deletion, backup recovery and seven fault scenarios passed. The permanent rollout gate remains open given the measured terminal queue under burst load. [Decision](adr/0337-native-usage-and-chat-presentation.md). [Measurements](reports/native-usage-and-chat-history-20261118.md).

## Kafka-backed live progress

- [x] [#50](https://github.com/cookerpapa/pi-managed-agents/issues/50) verifies zero-SQL ordinary live updates, stable Worker flush, protected recovery and the synchronized 192-Run comparison. [Controlled results](reports/kafka-live-progress-20261118.md). Permanent rollout follows #48. [Decision](adr/0336-kafka-live-progress.md).

## Projection cost diagnosis and idle startup — delivered

- [x] Decompose Projector time using bounded pg client spans, read-only PG waits,
  V8 samples and session-scoped server duration logging; compare twelve/thirty-two
  connections without weakening durability or changing permanent settings.
- [x] Reproduce the idle-EOF assignment race with a failing deterministic test;
  verify the correction with RF3 and three observed 192-Run cases.
- [x] Publish the idle-startup correction and verify initial snapshots across
  all Session partitions after Projector restart, plus ordinary recovery/load checks.
- [x] Record SQL findings and CPU-only calibration, retaining failed setup cases
  and instrumentation limits. All 32 idle partitions returned initial snapshots;
  final live/native recovery, preservation and cleanup checks passed.

[Evidence](reports/projector-sql-diagnosis-20261118.md): roughly 155–159 pg calls
per short Run. Increasing the pool removes acquisition waiting without improving
observed throughput; substantial client protocol/transaction work remains.
The idle-EOF fix is deployed as `projector-idle-eof-20261118-r1` (two images built,
twelve reused). One clean post-release burst reached 15.06 Runs/s; this is not a
new sustained-capacity guarantee.

- [ ] [#48](https://github.com/cookerpapa/pi-managed-agents/issues/48): use ordered
  Session facts and a complete admitted context to reduce repeated PG reads and
  batch materialization inside one native commit. Review the atomic database
  protection before removing current checks/locks; preserve native state/Fork,
  recovery and effect boundaries. [The source and controlled load results](reports/ordered-projection-tail-20261118.md)
  cover this step. Keep this issue open for sustainable throughput and client
  tail latency under a defined workload. Publication remains on hold.

## Projector consumption and memory — delivered

- [x] [#47](https://github.com/cookerpapa/pi-managed-agents/issues/47): replace
  per-record native pause with bounded prefetch and ordered handlers; coalesce
  progress commits while preserving effect admission and EOF/recovery evidence.
  ADR-0331 records the implemented ordering, EOF and failure contract.

- [x] [#46](https://github.com/cookerpapa/pi-managed-agents/issues/46): measure and
  bound identity caches with coherent eviction and coalesced PG reloads; a cache
  miss never grants permission. Remove cache-wide invalidation only with equivalent
  closure/rebalance guarantees.
- [x] Audit and correct stable-message/post-checkpoint cleanup, empty display
  retention and sealed-history replay. ADR-0332 retains uncheckpointed text and
  original reply protection; active progress is not subject to ordinary LRU.
- [x] Measure actual cache memory, hot reads, PG reloads and live cleanup under
  serial owned workloads, followed by native partial-output recovery acceptance.

[Delivery](reports/projector-prefetch-memory-delivery-20261118.md): native receive
amplification falls from approximately 32x to 1.03x in the bounded reproduction.
Three 64-concurrency samples measured 8.29/18.48/8.64 completed Runs/s; all admitted
work completed. Cache metadata is bounded and pending state cleared at settlement.

- [ ] Profile remaining work inside the timed projection stage before changing
  transaction/storage boundaries. Sustained high offered load still completed
  about 9–10 Runs/s; the consumer repair does not resolve that system-wide limit.
- [ ] If the initial live fault admission anomaly recurs, use the newly retained
  per-operation evidence to identify its cause. Only three of four expected
  Worker claims were observed in the first group; its exact pre-admission failure
  is unconfirmed. The complete rerun passed with unchanged criteria.

## Worker publication and model charge attribution — delivered

- [x] [#44](https://github.com/cookerpapa/pi-managed-agents/issues/44): derive exact
  input/mutation confirmations after PG projection; notify through existing
  Session HTTP/SSE and use durable receipts only for retry/recovery fallback.
- [x] [#43](https://github.com/cookerpapa/pi-managed-agents/issues/43): share one
  Session-log producer per Worker; centralize valid-epoch/prefix admission before
  every Projector effect, preserve local shutdown and restore accepted history.
- [x] [#45](https://github.com/cookerpapa/pi-managed-agents/issues/45): distinguish
  actual provider usage from customer eligibility using request/execution identity
  and durable settlement evidence. Unknown quantities are not estimated charges;
  user Stop with valid execution and complete usage remains chargeable, as
  confirmed by the owner. No real payment collection is enabled.
- [x] Complete serial source/PG/Kafka/browser/failure checks, matched deployment,
  original-asset preservation and post-release cold/burst/sustained-load tests.
  Compare initialization, commit, projection, settlement and history tails with
  the November 16–17 evidence; retain unresolved allocator-failure diagnostics.

[Delivery and measurements](reports/projector-admission-delivery-20261117.md):
writer preparation averages 0.63–0.67 ms, but cold 64-concurrency throughput is
4.57/5.93 Runs/s, with 8.50/s in the later capacity sequence. The previous release
measured 6.29/9.04/s; no stable overall improvement is claimed. All admitted work
completed, while high offered-rate workloads hit the driver's in-flight cap.
- [x] Locate the post-model delivery bottleneck through controlled RF3 experiments
  and actual Run timing. The [consumer diagnosis](reports/projector-consumption-diagnosis-20261117.md)
  confirms that per-record native pause discards prefetched data, causes repeated
  fetches and creates delivery gaps; progress commits also serialize and queue.
- [x] Review a bounded prefetched-record scheduler and progress-commit strategy,
  evaluating the pinned SDK's public API first. Preserve partition ordering,
  processed EOF/replay evidence, generation fencing and confirmed Tool admission.
  Delivered under ADR-0331; the diagnostic buffered control is not a production
  replacement. Actual measurements and remaining limits are recorded above.

## Runtime throughput baseline — delivered

- [x] [#42](https://github.com/cookerpapa/pi-managed-agents/issues/42): update the
  fake provider and current-loop drivers; record sustainable throughput, latency,
  backlog and resource usage under named workloads on the 24 GiB WSL host.
- [x] Exercise text, controlled/real Tools, histories, images, child Conversations,
  SSE readers, bounded soak/bursts and selected fault-under-load cases serially.
- [x] Verify original configuration/assets and complete owned-resource cleanup.
  Defaults do not contact a paid provider. ADR-0326 records the measurement boundary.
- [x] Repair HTTP Responses framing discovered by the benchmark; provider-only
  release `provider-sse-20261115-r1` passed native regression, image and live checks.

[Report and measured limits](reports/runtime-capacity-20261115.md): 31 selected
scenarios, a four-minute Tool soak, 64 simultaneous simulated model requests,
native recovery and separate PG/Kafka/10,000-plan admission measurements.

- [x] Investigate cold-Run waits and the history-page outlier with paired request
  timings, PG activity, native plan capture and serial controls. The
  [diagnosis](reports/runtime-capacity-diagnosis-20261116.md) confirms severe frozen-page
  join amplification and separates it from fixed startup and native commit costs.
- [x] Bound frozen position/body queries by existing immutable reference IDs;
  validate pagination, Fork/prune visibility, off-page Tool arguments and byte budgets.
- [x] Avoid history expansion for proven empty ordinary Sessions and presentation
  queries for non-display native Task writes, preserving native storage/recovery.
- [x] Publish query repairs and repeat the affected workloads. The
  [delivery and measurements](reports/workload-release-throughput-20261116.md)
  retain 64-concurrency short Runs at 4.66/s before, 7.68/7.83/s on r2 and
  1.90/5.02/s on final r3: no stable throughput improvement is claimed. History
  failures changed from two to zero, with maximum load time 8.82 s to 0.94 s.
- [x] Verify and publish workload-specific npm inputs using pinned Turbo prune,
  narrow Worker runtime imports, and the same generated bytes in Docker, CI and
  release identity. Unrelated test dependencies must not invalidate Guest images;
  genuine native/production dependencies retain their maintenance gates.
- [x] Verify dependency-only no-op plans have zero image builds and zero drains;
  retain matched draining for shared host changes outside reviewed component scopes.
- [x] Reuse the owner's existing vulnerability databases by default; preserve
  their dates and resume interrupted evidence without rebuilding completed images.
- [x] Finish the dedicated-machine recovery repair found by final acceptance:
  persist validated no-create evidence during automatic recovery, clear inherited
  absence on the new allocation, and restore the two affected original machines.
  The 66 controller and 31 real-PG state tests pass. Both originals are running
  with their files preserved; no generic absence inference or uncertain replay.
- [x] Capture the Run-claim plan under load: the
  [diagnosis](reports/run-claim-query-diagnosis-20261116.md) records 6,401 repeated
  tenant-prefix Session scans, 1.10 million discarded combinations and 6.17 s
  server execution. Diagnostic configuration was restored before implementation.
- [x] Restructure candidate eligibility/context as keyed lookups while preserving
  ordering, SKIP LOCKED, partition restrictions and original ownership checks.
  Source and skewed-PG checks pass, including eligibility and locked-candidate cases.
- [x] Publish the claim-query repair and verify actual loaded plans, throughput,
  original-writer recovery and original-resource preservation. The
  [delivery](reports/run-claim-query-repair-20261116.md) records a maximum 15.35 ms
  across 1,310 captured statement durations and ordinary candidate-query p95 near
  9 ms. Two 64-concurrency bursts completed all 192 Runs at 9.49/6.44 per second;
  overall throughput and downstream settlement tails remain variable.
- [x] Locate cold startup and post-provider waits through paired Worker/provider
  logs, bounded native-client diagnostics and a clean repetition. The
  [latency diagnosis](reports/run-latency-diagnosis-20261116.md) identifies producer
  initialization/shared background contention and expensive terminal-history
  selection on the ordered projection path. It does not attribute all delay to
  one statement or establish a stable capacity guarantee.
- [x] Narrow terminal/family history selection to known identities while retaining
  child/Fork/prune eligibility. Root metadata no longer expands native child
  state; a Run with no children skips the family-history view. Targeted source
  checks and read-only plan comparisons pass.
- [x] Publish the terminal-query repair and repeat cold-Run, child/history and
  recovery acceptance. The [delivery](reports/terminal-history-query-repair-20261117.md)
  records 47 source tests, preserved original assets and before/after throughput
  of 4.92 versus 6.29/9.04 Runs/s. All three text cases completed 192 Runs;
  the query improvement does not establish a stable new capacity ceiling.
- [x] Evaluate shared Worker producer scheduling under the ADR-0329 Projector
  admission boundary through serial deployed bursts, sustained load and recovery.
- [ ] Investigate the allocator abort seen in the earlier injected diagnostic
  repetition. It did not recur in this delivery, but changing producer lifetime
  does not establish its root cause; diagnostic recovery tails are not normal latency.
- [x] Compare established fencing/publication patterns against the current
  constraints. The [source-backed survey](research/kafka-fencing-patterns-20261117.md)
  finds an explicit Connect pre/init/post-check precedent and distinguishes
  Streams group fencing, database Outbox and checkpoint-owned sinks. It does not
  authorize restoring ingress, pooling Session writers or moving scheduling.
- [x] Evaluate producer reuse and Raft under the owner's clarified preference:
  remove Worker-side write-authorization queries only. The
  [assessment](research/producer-reuse-and-raft-20261117.md) compares an authorization
  port with partition-owned log admission. A standalone consensus service does
  not make PG grant checks and external Kafka writes atomic. The owner accepts
  an extra publication hop and rules out a separate Raft service. Follow-up source
  review covers stale ingress-instance fencing and OpenMA's SQL/DO publication
  guards; neither constitutes a verified replacement protocol.
- [x] Review the owner's subsequent Projector-side fencing proposal, current
  steer/follow-up durability and obsolete-Worker shutdown. The same
  [assessment](research/producer-reuse-and-raft-20261117.md#projector-admission-input-durability-and-obsolete-worker-shutdown)
  records Kafka-confirmed native inputs, PG current-state retention, existing
  direct renewal/local expiry and 38 passing local tests. A candidate record's
  Kafka ACK would no longer prove input admission; exact input/mutation receipt
  confirmation and all pre-effect filters need a new verified contract. No
  producer, lease, deployment or upstream model behavior changed.
- [x] Agree the replacement boundary: ADR-0328/0329 require projected input
  confirmation and one shared Worker producer with Projector-side fencing.
  Implementation, publication and pressure verification are tracked in #43/#44
  above. Claims, renewal and cold context reads remain; no Raft adoption is planned.
- [ ] Remeasure publication/projection/settlement saturation after the bounded
  repairs. Terminal-query acceptance reduced the paired settlement p95 from
  24.98 s to 16.59/14.12 s, but substantial backlog and variability remain.
  No sustainable or fleet-scale rate is established.
- [ ] Repeat sustained-rate admission controls: the 8/s, 45-second case completed
  315 requests and dropped 45 at the generator's in-flight bound; 4/s completed
  all 180. Record offered/submitted/completed work separately.
- [ ] Establish a memory plateau under a longer steady-state soak. Bounded
  matrix/recovery observations prove neither a leak nor long-term stability.
- [ ] Review the pinned Codex adapter's synthetic 429 usage-limit classification
  separately from genuine subscription/quota exhaustion; do not retry all limits.

Large child families, 2,000/10,000 SSE viewers and multi-node fleet claims remain
under the existing capacity backlog. The bounded single-host results do not close them.

## HTTP MCP tool integration — delivered

- [x] [#40](https://github.com/cookerpapa/pi-managed-agents/issues/40): evaluate
  Pi's standalone MCP client and integrate HTTP tools through native Pi proxies,
  the existing Session dispatch path and the execution-side Tool host. Extend
  scoped catalog publication and retain authorization, original reply/deadline
  recovery, cancellation and UNKNOWN semantics. Implementation was authorized on
  2026-11-14; ADR-0325 records the boundary and initial authenticated HTTP scope.
  Multiple Harnesses and a platform STDIO path are outside this slice.
- [x] Initial Pi MCP 1.0 HTTP discovery/call/Bearer/cancellation/lost-reply probe.
- [x] Scoped connection management, catalog delivery, execution and original-result
  recovery implemented. Native/PG/browser and RF=3 checks passed.
- [x] Planned publication and owned Luna/Worker replacement acceptance, including
  same-Run hot tools, images, cancellation, withdrawal and no duplicate effects.

[Delivery evidence and limits](reports/http-mcp-delivery-20261115.md). Current
release: `http-mcp-20261115-r1`, schema 225, catalog v2. Original assets were
preserved; the obsolete v1 catalog was deleted after consumer verification.
- [ ] Existing native Cube template cleanup still has eight unconfirmed old
  candidates. Retain their ownership metadata until native deletion is confirmed.

## External client SDK — low priority / deferred

- [ ] [#41](https://github.com/cookerpapa/pi-managed-agents/issues/41): package the
  shared Session client for standalone JavaScript/TypeScript applications, with
  public contracts and runnable examples. HTTP MCP #40 is delivered; SDK packaging remains deferred. This does not
  introduce Agent configuration publishing or require Workspace-free Sessions.

## Managed Agents project positioning — documented

- [x] Explain the implemented separation of conversation clients, cloud Agent
  loops and execution environments, and its use as infrastructure for Coding Agent
  and Personal Agent products. Keep future personal-memory/product UI work explicit.
- [x] Add a brief maintainer job-interest note with Guangzhou, Shenzhen, Shanghai
  and remote preferences, plus the owner's explicitly authorized email contacts.
- [x] Add short Star and contribution invitations near the top of the README,
  with Issue and pull-request entry points.

## Shared clients, local execution and service accounting — delivered

- [x] #38 / ADR-0321–0322: shared web/Node Session client and explicit outbound
  Linux execution with cloud-owned Pi loops. Two clients, local files/images/Bash,
  Worker replacement and original-result recovery passed on the live deployment.
- [x] #39 / ADR-0323: platform service minutes, BYO exemption, managed Android
  enrollment and independent minute settlement. Real Cube, BoxLite and Android
  receipts, interruption boundaries and withdrawal were verified serially.
- [x] Lightweight reclamation logs distinguish accepted closure, provider dispatch
  and positive deletion confirmation; no physical stop timestamp is invented.
- [x] ADR-0324: publish deployment-owned registered templates before recovery;
  preserve early Cube creation receipts through confirmed cleanup. Original
  machines and the explicit BoxLite publication were verified.
- [x] Matched/scoped publication, source and failure checks, retained images,
  Android Worker/receiver/VM recovery and original-asset preservation.

[Delivery evidence and limits](reports/client-service-delivery-20261114.md).
That delivery used `local-image-reply-20261113`, schema 224, with independently
recorded role artifacts. Device link, BoxLite and Android keep separate releases.
WSL memory and BoxLite's host-isolation profile were not changed. Optional test
nodes are stopped and temporary Worker memory settings are restored.

## Decoupling and resource integration — delivered

The seven authorized issues (#30, #31, #33–#37) are implemented, published and
[verified](reports/decoupling-delivery-20261113.md). Heavy checks ran serially;
accounts, model/provider configuration, credentials, original Workspace files
and Android userdata were preserved.

- [x] #30: independent Workspace byte authority, cold adoption, native mount
  receipts and cleanup; public Box uploads/capacity growth with Cube API down;
  sequential Cube/Box use of the same original inode and ownership.
- [x] #31: versioned backend registry, management/execution reconciliation,
  registration during an active Run without Pod replacement, open-page discovery,
  resource-page selection/creation and Android registration for an explicit organization.
- [x] #33: common CI/operator scope classifier, exact artifact/scan reuse,
  conditional physical maintenance, Tool-host-only replacement during a live Run,
  Web-only replacement and Chart metadata publication with zero Pod restarts.
- [x] #34: two Skill tools, personal uninstall with non-reused revisions,
  current-Run/package/file retention and model/browser/PG acceptance.
- [x] #35: no ordinary control Tool Worker-lease gate; cold/business authority,
  cancellation/closure/recovery preserved; preview, image generation, Skills and schedules verified.
- [x] #36: role-specific configuration, mounts and client construction; actual
  startup, failure cleanup and independent role replacement verified.
- [x] #37: Worker/File Gateway source subsets, ten-role import manifests and
  actual built-image startup/model/Tool/continuation/shutdown paths verified.

That delivery published `decoupled-metadata-20261113`, schema 222. Component images
keep separate verified revisions; unchanged provider/native images retain their
original evidence. Optional Box/Android nodes are stopped, and temporary Worker
memory settings used for the constrained-host Android experiment are restored.

## Operational follow-up

- [x] Remove the owner-approved stale upload-area locator after checking the
  exact Workspace/area identity and confirming its directory was empty. Original
  Workspace source/image files remain unchanged.
- [ ] Four obsolete Cube templates still return native deletion timeouts. The
  bounded retention helper preserves their cleanup records and current templates;
  investigate through the maintained metadata/physical-cleanup procedure.
- [ ] Multi-node/hosted storage and stronger BoxLite host isolation remain separate
  acceptance work; registration alone does not provide those guarantees.

## Repository decoupling review — complete; fixes authorized

- [x] [#32](https://github.com/cookerpapa/pi-managed-agents/issues/32): review current
  README/docs, all package/role boundaries, release paths and historical code/tests.
- [x] Record eight finding groups, the release matrix, 430 current fault targets
  and 76 passing focused checks in the [review](reports/repository-decoupling-review-20261112.md).
- [x] Agree control-Tool authority, role-specific startup/configuration and
  artifact/development-cutover cleanup before broadening release scopes.
- [x] [#33](https://github.com/cookerpapa/pi-managed-agents/issues/33): implement
  smaller publication scopes after the dependency/replacement gates pass.

[#30](https://github.com/cookerpapa/pi-managed-agents/issues/30) records the implemented
Workspace persistence port; [#31](https://github.com/cookerpapa/pi-managed-agents/issues/31)
records no-restart cluster registration. Both are deployed and live-verified in the current delivery above.

## Alternate runtime production integration — deployed

- [x] #27: Android original-operation recovery and scoped HTTPS completion.
- [x] #27: explicit stock BoxLite provider with shared fixed Guest behavior and managed Workspace ownership.
- [x] #27: serial real model, source-output/image, cancellation, Worker/VM/receiver recovery and device-restart acceptance.
- [x] #27: final matched publication, Cube-default restoration and original-resource verification.

[ADR-0313](adr/0313-alternate-runtime-production-integration.md) and the
[acceptance report](reports/alternate-runtimes-20261112.md) record the live fixes,
failed samples, isolation limits and the cold operator reconciliation boundary.
The final matched release is `alternate-runtime-20261112-final`. Cube is the
default, both original machines are running, and both optional runtimes are
stopped when unused. That delivery left BoxLite compute unpriced; #39 /
ADR-0323 adds the distinct platform-service-minute contract.

## Platform-owned elastic idle expiry — deployed

- [x] #29 source: durable, indexed deadlines on existing elastic resource records.
- [x] #29 source: coalesced Session/interactive usage updates PG without native timeout calls.
- [x] #29 source: conditional expiry admission, existing physical cleanup and outage recovery.
- [x] #29 source: disable Cube native expiry and remove native renewal/capsule timer fields.
- [x] #29: publish the matched schema-218/resource-capsule-v4 release.
- [x] #29: serial failure/live acceptance and original-asset preservation.

[ADR-0314](adr/0314-platform-owned-elastic-expiry.md) is
[live-verified](reports/platform-idle-expiry-20261111.md), including the actual
30-minute deadline across management downtime. Cube and BoxLite now share this
platform-owned expiry policy.

## Resource admission and stock sandbox boundaries — deployed

- [x] #26 source: one unresolved machine application per user; exact retries retain it.
- [x] #26 source: reject lifecycle mutations until creation is resolved; reflect this in UI.
- [x] #26 source: recovery-pending Runs and unfinished seals continue to block deletion.
- [x] #26: complete the patch inventory and agree the weaker native-provider contract.
- [x] #26 source: remove Cube source/dependency patches and hidden build rewrites under ADR-0309.
- [x] #26 source: recover cold Guest credentials from existing encrypted resource capsules, without a custom allocation API.
- [x] #26 source: create/renew elastic resources using native timeout, with stale activity refusal and no probe renewal.
- [x] #26 source: one-shot native creation admission and encrypted early receipts; remove private allocation RPC and deadline.
- [x] #26 source: external Volume Plugin attachment receipts and shared deletion admission; isolated create/attach/delete checks pass.
- [x] #26 source: native lifecycle/expiry evidence and release-operator migration; remain a single matched cutover.
- [x] #26: record the owner's explicit four-image exception under ADR-0310, without hidden dependency changes or a global scan bypass.
- [x] #26 operator: retire old SQL through the existing Cube schema account and check the official version manifest; preserve image and mount guards.
- [x] #26 operator: privileged WSL maintenance configures the local web socket as the existing runtime owner.
- [x] #26 acceptance: use retained Guest credentials, bounded native delete evidence and the independent collector's committed state in live fixtures and cleanup.
- [x] #26 source: enrich creation receipts with native detail capacity before Guest preparation, including VMs shorter than the sampling interval.
- [x] #26 source: reachable old-Worker inventory retirement revokes routing without cancelling accepted Guest Tools; two failing regressions now pass with the 79-case controller/API suite.
- [x] #26 R4: capacity correction, admission/Stop, image/browser and owned-VM recovery acceptance passed.
- [x] #26 R5: publish the Worker-retirement correction and verify the forced reachable-inventory path plus accounting.
- [x] #26: first stock matched delivery and original-asset preservation; Guest and Provider live gates passed.
- [x] #26: actual 30-minute expiry, active-wait renewal, retained-file recovery and environment-reset notice passed; final delivery evidence recorded.
- [x] #28 maintenance: four obsolete templates/rootfs artifacts deleted through native APIs; three private buckets retired with native-data hashes preserved.
- [x] #28 source: guarded one-time locator repair and offline bbolt bucket retirement; preserve native records and use official template deletion.
- [x] #28 acceptance: cold maintenance completed; original 394 files/configuration and both recovered machines verified. [Evidence](reports/cube-metadata-cleanup-20261111.md).
- [x] #27 source: audit Android upstream artifacts and remove the driver manifest rewrite; stock-driver target images are published and live-verified.
- [x] #27: evaluate BoxLite against the stock-provider boundary; record default-jailer failures and passing explicit rootful configuration without enabling production selection.
- [x] #27 source: owned BoxLite SDK/Guest probe and explicit ADR-0312 boundary; no engine patches or production fallback.
- [x] #27 source: Android target access follows the separate Session API/Runtime; egress configuration uses the maintained execution service.
- [x] #27 acceptance: seven BoxLite Guest/HTTPS scenarios and six real Android tools, retained images/browser rendering and device restart passed; original stopped target state restored. [Evidence](reports/sandbox-portability-20261111.md).
- [x] #27 promotion: general BoxLite provider/Workspace integration and Android original-operation continuation passed the subsequent production-path acceptance; final release restoration is tracked above.

[ADR-0308](adr/0308-unresolved-resource-admission.md) and
[ADR-0309](adr/0309-stock-sandbox-contract.md). Stock Cube implementation is now
deployed and live-verified. Native cleanup maintenance is tracked in
[#28](https://github.com/cookerpapa/pi-managed-agents/issues/28), and subsequent BoxLite
adoption in #27. [Delivery](reports/stock-cube-source-20261111.md).

## Guest execution and Session activity — deployed

- [x] #25: Worker-owned activity declarations through the Session writer; no
      execution-side Worker/lease polling or passive probe registration.
- [x] #25: Guest-owned admission, ordered rejection and precise cancellation,
      using the provider's normal process interface and existing HTTPS replies.
- [x] #25: finite idle expiry may retire unconfirmed work; remove the busy-Tool veto.
- [x] #25: assess provider allocation closure and Volume deletion guarantees.
- [x] Serial verification, matched deployment, preservation and final patch inventory.

[ADR-0307](adr/0307-guest-execution-and-session-activity.md) records the owner's
revised retention policy and the implementation boundaries. Its resource/Volume
assessment was superseded by ADR-0309 and the current stock Cube deployment; no
new sandbox backend is enabled.

[Source checks, live acceptance and remaining patch verdict](reports/guest-execution-20261110.md).

## Pi Managed Agents identity — published

- [x] Adopt Pi Managed Agents in the project introduction and Web product chrome.
- [x] Keep existing package/protocol/resource identities documented as technical names.
- [x] Rename the GitHub repository to `pi-managed-agents` and update the local remote.
- [x] Verify browser layout and publish only the Web image; record live acceptance.

[Delivery](reports/project-identity-20261110.md): the repository, introduction,
login/sidebar/administration branding and browser metadata use the new name.
The scoped Web release preserves existing backend and VM identities.

## Runtime decoupling and continuation — deployed

- [x] #17: independent public Session API and sole execution Projector.
- [x] #21: original remote-operation waits survive authorized Worker replacement.
- [x] #22: original Run waits for verified environment recovery and records changes.
- [x] #20: fixed Guest completion through a scoped HTTP receiver and Kafka.
- [x] #18: execution-side finite retention and current-Worker full probes.
- [x] #23: trustworthy lifecycle notifications and retained-history catch-up.
- [x] #19: independent external compute intervals and minute-batch valuation.
- [x] Consolidated serial tests, matched publication, live acceptance and preservation.
- [x] #24: evidence-backed verdict on provider-native execution and remaining patches.

[ADR-0306](adr/0306-runtime-decoupling-and-continuation.md) and
[delivery record](reports/runtime-decoupling-20261109.md). The matched release and
two scoped corrections are deployed on schema 215 / Session v19 / replies v4.
The historical [Cube assessment](research/cube-patch-assessment-20261110.md) retained
those native protections at that milestone. ADRs 0307/0309 replace them with Guest
execution and the stock-provider boundary; no alternate runtime is enabled.

## Execution-owned tools and bindings — deployed

- [x] #12: public Pi proxies and consolidated native-state adaptation; retain
      validated intent and dispatch in one commit after the SDK comparison.
- [x] #13: execution-side logical environment preparation, binding reads and
      ordered closure acknowledgement before physical retirement.
- [x] #14: provider-owned whole-tool submit/cancel adapter; retain Cubelet completion
      until a replacement meets the same delivery and lost-ACK guarantees.
- [x] #15: pinned BoxLite v0.12.0 study and isolated KVM checks; defer production
      adoption rather than enabling a silent alternate backend.
- [x] #16: independent ordinary Tool host and Kafka catalog broadcast. Live
      publication retained API/Projector, Worker/lease and VM identities; the same
      Run observed the new directory and its original Bash ran once.

[ADR-0305](adr/0305-execution-owned-tools-and-bindings.md) records the decisions.
The final combination is application Helm 151 / infrastructure Helm 116 / schema
214, with independent artifact provenance. Consolidated source/failure gates,
real Cube/preview/Workspace recovery, five native recovery cases, queue/retained
images and thirteen child-Agent turns passed. [Delivery, resolved failures and
limits](reports/execution-tools-20261108.md). Existing
[#11](https://github.com/cookerpapa/pi-managed-agents/issues/11) PG maintenance/HA work remains
separate. The deferred 131 MiB cold model request was not rerun.

## Runtime separation and resource accounting — deployed

- [x] #5: independent model receipt ingestion and valuation; management outage,
      receiver outage/provider replacement, deduplication, export and costs UI pass.
- [x] #6: fixed Cube v0.7.3, five maintained patch groups, complete native image/CLI
      closure, physical fencing and preserved Workspace/machine intent. Managed
      closure now removes pause packages before reporting completion.
- [x] #7: source-side allocated compute intervals, explicit uncertain gaps,
      versioned prices, statements/export and independent receipt delivery.
- [x] #8: XFS Workspace/upload quotas, grow-only capacity intent, storage-retention
      receipts, verified original-byte migration and actual 1→2 GiB acceptance.
- [x] #9: independent Session API/Projector and management processes. Bound work,
      PG/history/SSE and all three receipt types continued during an 86-second
      management outage; original machine state and Worker membership were retained.
- [x] #10: direct PG renewal/local expiry, removal of duplicate observer/socket
      renewal paths, family-wide known-writer-failure propagation and recovery gates.
- [x] Consolidated source/failure, Go/provider/native, PG/Kafka, kernel quota,
      browser, Helm/install and artifact gates; final serial live recovery/image
      acceptance and original-asset preservation.

Matched release `runtime-accounting-20261107-r11`, application Helm 148 /
infrastructure 115 / schema 212, is deployed. [Delivery, both evaluation conclusions,
failed attempts and validation limits](reports/runtime-accounting-20261107.md).
No real tariffs, payment collection or wallet were enabled.

Operational follow-ups from this release:

- [ ] Surface native server-validation/immutable-object failures before writer
      drain, with bounded structural diagnostics that omit rendered Secrets.
- [ ] Reduce repeated full artifact work for operator-only changes using verified
      component inputs; preserve provenance, fencing and the existing scan gate.
- [ ] Retire unreferenced release image pins after checking desired workloads and
      runtime containers. Accumulated K3s cache entries required explicit cleanup;
      this is image-cache maintenance, not permission to remove Volumes or accounts.

## Repository license — published

- [x] Add the owner's selected MIT license, README link and first-party package
      metadata. Preserve existing third-party and file-specific notices in
      [THIRD_PARTY_NOTICES.md](../THIRD_PARTY_NOTICES.md).
      This changes repository licensing declarations, not runtime behavior.

## Provider v8 and model accounting — deployed

- [x] Record isolated v8.0.57 compatibility evidence and phased
      [Issue #4](https://github.com/cookerpapa/pi-managed-agents/issues/4).
- [x] Record [ADR-0296](adr/0296-provider-v8-and-model-accounting-boundary.md).
- [x] Adapt the fixed provider and existing native Responses/continuation/image
      behavior; migrate configuration and management calls to v8.
- [x] Complete source/build/live provider acceptance and the scoped publication
      while preserving accounts, credentials and Workspace allocations.
- [x] Decide and implement recoverable model-metering admission/delivery and
      attribution without using native chat history as the money ledger.
      [ADR-0297](adr/0297-model-metering-receipts-and-statements.md) records the boundary.
- [x] Add versioned model pricing, explicit unknown/unpriced amounts and queryable
      model statements; verify duplicates, crashes, Fork and deletion.

Provider `provider-v8-20261106` is deployed on infrastructure Helm 110; ordinary
Luna/Flash/image and five native recovery cases pass.
[Delivery and measured limits](reports/provider-v8-20261106.md).
Model metering and statements are deployed on application Helm 145,
infrastructure Helm 112, schema 210. Real receipt recovery/duplicate delivery,
exact fixture pricing, cross-Worker attribution, child/image/compaction/Flash,
public query/export/browser and five native recovery checks pass.
[Delivery, failure samples and preservation](reports/model-accounting-20261106.md).
Production tariffs, payment collection and automatic top-up remain separate work.

## Cube / Guest APT maintenance — deployed

- [x] Patch APT in retained Cube/Guest Ubuntu artifacts for
      [CVE-2026-109518](https://ubuntu.com/security/CVE-2026-109518): Ubuntu 22.04
      needs 2.4.15ubuntu0.1 and 24.04 needs 2.8.4ubuntu0.1. The model-accounting
      scan exposed this pre-existing dependency issue. Debian host images use
      2.6.2. The subsequent full Cube/resource-accounting release rebuilt and
      scanned the affected artifacts with preserved Workspace/machine intent;
      no vulnerability ignore was added. [Delivery](reports/runtime-accounting-20261107.md).

## Workspace-only files and resumable uploads — deployed

- [x] Confirm explicit retention in the composer and Workspace file panel; record
      [ADR-0295](adr/0295-workspace-file-transfers.md) and
      [Issue #3](https://github.com/cookerpapa/pi-managed-agents/issues/3).
- [x] Verify the official tus server/client restart and offset contract; pin
      stable versions and retain existing filesystem ownership.
- [x] Implement transfer admission, bounded streaming, source-owned progress,
      publication receipts, cancellation and expiry through both Cube paths.
- [x] Add upload-before-send selection, progress/pause/resume, Workspace upload
      and existing-file references; retain failed drafts and native queue behavior.
- [x] Complete source contracts, browser and retained-attachment regressions;
      all 391 deterministic fault cases pass after the maintenance contract update.
- [x] Complete actual 1 GiB/5 GiB Cube/browser/model transfer acceptance.
- [x] Publish matched artifacts, demonstrate live Cube/model behavior and preserve
      original assets; push completed commits and record measured limits.

Matched `workspace-transfers-20261105`, schema 209, and the scoped Web follow-up
are deployed on Helm 144. Real large-file continuation, browser recovery, file-panel
reference, retained inputs and five native recovery scenarios passed. Original
assets are unchanged; all owned fixtures were cleaned. Delivery and measured limits:
[transfer delivery record](reports/workspace-file-transfers-20261105.md).

Separate follow-ups: retained-original multipart continuation, and the explicit
history-search/download-attachment Tool contract in Issue #3. Neither is part of
the deployed Workspace-only transfer slice.

## Retained user originals and long paste — deployed

- [x] Record approved storage ownership, protocol and UX decisions in
      [ADR-0294](adr/0294-retained-user-attachments.md); open
      [Issue #2](https://github.com/cookerpapa/pi-managed-agents/issues/2).
- [x] Generalize retained originals and preserve streaming, claims and collection.
- [x] Carry references through admission, native queue edits, history and Forks.
- [x] Add automatic long-paste files, local text editing, original viewing and reuse.
- [x] Verify failure/recovery, reference lifetimes and browser behavior; update
      maintained documentation and record source/release acceptance separately.
- [x] Complete the authorized service resumption, matched publication and real
      Cube/model acceptance with original asset preservation.

Published as `retained-attachments-20261104`, source `ea9e76c5`, schema 208 /
Helm 142. Five real attachment Runs and five native recovery scenarios passed;
6,006 Workspace files, 154 originals and 27 credential/configuration files are
preserved. [Verification and delivery](reports/retained-user-attachments-20261104.md).

## Skill creation entry — deployed

- [x] Remove the top-level Import button and its unused blank publisher state.
- [x] Verify the remaining creation/detail flows and publish the Web-only change.

Web `skill-create-entry-20261102` is deployed from `d06c88e5` (Helm 141).
All 256 Web/release tests and the maintained browser gate passed. Initial browser
bootstrap attempts reported Chromium `ERR_NETWORK_CHANGED`; the completed gate
passed without weakening assertions. Live owner/member checks confirmed the
creation-only header and existing version/installation flows; fixtures were
cleaned. All 28 non-Web Pod identities and nine machine allocation records
remained unchanged, with 29/29 running Pods Ready.

## Cloud Skill runtime — deployed

- [x] Pin catalog before model sampling; persist native system sections and restore
      the same references after Worker replacement, including restricted children.
- [x] Keep instruction/reference reading VM-free; internalize execution-resource
      preparation and remove the public prepare_skill workflow.
- [x] Add complete bounded Workspace package export and Agent publication using
      existing immutable package storage; cover duplicates and uncertain outcomes.
- [x] Make Agent-assisted creation the Web entry, retaining local imports/drafts.
- [x] Complete contract/failure/browser and real Luna acceptance, matched rollout,
      original-asset preservation and commit/push delivery.

Published as `cloud-skills-20261101-r5` from `b891ab2c`, schema 207 / Helm 140.
Named activation, Agent publication/deduplication and five native recovery cases
passed real Luna acceptance. Existing accounts, configuration, history, images and
Workspace files are retained. [Delivery](reports/cloud-skills-20261101.md).

## Organization Skill market — deployed

- [x] Separate browsing, installed management, details and local sharing.
- [x] Remove permanent implementation explanations and public-source Web import.
- [x] Cover paginated discovery, scope/version mutations, failed and stale reads,
      local file retention, viewer permissions and responsive keyboard use.
- [x] Publish Web only and demonstrate organization sharing/installation against
      the live API with owned fixture cleanup and original resource preservation.

Published as `skill-market-ui-20261101` from `69df83df`. The scoped Web gate and
real two-member organization browser flow passed; original backend and machine
identities were preserved. [Delivery](reports/organization-skill-market-20261101.md).


Delivered sections retain evidence from their named releases; those historical
tags are not a second inventory of currently serving images.

## Initial message placement — deployed

- [x] Show idle submissions immediately in the transcript with honest local
      delivery state, then retain the same message through queued/start states.
- [x] Show only native steer/follow-up items above the composer; share the existing
      queue controller with initial-message edit/withdraw controls.
- [x] Preserve exact retry payload/key, attachments and newer drafts; cover
      receipt/event ordering, active/idle races, claim/edit conflicts and reload.
- [x] Complete Web/browser checks and scoped Web publication with live acceptance.

Published as `input-placement-20261101` from `6025dc30`. Scoped checks, two real
Luna Runs, six queue actions and physical fixture cleanup passed. Backend Pods
and existing machine allocations were retained. [Delivery](reports/input-placement-20261101.md).

## Full repository review — 2026-11-01

The [feature and architecture review](reports/repository-review-20261101.md)
covers the conversation's accepted design decisions, all 23 packages, deployment
and validation surfaces at `c636fe7a`. The approved repairs are now deployed as
`review-repairs-20261101` on schema 206
from `53b2cd71`, with matched artifact, real model/browser and recovery acceptance.
[Delivery evidence](reports/review-repairs-20261101.md) distinguishes fresh checks
from historical evidence.

- [x] R01: propagate permanent Sandbox owner loss into aggregate readiness and
      controlled recovery. The previously observed readiness follow-up below is
      now reproduced; preserve expired-owner fencing and physical-absence rules.
- [x] R02: close the existing-deployment path through bootstrap/legacy deploy
      commands that bypasses matched release admission, drain and provenance.
      Preserve clean installation; reject before mutations when release gates
      have not been met.
- [x] R03: replace whole-navigation-body Fork/prune validation with indexed
      target/path validation; remove the resulting 10,000-navigation-entry
      functional ceiling without unbounding memory. Repair the query measurement
      and cover text-heavy histories, compaction and late lower-ID commits.
- [x] R04: derive Skill availability and Worker Tools from the same effective
      capability rules; keep explicit-only versus proactive delegation distinct
      from whether a Tool exists. Cover restricted child grants.
- [x] R05: keep terminal Run status truthful while historical text/selection is
      frozen. Cover failure, completion and cancellation without scroll jumps.
- [x] R06: distinguish CONNECT establishment, inactivity and active-connection
      lifetime. Remove or explicitly configure the hidden five-minute active
      Sandbox tunnel cutoff; retain bounded failure and cancellation cleanup.
- [x] R07: reclaim confirmed-abandoned Skill preparation staging after hard
      interruption without deleting active or user-modified Workspace content.
- [x] R08: reconcile maintained live drivers/current guidance with the current
      contract, and prove measurement probes actually observe their target.
      Historical reports retain their original results; stale checks must not
      silently become unconditional passes.

Existing Boot credential renewal, compute-only matched retirement, shared-history
reclamation capacity and independent-machine recovery limits remain separate
operational work. See the report for their exact scope and retained tradeoffs.

R01–R08 are complete under ADR-0292. The clean revision passed 383 fault cases,
owned Skill/Fork/browser/native recovery checks and original-asset preservation.

## Answer controls and historical paging — deployed

- [x] Reproduce unstyled copies on settled text inside a running/follow-up Run.
- [x] Use the same answer action style for body fragments and final footers.
- [x] Remove the speculative newer-page button; retain automatic paging and
      explicit retry of the exact failed request.
- [x] Verify wide/narrow layouts, complete long-answer copying and one failed
      request before manual retry.
- [x] Publish the presentation-only Web change and verify the deployed asset.

Web `message-controls-20261031` is live on platform Helm revision 134. Its
239-test scope, complete presentation/queue/layout checks and real Luna/Cube
follow-up acceptance passed. The other 28 serving Pods and both original
development-machine allocations stayed unchanged.

## Same-Worker Run recovery — deployed

- [x] Correlate the reported `Command identity changed` failure with PG lease
      history and reproduce it without a model or production writes.
- [x] Separate logical Run deduplication from execution-incarnation identity in
      AgentRunSupervisor. Preserve payload conflict detection within an incarnation,
      stale-epoch rejection, cancellation targeting and safe retirement of old state.
      A higher authorized lease for the same Run must recover even on a Worker
      retaining its prior settled execution. A fresh Worker already accepts it.
- [x] Cover stale cancellations, delayed cleanup and bounded obsolete-outcome retention.
- [x] Record bounded recovery reasons and verify same-process recovery through PG admission and ordered projection.
- [x] Complete matched publication and owned same-process Kafka/Cube/model acceptance.

Matched `same-worker-recovery-20261031` is live on schema 206 / Helm 135.
Actual Luna/Cube acceptance kept the same Worker boot/container and logical Run
across ordered closure and a new lease; the completed Bash marker was written once.
Native input/Stop/crash recovery and original-asset checks also passed.
[Implementation, tests and publication](reports/same-worker-recovery-20261031.md).

[Diagnosis and UI scope](reports/command-identity-and-message-controls-20261031.md).
The second recovery trigger is not established by retained PG closure records;
do not attribute it to the provider or network without evidence.

## Manual reading and native text selection — deployed

- [x] Reproduce end-following jumps after manual Tool disclosure and lost text selection.
- [x] Preserve explicit reading intent, selected DOM ranges and bounded history windows.
- [x] Verify live Tool settlement, small scroll gestures, buffered-text resume and large code selection.
- [x] Publish and verify the actual Web with the Worker timing slice.

## Worker startup and model preparation timings — deployed

- [x] Add bounded stage timing around existing public Harness/Models/Storage ports.
- [x] Aggregate storage/image work without per-record logs, extra reads or payload copies.
- [x] Verify unchanged success/error/cancellation behavior, scope isolation and diagnostic overhead.
- [x] Publish through the matched procedure and verify real startup/model logs.

These remain disposable operational logs; no native history, Kafka messages, PG
receipts or new telemetry service are introduced.

Matched `timing-reader-20261031` is deployed on schema 206. Browser interaction,
1 GiB history, real Luna/image preparation, deployed streaming and native
Stop/crash recovery checks pass. Original history, images, configuration and
Workspace assets are preserved; all three original applications are restored.
[Delivery, measurements and limits](reports/timing-and-reader-20261031.md).

## Sandbox owner readiness — observed follow-up

- [x] Reproduce why the previous Sandbox controller remained serving after its
      locally confirmed ownership lease expired. The November 1 review confirms
      the main readiness wiring omits this ownership check while expired renewal
      remains correctly fenced.
- [x] Implement R01 above and expose a bounded maintenance failure reason.
      A settled Run retained a closed binding until a quiescent
      Control Plane restart let normal ownership recovery retire it. Both original
      VM allocations survived that restart. Do not weaken lease checks or treat
      a missing heartbeat as physical absence.

## Skill market and input-boundary repair — deployed

- [x] Reproduce and repair late steer/follow-up intake and stale queue presentation
      under [ADR-0290](adr/0290-human-input-boundary-and-feedback.md), preserving
      durable acknowledgement and stable retry identity.
- [x] Add immediate local sending feedback and measure acknowledgement, claim and
      display separately; retain failed drafts and concurrent edits.
- [x] Implement the approved internal Skill market as a separate vertical slice:
      standard packages, immutable versions, scoped installation/enabling,
      environment requirements, read_skill/prepare_skill and existing Sandbox execution.
      [ADR-0291](adr/0291-internal-skill-market.md), [usage/API](SKILLS.md).
- [x] Verify and deploy the completed slices with preserved original assets.

Matched `skill-market-input-20261031-r2` is deployed on schema 206. The full check
passed 2,426 tests (11 skipped), both input and market browser checks passed, and
real Luna/Cube verification covered Skill reading/preparation, idle steer admission,
native input/Stop/crash recovery and Chromium/image/preview behavior. Original
history, images, configuration and Workspace assets are preserved; both existing
applications are restored. [Delivery and evidence](reports/skill-market-input-20261031.md).

Custom Tool installation, a Tool marketplace, alternate sandboxes and a Pi upgrade
are outside this work. Skill packages will remain distinct from executable Worker
extensions and from mutable Workspace files.

## Sandbox capability boundaries and current documentation — deployed

- [x] Narrow lifecycle/execution/file/image/terminal/preview/workflow/credential
      dependencies while preserving the shared Cube implementation and owner.
- [x] Verify file-only access, admission before upload consumption, machine
      routing, cancellation, uncertain outcomes and existing recovery contracts.
- [x] Replace chronological architecture/navigation prose with the current flow,
      preserve report links separately, and fix retired ingress guidance.
- [x] Complete required checks, matched publication and relevant live acceptance.

[Scope and comparison](research/pi-runtime-adapter-comparison-20261031.md).
[Delivery record](reports/sandbox-capabilities-20261031.md). No Pi upgrade or
automatic project text/Skill discovery is included in this slice.
Matched `sandbox-capabilities-20261031` is deployed on schema 205. The 2,412-test
workspace/helper gate, 379 fault cases, live file/pause/resume, Luna browser and
native recovery checks pass. Original files, conversations, images and configuration
are preserved; the two development machines and original application are restored.

## Provider-owned model continuation — deployed

- [x] Research upstream lifetimes, native Pi ports and bounded adoption choices.
- [x] Add the in-process provider adapter and remove Worker WebSocket ownership.
- [x] Verify cross-client/native Pi image/Tool deltas, cancellation, missing state,
      expiry and real 129 MiB decoded input in isolated checks.
- [x] Complete broad contracts, memory/transport measurement and matched release.
- [x] Verify real Luna cross-Worker/image/Tool continuation and native failure recovery.

[ADR-0289](adr/0289-provider-owned-model-continuation.md). No change to semantic
history, model retry ownership, native token compaction or image quality. Provider
cache hits reduce outbound provider bytes; Worker HTTP input remains complete.

## Fork Workspace and machine inheritance — deployed

Copy the stable development-machine binding into new Forks and return it on
creation/replay. Preserve Workspace, directory and execution mode without
creating compute. Display missing/unknown machine state honestly instead of
labelling it elastic. The current live inventory contains no missing bindings;
no speculative data backfill or runtime fallback is needed.
Matched `fork-machine-binding-20261030` (schema 205, Helm 129) passes source/browser
checks and real Luna execution on the same owned machine and custom directory.
Original assets are preserved and test resources are cleaned.
[Delivery](reports/fork-machine-binding-20261030.md).

## Collapsible sidebar subagents — deployed

Human conversation rows with delegated children get a local disclosure button.
Children are collapsed by default, including after page reload; toggling only
changes sidebar visibility. Manual Forks remain peers. Verify independent
selection and child navigation. Web-only `sidebar-subagents-20261030` (Helm 128)
passes 236 scoped tests, browser gates and served-asset disclosure/reload/keyboard
checks. Backend Pods, the development machine and configuration remain unchanged.
[Delivery](reports/sidebar-subagents-20261030.md).

## Peer Fork navigation and independent deletion — deployed

ADR-0288 separates provenance from runtime ownership: flat human conversation
rows, traceable sources, and deletion restricted to the selected native family.
Active/nested Fork preservation, actual child cleanup, source races, idempotent
retries, image retention and browser checks pass. Matched `peer-forks-20261030`
(schema 205, Helm 127) also passes real source deletion while a Luna Fork executes
in Cube, subsequent image access/compaction, and original-asset preservation.
[Delivery](reports/peer-forks-20261030.md).

## Remove automatic Fork identity instructions — deployed

The owner approved removing the `fork-context` system section. Keep backend
provenance, current-family listings and old-target validation. Native prompt
retirement, compaction/reopen, family checks and real Luna Fork/image/compaction
acceptance pass. Matched `fork-context-removal-20261030` (schema 204, Helm 126)
preserves existing assets and restores the original Workspace. ADR-0287 records
the decision; [verification and delivery](reports/fork-context-removal-20261030.md).

## Single-path shared Fork implementation — deployed and verified

[ADR-0287](adr/0287-single-path-shared-forks.md) retains the selected visible path
and already-returned results, without importing old child histories or runtimes.
Shared native bases, source display frames, independent header versions and
reference collection are deployed as `shared-forks-20261030` (schema 204, Helm 125).
The 1 GiB service/context fixture measured 765/373 ms for first/nested Forks and
114/92 ms for cold native context reads. The full browser/Fork/prune fixture,
native contracts, schema-203 conversion and 1,000-Fork chain pass. Composed
workspace/fault results and the roughly 8 ms ordinary-write increase are recorded
in [delivery evidence](reports/single-path-shared-forks-20261030.md).
Original history, files, images and configuration pass preservation checks.
Real Fork, full Cube/browser and all five native recovery checks pass, including
their owned-resource cleanup.
Acceptance helpers now clean retained history in dependency order after verified
physical cleanup. Operational follow-up: measure large-history GC drain time
before changing the existing minute timer and per-batch budget.

## Shared history roots — completed experiment, superseded by ADR-0287

[ADR-0286](adr/0286-shared-history-root-prototype.md) has a runnable isolated PG
prototype and [measurements](reports/shared-history-root-prototype-20261029.md).
The 1 GiB directory Fork p95 is 12.0 ms with no old body reads/new Entry rows;
1,000 nested Forks have height 11. Fourteen scoped checks pass, but this is not
full native Storage conformance. The prototype's ordering and integration limits
are addressed by ADR-0287. Its read/write p95 did not consistently meet the 10%
warning threshold; current production measurements report absolute cost rather
than claiming that threshold passed. The experiment itself changed no serving
artifacts; the subsequent schema-204 implementation replaces its copying path.

## Large-history Fork performance — deployed

[ADR-0285](adr/0285-batched-native-history-forks.md) records the Git/Temporal/Dolt/PG
comparison and the implemented reference-copy slice. Native Entry copying stays
inside PG with unchanged hashes; display descriptors are batched and image-free
metadata is filtered before paging. The 1 GiB service fixture drops from 193.0 to
61.7 seconds and from 83,431 to 2,001 SQL calls; nested Forks drop from 123.3 to
50.1 seconds. Native/hash/image contracts and the composed 1 GiB API/Web
Fork/prune/collection checks pass. Matched `fork-performance-brotli-20261029`
(schema 203, Helm 124) passes real Luna Fork/image/compaction, Cube/browser and
Worker/Control Plane crash recovery acceptance. Original history, 65 images,
Workspace files and configuration pass preservation checks. The final image gate
includes Ubuntu Brotli fixes; the full remote quality budget is raised from 20
to 60 minutes after its timed cancellation. [Delivery evidence](reports/fork-performance-20261029.md).

## Main publication and first-request comparison — measured; follow-up tracked

The Durable line is published as `main`; obsolete branches are removed and the
pre-migration tag is retained remotely. README now describes the maintained
runtime instead of embedding its release journal. A remote-CI fixture timestamp
race was repaired and its 12 PostgreSQL reconnect cases pass.
[First-request measurements](reports/first-model-request-comparison-20261028.md)
locate large WebSocket upload resets beyond the local Gateway and reproduce the
same fallback in native Pi and Codex. Six small and two large real-model responses
completed. This is not a claimed general speed ranking or a repaired external
proxy path. Stable provider cache hints remain a bounded improvement candidate.

## Independent Forks and reclaimable history — deployed

[ADR-0284](adr/0284-independent-forks-and-history-retention.md) is deployed as
`independent-forks-final2-20261029` (schema 203, Helm 123). Independent history reads,
active-source Forks, noncascading tail pruning, shared Entry bodies, frozen display
metadata and closed-family retirement are implemented through public native APIs.
[Delivery evidence](reports/independent-history-delivery-20261029.md) records native
conformance, concurrency/rollback, real parent/child Harness reopen, 1 GiB
API/browser measurements, actual Luna/Cube/image/compaction checks and native
Worker/Control Plane crash recovery. Original conversations, images, configuration
and Workspace contents pass preservation checks. Full guest language inventory
now covers global npm's patched Undici; final image gates and remote CI pass.


## Image service rejection details — completed

Preserve bounded provider error messages, codes, parameters and moderation
stage/categories in the existing Tool error text, so the Agent can explain a
refusal. Keep malformed/non-JSON responses generic, redact credentials and image
data, and bound error-body reading. Preserve cancellation, uncertain outcomes and
the one-request policy. Client/Tool contracts and the 154-test scoped release gate
pass. Deployed only the Control Plane as `image-errors-20261028` (Helm 121), using
ADR-0276's quiescence procedure. The installed artifact passes five local HTTP
fixture cases, including replay of the recorded moderation error through the
registered Tool. This makes no external image request. All 28 other Pod identities,
the machine allocation and 27 configuration hashes remain unchanged.
Evidence: `deploy/production/runtime/release-evidence/image-error-details-20261028/`.

## Answer copy action alignment — completed

Place the completed answer's copy button in the same footer row as “从此对话开始”.
Preserve the full copy payload when a long answer spans virtual rows, without
duplicating its button in the text fragment. Desktop/mobile alignment, clipboard
content, 234 tests and the full browser/queue/history-layout gate pass. Web-only
`answer-copy-20261028` is deployed (Helm 120). Read-only live inspection confirms
the footer placement and no horizontal overflow; all 28 backend Pod identities,
the machine allocation and 27 configuration hashes are unchanged.
Two unrelated fixture-initialization timeouts are retained in the private evidence;
the complete gate passes on repeat. Added resource-failure diagnostics, without
claiming to have repaired that intermittent fixture-loading issue.
Evidence: `deploy/production/runtime/release-evidence/answer-copy-20261028/`.

## Interrupted assistant text in model context — completed

- [x] Record the owner's conversational-continuity rationale, including future
  spoken interruption and generated-versus-played boundaries. This constrains
  later log redesigns; it does not introduce or claim an implemented voice feature.
- [x] Compare OpenMA's actual stream persistence, completion cleanup and public
  capacity evidence. The [source review](research/openma-streaming-retention-capacity-20261117.md)
  distinguishes ephemeral Node deltas from Cloudflare SQL buffers; it does not
  supply a comparable sustained-capacity result or an automatic buffer-retention policy.

[ADR-0283](adr/0283-interrupted-assistant-text-context.md) implements preserving
cancelled visible text as assistant context with a short interruption marker.
Keep the raw aborted Entry and use Pi's context-only edit mechanism so requests,
recovery and compaction agree. One settled edit may duplicate that text once;
there are no new per-fragment PG body writes. Native recovery/compaction and real
GPT/Flash encoding checks pass. Matched `interrupted-text-jose-20261028` is deployed;
four real same/cross-model cases, full Cube and native Worker/Control Plane recovery
pass. Large-image cold recall and final asset preservation also pass.
[Delivery evidence](reports/interrupted-text-delivery-20261028.md).

- [x] Prove pinned Pi context/compaction behavior and current GPT/DeepSeek encoding.
- [x] Implement authorized settlement, idempotence and bounded cold preparation.
- [x] Verify cancellation/recovery/compaction/model-switch behavior and publish.

## Tool settlement presentation — completed

Move the error line from the whole activity group to the failed Tool alone.
Verify that success, failure and UNKNOWN settlement replace disposable previews
with the final result and ignore late preview updates. Existing native empty-output
and parallel-Read checks pass; Tool execution policy is unchanged. Web-only
`tool-settlement-053f6582` is deployed (Helm 118). Read-only live inspection
confirms one failed Tool among 22 cards receives the only red marker, with no
settled preview remaining; backend/Workspace identities are retained.
[Evidence](reports/tool-settlement-presentation-20261028.md).

## Individual Tool rows

- [x] Render adjacent calls as separate virtual rows, preserving their order, per-Tool details, live result updates and inline images.

## Tool group display correction — completed

Correct the toolbar to control only outer Tool-group expansion. Restore individual
Tool rendering and preserve manual detail/text choices. Constrain long output to
its code block after reproducing a 53,171 px overflow in a 710 px pane. Desktop
and mobile browser checks pass. Web-only `tool-groups-40bbf76f` is deployed
(Helm 117); live group/width checks pass with backend identities retained.
[Evidence](reports/tool-group-display-correction-20261027.md).

## Retry notices and Tool disclosure — completed

Merge each consecutive retry sequence into one updating line, consistently in
live and loaded history. Add one toolbar action for all Tool input/text-result
disclosures, retaining individual controls and image previews. Preserve all
native events and request behavior. Browser, 22 geometry cases and the actual
8 MiB PG/API/SSE composition pass. Web-only `retry-tools-3083d24d` is deployed
(Helm 116); actual page controls pass and backend/Workspace identities are retained.
[Evidence](reports/retry-tool-display-20261027.md).

## Manual live-tail return and snapshot/live Tool grouping — completed

Automatically resume live following when manual scrolling exhausts the latest
canonical page; preserve anchors and read intervening pages first. Continue the
snapshot page identity through new live Tools so grouping matches reopening.
Targeted tests, 20 browser geometry cases and the actual 8 MiB PG/API/SSE composition
pass. Web-only `live-tail-744c1cd6` is deployed (Helm 114). Both real-page manual
return gestures pass; all 28 backend Pod identities, machine allocation and 27
configuration hashes remain unchanged.
[Evidence and separate provider findings](reports/live-tail-and-model-latency-20261027.md).

## Native model continuation and phone UI withdrawal — completed

[ADR-0282](adr/0282-native-model-websocket-continuation.md) adopts Pi's native
WebSocket delta/cache behavior through the existing Worker Model Gateway. New
request metadata stays outside the provider payload, preserves per-request
sampling and budgets, and cannot invalidate context-prefix matching. Separate
incarnation/conversation/purpose identities and cleanup retain native cancellation
and storage ownership. Protocol, transport, recovery and bounded-flow tests pass;
actual Luna + Worker + installed subscription proxy recalls an image through
one full request and later deltas. Deployed as `continuation-5f-final`, Helm 115,
schema 202. Native upstream WebSockets are enabled in both provider accounts;
the maintained operator reapplies this setting on publication. Two different
Workers pass cold opening and continuation. About 3.11 MB becomes 19.8 KB per
request, with only 3.45 MB total actual provider transmission across three requests.

Remove the cloud-phone picker/component, styles and translations as requested.
Retain the alternate executor port/operator API and readable historical images.
Browser checks and original asset preservation pass. [Delivery evidence](reports/model-continuation-delivery-20261027.md).

## Very large cold visual context — investigation remains

The owner accepts occasional manual `/compact` for now. Keep native automatic
token-based compaction; do not add a byte-triggered policy without a new decision.

October 30/31 follow-up: local Worker/provider adapters accept valid decoded
requests above 128 MiB and use a configurable 256 MiB boundary. Two approximately
131 MiB cold provider probes, before the send-once refinement and including a
proxy-node switch, encountered upstream write resets and a 300-second header wait.
The owner explicitly deferred more large real-provider tests. Remove the redundant
SDK WebSocket resend and preserve a bounded HTTP fallback preference after failed
attempts; verify with local send-failure tests and ordinary-size live requests.
Do not claim the very-large provider gate passed.
[Current delivery evidence](reports/provider-continuation-20261030.md).


The active long conversation repeatedly sends a context containing 25 images:
79.6 MiB raw / 106.1 MiB base64 before other context. The current proxy HTTP path
resends full uncompressed JSON upstream and creates an upstream connection per
request. Timings show roughly 200-second first responses, four event-idle timeouts
and confirmed TLS EOFs. Cache token hits do not save upload bytes. ADR-0282 adds
native incremental continuation and payload-free Gateway size/phase timing.
Normal native continuation is deployed and measured end to end. Approximately
113 MB cold-input probes have not completed successfully; this does not invalidate
the measured normal-size delta path. Proxy-to-provider upload/queue timing remains
unmeasured; the proxy's outgoing
compression restriction remains. Do not silently remove images, force compaction,
or invent another durable context authority. These findings do not establish that
all delay is in the proxy. [Investigation](reports/live-tail-and-model-latency-20261027.md).

## Historical top-edge loading — completed

Read-only inspection of galgame finds four visible-history pages taking roughly
35–50 ms each, but a fresh direct jump/rapid drag to the top can issue no request
until another wheel event. Entering frozen history returns before the new state
is visible; a guarded anchor adjustment can also consume the only scroll event.
Recheck the older edge once after history/layout state settles, respecting the
existing in-flight/error gates and bounded page window. The composed browser test
must reach the edge without clicking Load Earlier or sending a second gesture.
The source repair, 8 MiB and 1 GiB composition pass, including the offscreen-anchor
correction; all 17 stream/layout cases also pass. [Evidence](reports/history-edge-repair-20261027.md).
Deployed Web-only as `history-edge-92f0d1f9` (Helm 113). Read-only live tests of
galgame confirm automatic fetching after all three fast-edge gestures; backend,
machine and configuration identities remain unchanged.

## Long-conversation layout stability — completed

The owner reported large gaps that disappear after scrolling and uneven Session
opening after virtual-history delivery. Read-only browser sampling reproduces
transient gaps up to 409 px; an isolated production-component fixture also
reproduces persistent gaps/overlaps after trimming a live window. Keep the
existing bounded pages and native history contracts. Retain valid row-size
measurements across eviction, synchronize dynamic sizes/positions before paint,
and reset presentation ownership on Session switches. Verify width changes,
Tool expansion, live growth/trim and reading anchors pass the new geometry check.
The real PG/API/browser composition passes with 1 GiB, four resident pages and
15.5–15.7 MiB retained heap. A persistent-footer append case is explicitly followed
without interpreting layout adjustments as reader gestures; bookmarks wait for
their target DOM node. [Repair evidence](reports/conversation-layout-repair-20261027.md).
Deployed Web-only as `history-layout-8155cc9e` (Helm 112). Real Luna streaming,
three Tool calls and existing-conversation inspection pass. All 28 non-Web Pod
identities, the original machine allocation and 27 configuration hashes remain
unchanged; owned test resources are cleaned.

## Subagent workspace and scheduled inputs — completed

ADRs [0280](adr/0280-workspace-scoped-subagent-contract.md) and
[0281](adr/0281-scheduled-session-inputs.md) are deployed as `schedules-08063299`,
schema 202/catalog v3. Workspace-scoped direct/workflow delegation shares one
capability contract; null removes workspace access and ephemeral remains Linux
compute on a shared Volume. Device coordination stays with Agents.

Current PG plans feed ordinary Run admission atomically, using one deadline wait,
notification hints and a 60-second fallback. The root schedule Tool and direct Web
management are connected. Every occurrence is a new Run; queued timer work does
not intercept steer/follow-up or active compaction. Source/calendar/PG/browser
checks, 375 fault cases, actual 10,000-plan admission and real Luna/Cube/Android
recovery acceptance pass. Original Sessions, images, files, accounts/configuration
and running applications are preserved. [Delivery evidence](reports/scheduled-inputs-delivery-20261026.md)
and [behavior/API](SCHEDULES.md).

Fleet execution and mixed Kafka/Projector saturation remain unmeasured; the
admission benchmark measures real PG Run creation and API responsiveness only.
They remain part of the existing capacity backlog, not a 10,000-Agent claim.

## Cloud Android execution target — completed

Owner-directed October 27 scope: withdraw the phone entry/picker and screen
controls from Web, deleting unused component/styles/translations. Retain the
execution-target abstraction and operator API; keep historical images readable.
The maintained Android acceptance uses API binding/screen reads and asserts that
the product has no phone entry.

[ADR-0279](adr/0279-android-execution-targets.md) was initially deployed as core
`android-a37491f4` (schema 201/catalog v2) and device `android-7aa30c34`.
Idle coding Sessions can bind one operator-provisioned Cuttlefish device. Six
root-only tools reuse ordered Session dispatch, boot-scoped Kafka replies and
existing screenshot storage. No independent device scheduler or result ledger.

Real Luna exercised every tool and read Chinese input; the browser bound the
device, rendered stored screenshots and refreshed its screen. No Cube VM was
allocated by those phone operations. Persisted settings/files survived a real
Pod/guest restart. Native input/Stop/Worker-and-Control-Plane recovery and Cube
coding/Preview/persistence checks pass. Existing accounts, Sessions, images,
Workspace bytes and applications were retained. [Delivery evidence](reports/android-execution-delivery-20261026.md).

The implementation corrected a missing JSON request header in browser binding,
OnDelete readiness/Pod creation waits, direct secret file mounts and the dedicated
Control Plane-to-executor network route. The browser acceptance now waits for an
enabled action and loaded selection instead of racing initial page loading.
Pure-phone Sessions, physical-phone apps, APK installation, camera tools,
automatic allocation/pools and multi-node placement remain later slices.

## Request failure wording — completed

Replace technical retry/native-task prose with localized user-facing copy.
Generic native failure does not prove a network connection failure; keep specific
Tool/timeout explanations and the original diagnostic data. This is a Web-only
presentation change; native retry/execution behavior and public schemas stay the same.
Deployed through the scoped Web path as `retry-copy-93c4d47b` (Helm 108).
All 222 scoped tests, browser presentation/queue checks and the single-image scan
pass. The deployed Web artifact renders the exact retry/failure payload correctly
in an isolated browser with synthetic API/SSE responses; no failing model request
or business mutation was manufactured. All non-Web Pod/container identities are
unchanged and 28/28 Pods are ready. Original diagnostics remain available through
the existing data; the Web maps known generic failure codes into localized copy.

## Long conversation presentation — completed

The owner approved [ADR-0278](adr/0278-windowed-conversation-presentation.md).
Read messages within a Run using indexed native positions and byte budgets;
retain only a bounded browser working set. Tree/search jumps must seek directly,
and export must stream without a whole-history browser Blob. This changes only
presentation reads, not model context, execution or history ownership.

Source and composed API/browser checks pass, including 1 GiB of native test
history and bounded browser residency. [Delivery evidence](reports/conversation-history-delivery-20261026.md)
records measurements and corrected failures. Deployed as `history-window-19c24570`,
schema 200; real Luna/Cube/browser/Stop/recovery acceptance and original-asset
reconciliation pass. Owned test resources are physically cleaned up.

## Model waiting and input commands — completed

[Revised proposal](reports/slash-commands-plan-20261025.md) covers provider-event
waiting, read-only `/usage` and input-driven manual `/compact`. Running compaction
must reuse the current Run and Pi's native Task/summary placement; the earlier
idle-only restriction is withdrawn. Per-task request binding, atomic command
identity and recovery are covered by public-SDK contract verification. Cold admission
uses a typed initial operation in the existing Run queue. The owner approved
[ADR-0277](adr/0277-model-event-waiting-and-conversation-commands.md) is deployed as
`commands-514e2b0f`, schema 199. [Delivery](reports/conversation-commands-delivery-20261026.md)
records composed Worker tests, real browser/Luna compaction, native input/Stop,
Worker and dual-process recovery, physical fixture cleanup and preserved assets.
The old header policy has been replaced by connection and model-event budgets.

## Scoped Control Plane publication

The owner approved [ADR-0276](adr/0276-scoped-control-plane-releases.md).
Ordinary Tool changes should publish only the Control Plane, retaining Workers,
Cube and running VMs. Browser update prompts are explicitly out of scope.

Deployed as `control-final-35d715ae`. [Delivery evidence](reports/control-plane-release-delivery-20261025.md)
records quiescence/failure coverage, positive old-owner closure and real active-Run
continuation. The original applications and all user assets are preserved; owned
fixtures are cleaned up. This first scope is one Control Plane without an HPA and
ordinary Tool code; broader runtime/ownership changes still require matched release.

## User-facing image presentation

The owner approved [ADR-0275](adr/0275-user-image-presentation.md): an explicit
`show_image` Tool for existing files, with images visible outside collapsed
execution details. Generation and display share canonical image content and one
browser component; old executor-supplied preview metadata no longer controls it.

Delivered as `show-image-1f7a950e`. [Evidence](reports/show-image-delivery-20261025.md)
records real Luna/Cube/browser acceptance, retained display after source deletion,
physical fixture cleanup and preservation of original Sessions and applications.

## Explicit image generation

[ADR-0274](adr/0274-explicit-image-generation-tool.md) is deployed as
`image-tool-0bac4e97`. [Delivery](reports/image-tool-delivery-20261025.md) records
real path/recent-context image calls, alpha, saved files, live/cold display,
375 fault cases, shared image admission and physical test cleanup. Existing
Sessions, Workspaces and applications are retained. The provider's implicit
image injection was disabled, and future matched upgrades reconcile that policy.

The owner subsequently confirmed successful image generation in the existing
conversation. This is user-reported acceptance; the earlier delivery report
retains the actual results of its own attempts.

Only unfinished work for the PostgreSQL + Kafka + Pi SDK + Cube Volume
architecture belongs here. Implemented contracts live in the
[architecture](ARCHITECTURE.md), [current ADRs](adr/README.md) and versioned
acceptance evidence. Superseded plans and completed-task journals remain in Git.

[Cube-owned finite elastic retention](adr/0272-cube-owned-elastic-retention.md)
is delivered as `elastic-retention-03ce2f23`, schema 197. The
[delivery record](reports/elastic-retention-delivery-20261023.md) records source,
361 fault cases, 12-image evidence, controller-offline default-window expiry,
retained-file/native recovery and confirmed cleanup. Dedicated-machine recovery
was subsequently delivered under ADR-0273 below.

The [composer and native pending-queue delivery](reports/composer-queue-delivery-20261023.md)
is deployed as the Web-only `composer-4c31ccfc`. Configurable Enter, draft-aware
send/Stop, compact inline queue actions and stopped-input return pass browser and
real Luna/Cube checks. Existing backend, machine, files and configuration remain
intact; the temporary acceptance resources are physically cleaned up.

The [initial-input handoff repair](reports/input-handoff-delivery-20261024.md)
is deployed as `input-handoff-2a5a2ffd`, schema 198. Early SSE execution no longer
renders placeholder prose as user input. Background-service instructions retain
readiness evidence without mandating a separate Bash call. Source/browser and
real native queue/Stop acceptance pass, with retained machine/Workspace/history
and completed fixture cleanup. No periodic progress-narration policy was added.

The [Preview presentation delivery](reports/preview-answer-delivery-20261024.md)
is deployed as `preview-answer-16f8f8b5`, schema 198. Named answer links replace
separate application cards; technical data stays in Tool details. Source/browser,
HTTP dependency, artifact and real Luna navigation checks pass. Both existing
applications and all original assets/configuration are preserved; the owned
acceptance resources are physically cleaned up.

## Resource intent and dedicated-machine recovery

[ADR-0273](adr/0273-resource-intent-and-machine-recovery.md) is deployed as
`resource-intent-cad5487a`, schema 198. [Delivery evidence](reports/resource-intent-delivery-20261023.md)
records preserved pause, recovered creation replies, confirmed physical
replacement, inherited ephemeral-scope retention and native continuation. All
original files/configuration/history checks and owned fixture cleanup pass.
The maintained single-controller replacement procedure remains stop-old / owner
closure / start-new; overlapping-owner rolling updates retain their separate
backlog below. Cold replacement preserves Volume bytes, not process memory or
arbitrary system-disk changes.

- [ ] Promote compute-only retirement for full matched upgrades into a maintained
      operator command. The current release runner still requires empty native
      inventory. Quiesce resource controllers before closing desired-running
      allocations, confirm the recorded node's absence, and preserve user intent
      and Workspace bytes. This delivery used a scoped cold administrative
      sequence; public machine Release must not be used for this purpose.


The [September 15–17 audit](reports/repository-audit-20260915.md) is complete:
maintained-file review, paid combination tests, process faults, browser paths,
latency analysis, isolated load gates and scoped cleanup. Its bounded measurements
do not establish enterprise-scale capacity or physical multi-node HA.

The [September 30 review](reports/repository-review-20260930.md) is complete at
`5fd6159f8a0ec0cc5d4ebc0dc24071c29b82028d`. It adds eight confirmed findings,
three decisions to discuss and scoped cleanup candidates. The subsequent
[repair record](reports/repository-review-repair-20261001.md) records all eight
confirmed repairs, the accepted deletion/interruption decisions, bounded cleanup
and passing combined verification. The subsequent
[authority and Cube execution implementation](reports/cube-execution-authority-20261001.md)
and the [production cutover](reports/cube-execution-rollout-20261001.md) are
complete. The owner confirmed dsh-cloud is retired; it no longer constrains
PiCloud deployment. Remaining operational limits are listed below.

The repeated Cube template-cleanup timeouts are resolved under
[ADR-0233](adr/0233-template-cleanup-node-routing.md): cleanup used obsolete Pod IPs
instead of current addresses for the same stable node. The
[deployed repair](reports/template-cleanup-20261007.md) removes 55 unused templates
and their artifacts, preserving all four current templates and historical UNKNOWN
VM records. The bounded release-time cleanup budget remains for unavailable nodes.

## Agent browser capability and application preview delivery

The owner subsequently authorized releasing the current development machine and
deleting its entire Workspace for this upgrade; preserve conversations, accounts,
provider/model settings and credentials. After the upstream proxy software changed,
[ADR-0271](adr/0271-local-upstream-proxy-configuration.md) adds a shared operator
command for the shared local upstream address.

- [x] Synchronize active host/model/Cube proxy settings to port 12450; verify
      repeat application, retained Worker/Relay identities and actual routes.
      The browser matched release is `guest-browser-bd03f7a6`, schema 197.

The owner approved [ADR-0270](adr/0270-guest-browser-and-tool-result-actions.md).
Source implementation adds pinned Playwright/Chromium and CJK fonts in the guest,
bounded same-commit Tool metadata, visible collapsed-group preview actions and
model-visible authenticated paths. Image checks and real Luna guest interaction,
screenshot vision, live/cold preview links and actual application navigation pass.
The [delivery record](reports/guest-browser-delivery-20261022.md) separates source,
artifact and live evidence, including the retained initial failures.

The October 22 read-only investigation confirmed that the previous guest image did
not provision a browser/automation stack. A live Agent's executable/package checks
found none; its reported syntax, logic and HTTP checks therefore do not establish
actual UI interaction. The published application returned HTTP 200 through
the maintained preview connection. The subsequent authorized machine release and
Workspace deletion preserve its conversation, not the deleted application files.

- [x] Decide the maintained guest browser/automation capability and its pinned
      image dependencies, so front-end work can obtain real interaction and
      screenshot evidence inside the Tool Sandbox. Host-side browser acceptance
      does not mean a guest browser exists. Keep execution in Cube and use native
      file/image tools; no separate browser service is required by this finding.
- [x] Preserve structured native Tool-result display metadata on the live path.
      The old `prepareToolPresentation`/`resolveDurableDisplay` emitted only output
      text, dropping `details.previewPath`. Canonical history retains the details,
      so refresh and live delivery disagree. Use the existing commit-reference
      mechanism and PiCloud-owned output shape; do not duplicate native history
      or add a preview-only decoder workaround. Cover live and cold render paths.
- [x] Keep successful application links visible independently of collapsed Tool
      groups. Real conversation-data rendering produces no preview link in the
      default collapsed Turn, one from its expanded canonical Tool, and none
      from the live text-only Tool. Preserve compact invocation details while
      exposing the result action, and test this through the normal conversation
      view rather than only rendering an isolated Tool card.
- [x] Return the actual platform preview path in useful Tool-result text as well
      as display metadata; do not tell the model that a link was already rendered
      when the executor can only confirm publication. Verify any resulting link
      against the existing authenticated preview route, without inventing URLs.
- [x] Complete browser image/real native-Tool interaction, screenshot/cancellation
      checks and Luna live/cold preview navigation; deploy matched artifacts after
      the owner's authorized machine/Workspace deletion and confirmed physical purge.
- [x] Finish native input/streaming recovery regression and the final protected
      account/configuration/credential comparison, retaining failed samples.

## Ultra collaboration and child-task visibility

The consolidated proposal follows Codex's single effort picker and native Pi
instruction sections: Ultra maps to provider Max plus proactive delegation;
non-Ultra retains tools with explicit-request-only instructions. No separate
collaboration selector or effort-based execution prohibition is proposed.
[Findings and proposal](reports/subagent-wait-review-20261021.md)
show a long-running child and successful final delivery, with additional model,
review and environment-validation work; no lost reply was established.
The features are deployed in `runtime-capabilities-5d39828d`, schema 197.
[Delivery evidence](reports/runtime-capabilities-delivery-20261021.md) records
source checks, real guest networking, native Max/Ultra policy and child/browser
behavior, plus catalog-only acceptance with retained Worker/Run/lease identities.

- [x] Restore the approved guest-egress configuration, validate the actual guest
      route, and expose known network capabilities through the existing context path.
- [x] Implement one selected/effective profile resolver and native delegation
      instruction section; preserve accepted-Run recovery and parent/child inheritance.
- [x] Improve parent-visible child progress using existing relationships and
      disposable HTTP/SSE: one compact line, opt-in details, no forced scrolling,
      with terminal precedence and reconnect handling.
- [x] Complete the separate execution-owned tool-catalog slice using public Pi
      registry/configuration, full catalog snapshots and full effective model
      tool lists. Preserve active calls during withdrawal; add no cache-specific
      tool-search/append protocol or per-request database lookup.
- [x] Verify actual request effort/tools/instructions, explicit delegation at
      non-Ultra, Ultra behavior, queue/recovery/Stop, catalog changes and live
      acceptance before the relevant matched releases.
- [x] Release the existing development machine and its entire Workspace with
      the owner's explicit authorization; confirm VM absence and storage purge
      before matched deployment. Preserve accounts, configuration and credentials.

## Compatible Control Plane replacement

- [ ] Close the rolling Control Plane warm-Workspace admission gap found by
      runtime-catalog acceptance: a new Pod can be Ready while a retained VM
      still points to a removed old Pod whose PG owner lease has not expired.
      A new Run can receive a pre-execution sandbox reservation error. Preserve
      owner fencing and physical recovery evidence. For the supported single
      Control Plane compatible update, stop the old Pod, wait for its PG lease
      closure/expiry, then start/adopt before readiness (ADR-0269). General
      overlapping-controller admission remains a separate handoff slice.

## Run status presentation

- [x] Keep phase and connection/update-delay warnings visible; move activity and
      path/guest confirmation ages into collapsed diagnostics. Verify browser
      disclosure, reconnect, stale observations and the deployed UI. Observation
      transport and runtime authority remain unchanged.
- [x] Publish the UI through the existing scoped release operator's Web image
      scope, preserving the current development machine and backend artifacts.

[Delivery evidence](reports/run-status-presentation-20261021.md) records passing
browser/Luna/Cube acceptance, one-image publication and confirmed fixture cleanup.

## Scoped release and runtime model catalog

[ADR-0267](adr/0267-scoped-releases-and-model-catalog.md) is deployed on schema
196. [Delivery evidence](reports/component-release-20261021.md) confirms provider
and catalog updates during native work, unchanged Worker/VM/lease identities,
frozen old/new Run parameters, original configuration and physical cleanup.

- [x] Validated deployment catalog, frozen Run capabilities and data-driven menus.
- [x] Component provenance, guarded independent operations and CI checks by impact.
- [x] Initial matched cutover, real independent updates, native continuation,
      model capability checks and fixture cleanup.

## GPT-6.1 Sol catalog refresh

The [ADR-0191 amendment](adr/0191-gpt6-model-catalog.md) is deployed as
`gpt61-sol-8827da09`, schema 195. Standard-mode GPT-6.1 Sol text/function/vision/search,
four native Tool Runs, Luna regression and physical cleanup pass. Routine tests
still default to Luna; accepted model history and original accounts/configuration
are preserved. [Delivery evidence](reports/gpt61-sol-20261021.md) separates source,
artifact and real-model results, including corrected compression/Vite dependencies
and the disposable image-store capacity failure.

## Effective Fast routing

- [ ] Establish the actual tier on the subscription route before certifying Fast.
      The current PiCloud payload uses `fast`, which the pinned CLIProxyAPI
      Responses translator filters; Codex's inspected request spelling is
      `priority`. Both a real `fast` request and a separate `priority` request
      nevertheless reported `default`. Trace outbound transformation, raw provider
      reply and account support; do not infer acceleration or premium billing
      from HTTP 200 or latency. Then correct the existing adapter and require
      effective-tier acceptance, keeping Standard requests unchanged. This does
      not block the verified Standard-mode GPT-6.1 Sol rollout.

## Resource/interaction release acceptance

The [combined review](reports/resource-interaction-review-20261020.md) and all six
source repair slices are implemented and deployed as `resource-repair-1cdccb80`,
schema 194 / Session topic v18. The [delivery record](reports/resource-interaction-repair-20261020.md)
contains the 16 findings, query reductions, native/PG/RF3 contracts and actual
shared/ephemeral child, long-work, terminal, supervisor, upload, browser and Cube
acceptance. Two additional live findings—cancelled upload stream errors and
refused WebSocket shutdown sockets—are repaired. Original configuration
fingerprints and confirmed physical cleanup pass.

The unchanged combined 6/6/25 MB Tool-image and cold-recall repeat now passes.
The first post-switch sample completed every request but answered one chart
ranking incorrectly. Original-byte integrity and controlled recovery/provider
conversion checks passed; that failed answer and the earlier upstream timeouts
are retained separately from the subsequent passing repeat. All six repair
slices and their release acceptance are complete. The independent Cube snapshot
root-cause investigation below remains open.

## Native model request / response review

The [October 19 review](reports/model-request-response-review-20261019.md) completes
this main-message branch. MR-01–04 and the owner-decided removal of the total
Agent duration limit are implemented under
[ADR-0263](adr/0263-model-response-and-work-lifetimes.md), deployed as
`model-runtime-058925bb`, schema 192. One Models adapter preserves native retry,
phase identity and completed hosted content; the Gateway owns transport only.
Owner-bound grants replace the fixed TTL, and Worker retirement is independently
bounded. No additional queue, checkpoint authority or compatibility path remains.

[Delivery evidence](reports/model-runtime-repair-20261020.md) records source/artifact,
real long-work/handoff, hosted/native/browser/child/outage/image/full-Cube gates and
confirmed physical cleanup. Original accounts/configuration/credentials are unchanged.
The first child-recovery sample failed after the model issued a second distinct
launch; native Kafka evidence and the unchanged passing repeat are retained. This
slice does not promise effect deduplication across different model-generated tasks.

## Replacement Worker → Pi Harness recovery review

The [October 19 review](reports/worker-harness-recovery-review-20261019.md) at
`e131a2ea` completes this hop with 110 existing tests, seven isolated behavior
cases and six cost samples. Indexed latest-head/context reads remain independent
of old history in the fixture; native family continuation/Stop preserve ownership,
input identity and unsafe Tool non-replay. The review itself changed no runtime.
The approved [repair plan](reports/worker-harness-recovery-repair-plan-20261019.md)
and [ADR-0262](adr/0262-native-recovery-read-lifetimes.md) are deployed as
`native-recovery-8c00826a`, schema 191. [Delivery evidence](reports/worker-harness-recovery-repair-20261019.md)
records source/artifact, native/browser, actual child Worker recovery, Control Plane
outage, large-image cold recall and full Cube acceptance. Physical cleanup and
the original configuration/resource comparison pass.

- [x] WHR-01 / P2: separate bounded native-read pool and existing ordered
      closure/same-Run recovery for typed transient failures; use the existing
      PG queue timestamp for a five-second delay.
- [x] WHR-02 / P2: carry owner/read cancellation through startup, SQL and image
      hydration while preserving native Stop settlement and acknowledged commits.
- [x] WHR-O1 / P3: reattach the original child Submission/configuration without
      prompt lookup or another configuration commit. Batch 257 active child views
      in three metadata queries; preserve identity and the family effects barrier.
- [x] WHR-O2 / P3: evaluate the public operation boundary. Pi's hooks start after
      context construction, so retain per-decode validation/reuse. Image-read
      cancellation is fixed; no global cache or private Pi patch is introduced.
- [x] WHR-O3 / P3: index pending Submission status/ID for custom and actual named
      generic plans. The 10,000-completed/two-queued fixture examines at most two
      matching record rows, retaining all completed receipts.

The final bounded short-text family sample prepares 1/8/32/128 children in
0.154/0.393/1.298/5.934 seconds. Pre-granted authority and synchronous PG projection
exclude failure detection, writer closure, Kafka and real model/VM response;
these are not full-failover or fleet-capacity timings.

## Kafka seal → Projector → PG closure review

The [October 19 review](reports/seal-projection-review-20261019.md) at `1d84ea59`
records 175 existing tests, five isolated characterizations and four query-cost
cases. Checkpoint, closure and release remain atomic in the tested rollback,
lost-return and concurrent-claim schedules. No runtime or deployment changed.

The owner-approved [ADR-0261](adr/0261-session-seal-projection-boundaries.md)
is deployed as `seal-projection-0de1fe7f`. [Delivery evidence](reports/seal-projection-repair-20261019.md)
records passing source/artifact and native/browser/child/outage/full-Cube gates,
retained failures and confirmed physical cleanup with original configuration
preserved. That release's image cold recall remained unaccepted; the current
recovery release passes the unchanged gate.

- [x] SPJ-01 / P2: bound projection acquisition and complete checkout, including
      cold reads and COMMIT waits, through the existing PG adapter.
- [x] SPJ-02 / P3: retire the exact old writer's live view after confirmed closure,
      including lost-return replay, without clearing successor state.
- [x] SPJ-O1 / P3: retain exact latest-sequence/hash proof using existing pending
      replay ranges; one pending delta now reads one matching header in the
      50,000-history fixture instead of 50,002.
- [x] SPJ-O2 / P3: reuse the transaction-local locked Run. The measured recovery
      path uses 19 business statements plus one budget statement, with one Run
      read instead of two; CAS/history/release ordering remain.
- [x] Complete the unchanged large-image cold-Worker recall gate on
      `native-recovery-8c00826a`. After the owner's proxy-node switch, 6/6/25 MB
      images are correctly recalled by a different Worker without Tools. Payloads
      and deadlines are unchanged; preceding response-header failures remain
      recorded separately and their underlying network cause is not established.

Replacement Worker/Harness bootstrap is reviewed and repaired above.

## PG Outbox → Kafka Session seal review

The [October 19 review](reports/seal-publication-review-20261019.md) at `596f9b92`
records 46 passing existing tests, six isolated characterizations and one existing
real RF3/PG integration case. Runtime and deployment are unchanged; fixture/type
corrections and the limits of substituted callback evidence are explicit.

The owner approved [ADR-0260](adr/0260-session-seal-publication-lifetimes.md).
Repairs are deployed as `seal-publication-8d9e7bc2`.
[Verification and delivery](reports/seal-publication-repair-20261019.md) record
passing source/artifact/live gates, retained upstream TLS/timeout samples and
confirmed cleanup with original configuration fingerprints preserved.

- [x] SP-01 / P2: bound publication PG acquisition/SQL and retirement waits using
      existing database facilities. Preserve immutable Outbox retries and drain
      old-generation work before replacement; do not bypass pending work by
      starting overlapping same-Session producers.
- [x] SP-02 / P2: join all transactions borrowing the consumer during its own
      background restart, including external Session seal writers. Preserve
      group/dispatch ordering; normal whole-Projector close already drains them.
      Callback tests establish disposal ordering, not a native crash or stale
      broker commit.
- [x] SP-03 / P2: invalidate an unreachable cached owner and rediscover under a
      bounded retry policy. This reproduces the previously deferred surviving-
      forwarder case; it is relevant to multiple Control Planes, not evidence of
      an outage in the single-process baseline.

The no-binding local seal uses six measured client SQL statements. Three authority
reads bracket distinct actions; no removal or replacement with a cache is proposed.
The subsequent [closure projection review](reports/seal-projection-review-20261019.md)
is complete; successor bootstrap remains the next focused walkthrough hop.

## Control Plane → PG expiry review

The [October 18 review](reports/control-plane-expiry-review-20261018.md) at
`3494ff92` records 50 passing existing tests and six isolated characterizations,
including explicit probe corrections. The review itself changed no runtime.
The approved repair is now deployed as
`control-expiry-c9d8112d`, schema 190.

The owner-approved [ADR-0259](adr/0259-control-plane-expiry-progress.md) is complete.
[Delivery evidence](reports/control-plane-expiry-repair-20261018.md) records source,
artifact, live recovery and physical cleanup, including original configuration
fingerprints and the unchanged upstream TLS sample.

- [x] CPE-01 / P2: bound Control Plane maintenance SQL/lock waits and prevent
      management expiry or an unrelated healthy Session from stalling expiry
      progress. Keep lock order, fresh PG-time checks and conservative ownership.
- [x] CPE-02 / P2: converge authoritative failed Workers into existing retirement
      even while their management heartbeat stays healthy. Preserve healthy idle/
      busy reconnect and exact Boot/Session closure; one expired Session must
      not retire its healthy Worker siblings.
- [x] CPE-03 / P2: select expiry work still needing closure admission so pending
      seals no longer monopolize the former ten-Worker window. Keep ownership evidence
      until ordered closure. The eleven-Worker repro is an expansion case;
      the current deployment has two Workers.
- [x] CPE-O1 / P3: remove all-healthy-Session work from ordinary expiry and reuse
      transaction-local locked facts. One expiry now uses 13 statements for
      1/8/64 Sessions; separate management scans add two reads. Normal and forced
      closure release eligible owners atomically; no orphan-cleanup replacement
      or competing cache is needed.

- [x] Required source/fault/transport gates, scanned matched release, live recovery
      and complete owned-fixture cleanup with original configuration preserved.

## Worker → PostgreSQL Session lease review

The [October 18 review](reports/worker-session-lease-review-20261018.md) at
`85eb2f07` records 123 passing existing tests, four isolated characterizations
and constant three-business-statement batch renewal. The review changed no runtime or
deployment. The owner-approved [ADR-0258 repair](adr/0258-bounded-session-lease-renewal.md)
is deployed as `session-lease-079dbddc`; [delivery evidence](reports/session-lease-repair-20261018.md)
records passing checks, real recovery/outage acceptance and confirmed physical
cleanup with original configuration fingerprints preserved.

- [x] WLR-01 / P2: enforce the active owner's last confirmed monotonic deadline
      independently of pending PG reads; bound database/pool/close waits. Keep
      cold-restore reauthorization and reject late revival; local expiry is not
      PG release, physical cleanup or successor authorization.
- [x] WLR-02 / P2: signal local failure/revocation before waiting for the PG
      Worker quarantine write. Bound persistence without bypassing eventual
      retirement/ordered closure; retain uncertain-publication failure semantics.
- [x] WLR-03 / P2: prevent one lock-busy Session from blocking all batched
      renewals. Distinguish unconfirmed/busy from rejected owners and never
      extend authority from skipped rows. Keep post-lock PG-time checks and
      test healthy siblings, expiry, closure, pool/network stalls and late replies.

- [x] Complete full source/transport/fault gates, scanned matched release, relevant
      Luna/Cube/recovery and Control Plane outage acceptance, configuration preservation
      and physical fixture cleanup.

## Projector → browser review

The [October 18 review](reports/projector-browser-review-20261018.md) at `5e6a381f`
records passing source/isolated-PG/browser checks and bounded reproductions.
It does not repair or redeploy the serving runtime. The subsequently approved
[ADR-0257 repair](adr/0257-browser-observation-and-buffer-boundaries.md) is
deployed as `browser-delivery-205e6ac0`;
[verification/release](reports/projector-browser-repair-20261018.md) records passing
source/artifact/live gates and confirmed physical cleanup. Original account,
model/provider configuration and credential fingerprints match the baseline.

- [x] PBR-01 / P2: align disposable SSE/browser observation revisions with
      same-Run writer replacement. Carry the existing fencing generation through
      public observations; reset old-generation state in both filtering layers.
      Retain scope/freshness checks, child/terminal behavior and same-writer cache resets.
- [x] PBR-02 / P2: bound slow-reader queued bytes as well as event count. Use
      existing snapshot resync on overflow, release counters on every exit and
      verify a periodically draining connection alongside a healthy viewer.
      The review proves 32 MiB of retained Tool input, not a production OOM.
- [x] PBR-O1 / P3: compact adjacent commentary appends with the same explicit
      message identity while preserving replacements, phases and message boundaries.
- [x] PBR-03 / P3: remove the obsolete 25 ms public-text coalescing claim from
      maintained architecture/streaming guidance. Native commits, recovery spans
      and browser animation are separate boundaries.
- [x] B4: required source/fault/transport/browser gates, scanned matched release,
      real same-connection Worker recovery and relevant live acceptance; preserve
      original configuration and confirm physical fixture cleanup.

## Session publication and whole-Run completion review

The [October 18 review](reports/session-publication-completion-review-20261018.md)
at `6b7bc02b` records the baseline. The owner-approved
[ADR-0256 repair](adr/0256-session-publication-and-completion-boundaries.md) is
deployed as `session-completion-6e74fd5b`;
[delivery evidence](reports/session-publication-completion-repair-20261018.md)
records passing source/artifact/live gates and confirmed physical cleanup with
original accounts, configuration and credentials preserved.

- [x] SPC-01: on normal `work_finished` replay, recover the exact persisted
      terminal/coverage after uncertain PG COMMIT return. Preserve unique events,
      identity/closure checks and successor fencing; do not add a terminal Outbox.
- [x] SPC-02: preserve trusted no-send refusal through the native Session Host.
      Let Pi handle `StorageRejected` without aborting siblings; keep uncertain
      ACK, post-ACK failure and producer fencing fatal. Add integrated Host tests.
- [x] SPC-03: rewrite RUN_LIFECYCLE and STREAM_DURABILITY around direct Session
      producers/native children and normal versus forced retirement. Remove
      obsolete ingress, unsealed counters and per-child claim/seal descriptions.
- [x] SPC-O1: reuse transaction-scoped locked Run data in normal completion;
      the fixture now reads the Run once instead of three times. Preserve version/transition
      checks and intermediate cancellation updates; add no cross-request cache.
- [x] SPC-Q1: synchronize transport fixtures with the control changes they are
      measuring and distinguish duplicate notifications from duplicate effects.
      The maintained RF3 suite passes 9/9, including intentional duplicate closure
      delivery. The baseline review retains its earlier 7/9 sample and diagnostic repeats.
- [x] Complete the required source/fault/transport gates, scanned matched release,
      relevant live acceptance and configuration/physical-cleanup verification.

## Worker → Pi Tool settlement review

The [October 18 review](reports/worker-harness-settlement-review-20261018.md) checks
the original Worker's result handoff into native Pi and its Storage commit.
Atomic final settlement and unsafe recovery pass; the findings below are not
implemented by the review and do not require a new execution/storage authority.
The owner approved repairs and chose native 50 KiB/2,000-line defaults in
[ADR-0255](adr/0255-native-tool-result-boundaries.md). The
[delivery record](reports/worker-harness-settlement-repair-20261018.md) records
`tool-settlement-20ac9696`, passing source/artifact/live gates and confirmed cleanup.

- [x] WHS-01 / P2: use Pi's native 50 KiB/2,000-line limits for coordination
      result admission, superseding the 256 KiB policy. Accepted JSON and multiline replies
      must remain complete; retain explicit oversize errors, fixed Tool limits,
      native hooks and the independent display budget.
- [x] WHS-02 / P2: skip sequence reads for body-less committed notifications and
      make `recordSequence()` read only metadata after eviction. Retain observed
      progress and ownership guards; sequence lookup must not download images.
- [x] WHS-03 / P3: validate final-reply content parts before marking a valid
      settlement. Cover text/native-image/packed-image boundaries and malformed
      parts using PiCloud schemas and existing protocol-failure handling. The
      review reproduces injected bad frames, not a normal malformed producer.

## Kafka replies → Worker callback review

The [October 17 review](reports/kafka-worker-reply-review-20261017.md) confirms
three Worker return-path issues with isolated probes and actual RF3 reassignment.
Normal duplicate/late handling and native Pi result ownership remain sound.
The [ADR-0254 plan](adr/0254-worker-reply-admission-and-settlement.md) incorporates
the owner's subsequent thin-admission decision. The repair is deployed as
`worker-reply-b1f67dba` after host KVM recovery. [Delivery evidence](reports/worker-reply-repair-20261017.md)
records passing repository/transport/fault and artifact gates, real Luna/Cube/
browser/recovery acceptance, retained failed samples and confirmed fixture cleanup.

- [x] KWR-01: include reply-consumer health in existing Worker admission and
      remove provider HEAD startup/periodic admission prerequisites. Pending
      waits retain the existing Tool/outer Run/cancellation bounds; no separate
      Worker outage timer, channel lease or PG health store is added.
- [x] KWR-02: distinguish validated execution receipt from attachment restoration.
      A failed image read or Stop during decoding must not erase known completion
      or falsely classify the sandbox as unavailable. Retain Run interruption
      with an accurate attachment failure reason, native abort precedence and
      canonical commit ownership without a durable raw-result cache.
- [x] KWR-03: resume same-boot reply consumption from completed in-memory delivery
      progress instead of replaying the retained prefix. Retain bounds/unsettled
      handler checks and keep Session Projector recovery semantics separate.

## Cube completion → Kafka replies and UNKNOWN continuation

[ADR-0253](adr/0253-tool-reply-uncertainty-and-continuation.md) is deployed as
`tool-unknown-791a6ed0`. [Acceptance](reports/tool-reply-continuation-20261016.md)
covers bounded UNKNOWN continuation, idle completion-process recovery, startup
Stop settlement, native input/dual-process recovery, browser/image/Read and full
Cube behavior. Source, transport, 256 fault cases and eleven artifact scans pass.
The owned Cubelet crash fixture required positively confirmed operator detach
before normal Volume GC could finish; the subsequent repair is described below.

## Cubelet restart and retained Volume evidence

The earlier ADR-0253 crash fixture needed operator-confirmed detach because
holder identity had already been discarded. [ADR-0265](adr/0265-volume-reference-recovery-evidence.md)
and the [deployed repair](reports/resource-interaction-repair-20261020.md) now retain
missing holder identities and reconcile them through closed allocation,
recorded-node absence and the existing POSIX detach receipt. Native race tests
and owned live node-restart/Volume cleanup pass.

Historical Unknown records whose identity was already lost still require positive
operator evidence. A missing probe, zero holder count or replaced metadata is
never sufficient. There is no remaining owned test Volume awaiting this cleanup.

## Guest → Cubelet result review

The [October 16 review](reports/guest-cubelet-result-review-20261016.md) is complete
against `06559532`, with isolated guest/PTY/native-driver evidence and passing
existing suites. It changes no runtime or deployed protocol.
The subsequent discussion and approved repair are recorded in
[ADR-0252](adr/0252-tool-receipt-and-ephemeral-preview.md). Source implementation
adds incremental display/reset semantics and terminal-aware previews. The
[delivery record](reports/tool-receipt-preview-repair-20261016.md) tracks source
verification and matched deployment/live acceptance. All source/native/
fault gates and eleven artifact scans pass. The owner-authorized Windows rollback
and reboot restored KVM; actual VM creation and all four new templates pass.
`tool-preview-325f0ebd` is deployed with Ready application workloads. Continuous
previews, one Control Plane replacement and receipt-only loss preserving the
result/background server/sibling process pass. Complete targeted/native-input/
browser/full-Cube acceptance subsequently passes. The empty-Session recovery
probe measured 30 seconds, explaining the old 25-second test deadline; the corrected
fixture retains all assertions and records actual recovery. Earlier external
AnyTLS-path failures remain a separate backlog item below. The release operator checks KVM device
availability on every Cube compute node before draining.
The Windows-local web-entry gap found after reboot is repaired with a standard
systemd socket proxy in the local WSL deployment adapter; direct Windows/Linux
HTTP checks and removal/reinstallation pass.

- [x] R16R-01: distinguish receipt-only transport failure from unfinished or
      unsafe execution. A complete valid result plus confirmed local settlement
      must not be discarded or trigger operation-cgroup cleanup solely because
      the reverse receipt failed. Preserve the bounded receipt, UNKNOWN for
      missing evidence and Control Plane lifecycle ownership; record the revised
      termination contract in an ADR before implementation.
- [x] R16R-02: bound encoded preview data at the guest transport boundary and
      remove repeated arguments/truncation text from observations. Preserve final
      native results and lossy HTTP/SSE semantics; test large/escaped output and
      ordinary final-result delivery. Deliver revision-bound edits plus bounded
      resets across every coalescing boundary; cover missing bases, reconnect,
      owner changes and final completion overtaking observations.
- [x] R16R-03: interpret CR/ANSI progress updates before forming display edits;
      current stripping concatenates successive progress labels. Evaluate the
      pinned headless terminal behind the preview port, keeping ordinary pipe
      execution and final result collection independent. Verify bounded parser
      overload, Unicode, split controls and actual guest/browser rendering.

## Cubelet → guest execution review

The [October 15 review](reports/cubelet-guest-execution-review-20261015.md) is complete
against `c3837bdb`, with existing suites and reproducible isolated evidence.
The owner-approved repairs under [ADR-0251](adr/0251-guest-attachment-and-execution-bounds.md)
are deployed as `guest-execution-5536fc73`, guest protocol 6. The
[delivery record](reports/cubelet-guest-execution-repair-20261015.md) covers passing
CI and live acceptance, first-attempt streaming uncertainty, the extra startup
failure during injected dual crash, preserved configuration and confirmed cleanup.

- [x] R15G-01: bound the final cleanup-helper Kill after its parent budget expires.
      Preserve UNKNOWN/unsafe outcomes, operation scope and Control Plane lifecycle ownership.
- [x] R15G-02: align custom Read path interpretation with pinned Pi and native
      Edit/Write, including alias/Unicode and ambiguous-name contract cases.
- [x] O15G-01: separate ordinary Tool attachment parameters from full VM
      initialization; remove unused recipe/seed fields through an explicit matched protocol change.
- [x] O15G-02: recheck expiry before issuing native Start; do not call an
      already-issued or ambiguously acknowledged Start definitely unexecuted.

## Projector → Cube handoff review

The [October 15 handoff audit](reports/projector-cube-handoff-review-20261015.md)
reviews `93635d37` and the exact pinned Cube patches. It preserves confirmed
dispatch-before-effect and UNKNOWN semantics. Source/isolated probes pass; this
review does not change runtime behavior or count as new live fault acceptance.

The owner approved [ADR-0250](adr/0250-cube-handoff-outcomes-and-runtime-admission.md).
[Repair progress](reports/projector-cube-handoff-repair-20261015.md) distinguishes
source changes, checks and matched delivery. D15H-01 is a pinned-Pi upgrade check;
no batch-position protocol extension is included in this repair.
The repair is deployed as `handoff-6ab91bb7`; source/native gates, full Cube,
native-input/browser/child recovery, configuration preservation and cleanup pass.

- [x] R15H-01: keep takeover failure notification independent of quarantine
      success; preserve lifecycle reconciliation and never replay committed Tools.
- [x] R15H-02: classify endpoint rejection code and effect evidence separately.
      Preserve definite pre-execution refusals; unknown semantics stay UNKNOWN.
- [x] R15H-03: make removed-VM admission and position cleanup share the native
      lifecycle boundary. A delayed Submit must not recreate historical position
      state after confirmed absence. Cover the check/admission/deletion race.
- [x] O15H-01: use the existing exact binding key for ordinary Tool/cancel lookup,
      retaining owner/tenant/closure checks and explicit enumeration where needed.
- [x] D15H-01: preserve the current native parallel-read intent grouping as a Pi
      upgrade contract test. No runtime batch restriction or position field is
      added. Revisit the protocol only if a real producer path needs multiple
      Cube effects in one record; ordinary concurrent tools do not imply that.

## Projector message and decoding review

The [October 15 focused review](reports/projector-envelope-review-20261015.md)
audits baseline `c3aca045`. Its 89 existing contract tests pass; isolated probes
reproduce retained child prefixes after writer closure, duplicated Tool display
bodies and repeated intent lookups. That review did not change runtime protocols;
the approved implementation follows below.

The owner subsequently approved implementation under
[ADR-0249](adr/0249-compact-projector-publication.md). The
[repair record](reports/projector-repair-20261015.md) records verified source and
the matched `projector-compact-bf55d9bd` deployment, real acceptance and cleanup;
the review evidence above remains tied to its baseline.

- [x] R15P-01: replace the internal full-text prefix with the minimum sequence
      state and clear every child view on forced writer closure. Preserve missing
      prefix detection, handoff positions, conflict checks and the public live view.
- [x] O15P-02: reuse validated per-record dispatch preparation and bounded native
      write lookup; remove repeated expansion without changing batch order,
      identity checks, projection transactions or commit-before-effect.
- [x] O15P-03 / C15P-01: deliver a matched compact envelope: inherit shared writer
      identity, derive aliases, share the original Boot reply target, and remove
      the unused standalone cancellation publisher. Separate wire facts from
      expanded commands; preserve self-contained control-tool recovery metadata.
- [x] O15P-01: extend same-commit presentation references to duplicated Tool
      input/result display bodies, keeping native interpretation in Worker and
      final results after Pi processing. Do not recreate a second result store.
- [x] O15P-04: separate fixed Cube request fields from workflow context checks
      and remove unused fixed-Tool context hashes. ADR-0249, matched guest protocol 5
      and fencing/cancellation/output-budget acceptance are complete.

## Reliability and capacity

The [October 14 complete Control Plane outage check](reports/control-plane-outage-20261014.md)
passes same-Run/Worker/lease/VM continuation, Kafka buffering and idempotent new
intake after 65 seconds at zero replicas. This is same-version recovery evidence,
not a new deployment operator or a guarantee for every active transport.

- [x] Implement [ADR-0248](adr/0248-idle-worker-management-reconnect.md) A1–A4:
      idle connection expiry/re-registration, atomic Boot/claim admission,
      failure tests and matched deployment/live acceptance. It is deployed as
      `worker-reconnect-5b6ba003` / schema 189; repository checks, 60/90-second
      outages and actual SIGKILL pass. [Delivery evidence](reports/idle-worker-reconnect-20261014.md)
      records full native-input, Cube, browser and final-patch outage acceptance,
      the input receipt read repair, preserved configuration and physical cleanup.
- [ ] Verify the dispatch-commit/Cube-handoff window and interactive workflow,
      terminal and preview connections before claiming fully transparent Control Plane updates.
- [x] Repair and verify owner-address cache invalidation under SP-03 above. The
      surviving-forwarder case is now reproduced; the zero-replica check restarts
      all such caches and does not cover it.
- [x] Provide a maintained compatible Control Plane-only image-replacement
      procedure with readiness, graceful exit, measured recovery and recorded
      rollback. [Delivery](reports/control-plane-release-delivery-20261025.md)
      supersedes this old open item. Full matched releases still drain work;
      the lighter procedure does not cover schema/Worker/Pi/Cube changes or
      establish that every interactive connection remains uninterrupted.
- [ ] Evaluate renewal of the existing 24-hour Boot registration credential before
      claiming long-lived Workers can reconnect indefinitely across Control Plane updates.
      Expired/revoked credentials still fail closed; management reconnect does not renew them.
- [x] Align the security-update download path with the existing Debian mirror
      policy after a proxied Debian download returned 502. The final release keeps
      exact security package versions and passes all artifact scans.
- [ ] Have the full Cube production driver invoke the existing owned-tenant purger
      after physical cleanup; it currently leaves its temporary account metadata.
      This delivery explicitly purged its three exact fixture identities, with
      the original account/configuration counts and digests restored.

The [October 13 consolidated plan](adr/0247-session-work-and-tool-dispatch.md)
is deployed as `session-work-6ac697f9`, schema 188 / execution-topic v16 / boot
reply v3. The [implementation evidence](reports/session-work-implementation-20261013.md)
records source, transport, recovery and rolling-replacement gates.

- [x] R13S-01 / P0: prove the public Pi APIs can manage native child creation,
      input identity, wait/blocked, supervisor exchanges, cancellation and recovery
      without a cloud child Run; freeze identity and completion mappings first.
- [x] R13T-01 / P1: co-commit ordinary cloud Tool dispatch with native intent;
      move trusted Tool business logic to handlers and unify final Kafka replies.
      Preserve Cube execution, dynamic workflow calls, mixed-record offset safety,
      long waits, typed failures, cancellation and native final settlement.
- [x] R13S-02 / P2: keep only root cloud work in Run admission. Migrate child
      models, resources, input/Stop, display/history, attachments and cleanup to
      root Run plus native identity. Remove child claims and duplicated command
      bodies/state only after every existing subagent action has a working replacement.
- [x] R13K-02 / P3: separate native child outcomes and ordered root-work completion
      from Session writer closure. Remove per-child seals/unsealed-count dependencies
      without weakening input races, history/SSE coverage or old-owner recovery proof.
- [x] R13K-01 / P4: implement direct Session producers with fresh post-init PG
      admission, control ordering, bounded fencing recovery and same-load resource
      measurement. Six RF3/PG primitive probes and two current ingress tests are
      baseline evidence. The direct publisher is wired; RF3/PG takeover, delayed
      initialization and same-Run recovery tests pass. Repository, real-model recovery
      and rolling-replacement gates pass.
- [x] R13U-01 / P5: complete the matched destructive cutover, retained-configuration
      checks and Luna/Cube/browser acceptance. Then prove compatible Control Plane
      handoff during active root work with Worker/Pi/Cube and protocol contracts fixed,
      instead of waiting for an entire Agent family to finish.

- [ ] Attribute and reduce Control Plane handoff latency before setting a user-visible
      availability target. The final image/stream case observed a 13.833-second Pod
      replacement and a 35.368-second maximum text-update gap; model generation,
      SSE reconnect and projection recovery need separate timings. Also measure
      native Session producer threads/FDs at larger concurrency before capacity claims.

[ADR-0243](adr/0243-native-input-current-state.md) is deployed with schema 185 as
`native-input-current-e82d00b7`. [Source and live acceptance](reports/native-input-current-state-20261012.md)
cover current Inbox/Submission values, checked reconstruction, actual Worker SIGKILL,
Stop/return, images and full Luna/Cube use. Configuration is preserved and fixtures
are physically cleaned. [ADR-0244](adr/0244-kafka-backed-native-live-state.md)
is deployed as `native-live-1370d871` under schema 186. Streaming live retention,
actual dual-process recovery and live acceptance are tracked in its
[report](reports/native-live-state-20261012.md).

The [native-log research/review](reports/append-only-storage-review-20261011.md)
compares pinned Pi, Maka, Marten, Pekko and Temporal. It retains the current four
storage tables and Session-local sequence; no runtime change was deployed.

- [x] R11L-01: validate retained journal counts/checksums and latest required
      current state during reconstruction, under ADR-0243. Missing/changed bodies
      fail with transactional index rollback; quiescent reconstruction and real
      asset restore preserve current values.
- [ ] O11L-01: reuse already-scanned document metadata in the bounded cold-read
      cache. One measured 512 KiB document read uses three SELECTs; the isolated
      reuse prototype uses two with identical content. Preserve cache invalidation.
- [ ] D11L-01: discuss retention of superseded native Task checkpoints and
      current-only document history beyond ADR-0243 input state. Streaming pi.live
      Kafka-only retention is deployed under
      [ADR-0244](adr/0244-kafka-backed-native-live-state.md). It retains small commit
      headers and verifies current reads,
      handoff, multi-Conversation replay references and attachment safety. Task
      reclamation remains separate work.
- [x] R12T-01: [ADR-0245](adr/0245-native-commit-text-presentation.md) uses
      same-commit assistant display descriptions without a copied text publication.
      Deployed as `native-text-c9b8b2a3`, schema 187 / topic v15. Source/fault checks,
      live input/Stop and dual-process recovery, browser/image, all multi-Conversation
      scenarios and full Cube acceptance have passing evidence. Interrupted
      upstream-TLS attempts and focused reruns are distinguished in the
      [report](reports/native-text-presentation-20261012.md).

- [x] Localize the intermittent model TLS failure: the
      [October 12 investigation](reports/model-egress-tls-20261012.md) reproduces
      the same three-second EOF directly through v2rayN/sing-box, without PiCloud
      or model requests. The pinned AnyTLS acknowledgement deadline matches the
      timing; a separate node TCP-connect timeout is confirmed by proxy logs.
- [ ] Resolve the external AnyTLS-path instability using node-side evidence or an
      operator-selected alternate path. The acknowledgement-timeout mechanism
      remains an inference until correlated with the node/runtime. The unchanged
      full Cube suite passed at 05:23 UTC; that closes the acceptance gap without
      proving intermittent connectivity fixed. Preserve the failed samples and
      keep Pi as the single model retry owner.
      The [October 18 lease delivery](reports/session-lease-repair-20261018.md)
      retains another TLS EOF/HTTP 500 during cold image recall; an unchanged
      owned-fixture repeat and the remaining live suite pass. This does not close
      the external connectivity item or justify a second model retry mechanism.

The approved [publication-registration optimization](reports/publication-admission-20261011.md)
is deployed as `publication-admission-c39a78f8`: known stale/closed identities
are rejected before PG, while potentially successful registration retains PG
authorization and closure/replacement guards. Source, RF3/PG, real Luna input/Stop
and Control Plane SIGKILL acceptance pass; owned fixtures are physically cleaned
and original accounts/configuration are preserved.

The owner approved R10C-01–04 from the
[Worker-claim table review](reports/worker-claim-schema-review-20261010.md).
[ADR-0242](adr/0242-worker-claim-schema-cleanup.md) implements bounded index access,
Run history indexing, removal of unused physical-Session metadata and Worker
database naming. [Source verification and matched deployment](reports/worker-claim-repair-20261010.md)
are complete as `worker-claim-5c803cc5`, schema 184. Real Luna/native-input/browser
and Worker failover/crash recovery pass; owned fixtures are cleaned and original
configuration fingerprints are preserved. Existing Run/lease/closure authorities remain.

[ADR-0241](adr/0241-missing-working-directory-tool-errors.md) is deployed as
`working-directory-889279b2`. [Source, fault and live acceptance](reports/working-directory-20261010.md)
verify known directory errors, same-Run continuation, explicit restoration and
preserved VM identity. The matched images include required Go/x-net security
updates; owned resources are cleaned and original configuration is preserved.

- [ ] Reassess long model output if the large-Read fixture recurs after its
      exact-short-label prompt. October 12 evidence located the delay in active
      model text streaming after Read (HTTP 200, 3.4 MB over 234 seconds), not an
      idle transport. The bounded repeat passed; no provider timeout or Tool-byte
      assertion was weakened. [Evidence](reports/native-input-current-state-20261012.md).

The [input-admission release](reports/input-admission-20261010.md) is deployed as
`input-admission-db0548b8` on schema 183. Initial intake uses eight business SQL
statements, and same-key retry uses two. Source/fault and real HTTP/Luna/Cube/browser
checks pass; original configuration is preserved and owned fixtures are removed.

The preceding [projection and commentary release](reports/projection-release-20261009.md)
deployed `projection-b14c3777` on schema 183. ADR-0239's SQL optimization
and shared text animation pass source and real Luna/Cube/browser acceptance;
owned fixtures are cleaned and original accounts/configuration remain intact.

[ADR-0238](adr/0238-native-input-queue-and-run-record.md) is implemented and
verified in source: two core Session/Run records, native follow-up/steer/editing,
confirmed native intake and removal of holding Runs/reconciliation. R08T-01–05
are complete in that slice, including unused columns, Worker naming and
first-position-only native projection writes. See the
[implementation evidence](reports/native-input-run-consolidation-20261009.md).

The [schema 183 matched release](reports/native-input-release-20261009.md) is
deployed as `native-input-a71a4807`; native queue, real Luna/Cube/browser and
configuration-preservation checks pass. Owned fixtures are physically cleaned.

The [architecture evidence review](reports/architecture-evidence-review-20261007.md)
prioritizes one bounded handoff/operability slice over another broad runtime
rewrite. The owner approved this slice; current source implementation includes:

- [x] D07-01: make the existing matched upgrade and its targeted live acceptance
      reproducible from maintained sources; remove caller-umask dependence from
      source verification and make fixture configuration restoration explicit.
      Preserve artifact checks, scoped cleanup and the serving release on preflight failure.
- [x] D07-02: mark superseded Run/Stop/Storage clauses in ADR-0161/0209/0219 and
      reconcile them with ADR-0229/ARCHITECTURE, without changing runtime behavior.
- [x] D07-03: define [bounded pilot criteria](PRIVATE_PILOT.md), intervention
      accounting and stop conditions. Actual pilot results remain unmeasured.
- [x] D07-04: add the optional [cold asset procedure](ASSET_RECOVERY.md) and real
      PG/two-store restore drill under ADR-0237. New Workspaces and fresh grants
      replace old execution/resource authority; exact native history and images survive.

The [matched release procedure](MATCHED_RELEASE.md) is maintained in source.
The [matched rollout](reports/readiness-release-20261007.md) now exercises this
workflow on the existing cluster. Operator driver fixes cover queued-image
visibility and cleanup after Stop; the final live acceptance passes. No new
runtime authority or protocol was introduced.
[Implementation and verification](reports/private-readiness-repair-20261007.md).

The same review proposes a small private-use pilot with agreed outcome/intervention
criteria before expanding infrastructure. Existing fresh-machine, fleet-load and
whole-deployment recovery items below remain separate claims. The owner explicitly
deferred backups of current disposable data; no backup or pilot was started.
Off-machine retention remains necessary before relying on irreplaceable history.
R07R3-04 remains owner-deferred.

The [recovery and boundary review](reports/repository-review-20261007-r3.md)
is complete at `1e7e21eb`, covering all 22 workspaces. Its new characterizations
leave product behavior unchanged. The subsequently approved repairs follow
[ADR-0236](adr/0236-recovery-input-identity-and-tool-diagnostics.md) and the
[source verification record](reports/review-repair-20261007-r3.md):

- [x] R07R3-01: distinguish cancelled, unstarted queue inputs from later actual
      executions when recovering a failed Session. Preserve exact exit/seal and
      stale-owner guards; verify both proof orderings with Stop queue return.
- [x] R07R3-02: end the matching uncertain submission identity when stopped input
      returns to the composer, so resending admits new work. Preserve newer
      post-Stop intents, unchanged retries, late ACKs and attachments.
- [x] R07R3-03: align oversized-line Read content and continuation diagnostics
      with pinned Pi 1.0 while preserving bounded source reads and image support.
- [ ] R07R3-04: remove CubeMaster's full configuration dumps and verify that
      startup/validation/reload logs exclude synthetic credential canaries.
      Explicitly deferred by the owner on 2026-10-07 for private deployment.
- [x] O07R3-01: avoid cold document-revision SQL when the acknowledged overlay
      contains the complete requested base/suffix. Retain native historical,
      version, checkpoint and eviction semantics and measure materialization cost.
- [x] Remove the unused Pi 0.84 model-stream classifier and simplify overlapping
      README release narratives while preserving versioned design evidence.
- [x] Deploy matched Tool Worker protocol 4 artifacts and the updated returned-input
      API/browser after draining old writers. No old-protocol compatibility mode.
      [Matched rollout and cleanup](reports/review-release-20261007-r3.md) preserve
      29 accounts/tenants and 30 model profiles; all owned live acceptance passes.

The [October 7 post-release review](reports/repository-review-20261007-r2.md)
is complete at `59541389`. Its four confirmed findings are implemented and
source-verified in the [repair record](reports/review-repair-20261007-r2.md),
following the [approved plan](reports/review-repair-plan-20261007-r2.md).

- [x] R07R2-04: scope composer submission identity across ordinary send and Steer;
      an intervening successful submission must not cause a fresh identical draft
      to replay an older request. Preserve unchanged retry and late-ACK behavior.
- [x] R07R2-02: remove multi-partition progress-lock coupling without weakening
      monotonic dispatch commits, group fencing or commit-before-effect.
- [x] R07R2-01: reclaim abandoned upload staging after process loss, preserving
      concurrent transfers, atomic finalization and shared Volume admission.
- [x] R07R2-03: apply EXIF orientation before image resizing/encoding for both
      user-image preparation and Tool reads.
- [x] Deploy matching application/Gateway and guest-protocol-4 artifacts after
      draining old uploads. [Release evidence](reports/review-release-20261007-r2.md)
      records destructive development cleanup, preserved configuration, matched
      protocol 7 / Tool Worker 3 artifacts and live acceptance (ADR-0235).
- [x] Rerun the additional whole-production multi-Run/cold-VM gate. The
      [new review's live evidence](reports/repository-review-live-20261007-r3.json)
      passes 21 Luna requests, preview/background reuse and fresh-VM Volume
      restoration without product changes. The prior model-proxy HTTP 500 cause
      remains unconfirmed; its historical failed runs are not relabeled as passing.

The same review distinguishes measured same-partition handoff blocking from the
cross-partition lock defect. Native template restore passed in two owned cases;
the earlier host-restart `SetGuestDateTime` failure remains unreproduced and needs
correlated cold-recovery evidence before changing timeout/retry policy.

The [October 7 whole-repository review](reports/repository-review-20261007.md)
is complete at `7a5fc603`. The [approved repairs](reports/review-repair-20261007.md)
implement its findings; the [schema 182 rollout](reports/review-release-20261007.md)
and owned live acceptance are complete:

- [x] R07-01: retain ordinary-send request identity across a lost response;
      unchanged retries must admit one Run, including attachment/first-message cases.
- [x] Q07-01: reconcile guest content-identity reuse with release provenance;
      retain the original image source revision and verify matching build inputs/digest.
- [x] O07-02: page Session headers before counting visible Turn history; preserve
      cursor/visibility semantics and verify plans with substantial isolated history.
- [x] O07-01: implement ADR-0234 shared access and narrow credential exclusion,
      preserving initialization/deletion/process-loss guarantees.
- [x] N07-01: correct the Projector's obsolete original-Tool-result waiting comment.
- [x] Deploy the October 7 source repairs with migration 182 and a drained
      Gateway Recreate upgrade; run owned live acceptance after rollout.

Partition head-of-line blocking, the Cube patch maintenance boundary and internal
lifecycle/UI cohesion are documented discussion items. Measure or define their
contracts before treating structural changes as authorized repairs.

The [October 6 post-Durable review](reports/repository-review-20261006.md) is
implemented and source-verified. [Repair evidence](reports/review-repair-20261006.md)
records the native request/event fixes, filesystem exclusion, bounded navigation,
SQL/dependency reductions and restored delivery checks. The
[matched production release](reports/review-release-20261006.md) is deployed.
It also updates stale Debian pins and the affected OS/Go dependencies, and aligns
image evidence with the actual versioned build and guest identity. Eleven release
images pass the documented fixable HIGH/CRITICAL gate; raw unfixed findings remain
visible in the evidence.

- [x] R06-01: restore Compaction summarize/retry identity under the new PG grant.
- [x] R06-02: correlate overflow/retry events and query executing Tools beyond
      display coverage without exposing uncovered assistant text.
- [x] R06-03: adopt filesystem-held exclusion under ADR-0231, including process
      loss, PG disconnect, replaced-inode and actual credential/GC tests.
- [x] R06-04: select navigation bodies through the native index; stream complete
      Fork prefixes in bounded batches under ADR-0232.
- [x] R06-05: reconcile current cancellation/queue/partial guidance and date the
      superseded evaluation/queue behavior.
- [x] O06-01/02: batch native metadata/revisions and use fixed indexed selector
      keys; single-delta SQL drops from ten to eight in the measured fixture.
- [x] O06-03: remove the CLI dependency from guest truncation; keep a licensed
      pinned helper subset with 1,100 upstream-output cases and bundle closure tests.
- [x] Q06-01: migrate and pass the native Subagent RF3 fixture, validate Tool
      identity before publication, and include the isolated transport gate in CI.
- [x] Q06-02: pin patched source-map-js and pass the audit without exceptions.
- [x] Deploy the matched schema 181 / Control Plane / Worker / Volume Gateway /
      guest release after drain and backup. Luna Tool, native Fork/prune, five
      Subagent scenarios, browser uploads and cold-Worker image recovery pass.
      The two historical UNKNOWN records retain their original identities.

- [x] Deploy [ADR-0230](adr/0230-complete-tool-call-publication.md): incomplete
      Tool calls stay outside Kafka/PG at the public Models port. Streaming text,
      payload-free activity and native complete-intent execution are preserved.
      Abort/truncation/reopen contracts, 190 fault cases and real Luna write/Bash
      acceptance pass; its initial Worker image was `complete-tools-af011ea46133`,
      superseded by the matched release above.
- [x] Verify Pi Durable 1.0 commit, recovery and remote Tool contracts under
      [ADR-0228](adr/0228-pi-durable-evaluation.md). The
      [executable evaluation](reports/pi-durable-evaluation-20261005.md) proves
      transport seams and records cancellation/recovery/queue mismatches.
- [x] Deploy the owner-approved [Pi Durable adoption](adr/0229-native-durable-runtime.md):
      native Harness/Storage, numeric Conversations, authorized same-Run recovery,
      ordered abort/Tool cancellation and queue return. [Release evidence](reports/pi-durable-migration-20261006.md)
      includes 186 fault cases, real Luna/Cube/browser/image/Steer recovery and
      matched schema 180 / execution-topic v14 artifacts. Automatic background
      Compaction remains outside the current cloud admission lifetime.

The [October 5 follow-up review](reports/repository-review-20261005.md) is complete
at `5c2fcab4`. Its original characterization tests are archived at `13344042`.
The [approved improvements and release evidence](reports/review-improvements-20261005.md)
record the matched implementation under ADR-0227.

The [proposed improvement slices](reports/review-improvement-plan-20261005.md)
specify executable POSIX recovery, bounded owner transactions/renewal, and shared
Tool outcome classification. Read concurrency was widened from two to eight as
requested; streaming image transport remains a separate future change.

- [x] R05-01: make failed Attach recovery executable through the actual POSIX
      Volume plugin, retaining pending-cleanup and shared-holder protection.
- [x] R05-02: bound lifecycle resource-lock waits so one resource cannot prevent
      controller-owner renewal; retain PG-time fencing and retirement serialization.
- [x] R05-03: preserve confirmed `not_started` replies during Agent Stop instead
      of relabeling them as an unconfirmed UNKNOWN outcome.
- [x] R05-04: apply infrastructure-failure classification and sampling refusal
      consistently to Workflow and fixed Tool paths, preserving business Tool errors.
- [x] R05-05: correct old Volume delta/co-commit comments and the migration's
      misleading `additive` description; document matched metadata/binary rollback.
- [x] Batch cold native-writer sweeps, collect Volume locks and wait for the
      desired Cubelet image before release checks. Preserve reference checks and
      the existing read/ownership authorities.
- [ ] Measure mixed fleet load before replacing the widened Read gate with
      actual-image streaming/backpressure; source sizing and transfer buffering
      remain distinct concerns.

The [October 4 whole-repository review](reports/repository-review-20261004.md)
is complete at `8d8ee837`. R04-01–07 and Q04-01 are implemented and deployed
under ADR-0224/0225/0226. [Repair and release evidence](reports/review-repair-20261005.md)
covers paused release, staged adoption, PG authorization/time, Fast Compaction,
structured Tool failures, Volume reference recovery and the restored browser gate.

[ADR-0223](adr/0223-recoverable-vm-allocation.md) is deployed: creation identity
precedes the physical effect, lost replies recover the original allocation,
closure excludes delayed creation, and unconfirmed node outcomes remain held.
[Verification](reports/vm-allocation-20261004.md) includes 178 fault cases, real
creation/closure races, Luna with Control Plane SIGKILL, and dedicated-machine
takeover, pause/resume and Volume release. Historical untracked allocations and
physical-node recovery limits remain in the operational items below.

[ADR-0222](adr/0222-paused-inputs-after-stop.md) was deployed before ADR-0229: Stop paused
pending human inputs; new input runs independently and explicit Send/Continue
queue resumes old input. [Verification](reports/paused-inputs-20261004.md) includes
172 fault cases and real Luna/browser/Worker-replacement acceptance.

[ADR-0221](adr/0221-pi-tool-cancellation.md) is implemented and deployed: ordered
operation cancellation, original native Tool settlement, bounded UNKNOWN and
durable abnormal retirement. It supersedes ADR-0220's detach-only semantics.
[Verification](reports/pi-tool-cancellation-20261004.md) includes PG/RF3 Kafka,
166 fault cases and real Luna/shared-VM normal and unavailable-API cancellation.

The [follow-up review at `3dbf49fb`](reports/repository-review-20261003-r2.md)
repairs are implemented under [ADR-0218](adr/0218-review-boundary-repairs.md) and
[ADR-0219](adr/0219-ordered-cube-admission.md): composed input budgets, PG clocks,
fair cleanup, explicit PG tests, isolated Kafka fixtures, scoped Subagent reads,
Run-directory verification, terminal dimensions and ordered Cube closure.
[Verification and release evidence](reports/review-repair-20261004.md) tracks completion.

The [October 3 review](reports/repository-review-20261003.md) repairs are deployed
under [ADR-0216](adr/0216-review-data-path-bounds.md) and
[ADR-0217](adr/0217-declarative-cube-release.md).
[Verification and rollout status](reports/review-repair-20261003.md) records the
upload/cancellation/reminder fixes, paged asynchronous queue views, scoped Lane
reads, streamed image normalization and one rendered Cube release.
Cancellation scanning now excludes pending admissions and already-cancelling
local Runs; ordinary active Runs retain the one-second missed-notification fallback.

- [ ] Measure cross-Worker Run-queue notification fan-out and ordinary active-Worker
      negative cancellation reads at fleet scale before changing the recovery cadence.
- [ ] Measure mixed API/image/queue load across the now-independent API, Session
      execution and management roles at fleet scale.
- [x] Superseded by #26 / ADR-0309: remove the native Cube extensions and verify
      the stock-provider boundary with external Guest and Volume integration.

[ADR-0215](adr/0215-unlimited-product-quotas.md) is deployed: default resource and
product quotas were removed, uploads stream with verified identity, and matched
Cube/Worker contracts passed [unit, fault and live acceptance](reports/unlimited-quotas-20261003.md).

The [K3s cutover](reports/k3s-migration-20261003.md) is complete: old business
state was reset as requested; real Tool/image execution survived PG/Kafka/S3
Pod replacement and a Control Plane crash. Deferred Cube template-cache cleanup
and physical-node HA remain outside that acceptance.

The October 2 R02-01–04 repairs and accepted O02-01–05 slices are deployed under
[ADR-0213](adr/0213-control-recovery-and-propagation-budgets.md).
[Final source, budget, fault and production evidence](reports/control-recovery-repair-20261003.md)
records 1,650 assertions, 133 fault cases, real Luna/VM/browser tests and preserved
original history. Preview tunnel reuse and shared-resource invalidation remain
separate design questions, not an implicit part of the completed query merge.

- [x] Implement and validate [ADR-0212](adr/0212-ordered-control-read-models.md)
      in complete slices: binding publication/revocation, queued-input views,
      then Subagent directory and pending-work reconciliation. Preserve PG
      authority, owner takeover and shared-VM stopping boundaries.
      [Deployed acceptance](reports/ordered-control-views-20261002.md) records
      measured read counts, real-model/browser/failure checks and preserved assets.

- [ ] Measure ADR-0211 probe scheduling lag and false-unconfirmed rate on actual
      multi-node fleets before raising concurrency or claiming fleet-wide detection
      deadlines. [Current acceptance](reports/execution-probes-20261002.md) proves
      160-target scheduling and single-host real execution, not physical fleet scale.
- [ ] Separate provider first-token latency from phase-aware first-display latency
      in future timing comparisons. Native partial-commit coalescing, transport
      and browser animation contribute separate delays; they must not all be
      labelled as internal relay time.
      The [October 25 first-response investigation](reports/model-first-response-investigation-20261025.md)
      confirms four consecutive local header timeouts and CLIProxyAPI's initial
      data-frame gating. The [240/270-second header-wait policy](reports/model-header-budget-delivery-20261025.md)
      is deployed with unchanged binaries and real Luna acceptance. Add payload-free
      upstream phase timings and preserve specific native failure presentation as
      a separate repair slice. The underlying upstream delay is not established;
      successful ordinary acceptance does not prove the old slow requests recover.

- [ ] Audit historical untracked Cube Volume references independently. ADR-0226
      repairs managed cleanup-reply loss using durable node state; it cannot
      fabricate missing historical node/store identity. The
      [older observed drift](reports/run-identity-acceptance-20260919.md) is not
      blanket evidence that every legacy count is safe to clear. Preserve guards
      until the recorded physical state is independently verified.

- [ ] Discuss drain/completion durability before any further boundary merging.
      [Terminal wake and transaction-local SQL](reports/terminal-wake-acceptance-20260918.md)
      are implemented; shared-row/WAL tails remain. The [ready-admission acceptance](reports/ready-admission-20260919.md)
      still saw a 353ms terminal tail, concentrated between settlement and seal
      publication; its exact wait was not sampled. Do not remove the drained
      output proof or weaken seals merely to reduce commit count.

- [ ] Attribute remaining cold-start and Node callback/CPU tails after
      [two-way admission](reports/parallel-claims-20260918.md). Four-concurrent
      startup median improved 213→194ms in the bounded comparison, but cold
      requests can still exceed 400ms. Some query spans include client-side
      delay after PG is already idle; do not label all elapsed time as WAL I/O.

- [ ] Isolate the remaining host-storage tail below the confirmed PG `WalSync`
      wait. The [approved NVMe A/B/A trial](reports/nvme-power-trial-20260918.md)
      did not eliminate >100ms tails, and original host settings were restored.
      [Native-host comparison](reports/native-storage-tail-20260918.md) also
      reproduces the tail on the SSD hosting WSL, while a second SSD did not in
      these samples. Distinguish competing I/O, device/driver and power behavior;
      no specific fault is established. The [Lenovo standard-mode A/B/A trial](reports/legion-performance-trial-20260918.md)
      reduced typical real-GPT startup from 119ms to 63ms, returning to 117ms
      after restoration, but >100ms storage tails survived. Original mode/plan
      are restored; no laptop-specific deployment default is justified. Durability stays on.
- [ ] Keep the [unexplained historical SSE opening](reports/stream-reopen-investigation-20260909.md)
      distinct from intentional stale-snapshot replacement. The final 200 browser
      checks have no unexpected openings; that does not identify the old root cause.
- [ ] Validate executor/node loss beyond ADR-0210's implemented boot-scoped
      admission and cgroup stopping. The earlier
      [generation study](reports/cube-execution-generation-study.md) remains historical
      evidence, not a statement that scoped fencing is absent today. Durable
      cross-boot process/result recovery and ordinary shell effects remain UNKNOWN.
- [ ] Validate PostgreSQL/PgBouncer failover, Cube compute-node drain and shared
      Volume attachment on actual independent machines.
- [ ] Measure producer latency across Session counts, canonical projection
      throughput/WAL and live-tail memory with 2,000/10,000 SSE connections.
- [ ] Validate KEDA and Kafka partition sizing against the intended enterprise
      workload, not only a single-host synthetic producer benchmark.
- [ ] Measure the shared Session writer/Projector across growing active and historical
      Lane counts; unlimited product defaults do not establish sustainable capacity.

## Deployment operations

- [x] Wait for current Cube node registration/health before template creation
      after native replacement. In the October 15 matched release, Kubernetes
      readiness preceded Master discovery of the new Cubelet address; template
      creation failed while Master still polled the old Pod IP. A second apply
      of the same scanned artifacts passed after registration and complete
      zero-VM inventory. The repair retains fail-closed cutover and physical cleanup
      requirements.
      [Original evidence](reports/projector-repair-20261015.md). A read-only gate
      now checks the current Cubelet Pod identity and two fresh native ready/health
      observations before template creation. Regressions and the November 8
      matched publication passed; [delivery](reports/execution-tools-20261108.md).

- [x] Reconcile the build host's Docker daemon proxy with its current proxy
      endpoint. October 10 uncached pulls needed a temporary loopback relay;
      it was removed after building and is not a runtime component. Host service
      configuration was not changed by that release.
      The October 18 [settlement release](reports/worker-harness-settlement-repair-20261018.md)
      again found the daemon using an inactive loopback endpoint. A temporary
      systemd socket proxy restored build access and was removed before rollout
      and live acceptance. The owner-authorized October 19 permanent fix points
      Docker HTTP/HTTPS at the active 10808 endpoint, preserves NO_PROXY, restarts
      the daemon and verifies an actual image pull. The temporary relay is removed;
      [delivery evidence](reports/seal-projection-repair-20261019.md) retains the
      initial restart caller timeout and subsequent verified service recovery.

- [ ] Investigate Cube standard/performance-template snapshot restoration returning
      `reset guest time failed` despite READY status. Recreating the same-image
      template restores boot and image-queue acceptance. The October 21 performance
      template repeated this failure; same-image regeneration restores its real
      boot and all 97 browser controls, and a bounded retry confirms deletion of
      the old template. The upstream failure
      mechanism is not established. Preserve creation uncertainty and node-absence
      requirements; no forced quota release or identity fabrication for failed
      allocations lacking a recorded VM/node. [Original evidence](reports/review-repair-20261004.md).
      The two legacy records/Volumes were removed during the owner's explicit
      [October 7 development cleanup](reports/review-release-20261007.md), after
      quiescence and confirmed managed Volume deletion; this does not establish
      the snapshot-restore failure's underlying cause.


- [x] Resolve the historical Cube node template-cleanup timeouts through current
      node discovery. [Acceptance](reports/template-cleanup-20261007.md) covers
      replica/artifact routing, retained failures, shared references and actual
      cleanup of the accumulated 55 candidates without weakening pinning.

- [ ] Investigate the 4GB Cube template restore failure seen after a WSL reboot:
      CubeShim's `SetGuestDateTime` RPC timed out twice before guest tools started.
      Rebuilding that specification from the same image restored creation, but
      the underlying snapshot/vsock failure is not yet established. No automatic
      template replacement, Tool retry or weaker readiness was introduced.
- [ ] Run the one-host installer on a genuinely clean machine; current K3s
      cutover tests do not establish that broader claim.
- [ ] Reconcile Cube Volume node references after host/guest loss; template cleanup
      via stable node identity is completed separately under ADR-0233.
- [ ] Decide a local Cube MySQL binlog retention policy. Earlier disk cleanup
      did not change its 30-day default. [Evidence](reports/environment-reset-20260910.md).
- [ ] Add deployment-specific Kafka TLS/SASL/ACL examples and wire real on-call
      notification destinations into Alertmanager.
- [ ] Validate deployment-owned coordinated PG/Kafka/Cube backup and restoration.
      The unsupported whole-system archive CLI is removed, not replaced by a
      claimed disaster-recovery product. ADR-0237's bounded conversation/image
      restore is verified separately; it excludes old Kafka work, VMs and Workspace
      files and does not establish physical-node HA or a full-deployment restore.
- [ ] Repeat GitLab project credentials, private clone, multi-user non-exclusive
      claims and elastic/machine Issue execution against an external TLS instance.
- [ ] Design GitHub user authorization before restoring App onboarding; current
      support is limited to already-bound integrations and environment Git credentials.

## Deliberately deferred capabilities

- [ ] If a second sandbox backend is selected, evaluate its public execution,
      cancellation/output-retention and lifecycle contracts against
      [the October 8 source study](reports/sandbox-result-portability-20261008.md).
      Record an ADR and run the same failure/isolation acceptance before enabling
      it. The study does not authorize a backend migration or new execution authority.

The [October 7 Flash acceptance](reports/deepseek-flash-acceptance-20261007.md)
passes ordinary text, file/Bash tools, high-thinking follow-up and image input.
It leaves the hosted-search investigation below unchanged and adds no runtime
or model-configuration change.

- [ ] Decide whether large text/structured Tool results need general attachments.
      Current Subagent results use ADR-0196's explicit bounded admission; image
      attachments do not imply unbounded ordinary result storage.

- [ ] Define project text-resource discovery separately from executable extensions
      if that feature is requested. Automatic AGENTS.md loading (review PI-06) was
      not an existing promise; the repair preserves pure chat without Cube and the
      code-owned Runner boundary. Trusted native hook composition does not itself
      implement durable user approval.

- [ ] Recheck DeepSeek's early assistant phase before enabling final-only streaming.
      The current route revises a Tool preamble from final_answer to commentary
      at completion; GPT's phase-aware presentation must not be copied blindly.
- [ ] Benchmark Standard/Fast on enabled GPT models before changing the default.
- [ ] Replace PiCloud's hosted-item adapter when pinned Pi has a backend-conformant
      native contract. Recheck Flash's Responses search when upstream support
      changes: Flash is selectable with the owner's requested `web_search`
      declaration, but September 26 probes still return no search on that route.
      Anthropic Messages search works; changing protocols or adding a substitute
      search tool remains a separate slice.
- [x] Add generated-image results through ordinary Tool dispatch and retained
      image storage. [Delivery](reports/image-tool-delivery-20261025.md) and
      [provider continuation](reports/provider-continuation-20261030.md) record
      the implemented contracts; very large cold requests remain separate.

These are not authorizations for a new architecture or feature. Changes to
ownership, persistence, execution or recovery semantics require owner discussion.
