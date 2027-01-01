# Agent sessions and mail

## Subagents

[ADR-0010](adr/0010-platform-commands.md) describes how platform commands are admitted, executed and recovered.

Each managed agent has its own Session UUID, root Conversation, Turn, workspace choice and execution lease. The Worker installs `createSubagentExtension(storage, agentControl(pool, lease))` for the current claim. Use `openAgentHarness` for managed storage. On first opening a child, it initializes the root before running Pi so Pi discovers inherited history and its compaction boundary.

`subagent` takes a task, an optional name unique under its parent, and a context mode. A name is a single case-sensitive path component up to 128 characters. Slash, control characters, dot segments, `main`, `parent`, UUIDs and explicit `agent-<UUID>` names are reserved.

- `branch` shares immutable ancestor Entries through the model request's cutoff. It inherits the agent configuration at that Entry. New IDs start above the cutoff. The child's first submission and all new work belong to its own Session.
- `fresh` starts with an empty transcript and the parent's agent configuration at delegation. Both modes inherit the delegating Turn's workspace and start with a new provider identity.

On success the child Session, its initial assignment and queued Turn have committed. The parent can continue before the child gets a slot. An unnamed agent gets `agent-<UUID>`. Put initial requirements in `task`. Creation returns the absolute address and Session UUID. A send to a name being created in the same model response fails before delivery to avoid ambiguity with an existing member. Unrelated tools can run concurrently. Use `listAgents(pool, sessionId)` to read the family members. The caller must authorize access to the supplied Session.

The claim returns `agentPath`. The Pi system section `agent-address` identifies the current agent, parent and root. [Directory reads](adr/0017-agent-directory.md) require a live claim and make no control changes.

- `list_agents({})` returns at most 32 direct children and their scheduling states. `limit` accepts integers from 1 through 32.
- `list_agents({parent: "main"})` lists the root's children. Use the address rules below to browse another branch. A missing or unrelated parent is unavailable.
- When a page ends with `next "reviewer"`, pass `after: "reviewer"` with the same parent. The cursor is a sibling name, independent of renames in the browser. A concurrent insert earlier in name order appears on refresh. Retired siblings do not consume page slots.
- Send directly to a known address. Directory discovery is optional. The trusted `listAgents` inventory helper still returns the whole family.

| `send_message.target` from `/frontend` | Destination |
|---|---|
| `main`, `parent` | Family root or immediate parent |
| `reviewer` | Direct child `/frontend/reviewer` |
| `/backend/reviewer` | A member of a different branch of this family |
| Session UUID | That exact member of the same family |

There is no global name search or relative traversal with `..`. Only explicit messages pass between agents. A child's final answer stays in its own history.

```json
{"target":"parent","mode":"steer","message":"The tests passed."}
```

A successful `send_message` confirms delivery to the recipient mailbox. The recipient adopts the message at its usual boundary. Stop keeps incoming mail pending until the user resumes the agent. Name conflicts and unavailable recipients produce a failed Tool Result and no additional return letter. Within one model response, `send_message` calls take turns in the order issued, across recipients and address forms. Other senders can interleave. An earlier follow-up can still be adopted after a later steer.

The Worker uses Pi's current tool slots and `waitForTask()` for two independent groups, messages and schedules. An error settles its position. A subsequent call can still run. Subagent creation, directory reads and sandbox tools retain their parallel behavior. To use a newly created member, wait for its receipt before composing the next request.

For `subagent`, `send_message` and schedule mutations, Pi saves the command under `pma.operation` on a running Task and waits for a keyed `pma.platform-result` signal. The Projector inspects accepted writes before coalescing Task versions. It inserts the command into `pma_platform.tool_operations` in the same transaction as the native updates and partition cursor. Direct PostgreSQL storage stages the same commands on commit. Listing agents and schedules remains read-only.

The scheduler runs a bounded command loop, alerted by PG with a one-second fallback. It locks a pending row, checks current access, applies the change and saves the result in one synchronous transaction. Commands already accepted survive Stop and owner handoff. Only the active Harness can commit a native result. Startup and missed signals are repaired from PG. A standalone Harness using these tools also needs the command loop and reply delivery.

A `branch` carries the model's original cutoff. Once the command is visible its history prefix is already projected. A fresh child uses the captured configuration. Both use the original workspace subject to current permissions. A name collision or unavailable recipient returns a failed result. No branch polling or extra observer service is required.

### Independent history forks

A trusted caller can use `forkSession(pool, sourceSessionId, throughEntryId, newSessionId, configuration)` after authorizing both the source and the target workspace. Choose a visible assistant answer in an idle managed Session. The caller supplies a fresh UUID and the new family's own model and optional workspace. Retry with the same UUID and origin to recover an existing fork. The fork has no parent address, work, agent mailbox, leases or provider identity from its source. Send its first input through the platform mailbox.

`agent_links` owns family membership. One `history_links` row per reader and physical source holds the visible root Entry ID ranges in a PostgreSQL multirange. The reader owns the only open-ended range. A fork copies the ranges through its chosen answer, preserving original Entry IDs and older pages hidden by compaction. The original submission, tool attribution and commit sequence belong to the source. The inherited view uses local sequence 1. A deep chain with a new answer at every level requires one reference per contributing source in each new fork.

### Editing managed history

These are trusted library calls. Authorize the target and the managed subtree before invoking them. Read `historyVersion` in the same repeatable-read snapshot as the displayed history and give the client that version. Use a new UUID per action and retry the same action with the original ID and version.

```ts
import { changeHistory, historyChangeStatus } from "./src/index.ts";

const result = await changeHistory(pool, sessionId, {
    requestId, version, kind: "prune", through: answer.id,
});
const status = await historyChangeStatus(pool, sessionId, requestId);
```

| Kind | Visible history after completion | Session address |
|---|---|---|
| `prune` | Through the selected visible assistant answer, inclusive | Kept |
| `clear` | Empty | Kept with the current settings |
| `delete` | Empty | Retired |

Pruning retires managed children created in the discarded suffix and all their descendants. Clearing or deleting retires the entire managed subtree. Manual forks remain independent. Names of retired children remain reserved under their parent for the family's lifetime so in-flight mail cannot change recipients. New deliveries to retired recipients fail. Previously sent mail, actual usage and workspace changes stand.

Every affected member must be idle, including sleeping work. Resolve pending user mail before editing. A retained Session keeps its pause setting and queued non-user mail. Retirement drops its inbox. A change invalidates the old interrupted-run continuation and any cached Harness. Native ID and sequence counters never rewind. Entry lookup, both page directions, compaction selection and new forks all respect the remaining ranges.

A version mismatch at admission is rejected. A synchronous PG transaction records the request and freezes membership. Direct and unbound Sessions advance their epochs locally. The existing publisher sends reserved Kafka fences. User input, reconfiguration, Continue and another edit must wait. Agent and schedule mail to a surviving Session can queue. The last projected fence settles the group via a deferred PG trigger. A `pending` receipt confirms admission. Refresh the history after `completed`. If the native prefix advanced before a fence, `stale` preserves the history and requires a fresh selection. No Turn is created for the edit itself.

### PostgreSQL history collection

Run `node src/main.ts history-gc` to inspect candidates. [Schedule](maintenance.md) `node src/main.ts history-gc --apply` against the migrated primary to collect them. Each transaction targets one idle source and up to 512 data rows. The [sweep budget](maintenance.md) allows more small transactions within time and volume bounds. A completed edit makes its sources candidates for the next pass. Each batch checks references and drains work in one repeatable-read snapshot. Later releases schedule another check.

[Edit receipts](adr/0018-history-collection-and-receipts.md) stay available for retries for at least seven days after completion, even if the discarded Entries are already gone. GC removes a request and its member rows together once the receipt expires and every source has been processed. The separate Kafka job retains its own recovery window.

Only Entries outside every retained range can be collected. Retired runtime state can be released independently of pinned Entries. A retired Session keeps its last fencing row to reject late writes and reuse of the address. On surviving Sessions, removed user inputs retain their request keys without content. Reusing a removed key fails with `PMA06`. An unavailable address or conflicting edit fails admission with `PMA05`. Collection conservatively retains active Session documents, allocated-ID guards and task records without a provably removed result. History editing provides conversation visibility and eventual reclamation, with no guarantee of immediate physical erasure.

On surviving Sessions, the collector also checks [automatic compaction pairs](adr/0027-compaction-collection.md). A successful threshold Task and its matching completed write receipt can be collected together after the summary Entry is gone and no other Entry or stopped Turn needs the pair. A Fork that retains the summary also protects the pair. Manual results remain available to the usage view. Each pair counts as two rows. When calling `collectHistory` directly, allow at least two rows to make progress on pairs.

## Scheduled mail

Open **定时任务** in an existing Session. Choose a one-time reminder, daily, Monday through Friday or a custom cron rule. The browser uses local time for the one-time picker. The API returns UTC instants. In a live stream `schedules.changed` signals the open schedule list to refresh. A reconnect reloads it too.

New Personal roots can manage plans with the `schedule` tool. Coding roots, existing managed sessions on upgrade, children and independent forks start with the tool disabled. The owner may toggle this capability under **定时任务**. Workers install the current tool set on claim and check authority again when listing or applying a change. Disabling the tool leaves existing plans intact. Owners can still manage plans through the Session endpoint. The tool and the endpoint use the same actions. The target is always the current agent. A child manages its own plans. Neither delegation nor a manual fork copies them. A history cut preserves the surviving Session's plans. Session retirement removes its plans.

```json
{"action":"create","name":"review","cron":"0 9 * * 1-5","timezone":"Asia/Shanghai","message":"Review yesterday's changes.","mode":"followUp"}
```

- Use exactly one of `after` (positive integer minutes, hours or days such as `30m`), `at` (ISO with offset or Z), or `cron` (five numeric fields with an IANA timezone). The minimum recurring interval is five minutes. Omitted mode defaults to `followUp`. Both `steer` and `followUp` work.
- Use `list` to inspect plans. For `update`, `pause`, `resume` and `delete`, supply either the UUID in `id` or the exact `name`. An update can change instructions, mode, timing and name via `renameTo`. The quota is 32 named plans per Session, including paused plans and delivered one-time reminders. Delete obsolete plans to free capacity.
- All `schedule` calls in a single response run in order, including `list`. After a creation attempt, that response cannot update, pause, resume or delete a plan by the same name, even if creation failed. Inspect the result and use the intended ID in a later response.
- Agent mutations use the same projected command path. The absolute due time of a relative reminder is saved in the Pi Task memo. User and agent changes serialize with delivery under the Session lock.
- The existing Turn timer host checks the indexed due times once per second by default. Each pass advances at most 128 plans. When a full candidate page contains locked or changed plans, it can examine up to eight pages in deadline and ID order. The next pass starts at the oldest due plan. Compute calendar times outside locks, then recheck the rule and original time under lock. A synchronous transaction posts the scheduled mail and advances the rule. Only the latest missed recurring occurrence is eligible after downtime. A pending or reserved letter, or an unfinished Pi Submission for the previous occurrence, skips this cycle. A one-time reminder is marked delivered once it reaches the mailbox. Actual model execution can start later.
- Pausing a plan stops future mail. Resuming a recurring plan starts with its next future occurrence. An overdue one-time reminder becomes eligible on resume. Editing or deleting a plan leaves delivered mail intact. Session Stop keeps incoming mail pending until the user resumes. The adopted Entry includes the plan name, timezone and scheduled instant. Unavailable workspaces and disabled membership prevent admission.

Run the matched release with all timer hosts, API, Workers and database on the same revision. To roll back, stop the timer hosts and drain active work first. Preserve the schedules and mailbox together. Old releases cannot interpret scheduled mail snapshots. Use a matching database and log position for a full rollback.

## Platform mailbox

Use `PlatformMailbox.accept()` at the platform ingress. PostgreSQL acknowledges the message before any Worker needs to open the Session. Address platform mail and settings by Session. An explicit Conversation must be the root. Native SDK Conversations are still available internally. Calls to subagent and send_message from non-root Conversations fail before reporting submission. A scheduled producer uses `source: "schedule"`, the plan ID as `senderId`, and the scheduled occurrence as `requestKey`.

```ts
import { PlatformMailbox, PlatformTurns, SessionWakeNotifier } from "./src/index.ts";

// Create once in the API process and share across requests.
const wake = new SessionWakeNotifier(pool.options);
const mail = new PlatformMailbox(pool, wake);
const target = { sessionId };
await new PlatformTurns(pool, wake).configure(target, {
    model: { provider, modelId },
    workspace: { workspaceId, cwd },
});
const accepted = await mail.accept(target, {
    source: "user", senderId: userId, requestKey, mode: "followUp", content: "Check the new result",
});
```

Platform ingress accepts user and schedule mail. Agent mail is committed by the agent control function. The mailbox stores the original `steer` or `followUp` mode.

External admission uses one PostgreSQL function call with synchronous commit. A Session with pending mail can have one queued or running Turn, with its workspace and working directory frozen when the Turn is created. The delivery receipt identifies the mail. After claiming a Turn and opening the Harness, the Worker recovers outstanding reservations for the root. If the Harness has no active Tasks and no reservations, the Worker reserves the oldest pending mail in the Session. Pending user mail remains editable until reserved.

The Session lock serializes user edits, receipt retirement and admission. A request key binds the original serialized input for a Session, source and sender. A different payload returns PostgreSQL error `PMA04`. Retries preserve later edits to mode and order and never reopen withdrawn mail. The original payload remains available for retries, status and returns to the composer until history removal. Do not time-expire those records independently of the Session.

The root Conversation takes a batch at each input boundary.

- At `afterTools`, a local hint lets the Worker skip empty checks. One reservation selects pending steers in order. Pi adopts them together from its native Inbox.
- At `onYield`, one reservation selects pending steers and the earliest follow-up in mailbox order. Once Pi commits the answer and clears the run, the Worker starts the next run with this batch. Later mail waits for its next boundary or Turn.

A steer already queued in the native Inbox with `onAbort: "keep"` retains its Submission ID through Stop and recovery. Pi may adopt it at a boundary before an earlier follow-up still in the platform mailbox. For example, after F1 starts the resumed run, a retained steer S3 can become visible before F2. Preserve the original receipts and do not resubmit them with new IDs.

A [bounded batch](adr/0028-bounded-mail.md) takes up to 128 inputs and 3 MiB of encoded content, keeping a single larger item intact. Remaining pending inputs are still editable. When headers or recovered reservations exceed the budget, the Worker adopts a prefix and retains the other reservations for a later boundary.

Each input keeps a separate request ID, Submission and Entry. The Worker tracks reservations through `harness.observeCommits`. A replacement reuses the projected receipts and outstanding reservations. If a failed run left inputs queued, one Pi transaction places those inputs and starts their generation.

All platform inputs use Pi's custom Entry `pma.mail`. Its `data` holds `messageId` (the mailbox row UUID), `source` (`user`, `agent`, `schedule` or `system`) and `senderId`. For a user input, match the delivery response's `messageId` to the projected Entry's `data.messageId` in that Session to replace the pending item. The Entry ID gives its position in history. A retry of the same request keeps the same message ID. Identical text sent under different request keys has distinct IDs.

The model receives the user's original content. Agent mail also records the sender's absolute address as `senderName`, with `main` for the root. Assignments and explicit messages put the name and Session UUID in a separate leading text block for the model. The transcript can use the structured fields for attribution and the remaining blocks for the body. Treat these fields as historical labels only. A fork retains them even after collection of the original mailbox. Earlier Entries are unchanged. Native Pi submissions outside the platform mailbox keep their native behavior.

Use `PlatformTurns.configure` with the Session address to set the desired model, thinking level and instructions. Each managed agent sets its workspace through its own Session's root. Each new run applies its Conversation's settings to `pi.agent` in the input commit. A steer during a run and a resumed generation retain the settings already in use. See [the delivery decision](adr/0003-owner-steer-hints.md).

Native `Submission.entry` determines whether a message has been placed in history. `status()` returns the platform message ID and the native receipt and Entry ID if available. `pendingUser()` omits messages once Pi has placed them. A combined history loader can pass its PostgreSQL snapshot client to `pendingUser()` so both parts of the page use the same snapshot.
