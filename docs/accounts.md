# Web client and API

## Accounts and private workspaces

The optional `accounts` HTTP role uses [Better Auth](https://better-auth.com/docs/plugins/username) with PostgreSQL. Keep the authentication secret on this role and the provisioning console. No separate identity service is required. Set the following environment variables.

| Setting | Use |
|---|---|
| `PMA_DATABASE_URL` | The same migrated primary used by the Workers |
| `PMA_PUBLIC_ORIGIN` | Exact browser origin with HTTPS, no path or trailing slash. HTTP is accepted on loopback for development |
| `PMA_AUTH_SECRET_FILE` | Private file with a high-entropy random secret of at least 32 characters, shared across account replicas |
| `PMA_MODEL_ID` | Default OpenAI model for new Sessions. Required on accounts and Worker roles |
| `PMA_MODEL_IDS` | Optional comma-separated additional model IDs offered by accounts. Choose models available from the Worker's proxy |
| `PMA_API_HOST`, `PMA_API_PORT` | HTTP listener, default `127.0.0.1:8320`. Terminate TLS at the trusted ingress |
| `PMA_FILES_URL`, `PMA_FILES_SECRET_FILE` | Optional private workspace file endpoint and dedicated secret. See [setup](sandboxes.md#workspace-files-in-the-browser) |
| `PMA_ALLOW_REGISTRATION` | Only the exact value `true` opens self-registration. Defaults to closed |

Run `npm ci` and `npm run build` to build the browser client, then run `node src/main.ts accounts`. The container image includes the built client. Open `PMA_PUBLIC_ORIGIN` at the root path. The accounts role serves the React application and the JSON API. Every POST requires a matching Origin. Send `application/json` except for workspace file uploads. Use the same origin for the client and API. The authentication rate limiter uses the direct peer address. Configure per-client protection at the ingress if a reverse proxy shares one peer address.

Operators can run `node src/main.ts create-user` with a single JSON object on standard input containing `username` and `password`, even when public registration is closed. Pipe it from a protected secret source. The command returns a user ID and username. Provisioning a user grants no system privileges. To create an organization, run `node src/main.ts create-organization` with `ownerId` and `name` on standard input. The named existing user becomes the first administrator.

Usernames have 3–30 ASCII letters, digits or underscores and are case-insensitive. Passwords have 12–128 characters. The private authentication adapter supplies a synthetic address under accounts.invalid. Email login, recovery, external account linking and raw framework routes are unavailable. Each new user receives a personal tenant, an admin membership and a private `Default` workspace in the credential transaction. An organization membership gets its own `Default`. Creation registers metadata only.

| Endpoint | Behavior |
|---|---|
| POST `/v1/auth/register` | Accepts username and password when open. Sign in separately |
| POST `/v1/auth/login` | Accepts username and password, returns an HttpOnly cookie |
| POST `/v1/auth/logout` | Send an empty JSON object to revoke this login |
| GET `/v1/me` | Returns the authenticated user, enabled memberships, model choices with the default first and the `workspaceFiles` and `mcpEnabled` capabilities |

The remaining paths are relative to `/v1/tenants/{tenantId}`. Only the signed-in user's assigned resources in the selected space are visible, including to organization admins.

| Endpoint | Behavior |
|---|---|
| POST `/members/{userId}/add`, `/disable`, `/enable` | Enterprise admin only. Add an existing user or change their membership. Send an empty JSON object |
| GET or POST `/workspaces` | List private workspaces or create one with a name |
| GET or POST `/workspaces/{id}/mcp` | List this member's connections and grant status for this workspace. POST accepts `{action:"add", name, endpoint, token?}` or `{action, id}` with `grant`, `revoke`, `refresh` or `delete`. Tokens are never returned. |
| GET or POST `/workspaces/{id}/skills` | List both Skill scopes or apply a Skill command through the authenticated file service |
| GET `/workspaces/{id}/files?path=…&after=…` | List up to 200 entries in name order. Each item has `name`, `kind` and byte `size` for regular files. Pass the returned `after` for another page until null |
| POST `/workspaces/{id}/files?path=…` | Create one file in an existing directory. Send raw `application/octet-stream` bytes with Content-Length up to 256 MiB. Returns 201 with `path`, `size` and `sha256`. An existing name returns 409 |
| GET `/workspaces/{id}/download?path=…` | Stream a regular file as an attachment |
| POST `/workspaces/{id}/delete` | Retire an owned non-default workspace. Send an empty JSON object. Physical cleanup follows asynchronously |
| GET `/workspaces/{id}/sandbox` | Read the owner's current allocation ID, phase, active use, last idle deadline, capacity and estimated usage. This read never starts or renews compute. |
| POST `/workspaces/{id}/stop-sandbox` | Send `{allocationId}` from the displayed status. Retire the exact idle sandbox asynchronously, including on Default. A replacement, active use or pending creation returns 409. A missing or already retiring target is a successful retry. Workspace files and the Session survive. |
| GET `/sessions` | List assigned Sessions with their active work, title, parent, rootSessionId and agent name. Ordered by newest retained user mail, then Session ID |
| POST `/sessions/{id}/display` | Set `{title}` (up to 96 characters, empty restores the default) or `{sidebar}` (normal, pinned or archived, root Sessions only) |
| POST `/search` | Search visible messages with `{query, cursor?}`. The case-insensitive literal is limited to 128 characters. Return up to 30 excerpts with Session and Entry positions. Pass `next` back as `cursor` to continue |
| GET `/sessions/{id}/export` | Download the confirmed, visible transcript as Markdown in chronological order. Tool images are represented by placeholders |
| GET `/sessions/{id}/usage` | Estimated context, selected model window when known, visible assistant token totals and manual compaction status |
| GET `/sessions/{id}/progress` | Read the current revision and whether a manual compaction is active without scanning history |
| POST `/sessions/{id}/compact` | Request native compaction with a fresh UUID `requestKey` and the displayed `revision`. Retry an uncertain submission with the original key |
| POST `/sessions/{id}/delete` | Retire a Session and its managed descendants with `requestKey` and `revision`. Same constraints as a history edit. Independent forks and workspace files survive |
| POST `/directory` | Read roots, selected ancestry, specific IDs or expanded sibling pages in a private snapshot |
| GET `/sessions/{id}/subtree` | Return live Session IDs in the deletion scope and whether any Turn is active. Deletion rechecks eligibility under lock |
| GET `/workspaces/{id}/usage` | Count all assigned Sessions using the workspace, including collapsed branches |
| GET `/sessions/{id}/family` | Same fields, restricted to the visible family of the selected Session. An unavailable or unauthorized member returns 404 |
| POST `/sessions` | First delivery. Supply fresh UUIDs for sessionId and requestKey, mode (`steer` or `followUp`), content and optional workspaceId, cwd and agent settings |
| POST `/sessions/{id}/messages` | Subsequent delivery with requestKey, mode and content. Include the displayed workspaceId and cwd to reject a stale choice on a fresh request with 409 |
| GET `/sessions/{id}/messages` | Confirmed transcript and pending user mail. Pass `before` from the previous response for an older page |
| GET `/sessions/{id}/images/{position}` | Fetch the raster image from a visible, confirmed read result with `image: true`. Position is the tool result Entry ID. Requires the same login and workspace-independent Session access as the transcript. Unavailable or excluded positions return 404. |
| GET `/sessions/{id}/events` | Authenticated server-sent events for session state and read receipts. Repeat `pending` for unresolved message UUIDs |
| POST `/sessions/{id}/mail` | Modify the signed-in user's pending mail or recover withdrawn inputs as described below |
| POST `/sessions/{id}/fork` | Choose a confirmed answer by `position` in an idle Session. Supply a fresh `sessionId` for the new independent Session |
| POST `/sessions/{id}/prune` | Keep through the selected answer. Send `position`, the displayed snapshot's `revision` and a fresh UUID `requestKey` |
| GET or POST `/sessions/{id}/agent` | Read or update this Session's model, thinking level and custom instructions |
| POST `/sessions/{id}/workspace` | Select workspaceId and cwd while idle. Omitting them selects Default and /workspace |
| GET or POST `/sessions/{id}/schedules` | List the assigned Session's schedules or submit a schedule command |
| POST `/sessions/{id}/stop` or `/sessions/{id}/continue` | Supply the original turnId |

Set `personal: true` on first delivery to create a new private cloud workspace instead of selecting an existing one. Omit workspaceId and cwd in that case. Use the same preset when retrying. The web composer accepts text for the first Personal message and enables project uploads once the workspace exists. Entries in the session directory and state events include `personal` and `scheduleEnabled`. POST `/sessions/{id}/schedule-access` with a boolean `enabled` to allow or disable Agent schedule management. See [Personal devices](devices.md) for grants and decisions.

First delivery commits the Session, ownership, inbox entry and queued Turn together. Retry the original request with both IDs. The service gets sender identity from the login. A child or manual fork inherits assignment. The chosen workspace must belong to the same tenant and user. Sessions sharing a workspace use the same files. The working directory is a starting directory inside the volume. The runtime contract allows at most one writable sandbox at a time per workspace. The resource manager selects the provider and environment version at allocation time. This service does not provision a VM or check that the directory exists.

Disabling a membership pauses that member's Sessions in this tenant and requests Stop on unfinished Turns. Cleanup and the projection of native facts can finish. Re-enabling restores access and preserves the pause until an explicit input or resume. Deleting a workspace requests Stop for unfinished Turns using it. The Worker obtains the assigned member at claim and rechecks availability and Stop during renewal. Model generation, compaction and SDK retries check the current owner and deadline locally. A control change can race a model send before the notification or next renewal. See [decision 8](adr/0008-local-model-admission.md). Tool admission checks the frozen workspace and membership in the existing transaction. Previously admitted remote effects may still complete.

The existing low-level library APIs remain trusted host interfaces. Their callers must authorize access. Embedded Sessions with no account binding remain isolated from the account API. Drain active writers, reserved fences and pending history edits before the matched upgrade. Migration preserves existing workspace choices, leaves previously unassigned Sessions unassigned and never infers ownership from old mail.

### Browser client

Only the open Session holds a live stream. The sidebar groups children under their parents and allows folding and path search. A child can return to its parent. Creation, delivery and sender links open the original Session if it is still in the displayed family. Inherited history keeps the historical labels without navigation links.

The live stream emits `family.changed` with an empty JSON object on membership or Turn changes. Refresh the selected path and expanded pages on connection and reconnect, then coalesce subsequent hints. The browser uses an 80 ms window and one outstanding family read. This feed carries no other member's transcript.

### Browse the directory

The browser loads `{"roots":true}` and keeps branches collapsed. Pass `focus` with a Session UUID to include the path up to its root. Pass `branches` with up to 128 objects such as `{"id":"<parent UUID>","after":"reviewer"}`. Each parent contributes at most 32 live children after that optional name, ordered by the database's sibling index. The response combines the requested Sessions in `members` with `address` and `hasChildren`. `next` maps parent IDs to exclusive name cursors when more siblings exist. Focus can keep the selected path visible outside the current page.

Use `ids` with up to 128 UUIDs for links and draft checks. An unauthorized or retired ID contributes no rows. Search child addresses and custom titles with `query` and pass the returned `more` UUID as `after` for another page. Root titles are already available locally. Searching message content still uses `/search`. The full inventory and family GET endpoints remain available to explicit callers.

The hash selects the space and Session. The browser saves unsent text and mode locally after 300 ms and when leaving the page. Each account and space has separate keys for existing Sessions and a new conversation. Text-only retries preserve their original request identity. Acknowledged delivery clears that draft. Sign-out removes this account's stored drafts. The browser may block or clear local storage. Unsent attachments only exist in the current tab.

### Manage sessions

Use **…** beside a conversation to rename, pin, archive, export or delete it. A custom title never changes an Agent address. Without one, the name comes from the child agent or first retained user letter. The latest retained user letter supplies `lastActiveAt`. Withdrawing or trimming that mail also changes the default display. A pinned or archived root keeps its children together. Archiving leaves schedules and running work alone.

Press **Ctrl K** or **⌘ K** to search titles, agent paths and confirmed messages across your space, including archived sessions. Select a body result to load earlier pages and reveal the message. Search uses the existing visible history ranges, so large histories can take longer. Pending mail, internal system entries and live drafts stay out of exports and body results.

Choose **上下文与用量** or click the status beside the composer. Context uses the latest post-compaction response's reported tokens plus estimates for subsequent messages. Without a measurement, the UI estimates the retained context. Totals cover the visible assistant history including inherited replies. Missing reports and summary requests without an assistant Entry are excluded. These figures cannot be used for billing.

**压缩上下文** requires an idle Session with no queued mail or active pause. Pi may keep short histories unchanged. Longer histories use the model to summarize earlier messages while retaining recent context. New mail waits until that operation finishes. The full web history remains available.

Delete requires idle descendants and no pending user mail. The API can return a pending receipt during Kafka fencing. Once retired, a Session disappears from the list and its read endpoints return 404. See [history collection](agents.md#postgresql-history-collection) for delayed physical cleanup.

Choose a workspace and working directory before first send, or when idle. With the file service enabled, select **浏览目录**, navigate from `/workspace`, choose **选用当前目录** and save. Manual entry remains available. A new workspace starts at `/workspace`. Deletion requires separate confirmation. It permanently retires the selected workspace and its files. The default workspace cannot be deleted. Conversations keep their history and can be assigned another workspace.

Enter sends the selected mode (initially steer), Alt+Enter sends a follow-up, and Shift+Enter inserts a line break. On touch devices use the send button. With active work and an empty composer the button stops the displayed work. The server can subsequently offer continuation of an interrupted run or processing held mail. Children keep working independently.

With workspace files enabled, the composer accepts pasted screenshots, dropped files and multiple selections from **添加附件**. Remove a card to discard it from the draft. The browser keeps files local until Send, including when switching Sessions within the space. A changed workspace or working directory requires confirmation before uploading there.

Send uploads to the selected working directory, then appends each confirmed absolute path to the message in selection order. A name collision adds a short suffix to the new file. Files alone can be sent. The same rules apply to steer and follow-up. Each file is limited to 256 MiB. Sending fails if the directory does not exist or any upload fails. Retry in the same draft reuses confirmed uploads. Cancelling, removing an attachment, switching Sessions during upload, or withdrawing a message never deletes a file already saved to the workspace. If the connection drops before the server confirms an upload, check the directory for that file.

With file access enabled, **文件** opens the selected workspace, including during a run. Choose or drop files to add them to the open directory. **引用** puts the absolute path in the composer. Uploads persist independently of messages and do not start compute. If the connection drops, refresh the directory to check the outcome. Only new names can be created. The Agent can subsequently change those files.

The file API accepts a URL-encoded UTF-8 path relative to `/workspace`. Omit the path to list the root. Use forward slashes between components. Absolute paths, dot components, backslashes and control characters are rejected. The service never follows workspace symlinks. Directory pages and downloads show live files and may change if an Agent writes concurrently.

The transcript renders visible Markdown and groups each tool result with its original call. The client excludes raw HTML and remote images. Scroll up for earlier pages. Up to twenty edge buttons follow the loaded user messages. Selecting an answer can fork a new independent Session or, after confirmation, remove subsequent history and retire descendants created in that suffix. Both operations check the requesting member's access. Pruning requires the affected Sessions to be idle. A pending receipt waits for the existing history fence path. The updated snapshot supplies the new visible range. A conflicting revision returns HTTP 409.

For `/mail`, send `messageId` and `action` of `withdraw`, `mode` (with `mode`) or `move` (with `relativeTo` and `position` of `before` or `after`). An already reserved letter cannot be edited. After Stop settles, `action` of `returned` with an `ids` array returns only the user's withdrawn texts in mailbox order. The browser can put them back in the composer.

### Workspace changes

The existing Turn snapshot supplies the workspace ID and initial directory to both the tool service and Pi. Pi Durable renders a `workspace` section in `pi.system` before requesting a model. Switching volumes at the same path changes that section. Repeated requests with unchanged settings reuse it. Pi establishes a fresh baseline after compaction. The model can distinguish two volumes without starting a sandbox or changing the user's instructions.

The Guest checks the initial directory when a tool executes. If it cannot enter it, Pi saves the error as a tool result, waits for the round to finish and ends the current run without a further model request. Ordinary errors after entering the directory still reach the model. The page offers **重新选择目录** for a matching failure in the latest tool round. Changing the directory never retries a command. New mail follows the normal scheduling rules.

### Agent settings

The accounts role builds its choices from the pinned Pi catalog at startup. It validates every configured ID and reads no provider credentials. With only `PMA_MODEL_ID`, the browser offers one model. For example, set `PMA_MODEL_ID=gpt-6-luna` and `PMA_MODEL_IDS=gpt-6-sol,gpt-6.3-astra` if those models are available on the proxy. Each item in `/v1/me`'s `models` array contains `id`, `name` and `thinkingLevels`. Catalog availability is configured at deployment and does not confirm upstream entitlement for each request.

Include an optional `agent` object on first delivery. For an existing Session, POST the fields to change directly to its `/agent` endpoint. This example changes all three.

```json
{"modelId":"gpt-6-luna","thinkingLevel":"low","instructions":"Run relevant tests after making changes."}
```

A model change keeps the previous thinking level if supported and otherwise selects the first supported level. An explicitly unsupported combination is rejected. Instructions are limited to 16,000 UTF-16 code units. Save an empty string to clear them. The private endpoint returns only the three editable fields. The subagent role is applied separately by the runtime. Model selection never accepts provider URLs, keys, tool settings or workspace changes.

The composer saves new Session choices with the first message. In an existing Session a change updates `desired_agent` without posting mail or creating a Turn. Pi writes the effective change with the next independently admitted input or Continue. An in-flight generation, including steering and recovery, keeps its original configuration. A follow-up can start a new Pi run within the current Turn and use the new choice. The live stream's `session.state.agent` carries only the desired model ID and thinking level. Custom instructions stay out of the session list and stream. An independent user fork starts with the source's current choices. Child agents inherit the effective parent settings at delegation as described below. Later edits are local to each Session.

### Session events

Use the same signed-in browser origin for `GET /v1/tenants/{tenantId}/sessions/{sessionId}/events`. Each accounts replica shares one dedicated PostgreSQL listener across its streams. The API registers the listener before taking the opening snapshot. Keep response buffering disabled on the ingress. Idle connections receive a comment every 15 seconds.

| Event | Data |
|---|---|
| `session.state` | `sessionId`, `state` (idle, queued, running or sleeping), `paused` and `stopRequested`. The first event gives the current state. A paused Session holds automatic mail. Stop can still be settling while paused. |
| `mail.read` | `sessionId`, `messageId` and numeric `entryId` for a user input first placed in history. An input withdrawn before placement produces no read receipt. |

Match by Session and message ID, including when a receipt arrives before the send response. A Kafka acknowledgment or temporary preview alone leaves the item delivered. A projected receipt includes an Entry even when adoption and completion share one transaction. PostgreSQL delivers notifications after commit. The Projector still uses asynchronous WAL flush, so a database crash can require replay before the same state is visible again.

On disconnect, close the old EventSource and open a new one with the current unresolved IDs, for example `events?pending={id1}&pending={id2}` (up to 128 IDs per request). A reconnect returns the current state and existing read receipts for those IDs. Merge receipts idempotently. A missing receipt alone cannot distinguish a pending input from a withdrawal. On loss of its database listener the API ends affected streams so clients can reconnect. There is no event log or Last-Event-ID replay. Deleting the login publishes a [revocation hint](adr/0051-device-lifetime.md) in the same transaction. The 15-second heartbeat also checks distinct login IDs in batches, including state-only subscribers. Logout, expiry and membership revocation end access. The default feed carries only state and read receipts.

### Live transcript

For the open conversation use `GET /v1/tenants/{tenantId}/sessions/{sessionId}/events?live=1`. This adds two SSE events to the same authorized stream. The opening state and any requested receipts can arrive first.

With `live=1`, `session.state` includes `workspace` with `workspaceId`, `cwd` and `name`. A null name means the workspace is no longer available. The browser uses these fields to track changes from other tabs. When a tool could not enter its directory the failed `toolResult` carries `unavailableDirectory` with the affected `workspaceId` and `cwd`.

The live state also includes `control`, either null or a pair of `action` and `target`. Pass that exact target as `turnId` to Stop for action `stop` or Continue for actions `continue` and `mail`. Treat the target as opaque. A mailbox recovery after membership restoration can carry a pause UUID unrelated to any earlier Turn. A stale target cannot clear a new pause. Transcript positions and pagination are independent of it.

- `session.snapshot` replaces the current page and preview. `entries`, `before` and `pending` come from a consistent PostgreSQL snapshot. `preview` holds newer Worker entries and `draft` holds the current answer text or null. The opaque `revision` identifies this view for history edits and can be null during a handoff or edit. Pending letters include an `editable` flag. Pending user mail already represented in the preview appears only once. A preview alone leaves delivery status unchanged.
- `session.update` carries provisional `entries` and an optional `draft` operation. Apply both in one render. `append` extends the draft by `text`, `replace` sets it to `text` and `clear` removes it. An interrupted answer can replace a partial with outcome `interrupted`. Use the next snapshot to reconcile provisional positions with confirmed history.

User mail and Worker claims persist before the sender queues web hints. Each managed sender has one notification connection separate from its write pool. It sends the first hint on the next event loop turn and batches subsequent web changes by Session over 10 ms. An existing Turn receives the ordinary mail hint. Opening a Turn or claiming a batch sends a family-aware refresh containing the member and root IDs. The 25 ms scheduler wake path is independent. See [decision 11](adr/0011-post-commit-session-hints.md).

After an SSE disconnect the client probes access via `/progress`. The next stream supplies the transcript. A plan list uses a read-only snapshot that checks membership, ownership, retirement and pending history edits. Mutations still lock the Session.

Every 15 s, the API uses its SSE heartbeat to recheck the state of watched Sessions, including idle and state-only subscriptions, in groups of at most 256. A changed lease can rebind a live transcript even if the public state still says running. Only viewers on a live transcript also need the active family check. For an active transcript the API compares pending mail IDs, mode and editability. Changes can trigger a fresh authorized snapshot. A missed busy-mail hint can also be repaired by a read receipt. Feeds with gaps or unconfirmed media share a batched projection check. The earliest outstanding media position survives eviction from the bounded preview. When PG passes that position or fills a gap, one authorized snapshot serves all viewers of that feed. A joining viewer that observed a different lease invalidates an in-flight read. No viewers means no reconciliation queries. Delivery depends on PG and SSE availability.

The browser reveals each new batch of draft text over 250 ms, starting with the first visible character on receipt. A newer batch completes the previous one. Snapshots, corrections and final entries take effect immediately. The browser skips playback when reduced motion is enabled.

Use `position` within the requested Session for ordering and replacement. Match pending inputs by `messageId`. Entries can be `input`, `assistant`, `toolResult`, `compaction` or `reset`. Assistant parts contain visible text and complete tool calls. Associate a result by `callId` with the nearest unmatched call in contiguous history. A page starting with results can load earlier pages until it finds their calls. System prompts, hidden reasoning, provider metadata and tool transport details are omitted. Local Agent input can include `senderSessionId`. A successful local creation or send can include `agentSessionId` on its tool result. Use only the authenticated family's current members as navigation targets. Image blocks currently render as placeholders.

For earlier pages request `messages?before={before}`. The cursor is exclusive and counts the 50 raw Entries scanned, including hidden ones. When overlapping pages move backwards after a trim, keep the earliest raw boundary, including null at the beginning of history. Ignore older requests after a cursor or Session change. Continue until `before` is null. Visibility follows the requesting Session's inherited and retained history ranges across compaction. The Worker keeps references to at most 50 recent root Entries per active lease. The API shares one refresh across all viewers of a Session on the replica when the provisional stream reaches 128 entries or 4 MiB of encoded entry data. The API retains up to 50 recent entries within that byte limit. The browser bounds provisional entries separately at 128 and 4 MiB. These limits exclude draft text and confirmed pages. If unprojected output exceeds this window or the private frame budget, `gap: true` on a snapshot indicates the client should refresh from confirmed history after projection catches up. Do not pair tool calls across a gap. Reconnect for a fresh snapshot after a drop.

Configure `PMA_LIVE_SECRET_FILE` on the accounts, scheduler and Worker roles with the same private random secret of at least 32 characters. Keep it separate from the account and Worker management secrets. Set `PMA_SCHEDULER_URL` on accounts to the same private scheduler URL as the Workers. The Worker preview server listens on `PMA_LIVE_HOST` and `PMA_LIVE_PORT` (defaults `127.0.0.1`, `8322`). In separate containers bind the private interface and allow the API to reach the Worker IP seen by the scheduler on that port. Use a trusted isolated network with encrypted transport between hosts. A NAT or reverse proxy that hides individual Worker addresses cannot serve this discovery scheme. Keep both internal WebSocket endpoints off public ingress.

The scheduler announces the Worker address for the current lease. One connection per API replica and Worker carries the active subscriptions. A new claim replaces the old subscription even when the epoch is unchanged. The API allows 500 ms for initial attachment before returning confirmed history alone, then refreshes when the Worker joins. With no live secret configured only the PG snapshots and lifecycle notifications are available. The API never starts a Harness for a viewer.
