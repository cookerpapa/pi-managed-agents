# Execution environments and device approvals

Choose **个人助手** for a new chat. The first text submission creates a private workspace for that account and an assistant that can manage reminders. The initial workspace has no inherited project MCP grants. User-wide Skills still apply. Attachments are available after the first submission. **编程助手** continues to use the selected project. Both run on the same Worker and both can use an explicitly granted device.

## Connect a computer

1. [Enable a gateway](#run-a-gateway) and open **设备与审批** on the Session. Select **配对设备**. Name the device and generate a single-use invitation. It expires in five minutes. Do not send the ticket in a message.
2. Follow the [client instructions](device-client.md) on Debian 13 amd64. Run the foreground client as a normal user. It exports one dedicated directory under its own local restrictions. The default is read-only. Use a new pairing and choose `--writable` locally if the agent should change files. Keep the client running while using the device.
3. Select **授权此助手**. Check the account, device, tree and workspace. A Personal root proposes Full Access. A coding root proposes Read Only. No Agent can use a newly paired device until the owner grants it access.
4. While the Session is idle, enable **允许此会话自主选择执行环境** in **设备与审批**. Personal Sessions default to on. Coding Sessions, new child Sessions and independent forks start off. Ask the agent to list environments, select a computer and read a specific file. A grant and the Session switch are both required.
5. **撤销授权** removes the tree's access. Removing the device invalidates its credential and all its grants. Closing the client ends the connection. Use `pma-device run` to reconnect with the saved credential. To replace a credential remove the old device, pair again and grant the new identity.

The root grant covers current and future descendants, including scheduled and delegated work. It applies to the root's selected workspace at grant time unless the user enables cross-workspace access. Each acting Session must match that scope. A new independent fork receives no device grant. Selecting a different workspace does not rewrite the grant. A manual fork can inherit already recorded tool results.

### Permission modes

| Selection | During execution |
|---|---|
| Read Only | File reads and two fixed inspections. Development devices also allow isolated read-only project commands. No binary transfers |
| Ask for Approval | Review each edit, write, development command and transfer separately |
| Approve for Me | Development enrollments currently allow every locally permitted operation. On ordinary devices, whole-file writes still require a decision and exact edits are allowed |
| Full Access | No per-operation review within the explicitly shared directory and the local client's capabilities |

Full Access cannot make a read-only export writable. It grants no administrative access or general-purpose host shell. The desktop user's other files, credentials and network remain outside the export. Never use an export containing secrets, sockets or privileged files. Reads and approval proposals may enter cloud storage. The model can share tool results in subsequent work. Revocation prevents new admissions but cannot undo a dispatched action or recall data.

## Selecting targets

Every Turn starts on `cloud`, the frozen workspace. With selection disabled the normal cloud tools keep their original schemas. Enabling it does not grant a device, change the project or choose a computer for other Sessions in the tree.

1. `list_environments({})` returns the selected IDs and currently authorized devices. Pass `deviceId` to inspect a single catalog. Metadata and Skill descriptions are untrusted.
2. `select_environments({ids:[...]})` replaces the selection. Use the literal `cloud` and/or device UUIDs. Issue the selection in its own batch. An invalid or unavailable target leaves the previous selection in place. With an empty selection the standard file and command tools are absent.
3. `bash`, `read`, `write` and `edit` apply to the only selected computer unless explicitly targeted. With multiple computers, always pass `environment_id`. Losing a connection never redirects a command. A tool-only device does not count as a computer. A mixed switch and related commands are refused. Previously accepted operations retain their targets.
4. `transfer_file` requires two distinct selected computers and uses relative paths from each export root. A local device must have [development mode](device-client.md#optional-development-mode). The destination must permit writes. Files up to 256 MiB can be copied to a new name in an existing directory. The limit is five minutes.

Example with the UUID returned by discovery, shown as `dev` below. Wait for selection to complete, then issue the two reads in parallel if useful.

~~~js
select_environments({ ids: ["cloud", dev] })
read({ environment_id: "cloud", path: "report.txt" })
read({ environment_id: dev, path: "report.txt" })
transfer_file({
  source: { environment_id: dev, path: "data.bin" },
  destination: { environment_id: "cloud", path: "from-device.bin" }
})
~~~

Cloud file tools keep their existing text, image, pagination and timeout behavior. Debian file tools use relative paths or /device/ paths and UTF-8 text up to 32 KiB. Ordinary devices allow only pwd and ls -la. Development Bash defaults to read-only and accepts `access: "write"` subject to both grants. Omit timeout for devices and omit access for cloud. A read-only development command can see hidden files. Never share a project containing secrets.

Selection activates after the batch. A Turn can include steer and follow-up mail. A replacement Worker for that Turn restores selected IDs, connection and grant versions from `pma.environments`. Small action lists share a 6 KiB inline budget. For larger offers the Worker reloads the original connection’s catalog and exposes Pi’s `tool_search`. Only requested tool definitions enter the model prompt. The next model request carries a Pi system update with the current targets and a bounded Skill index. Use `read` on the selected device for the actual SKILL.md. Listing alone never switches targets. Reconnect the client after changing its Skill catalog, then reselect. A new Turn resets to cloud. Cloud Skills, preview, schedules and workspace MCP connectors retain their original scope.

### Tool-only devices

A native provider can use the [Node SDK](device-sdk.md) or [Kotlin SDK](../android/README.md) to connect directly. The Android app needs a reachable WSS address and stays connected only while in front. Both SDKs use the existing `stdio` frame declaration for tool-only services with `hostMcp=false`. This wire label selects the catalog exchange and does not require a local MCP process.

For a local service, choose [isolated or trusted host MCP](device-client.md#local-mcp-over-stdio). A host server runs as the local user and may use files, network, desktop and connected devices. Pairing does not expose a general Shell unless the server itself offers one. Host grants and positive approvals must include `hostMcp: true`. A new enrollment is required to switch modes. Omit `tools` to publish all compatible tools or explicitly select a subset. Selecting the authorized device makes those tools available at the next model step and does not change the target of an implicit file command. A server can share state across its grantees. Host data may persist after exit. Keep independent enrollment and process boundaries for unrelated projects. Remote HTTPS connectors keep their [workspace grants](tools.md).

An instrument can use the same outbound link without exposing a filesystem. See the [working simulator](../test/device-link/instrument.test.ts). Send an authenticated WebSocket upgrade to `/v1/device-link/{deviceId}` with no Origin header. Use a private, randomly generated 32-byte bearer credential encoded as unpadded base64url, the single-use `X-PMA-Pairing` invitation only on enrollment, `X-PMA-Writable: false` and no development flag. For small custom instruments `X-PMA-Actions` can contain unpadded base64url UTF-8 JSON up to 6 KiB decoded. The companion sends `X-PMA-Actions: stdio` or `X-PMA-Actions: host-mcp` and one initial text frame with the JSON array below, up to 256 KiB. Wait for `ready` with the matching `hostMcp` flag. Only an authenticated valid catalog consumes the invitation. Reconnect with the same credential and manifest. Re-pair and grant again to change capabilities.

~~~json
[{
  "name": "capture",
  "description": "Read a synthetic waveform",
  "inputSchema": {
    "type": "object",
    "properties": { "channel": { "type": "integer" } },
    "required": ["channel"],
    "additionalProperties": false
  }
}]
~~~

Use distinct names of 1–128 ASCII letters, digits, dots, underscores or hyphens. Descriptions are one line, 1–512 characters. Each closed object declares up to 16 properties. Use strings, integers, numbers, booleans, nested objects or arrays with a single item schema. Scalar enums accept up to 32 values. String and array lengths and numeric bounds are supported. A field can have a one-line description. Allow up to six levels below the root, 96 schema nodes and 1,024 argument nodes per tool call. Field names start with an ASCII letter and allow up to 48 letters, digits or underscores. No additional properties, recursive schemas or executable definitions. See the [validator](../src/device-actions.ts).

After `ready`, respond to Ping and accept `run` only for the same connectionId, an unused id and an unexpired deadline. The action is `invoke` with args `{tool, arguments}`. Reject unknown names and validate arguments locally before acting. Reply once with `{id, text, isError}` (at most 32 KiB UTF-8 text). The model sees a device-qualified name. For long or dotted names the Worker generates a stable alias within 64 characters. The original name is used for approval and invocation. Read Only denies these actions. Ask requires approval of the exact tool and arguments. Automatic and Full allow the pinned actions. The device must enforce its own policy and any physical safety interlocks. A platform refusal or missing reply cannot prove an actuator stopped.

### Moving files

The gateway issues single-use HTTP tickets. Between devices a source gateway streams to the destination gateway using its private origin. Both original grants and both connections must match. If either side requires review, one decision covers both endpoints. The receiver consumes a single dispatch permit in the existing tool operation. No intermediate file is created in the cloud workspace. Copies involving cloud use the workspace file service. Bytes stay outside Pi and Kafka. The receiving client publishes a complete file without overwriting a destination. Inspect the destination after an uncertain reply. Interruptions do not resume automatically.

### What waits and what survives

A device operation records its exact argument digest, grant revision, connection, and deadline in the Pi Task. Human review uses [Pi's beforeTool gate](https://github.com/earendil-works/pi/blob/v1.10.0/packages/durable/test/examples/44-approval-gate.ts) with a 15-minute deadline. The Agent can park and release its slot. The owner sees the proposed file and content in **设备与审批**. A chat reply cannot approve an operation. If the owner is offline the question expires. Chat Stop prevents further admissions once observed. An approved operation still needs the same live connection and current authority.

One row in `tool_operations` holds the waiting review. The decision wakes the original Task. Only the exact approved call can exchange the review for a remote operation in the admission transaction. The gateway checks lease, epoch, Stop, grant, connection and digest before delivery. Reviews and file transfers keep their transactional receipts.

For other calls, a Worker can reuse a route from the current selection. A [fresh gateway check](adr/0049-device-delivery.md) still enforces the current grant and Stop even if a notification was lost. A concurrent revocation can arrive after that check. An admitted action may still execute. The gateway rejects duplicate submissions and sends only to the selected connection.

The gateway returns replies within 500 ms directly to Pi. Otherwise the Task can sleep and the gateway saves the later result in PostgreSQL to wake it. Losing an inline reply before Pi commits it can leave an unknown outcome. A replacement Worker with an existing send memo only collects results. Inspect the device before repeating an action.

If the client reconnects to the same gateway within five seconds of detected disconnect, it can collect replies for the same client lifetime. The gateway checks that the grant and pending operation are still active before accepting a recovered reply. Commands, transfer tickets and approvals never move to the new connection. Other interruptions return an unknown outcome or expire at the original deadline.

## Run a gateway

Use the matched release and a private random service secret of at least 32 bytes. Keep it separate from the model key, Worker control secret and device credentials. Give all three roles their normal database configuration and set `PMA_DEVICE_SECRET_FILE` to the service secret file. The client never receives this secret. Disable device features by omitting `PMA_DEVICE_ROUTES` from accounts and Workers, after draining.

| Role | Configuration |
|---|---|
| `node src/main.ts devices` | `PMA_DEVICE_GATEWAY=local` and optional `PMA_DEVICE_HOST`, `PMA_DEVICE_PORT` (defaults 127.0.0.1 and 8326) |
| Accounts and Worker | `PMA_DEVICE_ROUTES={"local":"http://127.0.0.1:8326"}` maps each gateway ID to its unique internal HTTP origin. Only loopback may use plaintext |
| Accounts | `PMA_DEVICE_URL=ws://127.0.0.1:8326/v1/device-link` for same-machine tests, or the externally reachable WSS URL |

For cross-gateway copies set `PMA_DEVICE_ROUTES` on the devices role to the same trusted gateway map. Keep POST /private/relay private. For transfers involving the cloud, configure the gateway with the same private `PMA_FILES_URL` and `PMA_FILES_SECRET_FILE` as accounts. Enable GET and POST on `/v1/device-link/{deviceId}/file` on the same TLS origin. Route both endpoints for a device to the same gateway. Stream without request buffering. Allow up to 256 MiB and a five-minute request. Never log bearer tokens, pairing headers, client boot nonces or file bodies. No public access to the underlying file service is needed.

For a remote device use a trusted TLS reverse proxy. Forward WebSocket upgrades for `/v1/device-link/{deviceId}`, preserving authorization and pairing headers. Do not log headers. Keep `/private/` and the backend listener off the public network. Configure connection limits and timeouts above the 30-second Ping interval. Require a certificate the client validates. Scale by adding one stable private origin per gateway. A reconnect may land on another gateway. Do not put a load-balanced virtual IP in place of an individual private route.

The devices role reserves three of ten PG pool connections for the ordinary admission query. The other seven serve replies, approvals, transfers and route changes. Listening and notification use separate connections. Both pools use the same primary. An embedded gateway accepts a caller-owned `admissionPool` and shares `pool` when omitted. Close the gateway before ending the pools. See the [mixed load comparison](performance/device-links.md#mixed-projection-and-device-admission).

The [device SDKs](adr/0051-device-lifetime.md) retain replay protection across reconnects through the original admission window. The window is 60 seconds for ordinary actions and up to 310 seconds for transfers. Late receipts cannot reopen an operation. A random connection ID fences routes. A replaced connection is closed on a PG hint; dispatch still checks the current database row and exact socket. The gateway handles heartbeats in memory and conditionally clears up to 256 old routes per statement on disconnect. A failed disconnect update is retried in the same gateway using the old connection ID. A stale PG route is not proof of liveness. Listing probes only the gateways of the returned devices. Use supervision to restart a gateway after loss of the database listener.

## API and upgrade

POST `/v1/tenants/{tenant}/sessions/{sessionId}/environment-selection` accepts `{enabled:boolean}` while idle. The devices GET response includes `environmentSelection` and action names and descriptions.

Under `/v1/tenants/{tenant}/devices`, authenticated GET accepts optional `sessionId`. The response includes paired devices, current grant revisions, workspace scope, personal flag and outstanding review requests for the selected tree. With `sessionId` and `approvalsOnly=1`, GET returns only `{approvalCount}` (up to 64, matching the list) and skips gateway probes. Both reads use a read-only snapshot. POST uses one of the following actions.

| Action | Request fields |
|---|---|
| pair | name (1–64 characters). The response contains id, token and expiresAt once |
| grant | id, sessionId, workspaceId from the displayed root, crossWorkspace, mode (`read`, `ask`, `auto`, `full`), revision (null for a first grant) |
| ungrant | id, sessionId and current revision |
| remove | device id |
| decide | approval id and boolean allow |

A stale revision or decision returns a conflict or missing resource. Reload the current data before acting. Live Session subscribers receive `approvals.changed` for their family. Reconnects and opening the dialog re-read authoritative state.

When switching to direct device replies, upgrade the gateway, Worker, sandbox service and database function together. The public SDK protocol is unchanged. For older installations also coordinate the accounts, scheduler and Projector versions. Block ingress and drain active, queued and sleeping Turns, pending operations, edits and fences. Check Kafka projection positions before migrating. The matched migration adds sessions.environment_selection and devices.actions, updates the claim result type, grants existing Personal Sessions the selection option, preserves enrollments and leaves other Sessions fixed to cloud. Workers and gateways must run the matching version. Verify pre-existing users, mail and workspace IDs. Do not downgrade a database with active device operations. Disable routes, drain first, and retain a compatible release with the new claim contract and permission checks. The additive device tables hold ownership. Keep them until revocation and cleanup are complete.

[Tests](../test/device-link/README.md) · [Environment selection](adr/0045-execution-environments.md)
