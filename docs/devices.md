# Personal assistants and Debian devices

Choose **个人助手** for a new chat. The first text submission creates a private workspace for that account and an assistant that can manage reminders. The initial workspace has no inherited project MCP grants. User-wide Skills still apply. Attachments are available after the first submission. **编程助手** continues to use the selected project. Both run on the same Worker and both can use an explicitly granted device.

## Connect a computer

1. [Enable a gateway](#run-a-gateway) and open **设备与审批** on the Session. Select **配对设备**. Name the device and generate a single-use invitation. It expires in five minutes. Do not send the ticket in a message.
2. Follow the [client instructions](device-client.md) on Debian 13 amd64. Run the foreground client as a normal user. It exports one dedicated directory under its own local restrictions. The default is read-only. Use a new pairing and choose `--writable` locally if the agent should change files. Keep the client running while using the device.
3. Select **授权此助手**. Check the account, device, tree and workspace. A Personal root proposes Full Access. A coding root proposes Read Only. No Agent can use a newly paired device until the owner grants it access.
4. Ask for the list of work environments and a specific file on the named device. Ordinary `bash`, `read`, `write` and `edit` keep targeting the original cloud workspace. A disconnected device never redirects a call to that workspace.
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

The model can call `list_environments` and supply a returned device ID to `device_read`, `device_edit`, `device_write` or `device_bash`. The last accepts only `pwd` and `ls -la`. File operations use relative paths. An edit must name the exact original text once. Whole-file writes can overwrite existing files. There is no automatic replay or permission escalation on errors. For details see [the local enforcement boundary](device-client.md).

### Development capabilities and model context

Use [development enrollment](device-client.md#optional-development-mode) only for a project whose entire contents may be exposed. When the client connects or reconnects it reports tools and Skill summaries to the owning gateway. Device tool schemas are fixed in the Worker. The model receives the current catalog as the result of `list_environments` on its next inference. It can select a single `deviceId` to inspect one device if the combined capability budget of 16 KiB is reached. Use `device_read` to load instructions on demand. Rediscover after a reconnect or compaction. A prior description in a transcript never grants access.

The device ID remains explicit. `device_exec` takes `command` and `access` (read or write). `device_upload` and `device_download` take `path` on the device and `workspacePath` in the cloud. File bytes travel through the gateway to the workspace file service, outside Pi and the Session log. The gateway issues a single-use ticket after admission. The service checks the pending operation, paths, workspace, owner, active grant, connection and deadline. Upload publication repeats the check. An admitted download can finish after a change. An interrupted transfer can leave an unknown outcome. Inspect the destination before retrying.

### What waits and what survives

A device operation records its exact argument digest, grant revision, connection, and deadline in the Pi Task. Human review uses [Pi's beforeTool gate](https://github.com/earendil-works/pi/blob/v1.10.0/packages/durable/test/examples/44-approval-gate.ts) with a 15-minute deadline. The Agent can park and release its slot. The owner sees the proposed file and content in **设备与审批**. A chat reply cannot approve an operation. If the owner is offline the question expires. Chat Stop prevents further admissions once observed. An approved operation still needs the same live connection and current authority.

One row in `tool_operations` holds the waiting review. The decision wakes the original Task. Only the exact approved call can exchange the review for a remote operation in the admission transaction. The gateway checks lease, epoch, Stop, grant, connection and digest before delivery. Pi receives results on the existing reply path. A replacement Worker never dispatches an operation with an existing send memo. A lost device result can leave an unknown outcome. Inspect the device before repeating an action.

If the client reconnects to the same gateway within five seconds of detected disconnect, it can collect replies for the same client lifetime. The gateway checks that the grant and pending operation are still active before accepting a recovered reply. Commands, transfer tickets and approvals never move to the new connection. Other interruptions return an unknown outcome or expire at the original deadline.

## Run a gateway

Use the matched release and a private random service secret of at least 32 bytes. Keep it separate from the model key, Worker control secret and device credentials. Give all three roles their normal database configuration and set `PMA_DEVICE_SECRET_FILE` to the service secret file. The client never receives this secret. Disable device features by omitting `PMA_DEVICE_ROUTES` from accounts and Workers, after draining.

| Role | Configuration |
|---|---|
| `node src/main.ts devices` | `PMA_DEVICE_GATEWAY=local` and optional `PMA_DEVICE_HOST`, `PMA_DEVICE_PORT` (defaults 127.0.0.1 and 8326) |
| Accounts and Worker | `PMA_DEVICE_ROUTES={"local":"http://127.0.0.1:8326"}` maps each gateway ID to its unique internal HTTP origin. Only loopback may use plaintext |
| Accounts | `PMA_DEVICE_URL=ws://127.0.0.1:8326/v1/device-link` for same-machine tests, or the externally reachable WSS URL |

For binary transfers, configure the gateway with the same private `PMA_FILES_URL` and `PMA_FILES_SECRET_FILE` as accounts. Enable GET and POST on `/v1/device-link/{deviceId}/file` on the same TLS origin. Route both endpoints for a device to the same gateway. Stream without request buffering. Allow up to 256 MiB and a five-minute request. Never log bearer tokens, pairing headers, client boot nonces or file bodies. No public access to the underlying file service is needed.

For a remote device use a trusted TLS reverse proxy. Forward WebSocket upgrades for `/v1/device-link/{deviceId}`, preserving authorization and pairing headers. Do not log headers. Keep `/private/` and the backend listener off the public network. Configure connection limits and timeouts above the 30-second Ping interval. Require a certificate the client validates. Scale by adding one stable private origin per gateway. A reconnect may land on another gateway. Do not put a load-balanced virtual IP in place of an individual private route.

A random connection ID fences routes. A replaced connection is closed on a PG hint; dispatch still checks the current database row and exact socket. The gateway handles heartbeats in memory and conditionally clears up to 256 old routes per statement on disconnect. A stale PG route is not proof of liveness. Listing probes only the gateways of the returned devices. Use supervision to restart a gateway after loss of the database listener.

## API and upgrade

Under `/v1/tenants/{tenant}/devices`, authenticated GET accepts optional `sessionId`. The response includes paired devices, current grant revisions, workspace scope, personal flag and outstanding review requests for the selected tree. POST uses one of the following actions.

| Action | Request fields |
|---|---|
| pair | name (1–64 characters). The response contains id, token and expiresAt once |
| grant | id, sessionId, workspaceId from the displayed root, crossWorkspace, mode (`read`, `ask`, `auto`, `full`), revision (null for a first grant) |
| ungrant | id, sessionId and current revision |
| remove | device id |
| decide | approval id and boolean allow |

A stale revision or decision returns a conflict or missing resource. Reload the current data before acting. Live Session subscribers receive `approvals.changed` for their family. Reconnects and opening the dialog re-read authoritative state.

Upgrade the gateway, accounts, Worker, scheduler, Projector and other consumers together. Block ingress and drain active, queued and sleeping Turns, pending operations, edits and fences. Check Kafka projection positions before migrating. The development upgrade adds a default-false development flag to devices and extends the shared access view and admission function. Verify pre-existing users, mail and workspace IDs. Do not downgrade a database with active device operations. Disable routes, drain first, and retain a compatible release with the new claim contract and permission checks. The additive device tables hold ownership. Keep them until revocation and cleanup are complete.

[Tests](../test/device-link/README.md) · [Design and alternatives](adr/0043-personal-devices.md)
