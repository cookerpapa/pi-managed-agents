# 45. Select execution targets independently of workspace ownership

2027-01-02. Extends [development devices](0044-device-development.md). Keep the cloud workspace, device grants, application credentials and compute ownership independent. A Turn starts on its assigned cloud workspace. A Personal assistant can change its working targets. A coding Session must opt in through account controls while idle. No new grant follows selection.

Use one selection for file and command tools. Empty means no working target. A single target may be implicit. Multiple selected computers require an explicit environment_id even when only one is reachable. A missing capability never redirects. Device-specific actions, cloud Skills, previews and Connectors keep their own sources. Do not interpret a device path on another target. An explicit copy uses the existing HTTP file path and bounded anonymous staging. A transfer between devices requires authorization of both ends.

Store selection changes in one latest Pi conversation document scoped to the Turn, with no inheritance across forks. Apply only at round boundaries. Do not mix selection and a dependent command in one round. The Worker publishes the selection through Pi sections. Keep tool definitions trusted and names stable. Use the original operation, target, connection and grant when resuming. A new device connection requires a fresh selection before using it. A stale call must fail, never fall back to cloud. No independent scheduler, approval ledger, capability database or per-model-request database read.

## Prior art and delivery

[Codex 0.180.0](https://github.com/openai/codex/blob/rust-v0.180.0/codex-rs/core/src/environment_selection.rs#L1655-L1678) resolves identity before readiness. [Pi Durable 1.10.0](https://github.com/earendil-works/pi/blob/v1.10.0/packages/durable/src/harness/generation.ts) supports batch hooks, document reads and prompt deltas. Keep the existing Pi, ws, Bubblewrap, HTTP and provider adapters. MCP remains available for independently granted tools. The [MCP tool contract](https://modelcontextprotocol.io/specification/2026-07-28/server/tools) does not authorize access to local resources. Server declarations never install executable code in the Worker.

Drain writers and old operations before the matched upgrade. Verify retained grants, fresh and existing Sessions, old calls during reconnect, compact and handoff. For rollback drain all active Turns and retain the additive columns. Do not restore a writer that could reinterpret a pending call.

## Tool-only devices

A paired endpoint can provide a bounded, fixed catalog of named actions without a shell, filesystem, mount or file-transfer permissions. Pin the catalog at enrollment. Changes require a new enrollment. Keep names qualified by device identity. A tool-only target does not compete for unnamed file or shell operations. No device code, executables or remote URLs are accepted by the Worker. Tools use a restricted declarative parameter vocabulary with explicit validation. Treat descriptions as untrusted metadata. A Read Only grant cannot authorize arbitrary device effects. Ask requires a decision on the exact action and arguments. Full and automatic policies cover only the pinned manifest. These endpoints remain responsible for local enforcement, physical safety and appropriate limits.

Reuse [Pi MCP](0005-mcp.md) discovery concepts and the [existing device transport](0043-personal-devices.md) for this subset. [OpenClaw node tools](https://docs.openclaw.ai/nodes/mcp-and-skills) are a precedent for local publication. Keep the user's independently configured workspace MCP connectors separate. No new server role or executable plugin loader.
