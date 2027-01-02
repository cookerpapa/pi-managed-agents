# Workspace tools, Skills and MCP

## Managed sandbox tools

Use the [sandbox runbook](sandboxes.md) to start the private execution service and enable Bash, read, write and edit on Workers. [Workspace ownership](adr/0004-workspace-sandboxes.md) covers shared compute, persistence, handoff and idle expiry. Pure conversation does not allocate a VM.

### Open an application preview

Ask the agent to run your development server in the background, wait for the port and call `preview`. For example, in a project with Vite installed it can run `npm run dev -- --host 127.0.0.1 --port 5173 --strictPort </dev/null >/tmp/vite.log 2>&1 &` and check readiness in a later Bash call. The tool accepts a port from 1024 through 49151, an optional title and a root-relative path (default `/`).

```json
{"port":5173,"title":"Login page","path":"/login"}
```

Select **打开预览** on the confirmed result to open a private tab. The browser talks to the running application, so its requests can change application data. The allocation can expire while the page is open. Viewing never extends the 30-minute idle period. If the environment has been released, ask the agent to start the server and create a new preview. An old link cannot follow a replacement VM. Restarting an application on the same port of the same VM can change what the preview shows.

[Enable application previews](sandboxes.md#private-application-previews)

### Read images

Paste a screenshot, drop files on the composer or use the paperclip. Ask the Agent to read the attached image. For existing workspace files, use **文件** and **引用**. A remote `read` of a supported image returns the pixels to a vision-capable model. The Guest preserves originals that meet the model limits and otherwise prepares a smaller image. Expand the confirmed tool result to see the version the Agent read. Click the preview to open it at its stored size.

The existing Pi tool result retains this version even if the file changes. Forks share visible history. After compaction, images outside the kept range no longer accompany model requests. This does not delete the underlying Entry. The workspace remains the place to keep the source file. [Read limits and image deployment](sandboxes.md#reading-images) · [Decision 6](adr/0006-read-images.md)

## Skills and public development networking

New managed sandboxes have outbound public IPv4 access with private ingress. Read the [sandbox network and image requirements](sandboxes.md#public-ipv4-and-private-ingress) before upgrading. A program in the Guest can transmit workspace data to a public server. Only run trusted projects and install packages from trusted authors.

**管理 Skill** in the workspace header lists and manages folders. The default scope is the current workspace. Choosing `user` intentionally shares a Skill with all that member's workspaces in the selected space. The Agent can select this scope directly. Each Skill folder needs a UTF-8 [SKILL.md](https://agentskills.io/specification) with YAML name and description. Keep the name lowercase, up to 64 letters or digits with single hyphens between words. Include scripts and reference files in the directory.

| Location | Visibility |
|---|---|
| `/workspace/.agents/skills/review/SKILL.md` | Writable by agents using that workspace, including children |
| `/skills/pdf/SKILL.md` | Read-only Guest mount for this tenant and user |

The Worker discovers direct subdirectories on the first model request of each claim, including a warm claim, and after successful tool changes. A cached Pi section contains metadata and absolute paths. Both scopes remain visible when names coincide. The model is instructed to prefer the workspace copy and call `read` for the relevant instructions. A branch or user fork discovers the catalog at its own workspace. Deleting a Session leaves files alone.

The following examples show individual tool calls.

```jsonl
{"action":"install","source":"anthropics/skills/skills/pdf","scope":"user","ref":"main"}
{"action":"install","source":"/workspace/my-packages/review"}
{"action":"list"}
{"action":"refresh"}
{"action":"remove","name":"review","scope":"workspace"}
```

The `skill` tool accepts one object per call. For GitHub, supply owner/repository plus an optional directory and ref, or paste a public GitHub tree link. For refs containing a slash, use the separate ref field. No GitHub credentials are sent. A successful remote installation reports the selected commit. Same-scope name collisions are refused. Remove deletes the entire named folder. Old Guest paths can remain cached for several seconds after removal or replacement. Historical prompts and previous tool reads remain in history. They cannot restore a deleted package.

Agents can also clone into a temporary directory with Bash and copy a complete package into the workspace Skill directory. Call `skill` with `action: "refresh"` after manual edits, or after web changes that need to be visible in the current Turn. The next fresh claim picks them up automatically. If automatic discovery fails, later model requests on the same lease proceed without that section. An explicit `list` or `refresh`, a successful change by the Agent or a new claim can load it again. The manager never runs package scripts. All Agent shell activity stays in Guest.

## Workspace MCP access

A signed-in member can open **管理 MCP** on a workspace, choose **添加连接**, supply a short name such as `gitlab`, an HTTPS Streamable HTTP endpoint and an optional bearer token. Saving connects to the server and reads its tool catalog. **Every workspace starts disabled.** Inspect the tools and choose **授权此工作区** separately in each workspace. This gives its existing and future agents, children and scheduled work the same access. Other members, including space administrators, cannot grant or use your connections. Only grant a trusted server the permissions you want the Agent to exercise. Its tools may change external data.

New grants and catalog changes become visible on the next Worker claim. Pi offers `tool_search` for discovery and loads selected tools on the next model request. Revoke blocks new dispatches, including calls from an already running Agent. It cannot undo an external action. Refresh reads the catalog for all grants on this connection. Delete removes it and revokes every grant. To change the credential or endpoint, delete the connection and save a new one. Old tool calls cannot use the replacement.

Only remote public IPv4 HTTPS on port 443 is supported. Use a DNS hostname and keep credentials out of the URL. No redirects, local processes, OAuth flow, resources or prompts. The client exposes tools with simple JSON object schemas and returns text or structured JSON. Unsupported schemas are omitted. An installation can have up to 200 supported tools and 384,000 bytes of metadata per connection. Credentials are encrypted at rest and are sent to the configured service. Keep tokens scoped. Treat server descriptions and results as untrusted data. Prior tool output can remain in history after revocation.

Enable the existing private [file service authentication](sandboxes.md#workspace-files-in-the-browser) between accounts and execution. On all execution replicas set `PMA_MCP_KEY_FILE` to the same dedicated file containing 32 raw random bytes. Provision this file once outside source control and protect it independently of PostgreSQL. Set `PMA_MCP_ENABLED=true` on accounts and Workers with the private service configured. The sandbox role uses the host public IPv4 policy including `PMA_SANDBOX_DENY_CIDRS`. The model provider, Guest and Worker need no MCP bearer tokens or encryption key. Discovery and dispatch require no running VM. See [decision 5](adr/0005-mcp.md) for handoff and disablement.
