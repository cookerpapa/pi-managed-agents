import { createHash } from "node:crypto";
import { sql, type Kysely } from "kysely";
import type { Database } from "@pi-cloud/database";
import {
  createExecutionReference,
  parseToolEnvironmentRequest,
  type GrantedWorkspaceTool,
} from "@pi-cloud/protocol";

// Read once when preparing a missing logical binding. Live management still
// validates ownership and the frozen compute identity in its reservation.
// Lookup is by the claimed version ID even if a newer version is now active.
export async function grantedWorkspaceEnvironment(
  database: Kysely<Database>,
  op: Extract<GrantedWorkspaceTool["operation"], { action: "execute" }>,
  id: string,
) {
  const s = op.scope;
  const {
    rows: [r],
  } = await sql<{
    grant: {
      workspaceId: string;
      computeSessionId: string;
      cwd: string;
      tools: string[];
      executionMode: string;
    };
    project: string;
    worker: string;
    boot: string;
    supervisor: string;
    seed: string;
    profile: string;
    environment: object;
  }>`
    select t.workspace_grant as grant,ws.project_id as project,w.id as worker,w.boot_id as boot,w.supervisor_id as supervisor,
      ws.seed_kind as seed,coalesce(d.profile_key,config.sandbox_profile_key) as profile,
      jsonb_build_object('environmentVersionId',e.id,'versionNumber',e.version_number,'profileKey',e.profile_key,'profileVersion',e.profile_version,
        'imageRevision',e.image_revision,'specSha256',e.spec_sha256,'recipe',e.recipe,'recipeSha256',e.recipe_sha256) as environment
    from pma_segments.turns t join pma_segments.sessions win on win.tenant_id=t.tenant_id and win.flow_id=t.session_id
    join public.session_leases l on l.lease_id=t.lease_id and l.tenant_id=t.tenant_id and l.fencing_token=t.fencing_token
    join public.workers w on w.id=l.worker_id
    join public.workspaces ws on ws.id=(t.workspace_grant->>'workspaceId')::uuid and ws.tenant_id=t.tenant_id and ws.deleted_at is null
    join public.sessions config on config.id=win.id and config.tenant_id=t.tenant_id
    left join public.development_environments d on t.workspace_grant->>'executionMode'='development_environment'
      and d.id=(t.workspace_grant->>'developmentEnvironmentId')::uuid and d.workspace_id=ws.id and d.tenant_id=ws.tenant_id and d.desired_state='running'
    join public.environment_versions e on e.project_id=ws.project_id and e.tenant_id=ws.tenant_id and e.state<>'failed'
      and e.id=(t.workspace_grant->>'environmentVersionId')::uuid
      and ((d.id is not null and e.id=d.environment_version_id) or
        (t.workspace_grant->>'executionMode'='elastic' and t.workspace_grant->>'developmentEnvironmentId' is null))
    where t.tenant_id=${s.tenantId}::uuid and t.id=${s.turnId}::uuid and win.id=${s.sessionId}::uuid
      and t.lease_id=${s.writerId}::uuid and t.fencing_token=${s.fencingToken}
      and t.workspace_grant->'tools' ? ${op.reply.toolName}`.execute(database);
  if (!r) throw Error("Workspace environment version is unavailable for this Turn");
  const assignment = {
    tenantId: s.tenantId,
    projectId: r.project,
    workspaceId: r.grant.workspaceId,
    supervisorId: r.supervisor,
    bootId: r.boot,
    sandboxId: r.worker,
    sessionId: s.sessionId,
    turnId: s.turnId,
    executionReference: createExecutionReference(s.writerId, s.turnId, s.fencingToken),
  };
  const digest = (v: unknown) => createHash("sha256").update(JSON.stringify(v)).digest("hex");
  return parseToolEnvironmentRequest({
    toolBrokerProtocolVersion: 1,
    type: "tool_environment",
    piSessionId: s.sessionId,
    conversationId: op.conversationId,
    requestId: id,
    assignment,
    turnContextSha256: digest([
      s.tenantId,
      s.sessionId,
      s.turnId,
      r.grant,
      r.environment,
      r.profile,
    ]),
    // This persisted digest also identifies prior resource reservations. Keep
    // its original field order independently of the compact assignment object.
    executionContextSha256: digest([
      {
        tenantId: s.tenantId,
        projectId: r.project,
        workspaceId: r.grant.workspaceId,
        supervisorId: r.supervisor,
        bootId: r.boot,
        sandboxId: r.worker,
        runId: s.turnId,
        sessionId: s.sessionId,
        turnId: s.turnId,
        executionReference: assignment.executionReference,
      },
      id,
    ]),
    allowedTools: r.grant.tools,
    executionMode: r.grant.executionMode,
    computeSessionId: r.grant.computeSessionId,
    sandboxProfileKey: r.profile,
    toolRoot: r.grant.cwd,
    environment: r.environment,
    workspaceSeedKind: r.seed,
  });
}
