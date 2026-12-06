import { createHash } from "node:crypto";
import { sql, type Kysely } from "kysely";
import type { Database } from "@pi-cloud/database";
import {
  createExecutionReference,
  DEFAULT_PROJECT_ENVIRONMENT_PROFILE_KEY,
  DEFAULT_PROJECT_ENVIRONMENT_PROFILE_VERSION,
  DEFAULT_PROJECT_ENVIRONMENT_RECIPE,
  DEFAULT_PROJECT_ENVIRONMENT_RECIPE_SHA256,
  DEFAULT_PROJECT_ENVIRONMENT_SPEC_SHA256,
  parseEnvironmentRuntimeSnapshot,
  parseToolEnvironmentRequest,
  type GrantedWorkspaceTool,
  type ToolExecutionFailureData,
} from "@pi-cloud/protocol";

export async function grantedWorkspaceToolFailure(
  database: Kysely<Database>,
  operation: Extract<GrantedWorkspaceTool["operation"], { action: "execute" }>,
  failure: ToolExecutionFailureData,
): Promise<ToolExecutionFailureData> {
  const scope = operation.scope;
  const {
    rows: [known],
  } = await sql<{ faulted: boolean }>`
    select pma_segments.workspace_machine_faulted(t.tenant_id,t.workspace_grant) as faulted
    from pma_segments.turns t where t.tenant_id=${scope.tenantId}::uuid and t.id=${scope.turnId}::uuid`.execute(
    database,
  );
  if (!known?.faulted) return failure;
  return {
    code: "development_machine_faulted",
    effect: failure.effect,
    message:
      failure.effect === "not_started"
        ? "The dedicated development machine has failed. The tool did not start. Select another machine or Workspace."
        : "The dedicated development machine has failed. The tool result is unknown. Check its effects before retrying and select another machine or Workspace.",
  };
}

// Read once when preparing a missing logical binding. Live management still
// authorizes the frozen resource. The old lease supplies immutable request
// attribution even when a different Worker now owns the Turn.
// A grant pins the files and compute identity. The resource release selects the environment.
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
    environment: object | null;
    release_id: string | null;
    version_number: number | null;
    image_revision: string | null;
  }>`
    select t.workspace_grant as grant,ws.id as project,w.id as worker,w.boot_id as boot,w.supervisor_id as supervisor,
      ws.seed_kind as seed,t.workspace_grant->>'sandboxProfileKey' as profile,
      release.id as release_id,release.version_number,release.image_revision,
      case when t.workspace_grant->>'executionMode'='elastic' then live.resource_environment
      when e.id is not null then jsonb_build_object('environmentVersionId',e.id,'versionNumber',e.version_number,'profileKey',e.profile_key,'profileVersion',e.profile_version,
        'imageRevision',e.image_revision,'specSha256',e.spec_sha256,'recipe',e.recipe,'recipeSha256',e.recipe_sha256) end as environment
    from pma_segments.turns t
    join public.session_leases l on l.tenant_id=t.tenant_id and l.lease_id=${s.writerId}::uuid and l.pi_session_id=${s.sessionId}
    join public.workers w on w.id=l.worker_id
    join public.workspaces ws on ws.id=(t.workspace_grant->>'workspaceId')::uuid and ws.tenant_id=t.tenant_id and ws.deleted_at is null
    join public.sessions config on config.id=${s.sessionId}::uuid and config.tenant_id=t.tenant_id and config.pruned_at is null
    left join public.development_environments d on t.workspace_grant->>'executionMode'='development_environment'
      and d.id=(t.workspace_grant->>'developmentEnvironmentId')::uuid and d.workspace_id=ws.id and d.tenant_id=ws.tenant_id and d.desired_state='running'
    left join public.environment_versions e on e.tenant_id=ws.tenant_id and e.id=d.environment_version_id and e.state<>'failed'
    left join pma_segments.resource_environment_defaults defaults on defaults.domain_id=t.workspace_grant->>'sandboxDomainId'
    left join pma_segments.resource_environment_versions release on release.id=defaults.release_id
    left join public.workspace_runtimes live on live.tenant_id=t.tenant_id and live.workspace_id=ws.id
      and live.compute_session_id is not distinct from (t.workspace_grant->>'computeSessionId')::uuid
      and not live.allocation_closed and live.state in ('reserved','materializing','allocated')
    where t.tenant_id=${s.tenantId}::uuid and t.id=${s.turnId}::uuid
      and ws.sandbox_domain_id=t.workspace_grant->>'sandboxDomainId' and t.workspace_grant->'tools' ? ${op.reply.toolName}`.execute(
    database,
  );
  if (!r) throw Error("Workspace environment version is unavailable for this Turn");
  let environment = r.environment;
  if (!environment) {
    if (
      r.grant.executionMode !== "elastic" ||
      !r.release_id ||
      !r.image_revision ||
      !r.version_number
    )
      throw Error("No managed environment available for the selected compute");
    environment = {
      environmentVersionId: r.release_id,
      versionNumber: r.version_number,
      imageRevision: r.image_revision,
      profileKey: DEFAULT_PROJECT_ENVIRONMENT_PROFILE_KEY,
      profileVersion: DEFAULT_PROJECT_ENVIRONMENT_PROFILE_VERSION,
      specSha256: DEFAULT_PROJECT_ENVIRONMENT_SPEC_SHA256,
      recipe: DEFAULT_PROJECT_ENVIRONMENT_RECIPE,
      recipeSha256: DEFAULT_PROJECT_ENVIRONMENT_RECIPE_SHA256,
    };
  }
  const selected = parseEnvironmentRuntimeSnapshot(environment);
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
    turnContextSha256: digest([s.tenantId, s.sessionId, s.turnId, r.grant, selected, r.profile]),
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
    ...(r.grant.executionMode === "elastic" ? { computeSessionId: r.grant.computeSessionId } : {}),
    sandboxProfileKey: r.profile,
    toolRoot: r.grant.cwd,
    environment: selected,
    workspaceSeedKind: r.seed,
  });
}
