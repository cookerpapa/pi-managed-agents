// Cache only authorized directory data. Each sampling round holds its own
// snapshot while other Sessions sharing this Worker may already see a revision.
import { describeMcpDestination, parseToolCatalogPublication } from "@pi-cloud/protocol";

export class SessionDirectories {
  #actors = new Map();
  constructor(pool, worker) {
    this.pool = pool;
    this.worker = worker;
  }
  async open(job) {
    const tenant = job.tenant_id;
    const {
      rows: [owner],
    } = await this.pool.query(
      `select p.created_by_user_id as actor,coalesce(w.project_id,p.project_id) as project
       from public.sessions p left join public.workspaces w on w.tenant_id=p.tenant_id and w.id=$3::uuid
       where p.tenant_id=$1 and p.id=$2`,
      [tenant, job.logical_id, job.workspace_grant?.workspaceId ?? null],
    );
    const actor = owner?.actor ?? null,
      project = owner?.project ?? null;
    const mcp = !!actor && !job.parent_session_id;
    const key = JSON.stringify([tenant, actor, project, mcp]);
    let entry = this.#actors.get(key);
    if (!entry) {
      const scopes = owner
        ? [
            tenant + "/tenant/" + tenant,
            ...(actor ? [tenant + "/personal/" + actor] : []),
            ...(project ? [tenant + "/project/" + project] : []),
          ]
        : [];
      entry = { users: 0, epoch: 0, loaded: -1, versions: new Map(), value: null, pending: null };
      const captured = entry;
      entry.unwatch = this.worker.watchDirectories(scopes, (kind, revision, scope) => {
        if (scope && kind !== "both") {
          const id = scope + "/" + kind,
            n = BigInt(revision);
          if (n <= (captured.versions.get(id) ?? 0n)) return;
          captured.versions.set(id, n);
        }
        captured.epoch++;
      });
      this.#actors.set(key, entry);
    }
    entry.users++;
    const load = async () => {
      if (entry.loaded === entry.epoch) return entry.value;
      if (entry.pending) {
        await entry.pending;
        return load();
      }
      const epoch = entry.epoch;
      entry.pending = this.#snapshot(tenant, actor, project, mcp, !!owner)
        .then((value) => {
          entry.value = value;
          entry.loaded = epoch;
        })
        .finally(() => {
          entry.pending = null;
        });
      await entry.pending;
      return entry.value;
    };
    return {
      load,
      // A resumed native sampling task can carry a previously prepared tool
      // declaration. Keep its names and parameter schemas at the Models port.
      async modelContext(context) {
        const { destinations } = await load();
        if (!destinations.size) return context;
        const describe = (tool) => {
          const generation = destinations.get(tool.name);
          return generation
            ? { ...tool, description: describeMcpDestination(tool.description, generation) }
            : tool;
        };
        return {
          ...context,
          ...(context.tools && { tools: context.tools.map(describe) }),
          messages: context.messages.map((m) =>
            m.role === "system" && m.toolsAdded
              ? { ...m, toolsAdded: m.toolsAdded.map(describe) }
              : m,
          ),
        };
      },
      // A proposal may predate an installation update. The history selected
      // the exact version; execution still checks publication in this tenant.
      skillVersion: async (id) => {
        if (!owner) return;
        const { rows } = await this.pool.query(
          `select v.id as "versionId",v.package_id as "packageId",p.name,v.description,v.digest,v.requirements,v.runtime_metadata as "runtimeMetadata"
           from public.skill_versions v join public.skill_packages p on p.tenant_id=v.tenant_id and p.id=v.package_id
           where v.tenant_id=$1 and v.id=$2 and v.published`,
          [tenant, id],
        );
        return rows[0];
      },
      hint(hint) {
        if ((hint.scope.startsWith("mcp:") && mcp) || hint.scope === "skill:" + actor)
          entry.epoch++;
      },
      close: () => {
        if (--entry.users === 0) {
          entry.unwatch();
          this.#actors.delete(key);
        }
      },
    };
  }

  async #snapshot(tenant, actor, project, mcp, hasOwner) {
    if (!hasOwner) return { skills: [], connections: [], destinations: new Map() };
    const {
      rows: [data],
    } = await this.pool.query(
      `select coalesce((select jsonb_agg(jsonb_build_object('versionId',v.id,'packageId',p.id,'name',p.name,'description',v.description,
      'digest',v.digest,'requirements',v.requirements,'runtimeMetadata',v.runtime_metadata) order by p.name,v.id)
      from public.session_selected_skills($1,$2,$3) i join public.skill_versions v on v.tenant_id=$1 and v.id=i.version_id and v.published and v.requirements->>'runtime' in ('none','linux')
      join public.skill_packages p on p.tenant_id=$1 and p.id=i.package_id),'[]') as skills,
      coalesce((select jsonb_agg(jsonb_build_object('version',2,'scope',s.scope,'generation',s.generation,'releaseId',s.release_id,
      'catalog',s.catalog::jsonb,'mcp',s.mcp,'replayable',s.replayable,'endpointGeneration',c.endpoint_generation) order by s.scope)
      from public.mcp_connections c join public.tool_catalog_publication s on s.scope='mcp:'||c.id
      join public.tool_catalog_publication a on a.scope='platform' and a.release_id=s.release_id
      where $4 and c.tenant_id=$1 and (c.owner_user_id=$2 or c.visibility='organization')
        and c.deleted_at is null and c.enabled and c.status='ready' and c.checked_revision=c.revision
        and (s.mcp->>'revision')::bigint=c.revision and (s.mcp->>'enabled')::boolean and s.published_generation=s.generation),'[]') as connections`,
      [tenant, actor, project, mcp],
    );
    const destinations = new Map();
    const connections = data.connections.map(({ endpointGeneration, ...value }) => {
      const publication = parseToolCatalogPublication(value);
      if (endpointGeneration > 0)
        for (const tool of publication.catalog.tools)
          destinations.set(tool.name, endpointGeneration);
      return publication;
    });
    return { skills: data.skills, connections, destinations };
  }
}
