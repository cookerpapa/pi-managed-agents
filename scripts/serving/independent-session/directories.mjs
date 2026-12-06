import { createHash } from "node:crypto";
// Cache only authorized directory data. Each sampling round holds its own
// snapshot while other Sessions sharing this Worker may already see a revision.
import { describeMcpDestination, parseToolCatalogPublication } from "@pi-cloud/protocol";

export class SessionDirectories {
  #actors = new Map();
  constructor(pool, worker) {
    this.pool = pool;
    this.worker = worker;
  }
  async #storeSnapshot(tenant, digest, encoded) {
    const c = await this.pool.connect();
    try {
      await c.query("begin");
      await c.query("set local synchronous_commit=on");
      await c.query(
        "insert into pma_segments.session_directory_snapshots(tenant_id,digest,contents) values($1,$2,$3) on conflict do nothing",
        [tenant, digest, encoded],
      );
      await c.query("commit");
      return digest;
    } catch (error) {
      await c.query("rollback").catch(() => {});
      throw error;
    } finally {
      c.release();
    }
  }
  async open(job) {
    const tenant = job.tenant_id;
    const {
      rows: [owner],
    } = await this.pool.query(
      `select p.created_by_user_id as actor from public.sessions p
       where p.tenant_id=$1 and p.id=$2`,
      [tenant, job.logical_id],
    );
    const actor = owner?.actor ?? null;
    const mcp = !!actor;
    const key = JSON.stringify([tenant, job.logical_id, actor, mcp]);
    let entry = this.#actors.get(key);
    if (!entry) {
      const scopes = owner
        ? [
            tenant + "/tenant/" + tenant,
            tenant + "/session/" + job.logical_id,
            ...(actor ? [tenant + "/personal/" + actor] : []),
          ]
        : [];
      entry = {
        snapshots: new WeakMap(),
        users: 0,
        epoch: 0,
        loaded: -1,
        versions: new Map(),
        value: null,
        pending: null,
      };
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
      entry.pending = this.#snapshot(tenant, actor, job.logical_id, mcp, !!owner)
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
      capture: async (selected) => {
        const directory = selected ?? (await load());
        let stored = entry.snapshots.get(directory);
        if (!stored) {
          const contents = {
            defaults: directory.defaults ?? {},
            skills: directory.skills.map((s) => s.versionId).sort(),
            mcp: directory.delegatable ?? [],
          };
          const encoded = JSON.stringify(contents),
            digest = createHash("sha256").update(encoded).digest("hex");
          stored = this.#storeSnapshot(tenant, digest, encoded).catch((error) => {
            entry.snapshots.delete(directory);
            throw error;
          });
          entry.snapshots.set(directory, stored);
        }
        return stored;
      },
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
        if ((hint.scope.startsWith("mcp:") && mcp) || hint.scope === "skill:" + job.logical_id)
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

  async #snapshot(tenant, actor, session, mcp, hasOwner) {
    if (!hasOwner) return { skills: [], connections: [], destinations: new Map() };
    const {
      rows: [data],
    } = await this.pool.query(
      `select (select coalesce(jsonb_object_agg(d.package_id::text,d.revision::text),'{}') from public.user_skill_defaults($1,$2) d) as defaults, coalesce((select jsonb_agg(jsonb_build_object('versionId',v.id,'packageId',p.id,'name',p.name,'description',v.description,
      'digest',v.digest,'requirements',v.requirements,'runtimeMetadata',v.runtime_metadata) order by p.name,v.id)
      from public.effective_session_skills($1,$3) i join public.skill_versions v on v.tenant_id=$1 and v.id=i.version_id and v.published and v.requirements->>'runtime' in ('none','linux')
      join public.skill_packages p on p.tenant_id=$1 and p.id=i.package_id),'[]') as skills,
      coalesce((select jsonb_agg(jsonb_build_object('version',2,'scope',s.scope,'generation',s.generation,'releaseId',s.release_id,
      'catalog',s.catalog::jsonb,'mcp',s.mcp,'replayable',s.replayable,'endpointGeneration',c.endpoint_generation,'grantor',g.grantor) order by s.scope)
      from public.session_mcp_rights($1,$3) g join public.mcp_connections c on c.id=g.connection_id join public.tool_catalog_publication s on s.scope='mcp:'||c.id
      join public.tool_catalog_publication a on a.scope='platform' and a.release_id=s.release_id
      where $4 and c.tenant_id=$1 and (c.owner_user_id=$2 or c.visibility='organization')
        and c.deleted_at is null and c.enabled and c.status='ready' and c.checked_revision=c.revision
        and (s.mcp->>'revision')::bigint=c.revision and (s.mcp->>'enabled')::boolean and s.published_generation=s.generation),'[]') as connections`,
      [tenant, actor, session, mcp],
    );
    const destinations = new Map();
    const delegatable = [];
    const connections = data.connections.map(({ endpointGeneration, grantor, ...value }) => {
      if (grantor) delegatable.push({ id: value.scope.slice(4), grantor });
      const publication = parseToolCatalogPublication(value);
      if (endpointGeneration > 0)
        for (const tool of publication.catalog.tools)
          destinations.set(tool.name, endpointGeneration);
      return publication;
    });
    return { skills: data.skills, connections, destinations, delegatable, defaults: data.defaults };
  }
}
