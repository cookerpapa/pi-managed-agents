// Private rehearsal/apply input. Only public identifiers cross the planning
// boundary. The normal deletion service owns physical-history reference release.
import { isDeepStrictEqual } from "node:util";
import { Kysely, PostgresDialect } from "kysely";
import { ConversationDeletionService } from "../../../packages/control-plane/src/conversation-deletion-service.ts";

export async function legacyInventory(c) {
  if (
    (await c.query("select to_regclass('pma_segments.installation') is not null as matched"))
      .rows[0].matched
  )
    return { format: 1, sessions: [] };
  const { rows } = await c.query(`select s.tenant_id,s.id,s.session_kind,s.pi_session_id,
    coalesce((select array_agg(r.id order by r.id) from public.runs r where r.tenant_id=s.tenant_id and r.session_id=s.id),'{}'::uuid[]) turns
    from public.sessions s order by s.tenant_id,s.id`);
  return { format: 1, sessions: rows };
}

export async function retireLegacyAndInstall(c, allowed, install) {
  // Use the installer's advisory-locked PG client for BOTH the regular Kysely
  // deletion service and its SQL migrations. Kysely owns BEGIN/COMMIT/ROLLBACK.
  const db = new Kysely({
    dialect: new PostgresDialect({
      pool: {
        connect: async () => ({ query: (...args) => c.query(...args), release() {} }),
        end: async () => {},
      },
    }),
  });
  try {
    return await db.transaction().execute(async (tx) => {
      await c.query("set local synchronous_commit=on");
      await c.query(
        "lock table public.sessions, public.runs, public.session_leases, public.supervisor_connections in share row exclusive mode",
      );
      if (
        (
          await c.query(`select from public.session_leases where released_at is null union all
        select from public.supervisor_connections where state='active' and expires_at>clock_timestamp() limit 1`)
        ).rowCount
      )
        throw Error("Drain old writers before the Session cutover");
      const current = await legacyInventory(c);
      if (current.sessions.length || allowed) {
        if (!isDeepStrictEqual(allowed, current))
          throw Error("Legacy Session inventory differs from the approved cutover plan");
        const service = new ConversationDeletionService({ database: db });
        for (const root of current.sessions.filter((s) => s.session_kind === "conversation"))
          await service.deleteIn(tx, root.tenant_id, root.id);
      }
      if (
        (await c.query("select from public.sessions union all select from public.runs limit 1"))
          .rowCount
      )
        throw Error("Unretired legacy Sessions remain");
      await install();
    });
  } finally {
    await db.destroy();
  }
}
