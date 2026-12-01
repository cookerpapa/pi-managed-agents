import { sql, type Kysely } from "kysely";

/** Immutable execution selection used by the resource owner when reserving a VM. */
export async function up(db: Kysely<unknown>): Promise<void> {
  await sql`create view public.workspace_execution_compute_grants as
    select tenant_id,id as run_id,session_id,turn_id,compute_session_id,null::uuid as allocation_id,null::uuid as environment_version_id from public.runs
    union all
    select v.tenant_id,v.root_run_id,v.child_session_id,v.child_turn_id,s.compute_session_id,null::uuid,null::uuid
    from public.subagent_conversations v join public.sessions s on s.tenant_id=v.tenant_id and s.id=v.child_session_id`.execute(
    db,
  );
}
