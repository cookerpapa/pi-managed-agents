import { sql, type Kysely } from "kysely";

export async function up<DB>(db: Kysely<DB>): Promise<void> {
  // The independent installer supplies the same reader from logical Session grants.
  await sql`do $$ begin
    if to_regclass('public.session_workspace_targets') is null then
      create view public.session_workspace_targets as
      select id,tenant_id,workspace_id,working_directory,execution_mode,development_environment_id,
        compute_session_id,created_by_user_id,session_kind,pruned_at,pi_session_id,last_active_at
      from public.sessions;
    end if;
  end $$`.execute(db);
}
