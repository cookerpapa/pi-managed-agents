import { sql, type Kysely } from "kysely";

export async function up(db: Kysely<unknown>) {
  await sql`alter table public.mcp_connections add column endpoint_generation bigint not null default 0;
    create function public.capture_mcp_endpoint_change() returns trigger language plpgsql as $$
    begin
      new.endpoint_generation:=new.admission_generation;
      return new;
    end $$;
    -- PostgreSQL runs BEFORE triggers in name order. The admission trigger
    -- has already selected the minimum generation for the changed destination.
    create trigger mcp_endpoint_changed before update of endpoint on public.mcp_connections
      for each row when (old.endpoint is distinct from new.endpoint)
      execute function public.capture_mcp_endpoint_change();`.execute(db);
}

export async function down(db: Kysely<unknown>) {
  await sql`drop trigger mcp_endpoint_changed on public.mcp_connections;
    drop function public.capture_mcp_endpoint_change();
    alter table public.mcp_connections drop column endpoint_generation;`.execute(db);
}
