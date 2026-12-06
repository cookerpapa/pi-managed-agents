import { sql, type Kysely } from "kysely";

export async function up(db: Kysely<unknown>): Promise<void> {
  await sql`
    alter table public.workspaces add column name text;
    update public.workspaces w set name=p.name
      from public.projects p where p.tenant_id=w.tenant_id and p.id=w.project_id;
    alter table public.workspaces alter column name set not null,
      add constraint workspaces_name_nonempty check(char_length(name) between 1 and 256);
  `.execute(db);
}

export async function down(): Promise<void> {
  throw new Error("Workspace names require a matched release");
}
