import { sql, type Kysely } from "kysely";

export async function up(db: Kysely<unknown>) {
  await sql`alter table tool_host_versions add column session_commands jsonb`.execute(db);
}

export async function down(db: Kysely<unknown>) {
  await sql`alter table tool_host_versions drop column session_commands`.execute(db);
}
