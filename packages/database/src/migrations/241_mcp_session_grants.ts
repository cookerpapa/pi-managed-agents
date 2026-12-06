import { sql, type Kysely } from "kysely";

export const mcpSessionGrantDdl = `alter table public.mcp_connections add column if not exists restrict_sessions boolean not null default false;
    create unique index if not exists mcp_connection_tenant_identity on public.mcp_connections(tenant_id,id);
    create table if not exists public.mcp_session_grants(
      tenant_id uuid not null,connection_id uuid not null,session_id uuid not null,delegate boolean not null,
      primary key(tenant_id,session_id,connection_id),
      foreign key(tenant_id,session_id) references public.sessions(tenant_id,id) on delete cascade,
      foreign key(tenant_id,connection_id) references public.mcp_connections(tenant_id,id) on delete cascade);
    create index if not exists mcp_grants_connection on public.mcp_session_grants(connection_id);
  `;

export async function up(db: Kysely<unknown>) {
  await sql.raw(mcpSessionGrantDdl).execute(db);
}
