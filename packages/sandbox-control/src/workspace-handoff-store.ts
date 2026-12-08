import type { Database } from "@pi-cloud/database";
import type { GrantedWorkspaceTool, ToolExecutionFailureData } from "@pi-cloud/protocol";
import { sql, type Kysely } from "kysely";

export type ObservedWorkspaceExecute = GrantedWorkspaceTool & {
  operation: Extract<GrantedWorkspaceTool["operation"], { action: "execute" }>;
};

export function workspaceHandoffStore(db: Kysely<Database>) {
  function durable<T>(write: (tx: Kysely<Database>) => Promise<T>) {
    return db.transaction().execute(async (tx) => {
      await sql`set local synchronous_commit=on`.execute(tx);
      return write(tx);
    });
  }
  function address({ source, operation }: ObservedWorkspaceExecute) {
    const observation = source.observation;
    if (!observation) throw new Error("Missing Workspace observation position");
    return sql`source_id=${observation.sourceId} and partition=${source.partition}
      and tenant_id=${operation.scope.tenantId}::uuid and session_id=${operation.scope.sessionId}::uuid
      and source_offset=${source.offset}::bigint and ordinal=${observation.ordinal}
      and operation_id=${operation.operationId}::uuid and deadline_at=${operation.reply.deadlineAt}::bigint`;
  }
  return {
    async pending(grant: ObservedWorkspaceExecute) {
      const {
        rows: [pending],
      } = await sql<{ guest_key: string | null }>`
        select guest_key from pma_segments.session_workspace_handoffs
        where ${address(grant)} and failure is null`.execute(db);
      return pending;
    },
    async pin(grant: ObservedWorkspaceExecute, guestKey: string) {
      const { rows } = await durable((tx) =>
        sql`
        update pma_segments.session_workspace_handoffs set guest_key=${guestKey}
        where ${address(grant)} and failure is null and (guest_key is null or guest_key=${guestKey})
          and deadline_at>extract(epoch from clock_timestamp())*1000
        returning guest_key`.execute(tx),
      );
      return rows.length === 1;
    },
    async refuse(
      grant: ObservedWorkspaceExecute,
      failure: ToolExecutionFailureData,
      guestKey?: string,
    ) {
      await durable((tx) =>
        sql`update pma_segments.session_workspace_handoffs
        set failure=${JSON.stringify(failure)}::jsonb
        where ${address(grant)} and failure is null
        and guest_key is not distinct from ${guestKey ?? null}::text`.execute(tx),
      );
    },
  };
}
