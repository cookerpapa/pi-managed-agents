import { decodeFlowPosition } from "@pi-cloud/runtime-core/flow-history-position";
import { sql, type Transaction } from "kysely";
import type { Database } from "@pi-cloud/database";
import { unbindSessionTargets } from "./unbind-session-targets.ts";
import { deletePostgresPiSessionsInTransaction } from "@pi-cloud/pi-session-postgres";
import type { MessageHistoryMutations } from "./conversation-tree-service.ts";
import { ControlPlaneStoreError } from "./control-plane-store-error.ts";

/** Matched PG schema. The public Session metadata and history pins commit together. */
export function segmentHistoryTransactions(
  schema: string,
  placedInputNavigation = false,
): MessageHistoryMutations {
  async function pin(
    tx: Transaction<Database>,
    tenant: string,
    session: string,
    dest: string,
    token: string,
  ) {
    let address;
    try {
      address = decodeFlowPosition(token, session);
    } catch {
      throw new ControlPlaneStoreError("invalid_request", "Invalid message position");
    }
    try {
      const {
        rows: [row],
      } = await sql<{
        last: string;
      }>`select ${sql.id(schema, "pin_web_position")}(${tenant}::uuid,${session}::uuid,${dest}::uuid,${JSON.stringify(address)}::jsonb)::text as last`.execute(
        tx,
      );
      return row!.last;
    } catch (error) {
      if (error && typeof error === "object" && "code" in error) {
        if (error.code === "PZ004")
          throw new ControlPlaneStoreError("conflict", "Wait for the Session to settle");
        if (error.code === "PZ005")
          throw new ControlPlaneStoreError(
            "not_found",
            "The answer is outside the visible sealed history",
          );
      }
      throw error;
    }
  }
  const detach = async (
    tx: Transaction<Database>,
    tenant: string,
    source: string,
    dest: string | null,
    turn: string | null,
    entry: string | null,
    key: string | null,
    policy = "web",
  ) => {
    try {
      const {
        rows: [row],
      } = await sql<{
        members: string[];
        removed_turns: string;
      }>`select * from ${sql.id(schema, "detach_message_window")}(
        ${tenant}::uuid,${source}::uuid,${dest}::uuid,${turn}::uuid,1::bigint,${entry}::bigint,${policy},${key}::text)`.execute(
        tx,
      );
      if (!row) throw Error("Missing history detach result");
      return row;
    } catch (error) {
      if (error && typeof error === "object" && "code" in error) {
        if (error.code === "PZ004")
          throw new ControlPlaneStoreError("conflict", "The conversation has unfinished work");
        if (error.code === "PZ005")
          throw new ControlPlaneStoreError("invalid_request", "The history anchor is unavailable");
      }
      throw error;
    }
  };
  return {
    schema,
    placedInputNavigation,
    async fork(tx, tenant, source, target, request, key, fingerprint) {
      if ("position" in request) {
        const fresh =
          await sql`insert into ${sql.id(schema, "fork_requests")}(tenant_id,source_id,request_key,target_id,fingerprint)
          values(${tenant}::uuid,${source}::uuid,${key},${target}::uuid,${fingerprint})
          on conflict do nothing returning target_id`.execute(tx);
        if (!fresh.rows.length)
          throw new ControlPlaneStoreError("idempotency_conflict", "Fork request already used");
        await pin(tx, tenant, source, target, request.position);
        await sql`insert into ${sql.id(schema, "sessions")}(tenant_id,id,flow_id,family_id,agent_name,desired_model,desired_workspace,owner_user_id)
          select tenant_id,${target}::uuid,${target}::uuid,${target}::uuid,'root',desired_model,desired_workspace,owner_user_id
          from ${sql.id(schema, "sessions")} where tenant_id=${tenant}::uuid and id=${source}::uuid`.execute(
          tx,
        );
        await sql`insert into ${sql.id(schema, "conversation_worlds")}(tenant_id,pi_session_id,conversation_id,state)
          select w.tenant_id,${target}::uuid,1,w.state from ${sql.id(schema, "conversation_worlds")} w
          join ${sql.id(schema, "sessions")} s on s.tenant_id=w.tenant_id and s.flow_id=w.pi_session_id
          where s.id=${source}::uuid and s.tenant_id=${tenant}::uuid and w.conversation_id=1`.execute(
          tx,
        );
        return true;
      }
      if (placedInputNavigation)
        throw new ControlPlaneStoreError("invalid_request", "Fork requires a message position");
      try {
        const {
          rows: [row],
        } = await sql<{ ok: boolean }>`select ${sql.id(schema, "fork_web_window")}(
          ${tenant}::uuid,${source}::uuid,${request.turnId}::uuid,${request.entryId}::bigint,${target}::uuid,${key},${fingerprint}) as ok`.execute(
          tx,
        );
        return row?.ok === true;
      } catch (error) {
        if (error && typeof error === "object" && "code" in error && error.code === "PZ005")
          throw new ControlPlaneStoreError(
            "idempotency_conflict",
            "The Fork request already addressed another or deleted conversation",
          );
        throw error;
      }
    },
    async prune(tx, t, s, r, key) {
      const dest = crypto.randomUUID();
      if (placedInputNavigation && !("position" in r))
        throw new ControlPlaneStoreError("invalid_request", "Prune requires a message position");
      // Detach also holds this tenant GC lock. Take it before any shared
      // pin so concurrent prunes cannot both attempt a lock upgrade.
      if ("position" in r)
        await sql`select pg_advisory_xact_lock(hashtextextended(${t}::text,17))`.execute(tx);
      const anchor = "position" in r ? await pin(tx, t, s, dest, r.position) : r.entryId;
      const { members, removed_turns } = await detach(
        tx,
        t,
        s,
        dest,
        "position" in r ? null : r.turnId,
        anchor,
        key,
        "position" in r ? "visible" : "web",
      );
      if (members.length) {
        await unbindSessionTargets(tx, t, members);
        await tx
          .deleteFrom("sessions")
          .where("tenant_id", "=", t)
          .where("session_kind", "=", "subagent")
          .where("id", "in", members)
          .execute();
        await deletePostgresPiSessionsInTransaction(tx, t, members);
      }
      return { turns: Number(removed_turns), children: members.length };
    },
    async retire(tx, t, s) {
      return (await detach(tx, t, s, null, null, null, null)).members;
    },
  };
}
