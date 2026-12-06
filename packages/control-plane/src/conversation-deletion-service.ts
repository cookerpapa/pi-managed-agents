import type { MessageHistoryMutations } from "./conversation-tree-service.ts";
import type { Database } from "@pi-cloud/database";
import {
  deletePostgresPiSessionsInTransaction,
  NativeSessionError,
} from "@pi-cloud/pi-session-postgres";
import { sql, type Kysely, type Transaction } from "kysely";

export class ConversationDeletionError extends Error {
  readonly code = "conflict";
  constructor(message: string) {
    super(message);
    this.name = "ConversationDeletionError";
  }
}

export class ConversationDeletionService {
  constructor(
    readonly options: {
      database: Kysely<Database>;
      messageHistoryMutations?: MessageHistoryMutations;
    },
  ) {}

  async delete(tenantId: string, sessionId: string): Promise<void> {
    try {
      await this.options.database
        .transaction()
        .execute((tx) => this.deleteIn(tx, tenantId, sessionId));
    } catch (error) {
      if (typeof error === "object" && error !== null && "code" in error && error.code === "55P03")
        throw new ConversationDeletionError(
          "Conversation is changing; retry deletion after it settles",
        );
      if (error instanceof NativeSessionError) throw new ConversationDeletionError(error.message);
      throw error;
    }
  }

  /** Also used by the drained matched migration, in its installation transaction. */
  async deleteIn(transaction: Transaction<Database>, tenantId: string, sessionId: string) {
    if (this.options.messageHistoryMutations)
      await sql`select pg_advisory_xact_lock(hashtextextended(${tenantId}::text,17))`.execute(
        transaction,
      );
    const root = await transaction
      .selectFrom("sessions")
      .select(["id", "session_kind"])
      .where("tenant_id", "=", tenantId)
      .where("id", "=", sessionId)
      .forUpdate()
      .executeTakeFirst();
    if (!root) return;
    if (!this.options.messageHistoryMutations && root.session_kind !== "conversation")
      throw new ConversationDeletionError("Delegated conversations are deleted with their parent");
    const segmented = this.options.messageHistoryMutations;
    if (segmented) await sql`set local synchronous_commit=on`.execute(transaction);
    const ids = segmented
      ? await segmented.retire(transaction, tenantId, sessionId)
      : (await this.#family(transaction, tenantId, sessionId)).map((r) => r.id);
    const locked = await transaction
      .selectFrom("sessions")
      .select(["id", "state", "pi_session_id"])
      .where("tenant_id", "=", tenantId)
      .where(sql<boolean>`id=any(${ids}::uuid[])`)
      .orderBy("id")
      .forUpdate()
      .noWait()
      .execute();
    if (!segmented) {
      const current = await this.#family(transaction, tenantId, sessionId);
      const lockedIds = new Set(locked.map((row) => row.id));
      if (current.length !== lockedIds.size || current.some((row) => !lockedIds.has(row.id)))
        throw new ConversationDeletionError(
          "Conversation family changed during deletion; retry the request",
        );
    }
    if (locked.some((row) => !["cold", "idle", "failed"].includes(row.state)))
      throw new ConversationDeletionError("An active conversation cannot be deleted");
    // detach_message_window has locked the complete independent subtree and
    // checked each physical Flow against its effective Turn seals.
    if (!segmented) {
      const unsettled = await transaction
        .selectFrom("runs")
        .select("id")
        .where("tenant_id", "=", tenantId)
        .where(sql<boolean>`session_id=any(${ids}::uuid[])`)
        .where((eb) =>
          eb.or([
            eb("state", "in", ["queued", "running", "settling", "cancel_requested"]),
            eb.and([eb("lease_id", "is not", null), eb("output_sealed_at", "is", null)]),
          ]),
        )
        .limit(1)
        .executeTakeFirst();
      if (unsettled)
        throw new ConversationDeletionError("Conversation has unfinished or unsealed work");
      const children = await transaction
        .selectFrom("subagent_executions")
        .select("id")
        .where("tenant_id", "=", tenantId)
        .where(sql<boolean>`child_session_id=any(${ids}::uuid[])`)
        .where("state", "in", ["preparing", "running"])
        .limit(1)
        .executeTakeFirst();
      if (children) throw new ConversationDeletionError("Delegated work is still active");
    }

    if (!segmented) {
      await transaction
        .deleteFrom("outbox")
        .where("tenant_id", "=", tenantId)
        .where("aggregate_type", "=", "session_terminal_event")
        .where(
          "id",
          "in",
          transaction
            .selectFrom("runs")
            .select("output_seal_id")
            .where("tenant_id", "=", tenantId)
            .where(sql<boolean>`session_id=any(${ids}::uuid[])`)
            .where("output_seal_id", "is not", null),
        )
        .execute();
    }
    await transaction
      .deleteFrom("sessions")
      .where("tenant_id", "=", tenantId)
      .where(sql<boolean>`id=any(${ids}::uuid[])`)
      .execute();
    await deletePostgresPiSessionsInTransaction(transaction, tenantId, [
      ...new Set(segmented?.singleSessionRow ? ids : locked.map((row) => row.pi_session_id)),
    ]);
    await sql`select pg_notify('pi_cloud_workspace_cleanup', '')`.execute(transaction);
  }

  async #family(transaction: Transaction<Database>, tenantId: string, sessionId: string) {
    return (
      await sql<{ id: string }>`select member.id from sessions root join sessions member
        on member.tenant_id=root.tenant_id and member.pi_session_id=root.pi_session_id
      where root.tenant_id=${tenantId}::uuid and root.id=${sessionId}::uuid
        and (member.id=root.id or member.session_kind='subagent')
      order by member.id`.execute(transaction)
    ).rows;
  }
}
