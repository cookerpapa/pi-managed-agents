import { randomUUID } from "node:crypto";
import { sql } from "kysely";
import { setTimeout as delay } from "node:timers/promises";
import { decodeFlowPosition } from "@pi-cloud/runtime-core/flow-history-position";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import { ControlPlaneStoreError } from "../../../packages/control-plane/src/control-plane-store-error.ts";

const errors = { PZ004: "conflict", PZ005: "not_found", PZ006: "idempotency_conflict" };
function reject(code) {
  throw new ControlPlaneStoreError(
    errors[code],
    {
      PZ004: "History changed or the Session has unfinished work",
      PZ005: "The Session or message position is unavailable",
      PZ006: "The prune key was already used for a different position",
    }[code],
  );
}
export async function publishPrune(db, producer, partitions, row) {
  const { session_id: sessionId, tenant_id: tenantId, operation_id: factId } = row;
  const value = JSON.stringify({
    kind: "history_prune",
    factId,
    tenantId,
    sessionId,
    oldFlow: row.old_flow,
    newFlow: row.new_flow,
    fencingToken: Number(row.generation),
  });
  await producer.append(kafkaProducerLane(sessionId, partitions), { sessionId, factId, value });
  await db.transaction().execute(async (tx) => {
    await sql`set local synchronous_commit=on`.execute(tx);
    await sql`update history_prune_requests set published_at=clock_timestamp() where operation_id=${factId}::uuid and published_at is null`.execute(
      tx,
    );
  });
}
export async function retryPrunes(db, producer, partitions) {
  const { rows } =
    await sql`select * from history_prune_requests where published_at is null and settled_at is null order by operation_id limit 32`.execute(
      db,
    );
  for (const row of rows) await publishPrune(db, producer, partitions, row);
}
export function orderedPrunes(db, producer, partitions) {
  return async (tenant, session, key, request, digest) => {
    if (typeof request.position !== "string")
      throw new ControlPlaneStoreError(
        "invalid_request",
        "Prune requires a visible message position",
      );
    const result = async (replayed) => {
      const {
        rows: [r],
      } =
        await sql`select request_sha256,pruned_turn_count,pruned_session_count,created_at,null::text as failure from public.conversation_prune_operations
        where tenant_id=${tenant}::uuid and session_id=${session}::uuid and idempotency_key=${key}
        union all select fingerprint,null,null,null,failure from history_prune_requests where tenant_id=${tenant}::uuid
          and session_id=${session}::uuid and request_key=${key} and failure is not null`.execute(
          db,
        );
      if (r && r.request_sha256 !== digest) reject("PZ006");
      if (!r) return;
      if (r.failure) reject(r.failure);
      return {
        sessionId: session,
        anchorPosition: request.position,
        prunedTurnCount: r.pruned_turn_count,
        prunedSessionCount: r.pruned_session_count,
        createdAt: new Date(r.created_at).toISOString(),
        replayed,
      };
    };
    const prior = await result(true);
    if (prior) return prior;
    let point;
    try {
      point = decodeFlowPosition(request.position, session);
    } catch {
      // An admitted request keeps its exact original key/bytes through an upgrade.
      const {
        rows: [pending],
      } =
        await sql`select fingerprint from history_prune_requests where tenant_id=${tenant}::uuid and session_id=${session}::uuid and request_key=${key}`.execute(
          db,
        );
      if (pending && pending.fingerprint !== digest) reject("PZ006");
      if (!pending) {
        const completed = await result(true);
        if (completed) return completed;
        throw new ControlPlaneStoreError(
          "invalid_request",
          "Prune requires a visible message position",
        );
      }
      point = null;
    }
    const proposedId = randomUUID();
    let row;
    try {
      row = await db.transaction().execute(async (tx) => {
        await sql`set local synchronous_commit=on`.execute(tx);
        const {
          rows: [r],
        } =
          await sql`select * from reserve_history_prune(${tenant}::uuid,${session}::uuid,${key},${digest},${request.position},${JSON.stringify(point)}::jsonb,${proposedId}::uuid)`.execute(
            tx,
          );
        return r;
      });
    } catch (e) {
      if (errors[e.code]) reject(e.code);
      throw e;
    }
    if (row.failure) reject(row.failure);
    const replayed = row.operation_id !== proposedId;
    if (row.operation_id && !row.published_at && !row.settled_at) {
      try {
        await publishPrune(db, producer, partitions, row);
      } catch {
        throw new ControlPlaneStoreError(
          "input_delivery_unavailable",
          "Prune publication is pending. Retry the same request",
          true,
        );
      }
    }
    // Rare administrative operation. Never hold a transaction while waiting for the observer.
    const until = Date.now() + 12000;
    for (let interval = 30; Date.now() < until; interval = Math.min(500, interval * 2)) {
      const done = await result(replayed);
      if (done) return done;
      await delay(interval);
    }
    throw new ControlPlaneStoreError(
      "input_delivery_unavailable",
      "Prune is awaiting observation. Retry the same request",
      true,
    );
  };
}
