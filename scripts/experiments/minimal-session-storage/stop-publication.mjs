import { sql } from "kysely";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";
import { encodeWorkspaceFact } from "./workspace-operations.mjs";

// A duplicate append after an uncertain ACK carries the original operation and
// writer scope. Never hold the Session lock or a transaction across Kafka I/O.
export function stopPublisher(producer, partitions) {
  return (fact) =>
    producer.append(kafkaProducerLane(fact.scope.sessionId, partitions), {
      sessionId: fact.scope.sessionId,
      factId: fact.factId,
      value: encodeWorkspaceFact(fact),
    });
}
export async function publishStop(db, fact, publish) {
  await publish(fact);
  await db.transaction().execute(async (tx) => {
    await sql`set local synchronous_commit=on`.execute(tx);
    const { rows } =
      await sql`update turns set stop_request=stop_request||'{"published":true}'::jsonb
      where tenant_id=${fact.scope.tenantId}::uuid and id=${fact.scope.turnId}::uuid
        and stop_request#>>'{fact,factId}'=${fact.factId} and not stop_request ? 'published' returning id`.execute(
        tx,
      );
    if (!rows.length) return;
    await sql`select pg_notify('pma_segment_ready_'||md5(current_schema()),'stop:'||l.worker_id||'/'||w.boot_id||':'||l.lease_id)
      from session_leases l join workers w on w.id=l.worker_id
      where l.tenant_id=${fact.scope.tenantId}::uuid and l.lease_id=${fact.scope.writerId}::uuid`.execute(
      tx,
    );
  });
}
export async function retryStopPublications(db, publish) {
  const { rows } = await sql`select stop_request->'fact' as fact from turns
    where stop_request ? 'fact' and not stop_request ? 'published'
    order by created_at,id limit 32`.execute(db);
  for (const { fact } of rows) await publishStop(db, fact, publish);
}
