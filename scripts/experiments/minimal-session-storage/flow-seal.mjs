import { sql } from "kysely";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";

export async function projectWriterSeal(
  { db, topic: sourceTopic, partitions },
  { fact, topic, partition, offset },
  projectHistory,
  observedThrough = 0,
  nativeCutoff = 0,
) {
  const { scope: s } = fact;
  if (
    topic !== sourceTopic ||
    partition !== kafkaProducerLane(s.piSessionId, partitions) ||
    offset < 0n ||
    s.sessionId !== s.piSessionId ||
    s.turnId !== s.runId
  )
    throw Error("Invalid Session boundary position");
  const fault = fact.kind === "execution_seal" && fact.recover === true;
  if (!fault && fact.kind !== "work_finished") throw Error("Unexpected Session boundary");
  const terminal = fault ? undefined : fact.terminal;
  const outcome = fault
    ? "worker_lost"
    : {
        "turn.completed": "completed",
        "turn.failed": "failed",
        "turn.cancelled": "cancelled",
      }[terminal.type];
  if (!outcome) throw Error("Invalid terminal outcome");
  const through = Math.max(fact.baseSequence ?? 0, observedThrough) + (fault ? 0 : 1);
  const seal = {
    sealId: fact.factId,
    sessionId: s.sessionId,
    fencingToken: s.fencingToken,
    outcome,
    nativeSequence: fault ? nativeCutoff : fact.nativeSequence,
    ...(terminal ? { nativeTerminal: terminal.type, terminal, agentId: fact.agentId } : {}),
    occurredAt: fact.occurredAt,
  };
  return db.transaction().execute(async (tx) => {
    await sql`set local synchronous_commit=off`.execute(tx);
    // Insert first. The history key serializes overlapping owners; a failed
    // finalization rolls back both the seal and any frozen text.
    const {
      rows: [won],
    } = await sql`insert into messages(tenant_id,pi_session_id,role,content,sealed_writer_id,
          source_topic,source_partition,source_offset,display_through)
        select ${s.tenantId}::uuid,w.flow_id,'pma.writer-seal',${JSON.stringify(seal)},${s.writerId}::uuid,
          ${topic},${partition},${String(offset)}::bigint,${through}::bigint
        from sessions w where w.tenant_id=${s.tenantId}::uuid and w.id=${s.sessionId}::uuid
          and w.retired_flow_fence<${s.fencingToken}::bigint
        on conflict do nothing returning pi_session_id as flow_id`.execute(tx);
    if (!won) return false;
    const head = await projectHistory(tx, won, terminal, outcome, through);
    if (
      !fault &&
      fact.nativeSequence > 0 &&
      (head?.version !== fact.factId || head.seq !== fact.nativeSequence)
    )
      throw Error("Terminal native state is not projected");
    return true;
  });
}
