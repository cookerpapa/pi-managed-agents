import { sql } from "kysely";
import { kafkaProducerLane } from "@pi-cloud/runtime-core/kafka-accepted-fact";

export function isControlStop(fact) {
  return (
    fact.kind === "execution_seal" &&
    !fact.recover &&
    fact.terminal?.type === "turn.cancelled" &&
    fact.terminal.payload.reason === "user_request"
  );
}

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
    s.sessionId !== s.piSessionId
  )
    throw Error("Invalid Session boundary position");
  const fault = fact.kind === "execution_seal" && fact.recover === true;
  if (!fault && !isControlStop(fact) && fact.kind !== "work_finished")
    throw Error("Unexpected Session boundary");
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
    ...(isControlStop(fact) ? { controlStop: true } : {}),
    nativeSequence: fact.kind === "execution_seal" ? nativeCutoff : fact.nativeSequence,
    ...(terminal ? { nativeTerminal: terminal.type, terminal, agentId: fact.agentId } : {}),
    occurredAt: fact.occurredAt,
  };
  return db.transaction().execute(async (tx) => {
    await sql`set local synchronous_commit=off`.execute(tx);
    // Insert first. The history key serializes overlapping owners; a failed
    // finalization rolls back both the seal and any frozen text.
    const {
      rows: [won],
    } = await sql`insert into messages(tenant_id,flow_id,role,content,source_generation,
          source_topic,source_partition,source_offset,display_through)
        select ${s.tenantId}::uuid,w.flow_id,'pma.writer-seal',${JSON.stringify(seal)},${s.fencingToken}::bigint,
          ${topic},${partition},${String(offset)}::bigint,${through}::bigint
        from sessions w where w.tenant_id=${s.tenantId}::uuid and w.id=${s.sessionId}::uuid
          and flow_prune_floor(w.tenant_id,w.id,w.flow_id)<${s.fencingToken}::bigint
        on conflict do nothing returning flow_id`.execute(tx);
    if (!won) return false;
    const head = await projectHistory(tx, won, terminal, outcome, through);
    if (
      fact.kind === "work_finished" &&
      fact.nativeSequence > 0 &&
      (head?.version !== fact.factId || head.seq !== fact.nativeSequence)
    )
      throw Error("Terminal native state is not projected");
    return true;
  });
}
