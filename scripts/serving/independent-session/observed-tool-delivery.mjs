import {
  durableToolState,
  isSessionCommandTool,
  parseControlToolDispatch,
  parseGrantedWorkspaceTool,
  readSessionTurnScope,
} from "@pi-cloud/protocol";
import { parseSubagentOffer } from "../../../packages/control-plane/src/named-subagent-client.ts";
import { sql } from "kysely";

const eligible = sql`m.role in ('pma.tool-intent','pma.delegation','pma.tool-cancel','pma.tool-recovery')
  and m.content::jsonb ? 'delivery'`;

export class ObservedToolDeliveries {
  constructor(db, topic) {
    this.db = db;
    this.topic = topic;
  }

  async discover(owner, bound, limit) {
    const { rows } = await sql`
      select m.tenant_id as "tenantId", (m.content::jsonb#>>'{delivery,scope,sessionId}') as "sessionId",
        min(m.source_offset)::text as first
      from messages m
      left join session_observation_positions p on p.source_id=${owner.sourceId} and p.partition=m.source_partition
        and p.tenant_id=m.tenant_id and p.session_id=(m.content::jsonb#>>'{delivery,scope,sessionId}')::uuid
      where ${eligible} and m.source_topic=${this.topic} and m.source_partition=${owner.partition}
        and m.source_offset between ${bound.firstOffset}::bigint and ${bound.throughOffset}::bigint
        and m.content::jsonb#>>'{delivery,sourceId}'=${owner.sourceId}
        and (p.source_offset is null or (m.source_offset,m.ordinal)>(p.source_offset,p.ordinal))
      group by m.tenant_id,"sessionId" order by min(m.source_offset),m.tenant_id,"sessionId" limit ${limit}
    `.execute(this.db);
    return rows;
  }

  async readNext(owner, session, after, bound) {
    const {
      rows: [row],
    } = await sql`
      with next as materialized (
        select m.tenant_id,m.flow_id,m.source_offset,m.ordinal,m.commit_seq,m.role,m.content::jsonb as intent
        from messages m where ${eligible} and m.tenant_id=${session.tenantId}::uuid
          and m.content::jsonb#>>'{delivery,scope,sessionId}'=${session.sessionId}
          and m.content::jsonb#>>'{delivery,sourceId}'=${owner.sourceId}
          and m.source_topic=${this.topic} and m.source_partition=${owner.partition}
          and m.source_offset between ${bound.firstOffset}::bigint and ${bound.throughOffset}::bigint
          and (m.source_offset,m.ordinal)>(${after?.offset ?? "-1"}::bigint,${after?.ordinal ?? 0})
        order by m.source_offset,m.ordinal limit 1
      )
      select x.source_offset::text as offset,x.ordinal,x.commit_seq::text as sequence,x.intent,x.role,
        n.content::jsonb->'writes' as writes
      from next x left join messages n on x.role in ('pma.tool-intent','pma.delegation')
        and n.tenant_id=x.tenant_id and n.flow_id=x.flow_id and n.commit_seq=x.commit_seq
        and n.ordinal=-1 and n.role='pi.native' and n.source_offset=x.source_offset
    `.execute(this.db);
    if (row) return decodeObservedTool(this.topic, owner, session, row);
  }
}

function decodeObservedTool(topic, owner, session, row) {
  const { offset, ordinal, role, intent } = row;
  const { kind, sourceId, scope, reference } = intent.delivery;
  const identity = readSessionTurnScope(scope);
  if (
    sourceId !== owner.sourceId ||
    scope.tenantId !== session.tenantId ||
    scope.sessionId !== session.sessionId
  )
    throw Error("Tool delivery belongs to another Session or source");
  const source = {
    topic,
    partition: owner.partition,
    offset,
    observation: { ...session, sourceId, ordinal, term: owner.term },
  };
  let native;
  if (role === "pma.tool-intent" || role === "pma.delegation") {
    const task = row.writes?.find((value) => value.ordinal === ordinal)?.write;
    native = task?.type === "task" && durableToolState(task.value);
    if (
      !native?.intent ||
      native.id !== reference.taskId ||
      native.conversationId !== intent.conversationId ||
      reference.operationId !== intent.operationId ||
      native.intent.callId !== intent.nativeCallId
    )
      throw Error("Projected delivery lacks the admitted native Tool task");
  }
  if (kind === "workspace") {
    const operation =
      reference.action === "execute"
        ? { ...reference, scope, args: native.intent.arguments }
        : { ...reference, scope };
    const command = parseGrantedWorkspaceTool({ source, operation });
    if (operation.action === "execute" && operation.reply.toolCallId !== native.intent.callId)
      throw Error("Projected workspace reply identity changed");
    return { offset, ordinal, kind, external: true, command };
  }
  if (kind !== "control") throw Error("Unsupported projected tool delivery");
  const ref = parseControlToolDispatch(reference);
  const nativeSequence = Number(row.sequence);
  if (!Number.isSafeInteger(nativeSequence) || nativeSequence < 1)
    throw Error("Invalid observed Tool commit sequence");
  const command =
    ref.recovery ||
    isSessionCommandTool(ref.toolName) ||
    (ref.toolName === "skill" &&
      ["install", "uninstall"].includes(native?.intent.arguments.action));
  if (command) {
    const point = ref.delegationPoint;
    const offer = parseSubagentOffer(
      {
        tenant: scope.tenantId,
        session: scope.sessionId,
        turnId: scope.turnId,
        writer: scope.writerId,
        epoch: scope.fencingToken,
        lane: ref.conversationId,
        task: ref.taskId,
        operation: ref.operationId,
        destination: ref.replyTopic,
        tool: ref.toolName,
        anchor: ref.contextAnchor,
        ...(point && { ...point, assistantEntry: intent.assistantEntry }),
        ...(ref.implementation && {
          implementation: {
            generation: ref.implementation.generation,
            releaseId: ref.implementation.releaseId,
          },
        }),
        input: ref.recovery
          ? { recover: ref.recovery.operationId, seq: ref.recovery.sequence }
          : {
              call: native.intent.callId,
              args: native.intent.arguments,
              seq: nativeSequence,
            },
      },
      true,
    );
    return { offset, ordinal, kind: "session-command", external: false, offer };
  }
  if (ref.replyRecovery && ref.replyRecovery.toolCallId !== native.intent.callId)
    throw Error("Projected control reply identity changed");
  return {
    offset,
    ordinal,
    kind: "hosted-tool",
    external: true,
    command: {
      ...ref,
      scope: identity,
      kind: "control_tool",
      nativeSequence,
      nativeCallId: native.intent.callId,
      arguments: native.intent.arguments,
    },
  };
}
