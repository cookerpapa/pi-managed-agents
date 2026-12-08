import { sql } from "kysely";
import { ObservedToolDeliveries } from "./observed-tool-delivery.mjs";
import { applySessionCommand } from "../../experiments/minimal-session-storage/segment-session-commands.mjs";

const terminal = sql`(m.role='pma.history-prune' or m.role='pma.writer-seal'
  or (m.role='pma.late-seal' and m.content::jsonb->>'outcome'='cancelled'))`;
const placement = sql`((message_history_metadata(m.content)->>'inputId') is not null or m.compact_request_id is not null)`;

export class ObservedSessionFacts {
  constructor(db, topic) {
    this.db = db;
    this.topic = topic;
    this.tools = new ObservedToolDeliveries(db, topic);
  }

  #controlFacts(owner, bound, filter = sql`true`) {
    return sql`
      select m.tenant_id,m.flow_id,m.source_offset,0 as ordinal,'terminal' as kind,
        m.content::jsonb->>'sessionId' as session_id
      from messages m where ${terminal} and ${filter}
        and m.source_topic=${this.topic} and m.source_partition=${owner.partition}
        and m.source_offset between ${bound.firstOffset}::bigint and ${bound.throughOffset}::bigint
        and (m.role<>'pma.history-prune' or m.content::jsonb->>'sourceId'=${owner.sourceId})
      union all
      select m.tenant_id,m.flow_id,m.source_offset,m.ordinal,'placement' as kind,s.id::text
      from messages m join sessions s on s.tenant_id=m.tenant_id and s.flow_id=m.flow_id
      where ${placement} and ${filter}
        and m.source_topic=${this.topic} and m.source_partition=${owner.partition}
        and m.source_offset between ${bound.firstOffset}::bigint and ${bound.throughOffset}::bigint`;
  }

  async discover(owner, bound, limit) {
    const [tools, { rows: control }] = await Promise.all([
      this.tools.discover(owner, bound, limit),
      sql`
        select f.tenant_id as "tenantId",f.session_id as "sessionId",min(f.source_offset)::text as first
        from (${this.#controlFacts(owner, bound)}) f
        left join session_observation_positions p on p.source_id=${owner.sourceId} and p.partition=${owner.partition}
          and p.tenant_id=f.tenant_id and p.session_id=f.session_id::uuid
        where p.source_offset is null or (f.source_offset,f.ordinal)>(p.source_offset,p.ordinal)
        group by f.tenant_id,f.session_id order by min(f.source_offset),f.tenant_id,f.session_id limit ${limit}
      `.execute(this.db),
    ]);
    const unique = new Map();
    for (const candidate of [...tools, ...control].sort((a, b) =>
      compareOffset(a.first, b.first),
    )) {
      const { tenantId, sessionId } = candidate;
      const key = tenantId + "/" + sessionId;
      if (!unique.has(key)) unique.set(key, { tenantId, sessionId });
      if (unique.size >= limit) break;
    }
    return [...unique.values()];
  }

  async readNext(owner, session, after, bound) {
    const [
      tool,
      {
        rows: [control],
      },
    ] = await Promise.all([
      this.tools.readNext(owner, session, after, bound),
      sql`
        select source_offset::text as offset,ordinal,flow_id as flow,kind
        from (${this.#controlFacts(owner, bound, sql`m.tenant_id=${session.tenantId}::uuid`)}) f
        where session_id=${session.sessionId}
          and (source_offset,ordinal)>(${after?.offset ?? "-1"}::bigint,${after?.ordinal ?? 0})
        order by source_offset,ordinal limit 1
      `.execute(this.db),
    ]);
    if (!control) return tool;
    if (!tool || (compareOffset(control.offset, tool.offset) || control.ordinal - tool.ordinal) < 0)
      return { ...control, external: false, partition: owner.partition };
    return tool;
  }
}

function compareOffset(a, b) {
  const x = BigInt(a),
    y = BigInt(b);
  return x === y ? 0 : x < y ? -1 : 1;
}

export async function applyObservedSessionFact(tx, ports, session, fact) {
  switch (fact.kind) {
    case "session-command":
      return applySessionCommand(tx, ports, fact.offer);
    case "placement":
      return sql`select settle_session_inputs(${ports.topic},${fact.partition},${BigInt(fact.offset) - 1n}::bigint,
        ${fact.offset}::bigint,${session.tenantId}::uuid,${fact.flow}::uuid,${fact.ordinal})`.execute(
        tx,
      );
    case "terminal":
      return sql`select settle_session_terminal(${ports.topic},${fact.partition},${session.tenantId}::uuid,
        ${session.sessionId}::uuid,${fact.flow}::uuid,${fact.offset}::bigint)`.execute(tx);
    default:
      throw Error("Unknown Session control fact");
  }
}
