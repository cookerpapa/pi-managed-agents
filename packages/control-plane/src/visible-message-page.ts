import { sql, type Kysely } from "kysely";
import type { Database } from "@pi-cloud/database";
import {
  HISTORY_PAGE_BYTES,
  HISTORY_PAGE_RECORDS,
  parseScheduledOrigin,
  parseUserUploads,
  type ConversationHistoryQuery,
  type ConversationDetailResource,
  type ConversationTurnResource,
  type ConversationTurnTranscriptResource,
} from "@pi-cloud/protocol";
import {
  decodeFlowPosition,
  encodeFlowPosition,
  type FlowHistoryPosition,
} from "@pi-cloud/runtime-core/flow-history-position";
import {
  projectDurableTranscript,
  terminalMetadata,
  type NativeHistoryRow,
} from "@pi-cloud/runtime-core/native-transcript-presentation";
import { compactRunState } from "./conversation-command-identity.ts";
import { ControlPlaneStoreError } from "./control-plane-store-error.ts";

type Range = {
  segment_no: number;
  physical: string;
  entry_lo: string;
  entry_hi: string;
  cut_seq: string;
  prior_positions: string;
  through_position: string | null;
  tail_coverage: string | null;
  cut_ordinal: number;
  cut_topic: string | null;
  cut_partition: number | null;
  cut_offset: string | null;
};
type Point = {
  opening_id: string;
  id: string;
  seq: string;
  ordinal: number;
  role: string;
  assistant: string | null;
  bytes: number;
  proposal_bytes: number;
  initial: boolean;
  source_topic: string;
  source_partition: number;
  source_offset: string;
  range: Range;
};
type Mark = { range: Range; seq: string; ordinal: number; pos: string };
type Opening = {
  source?: string;
  initial?: boolean;
  position: number;
  acceptedAt: string;
  text?: string;
  uploads?: unknown[];
  scheduledOrigin?: unknown;
};
type Seal = {
  outcome: string | null;
  coverage: string | null;
  event_type: string | null;
  event_payload: Record<string, unknown>;
  event_seq: string | null;
  event_time: Date | null;
};
const gone = () =>
  new ControlPlaneStoreError("not_found", "History anchor is outside the visible branch");

/** Complete visible records cover their source position. Quiet native
 * storage writes carry no presentation boundary. */
export async function visiblePresentationSource(
  db: Kysely<Database>,
  tenant: string,
  flow: string,
  session: string,
) {
  const {
    rows: [source],
  } = await sql<{ topic: string; partition: number; offset: string }>`
    select m.source_topic as topic,m.source_partition as partition,m.source_offset::text as "offset"
    from messages m cross join installation i
    where m.tenant_id=${tenant}::uuid and m.flow_id=${flow}::uuid and m.source_offset is not null
      and m.source_topic=i.topic and m.source_partition=public.pi_cloud_session_hash(${session}::text)%i.partitions
      and (m.role in ('assistant','user','toolResult','pma.delegation','pma.writer-seal')
        or (m.role='pi.native' and pma_segments.message_history_metadata(m.content) ? 'toolIntents')
        or (m.role='pma.late-seal' and m.content::jsonb->>'outcome'='cancelled'))
    order by m.source_offset desc limit 1`.execute(db);
  return source ?? null;
}

export async function visibleMessagePage(
  db: Kysely<Database>,
  tenant: string,
  session: string,
  flow: string,
  query: ConversationHistoryQuery,
  filters: { completedOnly?: boolean; stopAtTurnId?: string; stopAtPosition?: string },
) {
  const { rows: ranges } =
    await sql<Range>`select * from web_history_ranges(${tenant}::uuid,${session}::uuid) order by segment_no`.execute(
      db,
    );
  const writable = ranges.at(-1);
  if (writable?.physical !== flow) throw gone();
  let cursor: FlowHistoryPosition | undefined;
  const token = query.before ?? query.after ?? query.at;
  if (token) {
    try {
      cursor = decodeFlowPosition(token, session);
    } catch {
      throw new ControlPlaneStoreError("invalid_request", "Invalid conversation history cursor");
    }
    if (cursor.window !== flow) throw gone();
  }
  const direction = query.direction ?? (query.after ? "after" : "before");
  const inclusive = Boolean(query.at) && !query.direction;
  // All native coordinates are local to the original Flow. A branch orders its
  // frozen ranges first and the writable suffix last.
  function bounds(r: Range, stream: "native" | "frozen") {
    const ordinary = sql`((m.entry_id between ${r.entry_lo}::bigint and ${r.entry_hi}::bigint and m.role not in ('system','pi.system'))
        or (m.role='pma.compact-request' and (pma_segments.message_history_metadata(m.content)->'inputDisplay') ? 'initial' and m.commit_seq<=${r.cut_seq}::bigint)
        or (${r.through_position === null} and m.role in ('pma.tool-intent','pma.delegation','pma.bash-intent')
          and (select true from messages z where z.tenant_id=m.tenant_id and z.flow_id=m.flow_id
            and z.tool_task_id=m.tool_task_id and z.role='toolResult' limit 1) is null))`;
    const frozen = sql`(m.role='pma.interrupted-text' and (${r.cut_offset}::bigint is null or (m.source_topic=${r.cut_topic} and m.source_partition=${r.cut_partition} and m.source_offset<=${r.cut_offset}::bigint)) and jsonb_array_length(chat_frozen_text(m.tenant_id,m.flow_id,m.commit_seq,${r.entry_lo}::bigint,${r.entry_hi}::bigint,${r.cut_seq}::bigint,m.content)::jsonb->'blocks')>0)`;
    const eligible = stream === "frozen" ? frozen : ordinary;
    const included =
      r.cut_offset == null
        ? sql`true`
        : sql`m.source_topic=${r.cut_topic} and m.source_partition=${r.cut_partition} and (m.source_offset,m.ordinal)<=(${r.cut_offset}::bigint,${r.cut_ordinal})`;
    return sql`m.tenant_id=${tenant}::uuid and m.flow_id=${r.physical}::uuid and ${included} and ${eligible} and observed_agent_input(m.tenant_id,m.flow_id,m.source_topic,m.source_partition,m.source_offset,(pma_segments.message_history_metadata(m.content)->'inputDisplay'),(pma_segments.message_history_metadata(m.content)->>'inputId'))`;
  }
  async function locate(position: FlowHistoryPosition): Promise<Mark> {
    const {
      rows: [point],
    } = await sql<{
      physical: string;
      seq: string;
      ord: number;
      pos: string;
    }>`select * from visible_history_point(${tenant}::uuid,${session}::uuid,${JSON.stringify(position)}::jsonb)`.execute(
      db,
    );
    const range = ranges.find((r) => r.physical === point?.physical);
    if (!point || !range) throw gone();
    return { range, seq: point.seq, ordinal: point.ord, pos: point.pos };
  }
  const anchor = cursor ? await locate(cursor) : undefined;
  const cutoff = filters.stopAtPosition
    ? await locate(decodeFlowPosition(filters.stopAtPosition, session))
    : undefined;
  if (query.turnId) throw new ControlPlaneStoreError("invalid_request", "Use a message position");
  const before = direction === "before",
    order = before ? sql`desc` : sql`asc`;
  const compare = before ? (inclusive ? sql`<=` : sql`<`) : inclusive ? sql`>=` : sql`>`;
  const points: Point[] = [];
  let bytes = 0,
    more = false,
    following: string | undefined;
  for (const range of before ? [...ranges].reverse() : ranges) {
    if (
      anchor &&
      (before
        ? range.segment_no > anchor.range.segment_no
        : range.segment_no < anchor.range.segment_no)
    )
      continue;
    const seek =
      anchor?.range.segment_no === range.segment_no
        ? sql`and (m.commit_seq,m.ordinal,coalesce(m.source_offset,-1)) ${compare} (${anchor.seq}::bigint,${anchor.ordinal}::int,${anchor.pos ?? "-1"}::bigint)`
        : sql``;
    if (cutoff && range.segment_no > cutoff.range.segment_no) continue;
    const end =
      cutoff?.range.segment_no === range.segment_no
        ? sql`and (m.commit_seq,m.ordinal,coalesce(m.source_offset,-1))<=(${cutoff.seq}::bigint,${cutoff.ordinal},${cutoff.pos ?? "-1"}::bigint)`
        : sql``;
    const settled = filters.completedOnly
      ? sql`and exists(select from messages b where b.tenant_id=m.tenant_id and b.flow_id=m.flow_id and (b.role='pma.writer-seal' or (b.role='pma.late-seal' and b.content::jsonb->>'outcome'='cancelled'))
      and b.source_offset>=m.source_offset and b.content::jsonb->>'outcome' in ('completed','cancelled','failed','timed_out'))`
      : sql``;
    const limit = HISTORY_PAGE_RECORDS + 1 - points.length;
    // Limit each seek before combining it with the sparse frozen-draft stream.
    // Applying LIMIT only above the union can sort an entire long conversation.
    const candidates = (
      source: "messages" | "chat_frozen_history" | "native_tool_intents",
    ) => sql`select coalesce(m.entry_id,m.tool_task_id,0)::text as id,m.commit_seq as seq,m.ordinal,m.role,m.source_topic,m.source_partition,m.source_offset,
        m.assistant_entry_id::text as assistant,(case when m.role='user' and (pma_segments.message_history_metadata(m.content)->'inputDisplay') ? 'text' then 0 else octet_length(pma_segments.message_history_body(m.content)) end)
          +coalesce(octet_length((pma_segments.message_history_metadata(m.content)->'inputDisplay')::text),0) as bytes,
        coalesce((pma_segments.message_history_metadata(m.content)->'inputDisplay') ? 'initial',false) as initial from ${sql.table(source)} m where ${bounds(range, source === "chat_frozen_history" ? "frozen" : "native")} ${seek} ${end} ${settled}
      order by m.commit_seq ${order},m.ordinal ${order},m.source_offset ${order} limit ${limit}`;
    const { rows } = await sql<
      Omit<Point, "range"> & { visible_assistant: string | null }
    >`select p.*,h.input_id::text as opening_id,a.entry_id::text as visible_assistant,coalesce(octet_length(a.content),0) as proposal_bytes from (
      select * from ((${candidates("messages")}) union all (${candidates("chat_frozen_history")})
        ${range.through_position === null ? sql`union all (${candidates("native_tool_intents")})` : sql``}) bounded
      order by bounded.seq ${order},bounded.ordinal ${order},bounded.source_offset ${order} limit ${limit}
      ) p cross join lateral history_opening(${tenant}::uuid,${range.physical}::uuid,p.seq,p.ordinal) h left join lateral(select a.entry_id,a.content from messages a where p.assistant is not null and a.tenant_id=${tenant}::uuid and a.flow_id=${range.physical}::uuid
        and a.entry_id=p.assistant::bigint
        and a.entry_id between ${range.entry_lo}::bigint and ${range.entry_hi}::bigint and (a.commit_seq,a.ordinal)<=(${range.cut_seq}::bigint,${range.cut_ordinal}) limit 1) a on true
      order by p.seq ${order},p.ordinal ${order},p.source_offset ${order}`.execute(db);
    for (const row of rows) {
      const cost = row.bytes + row.proposal_bytes + 1024;
      if (!points.length && cost > HISTORY_PAGE_BYTES)
        throw new Error("History record exceeds the native presentation page boundary");
      if (
        points.length &&
        (bytes + cost > HISTORY_PAGE_BYTES || points.length >= HISTORY_PAGE_RECORDS)
      ) {
        more = true;
        following = row.opening_id;
        break;
      }
      points.push({ ...row, assistant: row.visible_assistant, range });
      bytes += cost;
    }
    if (more) break;
  }
  if (before) points.reverse();
  const { turns, positions, coverage } = await renderVisibleMessages(
    db,
    tenant,
    session,
    flow,
    points,
  );
  const ordered = [...turns.values()];
  const last = ordered.at(-1);
  if (last && !before && following === last.openingInputId) last.continuesAfter = true;
  return {
    turns: ordered,
    coverage,
    history: {
      before: positions[0] ?? token ?? null,
      after: positions.at(-1) ?? token ?? null,
      hasBefore: before ? more : Boolean(anchor),
      hasAfter: before ? Boolean(anchor) : more,
    } satisfies ConversationDetailResource["history"],
  };
}

async function renderVisibleMessages(
  db: Kysely<Database>,
  tenant: string,
  session: string,
  flow: string,
  points: Point[],
) {
  const openingIds = [...new Set(points.map((p) => p.opening_id))];
  const heads = openingIds.length
    ? (
        await sql<
          { opening_id: string; opening: Opening; created_at: Date } & Seal
        >`select coalesce((pma_segments.message_history_metadata(h.content)->>'inputId'),h.compact_request_id::text) as opening_id,(pma_segments.message_history_metadata(h.content)->'inputDisplay') as opening,
      b.content::jsonb->>'outcome' as outcome,coalesce(b.content::jsonb->>'eventSequence',covered.event_seq) as coverage,
      b.content::jsonb#>>'{terminal,type}' as event_type,b.content::jsonb#>'{terminal,payload}' as event_payload,
      b.content::jsonb->>'eventSequence' as event_seq,(b.content::jsonb->>'occurredAt')::timestamptz as event_time
      from unnest(${openingIds}::uuid[],${openingIds.map((id) => points.find((p) => p.opening_id === id)!.range.physical)}::uuid[]) k(id,src)
      join messages h on h.tenant_id=${tenant}::uuid and h.flow_id=k.src and (pma_segments.message_history_metadata(h.content)->'inputDisplay') ? 'initial' and
        ((pma_segments.message_history_metadata(h.content)->>'inputId')=k.id::text or h.compact_request_id=k.id)
      left join lateral(select b.content,b.source_offset from messages b where b.tenant_id=h.tenant_id and b.flow_id=h.flow_id
        and b.source_topic=h.source_topic and b.source_partition=h.source_partition and b.source_offset>=h.source_offset
        and (b.role='pma.writer-seal' or (b.role='pma.late-seal' and b.content::jsonb->>'outcome'='cancelled')) and b.content::jsonb->>'outcome'<>'worker_lost' order by b.source_offset limit 1) b on true
      left join lateral(select m.content::jsonb->>'eventSequence' as event_seq from messages m where m.tenant_id=h.tenant_id and m.flow_id=h.flow_id
        and b.source_offset is null and m.role='pma.writer-seal' and m.source_offset>=h.source_offset order by m.source_offset desc,m.ordinal desc nulls last limit 1) covered on true`.execute(
          db,
        )
      ).rows
    : [];
  const groups = new Map(heads.map((h) => [h.opening_id, h]));
  const bodies = points.length
    ? (
        await sql<{
          body: string | null;
          proposal: string | null;
          display: Opening | null;
          input: string | null;
          created: Date;
          task: string | null;
        }>`
    select case when m.role='user' and (pma_segments.message_history_metadata(m.content)->'inputDisplay') ? 'text' then null
      when m.role='pma.interrupted-text' then chat_frozen_text(m.tenant_id,m.flow_id,m.commit_seq,p.lo,p.hi,p.ceiling,m.content)
      else pma_segments.message_history_body(m.content) end as body,a.content as proposal,(pma_segments.message_history_metadata(m.content)->'inputDisplay') as display,(pma_segments.message_history_metadata(m.content)->>'inputId') as input,m.created_at as created,m.tool_task_id as task
    from unnest(${points.map((p) => p.range.physical)}::uuid[],${points.map((p) => p.seq)}::bigint[],${points.map((p) => p.ordinal)}::int[],${points.map((p) => p.assistant)}::bigint[],${points.map((p) => p.range.entry_lo)}::bigint[],${points.map((p) => p.range.entry_hi)}::bigint[],${points.map((p) => p.range.cut_seq)}::bigint[],${points.map((p) => p.source_offset)}::bigint[]) with ordinality p(flow,seq,ord,assistant,lo,hi,ceiling,pos,n)
    cross join lateral (select row.* from chat_history_records row where row.tenant_id=${tenant}::uuid and row.flow_id=p.flow
      and (row.commit_seq,row.ordinal)=(p.seq,p.ord) and row.source_offset is not distinct from p.pos limit 1) m
    left join lateral(select a.content from messages a where p.assistant is not null and a.tenant_id=${tenant}::uuid and a.flow_id=p.flow
      and a.entry_id=p.assistant limit 1) a on true order by n`.execute(db)
      ).rows
    : [];
  const turns = new Map<
    string,
    ConversationTurnResource & { transcript: ConversationTurnTranscriptResource }
  >();
  const positions: string[] = [];
  let coverage = 0;
  for (const [i, p] of points.entries()) {
    const h = groups.get(p.opening_id);
    if (!h) throw new Error("Visible message has no adopted opening");
    const d = bodies[i];
    if (!d) throw new Error("Visible history body missing in the read snapshot");
    const clipped =
      p.range.tail_coverage !== null && Number(p.range.through_position) === h.opening.position;
    const at = new Date(h.opening.acceptedAt).toISOString();
    const terminal =
      !clipped && h.event_type && h.event_seq !== null && h.event_time
        ? terminalMetadata({
            type: h.event_type,
            seq: h.event_seq,
            payload: h.event_payload,
            occurred_at: h.event_time,
          })
        : undefined;
    const through = clipped ? 0 : Number(h.coverage);
    const meta = terminal ?? {
      throughSequence: through,
      terminalSequence: null,
      stopReason: null,
      failure: null,
      cancellation: null,
      occurredAt: at,
    };
    if (p.range.physical === flow) coverage = Math.max(coverage, meta.throughSequence);
    const pos = encodeFlowPosition({
      version: 4,
      session,
      window: flow,
      source: p.range.physical,
      topic: p.source_topic,
      partition: p.source_partition,
      offset: p.source_offset,
      slot: p.ordinal,
    });
    positions.push(pos);
    const state = clipped
      ? "running"
      : h.outcome === "completed"
        ? "completed"
        : h.outcome === "cancelled"
          ? "cancelled"
          : h.outcome === "failed" || h.outcome === "timed_out"
            ? "failed"
            : "running";
    let group = turns.get(p.opening_id);
    if (!group) {
      group = {
        openingInputId: p.opening_id,
        ...(h.opening.source === "agent" ? { openingSource: "agent" as const } : {}),
        prompt: "",
        originSessionId: session,
        historyCursor: pos,
        mailboxPosition: Number(p.range.prior_positions) + h.opening.position,
        acceptedAt: at,
        state,
        ...(p.initial ? {} : { continuesBefore: true }),
        transcript: projectDurableTranscript([], meta),
      };
      if (h.opening.source === "command")
        group.operation = { kind: "compact", state: compactRunState(state, meta.stopReason) };
      turns.set(p.opening_id, group);
    }
    const entry =
      d.body === null
        ? { kind: "pi.user", model: [{ role: "user", content: d.display?.text }] }
        : JSON.parse(d.body);
    if (p.initial) {
      group.prompt =
        p.role === "pma.compact-request"
          ? ""
          : (d.display?.text ?? entry.model?.[0]?.content ?? "");
      if (d.display?.uploads?.length)
        group.uploads = parseUserUploads(d.display.uploads).map((upload) => ({
          ...upload,
          sessionId: session,
        }));
      if (d.display?.scheduledOrigin)
        group.scheduledOrigin = parseScheduledOrigin(d.display.scheduledOrigin);
      if (p.role === "pma.compact-request" && entry.instructions && group.operation)
        group.operation.instructions = entry.instructions;
      continue;
    }
    if (p.role === "pma.interrupted-text") {
      for (const block of entry.blocks) {
        group.transcript.items.push({
          kind: "text",
          interrupted: true,
          messageId: block.messageId,
          text: block.text,
          ...(block.phase ? { phase: block.phase } : {}),
          firstSequence: block.through,
          lastSequence: block.through,
          historyCursor: pos,
        });
      }
      continue;
    }
    const pending = p.role.startsWith("pma.");
    const humans = new Map<
      string,
      { inputId: string; text: string; uploads: ReturnType<typeof parseUserUploads> }
    >();
    if (d.input && d.display)
      humans.set(p.id, {
        inputId: d.input,
        text: d.display.text ?? entry.model[0].content,
        uploads: parseUserUploads(d.display.uploads ?? []).map((upload) => ({
          ...upload,
          sessionId: session,
        })),
      });
    const base = { seq: p.seq, fields: {}, committed_at: d.created };
    const rows: NativeHistoryRow[] = [];
    const proposalOnly = new Set<string>();
    const proposal = d.proposal ? JSON.parse(d.proposal) : undefined;
    if (proposal && p.assistant) {
      rows.push({ ...base, id: p.assistant, body: JSON.stringify({ value: proposal }) });
      proposalOnly.add(p.assistant);
    }
    const call = entry.nativeCallId ?? entry.callId;
    const args = pending
      ? proposal?.model?.[0]?.content?.find(
          (b: { type: string; id: string }) => b.type === "toolCall" && b.id === call,
        )?.arguments
      : undefined;
    rows.push({
      ...base,
      id: p.id,
      task_kind: d.task ? '"pi.tool"' : null,
      body: JSON.stringify({
        value: pending
          ? {
              kind: "pi.tool",
              input: { callId: call },
              state: {
                status: "running",
                checkpoint: { phase: "execute", arguments: entry.arguments ?? entry.args ?? args },
              },
            }
          : entry,
      }),
    });
    const shown = projectDurableTranscript(rows, meta, proposalOnly, humans, session);
    const transcript = group.transcript;
    for (const item of shown.items)
      transcript.items.push({
        ...item,
        ...(item.kind === "text" && entry.model?.[0]?.stopReason === "aborted"
          ? { interrupted: true as const }
          : {}),
        historyCursor: pos,
        ...(item.kind === "user" && d.display?.source === "agent"
          ? { source: "agent" as const }
          : {}),
        ...(item.kind === "user" && d.display?.scheduledOrigin
          ? { scheduledOrigin: parseScheduledOrigin(d.display.scheduledOrigin) }
          : {}),
      });
  }
  return { turns, positions, coverage };
}
