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
  decodeHistoryPosition,
  encodeHistoryPosition,
  type HistoryPosition,
} from "@pi-cloud/runtime-core/history-position";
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
  source_lane: string;
  entry_lo: string;
  entry_hi: string;
  cut_seq: string;
  prior_positions: string;
  through_position: string | null;
  tail_coverage: string | null;
  tail_turn: string | null;
};
type Point = {
  turn_id: string;
  id: string;
  seq: string;
  ordinal: number;
  role: string;
  assistant: string | null;
  bytes: number;
  proposal_bytes: number;
  initial: boolean;
  range: Range;
};
type Mark = { range: Range; turn_id: string; seq: string; ordinal: number };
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

export async function visibleMessagePage(
  db: Kysely<Database>,
  tenant: string,
  session: string,
  flow: string,
  query: ConversationHistoryQuery,
  filters: { completedOnly?: boolean; stopAtTurnId?: string },
) {
  const { rows: ranges } =
    await sql<Range>`select f.*, tail.run_id as tail_turn from chat_history_ranges(${tenant}::uuid,${session}::uuid) f
    left join messages tail on f.tail_coverage is not null and tail.tenant_id=${tenant}::uuid and tail.pi_session_id=f.physical
      and tail.conversation_id=f.source_lane and tail.entry_id=f.entry_hi order by f.segment_no`.execute(
      db,
    );
  const writable = ranges.at(-1);
  if (writable?.physical !== flow) throw gone();
  let cursor: HistoryPosition | undefined;
  const token = query.before ?? query.after ?? query.at;
  if (token) {
    try {
      cursor = decodeHistoryPosition(token, session);
    } catch {
      throw new ControlPlaneStoreError("invalid_request", "Invalid conversation history cursor");
    }
    if (cursor.flowId !== flow || cursor.originSessionId !== session) throw gone();
  }
  let direction = query.direction ?? (query.after ? "after" : "before");
  const inclusive = Boolean(query.at || query.turnId) && !query.direction;
  // All native coordinates are local to the original Flow. A branch orders its
  // frozen ranges first and the writable suffix last.
  function bounds(
    r: Range,
    keepSettledIntent = false,
    stream: "both" | "native" | "frozen" = "both",
  ) {
    const ordinary = sql`((m.entry_id between ${r.entry_lo}::bigint and ${r.entry_hi}::bigint and m.role not in ('system','pi.system'))
        or (m.role='pma.compact-request' and m.input_display ? 'initial')
        or (${r.through_position === null} and m.role in ('pma.tool-intent','pma.delegation','pma.bash-intent')
          and ${
            keepSettledIntent
              ? sql`true`
              : sql`(select true from messages z where z.tenant_id=m.tenant_id and z.pi_session_id=m.pi_session_id and z.conversation_id=m.conversation_id
            and z.tool_task_id=m.tool_task_id and z.role='toolResult' limit 1) is null`
          }))`;
    const frozen = sql`(m.role='pma.interrupted-text' and (m.commit_seq<${r.cut_seq}::bigint or ${r.tail_coverage}::bigint is null or m.display_through<=${r.tail_coverage}::bigint))`;
    const eligible =
      stream === "frozen"
        ? frozen
        : stream === "native"
          ? ordinary
          : sql`(${ordinary} or ${frozen})`;
    return sql`m.tenant_id=${tenant}::uuid and m.pi_session_id=${r.physical}::uuid and m.conversation_id=${r.source_lane}::bigint and m.commit_seq<=${r.cut_seq}::bigint and ${eligible}`;
  }
  async function locate(
    turn: string,
    mode: "first" | "last" | "anchor",
    physical?: string,
  ): Promise<Mark> {
    // Turn IDs are unique across Flows. Jump directly to the source and then
    // validate that the requested native coordinate is visible in this branch.
    if (!physical && ranges.length > 1) {
      const {
        rows: [source],
      } = await sql<{ flow: string }>`select pi_session_id as flow from messages where
        tenant_id=${tenant}::uuid and run_id=${turn}::uuid limit 1`.execute(db);
      if (!source) throw gone();
      physical = source.flow;
    }
    const range = physical ? ranges.find((r) => r.physical === physical) : ranges[0];
    if (!range) throw gone();
    let target = sql``;
    if (mode === "anchor") {
      if (query.entryId) target = sql`and m.entry_id=${query.entryId}::bigint`;
      else if (query.toolCallId) {
        const [kind, id] = query.toolCallId.split(":");
        target =
          kind === "task"
            ? sql`and m.tool_task_id=${id}::bigint`
            : sql`and m.entry_id=${id}::bigint`;
      } else if (cursor)
        target = sql`and (m.commit_seq,m.ordinal)=(${cursor.sequence}::bigint,${cursor.ordinal}::int)`;
    }
    if (cursor && mode === "anchor") {
      const {
        rows: [point],
      } = await sql<{
        seq: string;
        ordinal: number;
      }>`select m.commit_seq as seq,m.ordinal from chat_history_records m
        where ${bounds(range, true)} ${target} limit 1`.execute(db);
      if (!point) throw gone();
      return { ...point, turn_id: turn, range };
    }
    const order = mode === "last" || query.toolCallId ? sql`desc` : sql`asc`;
    const {
      rows: [row],
    } = await sql<{
      turn_id: string;
      seq: string;
      ordinal: number;
    }>`select m.run_id as turn_id,m.commit_seq as seq,m.ordinal
        from chat_history_records m where m.run_id=${turn}::uuid and ${bounds(range, !!cursor && mode === "anchor")} ${target}
        order by m.commit_seq ${order},m.ordinal ${order} limit 1`.execute(db);
    if (!row) throw gone();
    return { ...row, range };
  }
  let anchor: Mark | undefined;
  if (cursor) anchor = await locate(cursor.turnId, "anchor", cursor.storageId);
  else if (query.turnId) {
    anchor = await locate(query.turnId, "anchor");
    if (!query.entryId && !query.toolCallId) direction = "after";
  }
  const cutoff = filters.stopAtTurnId ? await locate(filters.stopAtTurnId, "last") : undefined;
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
    if (cutoff && range.segment_no > cutoff.range.segment_no) continue;
    const seek =
      anchor?.range.segment_no === range.segment_no
        ? sql`and (m.commit_seq,m.ordinal) ${compare} (${anchor.seq}::bigint,${anchor.ordinal}::int)`
        : sql``;
    const end =
      cutoff?.range.segment_no === range.segment_no
        ? sql`and (m.commit_seq,m.ordinal)<=(${cutoff.seq}::bigint,${cutoff.ordinal}::int)`
        : sql``;
    const settled = filters.completedOnly
      ? sql`and m.run_id is distinct from ${range.tail_turn}::uuid and exists(select from messages b
        where b.tenant_id=m.tenant_id and b.run_id=m.run_id and b.sealed_writer_id is not null and b.content::jsonb->>'outcome' in ('completed','failed','cancelled','timed_out'))`
      : sql``;
    const limit = HISTORY_PAGE_RECORDS + 1 - points.length;
    // Limit each seek before combining it with the sparse frozen-draft stream.
    // Applying LIMIT only above the union can sort an entire long conversation.
    const candidates = (
      frozen: boolean,
    ) => sql`select m.run_id as turn_id,coalesce(m.entry_id,m.tool_task_id,0)::text as id,m.commit_seq as seq,m.ordinal,m.role,
        m.assistant_entry_id::text as assistant,(case when m.role='user' and m.input_display ? 'text' then 0 else octet_length(m.content) end)
          +coalesce(octet_length(m.input_display::text),0) as bytes,
        coalesce(m.input_display ? 'initial',false) as initial from ${frozen ? sql`chat_frozen_history` : sql`messages`} m where ${bounds(range, false, frozen ? "frozen" : "native")} ${seek} ${end} ${settled}
      order by m.commit_seq ${order},m.ordinal ${order} limit ${limit}`;
    const { rows } = await sql<
      Omit<Point, "range"> & { visible_assistant: string | null }
    >`select p.*,a.entry_id::text as visible_assistant,coalesce(octet_length(a.content),0) as proposal_bytes from (
      select * from ((${candidates(false)}) union all (${candidates(true)})) bounded
      order by bounded.seq ${order},bounded.ordinal ${order} limit ${limit}
      ) p left join lateral(select a.entry_id,a.content from messages a where p.assistant is not null and a.tenant_id=${tenant}::uuid and a.pi_session_id=${range.physical}::uuid
        and a.conversation_id=${range.source_lane}::bigint and a.entry_id=p.assistant::bigint
        and a.entry_id between ${range.entry_lo}::bigint and ${range.entry_hi}::bigint and a.commit_seq<=${range.cut_seq}::bigint limit 1) a on true
      order by p.seq ${order},p.ordinal ${order}`.execute(db);
    for (const row of rows) {
      const cost = row.bytes + row.proposal_bytes + 1024;
      if (!points.length && cost > HISTORY_PAGE_BYTES)
        throw new Error("History record exceeds the native presentation page boundary");
      if (
        points.length &&
        (bytes + cost > HISTORY_PAGE_BYTES || points.length >= HISTORY_PAGE_RECORDS)
      ) {
        more = true;
        following = row.turn_id;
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
  if (last && (before ? anchor?.turn_id === last.turnId : following === last.turnId))
    last.continuesAfter = true;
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
  const turnIds = [...new Set(points.map((p) => p.turn_id))];
  const heads = turnIds.length
    ? (
        await sql<
          { run_id: string; opening: Opening; created_at: Date } & Seal
        >`select h.run_id,jsonb_build_object('source',h.input_display->'source','position',h.input_display->'position',
      'acceptedAt',h.input_display->'acceptedAt') as opening,
    b.content::jsonb->>'outcome' as outcome,covered.display_through as coverage,
    b.content::jsonb#>>'{terminal,type}' as event_type,b.content::jsonb#>'{terminal,payload}' as event_payload,
    b.display_through as event_seq,(b.content::jsonb->>'occurredAt')::timestamptz as event_time
    from messages h left join lateral(select b.content,b.display_through from messages b
      where b.tenant_id=h.tenant_id and b.pi_session_id=h.pi_session_id and b.source_topic=h.source_topic
      and b.source_partition=h.source_partition and b.source_offset>=h.source_offset and b.sealed_writer_id is not null
      and b.content::jsonb ? 'terminal' order by b.source_offset limit 1) b on true
    left join lateral(select display_through from messages m where m.tenant_id=h.tenant_id and m.run_id=h.run_id
      and m.display_through is not null order by m.display_through desc limit 1) covered on true
    where h.tenant_id=${tenant}::uuid and h.run_id=any(${turnIds}::uuid[]) and h.input_display ? 'initial'`.execute(
          db,
        )
      ).rows
    : [];
  const groups = new Map(heads.map((h) => [h.run_id, h]));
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
    select case when m.role='user' and m.input_display ? 'text' then null
      when m.role='pma.interrupted-text' then chat_frozen_text(m.tenant_id,m.pi_session_id,m.commit_seq,p.lo,p.hi,p.ceiling,m.content)
      else m.content end as body,a.content as proposal,m.input_display as display,m.source_input_id as input,m.created_at as created,m.tool_task_id as task
    from unnest(${points.map((p) => p.range.physical)}::uuid[],${points.map((p) => p.seq)}::bigint[],${points.map((p) => p.ordinal)}::int[],${points.map((p) => p.assistant)}::bigint[],${points.map((p) => p.range.entry_lo)}::bigint[],${points.map((p) => p.range.entry_hi)}::bigint[],${points.map((p) => p.range.cut_seq)}::bigint[]) with ordinality p(flow,seq,ord,assistant,lo,hi,ceiling,n)
    cross join lateral (select row.* from chat_history_records row where row.tenant_id=${tenant}::uuid and row.pi_session_id=p.flow
      and (row.commit_seq,row.ordinal)=(p.seq,p.ord) limit 1) m
    left join lateral(select a.content from messages a where p.assistant is not null and a.tenant_id=${tenant}::uuid and a.pi_session_id=p.flow
      and a.conversation_id=m.conversation_id and a.entry_id=p.assistant limit 1) a on true order by n`.execute(
          db,
        )
      ).rows
    : [];
  const turns = new Map<
    string,
    ConversationTurnResource & { transcript: ConversationTurnTranscriptResource }
  >();
  const positions: string[] = [];
  let coverage = 0;
  for (const [i, p] of points.entries()) {
    const h = groups.get(p.turn_id);
    if (!h) throw new Error("Visible message has no adopted opening");
    const d = bodies[i];
    if (!d) throw new Error("Visible history body missing in the read snapshot");
    const clipped = p.range.tail_turn === p.turn_id;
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
    const through = Number(clipped ? p.range.tail_coverage : h.coverage);
    const meta = terminal ?? {
      throughSequence: through,
      terminalSequence: null,
      stopReason: null,
      failure: null,
      cancellation: null,
      occurredAt: at,
    };
    if (p.range.physical === flow) coverage = Math.max(coverage, meta.throughSequence);
    const pos = encodeHistoryPosition({
      version: 2,
      sessionId: session,
      originSessionId: session,
      flowId: flow,
      storageId: p.range.physical,
      turnId: p.turn_id,
      sequence: Number(p.seq),
      ordinal: p.ordinal,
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
    let group = turns.get(p.turn_id);
    if (!group) {
      group = {
        runId: p.turn_id,
        turnId: p.turn_id,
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
      turns.set(p.turn_id, group);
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
      if (d.display?.uploads?.length) group.uploads = parseUserUploads(d.display.uploads);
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
        uploads: parseUserUploads(d.display.uploads ?? []),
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
        historyCursor: pos,
        ...(item.kind === "user" && d.display?.scheduledOrigin
          ? { scheduledOrigin: parseScheduledOrigin(d.display.scheduledOrigin) }
          : {}),
      });
  }
  return { turns, positions, coverage };
}
