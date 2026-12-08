import assert from "node:assert/strict";
import { Kysely, PostgresDialect, sql } from "kysely";
import { restoreForkPrefix } from "./session-prefix.mjs";
export class SegmentHistoryReader {
  constructor(pool, independent = false) {
    this.independent = independent;
    this.db = new Kysely({ dialect: new PostgresDialect({ pool }) });
    this.pool = pool;
  }
  async session(tx, t, id) {
    return (
      await sql`select * from sessions where tenant_id=${t}::uuid and id=${id}::uuid for share`.execute(
        tx,
      )
    ).rows[0];
  }
  async readPage(
    tx,
    t,
    s,
    limit,
    cursor,
    floor = 1,
    { coordinatesOnly = false, marker = false, modelContext = false, onRange } = {},
  ) {
    assert(Number.isSafeInteger(limit) && limit > 0, "Invalid page size");
    if (cursor) assert(cursor.flow === s.flow_id, "History cursor is obsolete");
    const independent = this.independent || this.inputs;
    const local = 2147483647;
    const rows = [];
    let segment = cursor?.segment ?? local;
    while (segment > 0 && rows.length < limit) {
      const range =
        segment === local
          ? {
              source_flow: s.flow_id,
              conversation_id: 1,
              first_entry: 1,
              entry_hi: Number.MAX_SAFE_INTEGER,
              through_seq: Number.MAX_SAFE_INTEGER,
              segment_no: local,
            }
          : (
              await sql`select * ${independent ? sql`` : sql`,last_entry as entry_hi`} from flow_segments where tenant_id=${t}::uuid and destination_flow=${s.flow_id}::uuid
             and segment_no<=${segment} order by segment_no desc limit 1`.execute(tx)
            ).rows[0];
      if (!range) break;
      onRange?.(range);
      const before = cursor?.segment === range.segment_no ? cursor.entry : null;
      // Native Stop can expose a virtual Pi entry in this view. A Fork at the
      // interrupted text imports its own reserved ID below. Keep earlier virtual
      // entries only when they were already inside the inherited native range.
      const virtualBound =
        modelContext && independent && range.cut_offset != null
          ? sql`and (role<>'pma.interrupted-text-context' or
             (entry_id<=(select entry_hi from flow_segment_ranges where tenant_id=${t}::uuid
               and destination_flow=${s.flow_id}::uuid and segment_no=${range.segment_no})
              and (${range.interrupted_entry_id == null} or source_offset<${String(range.cut_offset)}::bigint)))`
          : sql``;
      const body =
        marker && !independent
          ? sql`,context_head`
          : coordinatesOnly
            ? sql``
            : independent
              ? sql`,message_history_body(content) as content`
              : sql`,content`;
      const markers = independent
        ? sql`role in ('pi.compaction','pi.reset')`
        : sql`context_head is not null`;
      const page =
        await sql`select entry_id,commit_seq,ordinal${body} from ${modelContext && (this.independent || this.inputs) ? sql`model_context_entries` : sql`message_entries`}
        where tenant_id=${t}::uuid and flow_id=${range.source_flow}::uuid
        ${independent ? sql`` : sql`and conversation_id=${range.conversation_id}`}
        and entry_id is not null ${marker ? sql`and ${markers}` : sql``}
        and entry_id>=${Math.max(floor, Number(range.first_entry))}
        ${independent && range.cut_offset != null ? sql`and source_topic=${range.cut_topic} and source_partition=${range.cut_partition} and (source_offset,ordinal)<=(${String(range.cut_offset)}::bigint,${range.through_ordinal}::int)` : sql`and entry_id<=${range.entry_hi}`}
        ${virtualBound} ${independent ? sql`` : sql`and (commit_seq,ordinal)<=(${range.through_seq}::bigint,${range.through_ordinal ?? 2147483647}::int)`} ${before == null ? sql`` : sql`and entry_id<${before}`}
        order by entry_id desc limit ${limit - rows.length}`.execute(tx);
      for (const r of page.rows)
        rows.push({
          ...r,
          sourceFlow: range.source_flow,
          lane: independent ? 1 : Number(range.conversation_id),
          selectedAnswer:
            range.cut_offset != null &&
            Number(r.commit_seq) === Number(range.through_seq) &&
            r.ordinal === range.through_ordinal,
          cursor: { flow: s.flow_id, segment: range.segment_no, entry: r.entry_id },
        });
      if (segment === local) segment = local - 1;
      else segment = range.segment_no - 1;
    }
    return rows;
  }
  async contextFloor(tx, t, s, cursor) {
    const [head] = await this.readPage(tx, t, s, 1, cursor, 1, { marker: true });
    if (head && (this.independent || this.inputs)) return Number(JSON.parse(head.content).head);
    return Number(head?.context_head ?? 1);
  }
  async coldRecords(tx, t, s, inheritedOnly = false, onReadBytes, minimum = 1) {
    let receivedBytes = 0;
    const records = [];
    const frozen = new Set();
    let cursor = inheritedOnly ? { flow: s.flow_id, segment: 2147483646 } : null;
    const floor = minimum > 1 ? minimum : await this.contextFloor(tx, t, s, cursor);
    for (;;) {
      const rows = await this.readPage(tx, t, s, 64, cursor, floor, {
        modelContext: true,
        onRange: (r) => {
          if (r.interrupted_entry_id != null && Number(r.interrupted_entry_id) >= floor)
            frozen.add(r.source_flow);
        },
      });
      for (const row of rows) {
        const bytes = Buffer.byteLength(row.content);
        receivedBytes += bytes;
        const entry = JSON.parse(row.content);
        if (entry.id < floor) continue;
        const { byTaskId, ...value } = entry;
        if (
          row.selectedAnswer &&
          entry.kind === "pi.assistant" &&
          value.model?.[0]?.stopReason === "aborted"
        ) {
          const body = value.model[0].content
            .filter((b) => b.type === "text" && b.text)
            .map((b) => ({ type: "text", text: b.text }));
          if (body.length) {
            body.at(-1).text += "\n\n[Reply interrupted]";
            const { api, provider, model, timestamp, usage } = value.model[0];
            value.model = [
              {
                role: "assistant",
                api,
                provider,
                model,
                timestamp,
                usage,
                content: body,
                stopReason: "stop",
              },
            ];
          }
        }
        records.push({
          entry: { ...value, conversationId: 1 },
          seq: Number(row.commit_seq),
          bytes,
        });
      }
      if (rows.length < 64 || Number(rows.at(-1).entry_id) <= floor) break;
      cursor = rows.at(-1).cursor;
    }
    records.reverse();
    const pins = frozen.size
      ? (
          await sql`select g.interrupted_entry_id as id,g.through_seq as seq,m.created_at,m.content
      from flow_segments g join messages m on m.tenant_id=g.tenant_id and m.flow_id=g.source_flow
        and (m.source_topic,m.source_partition,m.source_offset)=(g.cut_topic,g.cut_partition,g.cut_offset)
        and m.role='pma.interrupted-text' where g.tenant_id=${t}::uuid and g.destination_flow=${s.flow_id}::uuid
        and g.source_flow=any(${[...frozen]}::uuid[]) and g.interrupted_entry_id>=${floor} order by g.segment_no`.execute(
            tx,
          )
        ).rows
      : [];
    for (const pin of pins) {
      const blocks = JSON.parse(pin.content).blocks;
      const text = blocks.map((b) => b.text).join("");
      // A read-only context contribution gets a reserved ID in the child. No
      // provider completion, usage receipt or copy of the parent body is written.
      const message = {
        role: "assistant",
        content: [{ type: "text", text: text + "\n\n[Reply interrupted]" }],
        provider: "pi-cloud",
        api: "openai-responses",
        model: "interrupted-history",
        timestamp: pin.created_at.getTime(),
        stopReason: "stop",
        usage: {
          input: 0,
          output: 0,
          cacheRead: 0,
          cacheWrite: 0,
          totalTokens: 0,
          cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
        },
      };
      const entry = {
        id: Number(pin.id),
        conversationId: 1,
        kind: "pi-cloud.interrupted-text-context",
        model: [message],
      };
      const bytes = Buffer.byteLength(JSON.stringify(entry));
      receivedBytes += bytes;
      records.push({ entry, seq: Number(pin.seq), bytes });
    }
    if (pins.length) records.sort((a, b) => a.entry.id - b.entry.id);
    onReadBytes?.(receivedBytes);
    return records;
  }
  async contextPrefix(t, id, inheritedOnly = false, onReadBytes, minimum = 1) {
    return this.db
      .transaction()
      .setIsolationLevel("repeatable read")
      .execute(async (tx) => {
        const s = await this.session(tx, t, id);
        assert(s, "Unknown Fork session");
        return this.coldRecords(tx, t, s, inheritedOnly, onReadBytes, minimum);
      });
  }
  async cachedFork(tx, t, s, cache) {
    const { rows: ranges } =
      await sql`select g.source_flow,g.first_entry,g.entry_hi,g.through_seq,g.interrupted_entry_id,g.cut_offset,h.cache_version
      from flow_segment_ranges g left join lateral (
        select segment_cache_version(r.tenant_id,r.id,r.state::text,r.output_seal_id,r.output_seal_offset) as cache_version from turns r where r.tenant_id=g.tenant_id and r.flow_id=g.source_flow
          and r.state in ('completed','cancelled') and r.output_sealed_at is not null order by r.mailbox_position desc limit 1
      ) h on true where g.tenant_id=${t}::uuid and g.destination_flow=${s.flow_id}::uuid order by g.segment_no desc`.execute(
        tx,
      );
    if (!ranges.length || ranges.some((g) => g.interrupted_entry_id != null)) return;
    const sources = new Map();
    let diskBytes = 0;
    for (const [i, range] of ranges.entries()) {
      // An intact parent Fork can already contain a grandparent's prefix.
      if (sources.has(range.source_flow)) continue;
      const clip = {
        first: Number(range.first_entry),
        last: Number(range.entry_hi),
        through: Number(range.through_seq),
        ancestorLast:
          i === 0 ? ranges.slice(1).reduce((n, g) => Math.max(n, Number(g.entry_hi)), 0) : 0,
      };
      if (!range.cache_version) return;
      const hit = await cache.sourceSnapshot(t, range.source_flow, range.cache_version, clip);
      if (!hit) return;
      diskBytes += hit.diskReadBytes ?? 0;
      sources.set(
        range.source_flow,
        new Map(
          hit.records
            .filter(
              (r) => r.entry.id >= clip.first && r.entry.id <= clip.last && r.seq <= clip.through,
            )
            .map((r) => [r.entry.id, r]),
        ),
      );
      if (clip.ancestorLast && hit.inherited.length) {
        const { rows: ancestry } =
          await sql`select source_flow,first_entry,entry_hi,through_seq from flow_segment_ranges
          where tenant_id=${t}::uuid and destination_flow=${range.source_flow}::uuid`.execute(tx);
        for (const r of hit.inherited) {
          const matches = ancestry.filter(
            (a) =>
              r.entry.id >= Number(a.first_entry) &&
              r.entry.id <= Number(a.entry_hi) &&
              r.seq <= Number(a.through_seq),
          );
          if (matches.length !== 1) continue;
          const source = matches[0].source_flow;
          if (!sources.has(source)) sources.set(source, new Map());
          sources.get(source).set(r.entry.id, r);
        }
      }
    }
    // PG selects exactly the authorized immutable coordinates, including the
    // commit ceiling. A partial snapshot never supplies a partial Pi context.
    const records = [];
    let cursor;
    const floor = await this.contextFloor(tx, t, s, cursor);
    for (;;) {
      const rows = await this.readPage(tx, t, s, 64, cursor, floor, { coordinatesOnly: true });
      for (const row of rows) {
        const id = Number(row.entry_id);
        if (id < floor) continue;
        const r = sources.get(row.sourceFlow)?.get(id);
        if (!r || r.seq !== Number(row.commit_seq) || r.entry.conversationId !== row.lane) return;
        if (row.selectedAnswer && r.entry.model?.[0]?.stopReason === "aborted") return;
        const { byTaskId, ...entry } = r.entry;
        records.push({ entry: { ...entry, conversationId: 1 }, seq: r.seq, bytes: r.bytes });
      }
      if (rows.length < 64 || Number(rows.at(-1).entry_id) <= floor) break;
      cursor = rows.at(-1).cursor;
    }
    return { records: records.reverse(), diskBytes };
  }
  async hydrate(t, id, store, onPrefix, cache) {
    return this.db
      .transaction()
      .setIsolationLevel("repeatable read")
      .execute(async (tx) => {
        const s = await this.session(tx, t, id);
        assert(s, "Unknown Fork session");
        let received = 0;
        const hit = cache?.hasSnapshots ? await this.cachedFork(tx, t, s, cache) : undefined;
        const records =
          hit?.records ??
          (await this.coldRecords(tx, t, s, false, (bytes) => {
            received = bytes;
          }));
        onPrefix?.(records, received, hit);
        if (!records.length) return 0;
        const {
          rows: [base],
        } = await sql`select f.native_id_floor,a.content,w.state from flows f
        left join lateral fork_agent_at(f.tenant_id,f.flow_id,1,9223372036854775807) a on true
        left join conversation_worlds w on w.tenant_id=f.tenant_id and w.pi_session_id=f.flow_id and w.conversation_id=1
        where f.tenant_id=${t}::uuid and f.flow_id=${s.flow_id}::uuid`.execute(tx);
        restoreForkPrefix(
          store,
          records,
          base.content == null ? null : JSON.parse(base.content),
          base.state,
          Number(base.native_id_floor),
        );
        return records.length;
      });
  }
}
