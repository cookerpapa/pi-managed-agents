import {
  encodeFlowPosition,
  decodeFlowPosition,
} from "@pi-cloud/runtime-core/flow-history-position";
import { ControlPlaneStoreError } from "./control-plane-store-error.ts";
import { sql, type Kysely } from "kysely";
import type { Database } from "@pi-cloud/database";
import type { ConversationTreeEntryResource, NavigationChildren } from "@pi-cloud/protocol";

function inputPreview(original: string | null, body: string, upload: string | null): string {
  const value = original ?? JSON.parse(body).model?.[0]?.content;
  const text =
    typeof value === "string"
      ? value
      : Array.isArray(value)
        ? value
            .filter((part) => part.type === "text")
            .map((part) => part.text)
            .join("\n")
        : "";
  return (text || upload || "").slice(0, 240).replace(/[\u0000\uD800-\uDFFF]/gu, "\uFFFD");
}

/** Page only adopted input Entries in this window's retained history. */
export async function placedInputNavigation(
  database: Kysely<Database>,
  schema: string,
  tenant: string,
  session: string,
  limit: number,
  window: string,
  before?: string,
  after?: string | null,
  around?: string,
  aroundPosition?: string,
  beforePosition?: string,
  afterPosition?: string,
) {
  let target: { segment_no: number; seq: string; ord: number } | undefined;
  const token = aroundPosition ?? beforePosition ?? afterPosition;
  if (token) {
    let decoded;
    try {
      decoded = decodeFlowPosition(token, session);
    } catch {
      throw new ControlPlaneStoreError("invalid_request", "Invalid navigation position");
    }
    const point = await sql<{
      segment_no: number;
      seq: string;
      ord: number;
    }>`select segment_no,seq,ord from ${sql.id(schema, "visible_history_point")}(${tenant}::uuid,${session}::uuid,${JSON.stringify(decoded)}::jsonb)`.execute(
      database,
    );
    target = point.rows[0];
    if (!target) throw new ControlPlaneStoreError("not_found", "Navigation history changed");
  }
  async function read(before?: string, after?: string | null, newer = false) {
    const order = after || newer ? sql`asc` : sql`desc`;
    const { rows } = await sql<{
      entry_id: string;
      opening_id: string;
      flow: string;
      topic: string;
      part: number;
      pos: string;
      seq: string;
      ordinal: number;
      source: "user" | "agent" | "schedule";
      body: string;
      original: string | null;
      upload: string | null;
      created_at: Date;
    }>`
    with ranges as (select * from ${sql.id(schema, "web_history_ranges")}(${tenant}::uuid,${session}::uuid))
    select f.segment_no,page.* from ranges f
    cross join lateral (
      select m.entry_id, h.input_id as opening_id, m.flow_id as flow,m.source_topic topic,m.source_partition part,m.source_offset::text pos,m.commit_seq as seq,m.ordinal, meta.display->>'source' as source,
        m.content as body,meta.display->>'text' as original,meta.display#>>'{uploads,0,name}' as upload,m.created_at
      from ${sql.id(schema, "messages")} m cross join lateral ${sql.id(schema, "history_opening")}(m.tenant_id,m.flow_id,m.commit_seq,m.ordinal) h
      cross join lateral (select ${sql.id(schema, "message_history_metadata")}(m.content) as content) payload
      cross join lateral (select payload.content->'inputDisplay' as display,payload.content->>'inputId' as input) meta
      where m.tenant_id=${tenant}::uuid and m.flow_id=f.physical
        and m.role='user' and meta.display is not null and ${sql.id(schema, "observed_agent_input")}(m.tenant_id,m.flow_id,m.source_topic,m.source_partition,m.source_offset,meta.display,meta.input)
        and (m.commit_seq,m.ordinal)<=(f.cut_seq,f.cut_ordinal)
        and m.entry_id between greatest(coalesce(f.entry_lo,1),${after ?? 0}::bigint+1)
            and least(coalesce(f.entry_hi,9007199254740991),${before ?? "9007199254740992"}::bigint-1)
      ${target ? sql`and (f.segment_no,m.commit_seq,m.ordinal) ${newer ? sql`>` : beforePosition ? sql`<` : sql`<=`} (${target.segment_no},${target.seq}::bigint,${target.ord})` : sql``}
      order by m.commit_seq ${order},m.ordinal ${order} limit ${limit + 1}
    ) page order by f.segment_no ${order},page.seq ${order},page.ordinal ${order} limit ${limit + 1}`.execute(
      database,
    );
    return rows;
  }
  let ordered;
  let hasEarlier;
  let hasLater;
  if (around || aroundPosition) {
    const older = await read(around ? (BigInt(around) + 1n).toString() : undefined);
    const newer = await read(undefined, around, true);
    const left = Math.min(older.length, Math.max(Math.ceil(limit / 2), limit - newer.length));
    const right = Math.min(newer.length, limit - left);
    ordered = [...older.slice(0, left).reverse(), ...newer.slice(0, right)];
    hasEarlier = older.length > left;
    hasLater = newer.length > right;
  } else {
    const rows = await read(before, after, !!afterPosition);
    ordered = rows.slice(0, limit);
    if (!after && !afterPosition) ordered.reverse();
    hasEarlier = after || afterPosition || rows.length > limit;
    hasLater = after || afterPosition ? rows.length > limit : before || beforePosition;
  }
  const entries: ConversationTreeEntryResource[] = ordered.map((r, n, all) => ({
    entryId: String(r.entry_id),
    parentEntryId: n ? String(all[n - 1]!.entry_id) : null,
    openingInputId: r.opening_id,
    position: encodeFlowPosition({
      version: 4,
      session,
      window,
      source: r.flow,
      topic: r.topic,
      partition: r.part,
      offset: r.pos,
      slot: r.ordinal,
    }),
    role: "user",
    source: r.source,
    text: inputPreview(r.original, r.body, r.upload),
    finalAssistant: false,
    createdAt: r.created_at.toISOString(),
  }));
  return {
    entries,
    ...(hasEarlier && entries[0]
      ? { earlierEntryId: entries[0].entryId, earlierPosition: entries[0].position! }
      : {}),
    ...(hasLater && entries.length
      ? {
          hasLaterEntries: true as const,
          laterEntryId: entries.at(-1)!.entryId,
          laterPosition: entries.at(-1)!.position!,
        }
      : {}),
  };
}

/** One index probe per input on the visible page, independent of family size. */
export async function childrenAtInputs(
  db: Kysely<Database>,
  schema: string,
  tenant: string,
  parent: string,
  entries: string[],
  limit: number,
  after?: string,
) {
  const pages = new Map<string, NavigationChildren>();
  if (!entries.length) return pages;
  const cursor = after?.split(".");
  const { rows } = await sql<{
    entry: string;
    id: string;
    agent_name: string;
    cursor: string;
  }>`select a.entry::text,child.id,child.agent_name,
    concat_ws('.',child.parent_call_seq,child.parent_call_entry,child.parent_call_block) as cursor
    from unnest(${entries}::bigint[]) a(entry) cross join lateral (
      select id,agent_name,parent_call_seq,parent_call_entry,parent_call_block from ${sql.id(schema, "sessions")}
      where tenant_id=${tenant}::uuid and parent_session_id=${parent}::uuid and parent_input_entry=a.entry
      ${cursor ? sql`and (parent_call_seq,parent_call_entry,parent_call_block)>(${cursor[0]}::bigint,${cursor[1]}::bigint,${cursor[2]}::bigint)` : sql``}
      order by parent_call_seq,parent_call_entry,parent_call_block limit ${limit + 1}
    ) child order by a.entry,child.parent_call_seq,child.parent_call_entry,child.parent_call_block`.execute(
    db,
  );
  let lastCursor = "";
  for (const row of rows) {
    const page = pages.get(row.entry) ?? { items: [] };
    if (page.items.length === limit) page.next = lastCursor;
    else page.items.push({ sessionId: row.id, name: row.agent_name });
    pages.set(row.entry, page);
    lastCursor = row.cursor;
  }
  return pages;
}
