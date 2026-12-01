import { sql, type Kysely } from "kysely";
import type { Database } from "@pi-cloud/database";
import type { ConversationTreeEntryResource, NavigationChildren } from "@pi-cloud/protocol";

/** Page only adopted input Entries in this window's retained history. */
export async function placedInputNavigation(
  database: Kysely<Database>,
  schema: string,
  tenant: string,
  session: string,
  limit: number,
  before?: string,
  after?: string | null,
  around?: string,
) {
  async function read(before?: string, after?: string | null) {
    const order = after ? sql`asc` : sql`desc`;
    const { rows } = await sql<{
      entry_id: string;
      turn_id: string;
      source: "user" | "agent" | "schedule";
      preview: string;
      created_at: Date;
    }>`
    with own as (select flow_id from ${sql.id(schema, "sessions")} where tenant_id=${tenant}::uuid and id=${session}::uuid),
    ranges as (
      select flow_id physical,1::bigint source_lane,1::bigint entry_lo,null::bigint entry_hi,null::bigint cut_seq from own
      union all select source_flow,conversation_id,first_entry,last_entry,through_seq
        from ${sql.id(schema, "flow_segments")} g join own on g.destination_flow=own.flow_id where g.tenant_id=${tenant}::uuid
    )
    select page.* from ranges f
    cross join lateral (
      select m.entry_id, m.run_id as turn_id, m.input_display->>'source' as source,
        left(coalesce(nullif(coalesce(m.input_display->>'text',m.navigation_caption),''),m.input_display#>>'{uploads,0,name}',''),240) as preview,m.created_at
      from ${sql.id(schema, "messages")} m
      where m.tenant_id=${tenant}::uuid and m.pi_session_id=f.physical and m.conversation_id=f.source_lane
        and m.input_display is not null
        and (f.cut_seq is null or m.commit_seq<=f.cut_seq)
        and m.entry_id between greatest(coalesce(f.entry_lo,1),${after ?? 0}::bigint+1)
            and least(coalesce(f.entry_hi,9007199254740991),${before ?? "9007199254740992"}::bigint-1)
      order by m.entry_id ${order} limit ${limit + 1}
    ) page order by page.entry_id ${order} limit ${limit + 1}`.execute(database);
    return rows;
  }
  let ordered;
  let hasEarlier;
  let hasLater;
  if (around) {
    const older = await read((BigInt(around) + 1n).toString());
    const newer = await read(undefined, around);
    const left = Math.min(older.length, Math.max(Math.ceil(limit / 2), limit - newer.length));
    const right = Math.min(newer.length, limit - left);
    ordered = [...older.slice(0, left).reverse(), ...newer.slice(0, right)];
    hasEarlier = older.length > left;
    hasLater = newer.length > right;
  } else {
    const rows = await read(before, after);
    ordered = rows.slice(0, limit);
    if (!after) ordered.reverse();
    hasEarlier = after || rows.length > limit;
    hasLater = after ? rows.length > limit : before;
  }
  const entries: ConversationTreeEntryResource[] = ordered.map((r, n, all) => ({
    entryId: String(r.entry_id),
    parentEntryId: n ? String(all[n - 1]!.entry_id) : null,
    turnId: r.turn_id,
    role: "user",
    source: r.source,
    text: r.preview,
    finalAssistant: false,
    createdAt: r.created_at.toISOString(),
  }));
  return {
    entries,
    ...(hasEarlier && entries[0] ? { earlierEntryId: entries[0].entryId } : {}),
    ...(hasLater && entries.length
      ? { hasLaterEntries: true as const, laterEntryId: entries.at(-1)!.entryId }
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
