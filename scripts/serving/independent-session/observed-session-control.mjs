// Reuse the installed v64 business rules when the per-Session observer begins
// calling them. During the drained upgrade the old partition observer and the
// new caller have the same exact placement and terminal state transitions.
export async function installObservedSessionControl(db) {
  const definition = async (signature) =>
    (await db.query("select pg_get_functiondef($1::regprocedure) as ddl", [signature])).rows[0].ddl;
  const replace = (body, before, after) => {
    if (body.split(before).length !== 2) throw Error("Unexpected control settlement definition");
    return body.replace(before, after);
  };
  const input = await definition("settle_input_range(text,integer,bigint,bigint)");
  const shared = replace(
    input,
    "settle_input_range(src text, part integer, after_pos bigint, last_pos bigint)",
    "settle_session_inputs(src text, part integer, after_pos bigint, last_pos bigint, exact_t uuid, exact_f uuid, exact_ordinal integer)",
  );
  await db.query(
    replace(
      replace(
        shared,
        "and m.source_input_id is not null",
        `and m.source_input_id is not null
        and (exact_t is null or (m.tenant_id,m.flow_id,m.ordinal)=(exact_t,exact_f,exact_ordinal))`,
      ),
      "and compact_request_id is not null",
      `and compact_request_id is not null
      and (exact_t is null or (m.tenant_id,m.flow_id,m.ordinal)=(exact_t,exact_f,exact_ordinal))`,
    ),
  );
  await db.query(`create or replace function settle_input_range(src text,part integer,after_pos bigint,last_pos bigint)
    returns void language sql set search_path from current as $$
    select settle_session_inputs(src,part,after_pos,last_pos,null,null,null)
  $$`);

  const seals = await definition("settle_session_seals(text,integer,bigint,bigint,text,integer)");
  const afterPlacement = "perform settle_input_range(src,part,cutoff,b.source_offset);";
  const start = seals.indexOf(afterPlacement) + afterPlacement.length;
  const tail = "cutoff:=b.source_offset;\n  end loop;";
  const end = seals.indexOf(tail, start);
  if (start < afterPlacement.length || end < start)
    throw Error("Unexpected terminal settlement loop");
  const rules = seals
    .slice(start, end)
    .replace("cutoff:=b.source_offset; continue; end if;", "return; end if;")
    .replace(/cutoff:=b\.source_offset;\s+continue;/, "return;");
  if (/\b(cutoff|continue)\b/.test(rules))
    throw Error("Unexpected terminal settlement loop control");
  await db.query(`create function settle_session_terminal(src text,part integer,t uuid,s uuid,f uuid,pos bigint)
    returns void language plpgsql set search_path from current as $$
    declare b record; owner record; work record; result text; seal_id uuid;
    begin
      select role,tenant_id,flow_id,sealed_writer_id,content::jsonb as seal,source_offset,display_through
        into strict b from messages where tenant_id=t and flow_id=f and source_topic=src and source_partition=part
          and source_offset=pos and content::jsonb->>'sessionId'=s::text
          and (role='pma.history-prune' or sealed_writer_id is not null
            or (role='pma.late-seal' and content::jsonb->>'outcome'='cancelled'));
      ${rules}
    end $$`);
  // The legacy loop passes the same already selected fact until the role is
  // decommissioned. Both entry points go through one implementation.
  await db.query(
    seals.slice(0, start) +
      `
    perform settle_session_terminal(src,part,b.tenant_id,(b.seal->>'sessionId')::uuid,b.flow_id,b.source_offset);
    ` +
      seals.slice(end),
  );
}
