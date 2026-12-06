import { readFile } from "node:fs/promises";
import { encodeFlowPosition } from "@pi-cloud/runtime-core/flow-history-position";
import { publicProjection, workspaceSessionTargets } from "./merge-sessions.mjs";

// PostgreSQL cannot remove output columns with CREATE OR REPLACE VIEW. Replay
// the surviving ACLs and options inside the same drained schema transaction.
async function viewPermissions(c, name, removed) {
  const {
    rows: [acl],
  } = await c.query(
    `with v as(select * from pg_class where oid=$1::regclass), permissions as (
    select null::name col,p.* from v cross join lateral aclexplode(coalesce(v.relacl,acldefault('r',v.relowner))) p
    union all select a.attname,p.* from v join pg_attribute a on a.attrelid=v.oid cross join lateral aclexplode(a.attacl) p
      where a.attnum>0 and not a.attisdropped and not a.attname=any($2::text[]))
    select format('alter view %s owner to %I',v.oid::regclass,pg_get_userbyid(v.relowner)) owner,
    (select array_agg(format('alter view %s set (%I=%L)',v.oid::regclass,option_name,option_value)) from pg_options_to_table(v.reloptions)) options,
    (select array_agg(format('grant %s%s on %s to %s%s',privilege_type,case when col is null then '' else format(' (%I)',col) end,
      v.oid::regclass,case when grantee=0 then 'PUBLIC' else quote_ident(pg_get_userbyid(grantee)) end,
      case when is_grantable then ' with grant option' else '' end)) from permissions) grants from v`,
    [name, removed],
  );
  return acl;
}
async function restoreViewPermissions(c, acl) {
  await c.query(acl.owner);
  for (const q of [...(acl.options ?? []), ...(acl.grants ?? [])]) await c.query(q);
}
async function replaceView(c, name, removed, viewSql) {
  const acl = await viewPermissions(c, name, removed);
  await c.query("drop view " + name + " restrict");
  await c.query("create view " + name + " as " + viewSql);
  await restoreViewPermissions(c, acl);
}
async function definition(c, name) {
  const {
    rows: [r],
  } = await c.query(
    "select pg_get_functiondef(oid) ddl from pg_proc where pronamespace=current_schema()::regnamespace and proname=$1",
    [name],
  );
  if (!r) throw Error("Missing installed history function " + name);
  return r.ddl;
}
function change(s, a, b) {
  if (!s.includes(a)) throw Error("Unexpected installed history SQL: " + a);
  return s.replaceAll(a, b);
}
// Some development-era receipts predate opaque positions. Translate only
// verifiable coordinates; the original key, digest and result always survive.
async function migrateReceiptPositions(c, table, sessionCol, turnCol, entryCol, positionCol) {
  for (;;) {
    const { rows } =
      await c.query(`select o.tenant_id,o.${sessionCol} as session,o.idempotency_key as key,
       coalesce(edit.old_flow_id,s.flow_id) as window,m.flow_id as source,m.source_topic as topic,
       m.source_partition as partition,m.source_offset::text as offset,m.ordinal as slot
      from public.${table} o join turns w on w.tenant_id=o.tenant_id and w.id=o.${turnCol}
      join messages m on m.tenant_id=w.tenant_id and m.flow_id=w.flow_id and m.entry_id=case when o.${entryCol} ~ '^[1-9][0-9]{0,15}$' then o.${entryCol}::bigint end
      left join sessions s on s.tenant_id=o.tenant_id and s.id=o.${sessionCol}
      left join lateral(select old_flow_id from session_history_edits e where e.tenant_id=o.tenant_id and e.session_id=o.${sessionCol}
        and (${table === "conversation_prune_operations" ? "e.operation_key=o.idempotency_key or " : ""}e.changed_at>=o.created_at)
        order by ${table === "conversation_prune_operations" ? "(e.operation_key=o.idempotency_key) desc," : ""} e.changed_at,e.old_flow_id limit 1) edit on true
      where o.${positionCol} is null and m.source_offset is not null and coalesce(edit.old_flow_id,s.flow_id) is not null limit 256`);
    if (!rows.length) return;
    const positions = rows.map((r) => encodeFlowPosition({ version: 4, ...r }));
    await c.query(
      `update public.${table} o set ${positionCol}=p.token, ${turnCol}=null,${entryCol}=null
      from unnest($1::uuid[],$2::uuid[],$3::text[],$4::text[]) p(t,s,k,token)
      where o.tenant_id=p.t and o.${sessionCol}=p.s and o.idempotency_key=p.k`,
      [rows.map((r) => r.tenant_id), rows.map((r) => r.session), rows.map((r) => r.key), positions],
    );
  }
}
export async function installReviewedHistory(c, { serving = true } = {}) {
  await c.query(await readFile(new URL("./reviewed-history.sql", import.meta.url), "utf8"));
  if (serving) await c.query("grant select on flow_segment_ranges to pma_history_projector");
  for (const name of [
    "chat_history_ranges",
    "flow_read_ranges",
    "message_root_ranges",
    ...(serving ? ["observe_history_prune"] : []),
  ]) {
    let s = await definition(c, name);
    s = change(s, "flow_segments g", "flow_segment_ranges g");
    s = s.replaceAll("g.last_entry", "g.entry_hi").replaceAll("p.last_entry", "p.entry_hi");
    if (name === "flow_read_ranges") s = s.replaceAll("last_entry", "entry_hi");
    await c.query(s);
  }
  let s = await definition(c, "pin_web_position");
  const maxId = s.indexOf("  -- The largest visible native ID"),
    afterMax = s.indexOf("  if last_id is null", maxId);
  if (maxId < 0 || afterMax < 0) throw Error("Unknown installed Pi allocation query");
  s =
    s.slice(0, maxId) +
    `  last_id:=point.entry;
  if last_id is null then
    select m.entry_id into last_id from messages m where m.tenant_id=t and m.flow_id=point.physical and m.conversation_id=1
      and m.entry_id is not null and m.source_topic=point.topic and m.source_partition=point.part
      and (m.source_offset,m.ordinal)<=(point.pos,point.ord) order by m.source_offset desc,m.ordinal desc limit 1;
  end if;
` +
    s.slice(afterMax);
  s =
    s.slice(0, s.indexOf("  perform freeze_flow_segments")) +
    `  perform freeze_source_segments(t,own.flow_id,dest,point.physical,1,point.seq,(opening.metadata->>'position')::bigint,null,point.ord,point.topic,point.part,point.pos,
    case when point.role='pma.interrupted-text' then reserved end);
  return last_id;
end $function$`;
  await c.query(s);
  s = await definition(c, "pin_request_prefix");
  s = change(
    s,
    "m.ordinal,f.cut_seq",
    "m.ordinal,m.source_topic,m.source_partition,m.source_offset,f.cut_seq",
  );
  s = change(
    s,
    "where m.commit_seq<=coalesce(publication,m.commit_seq);",
    "where m.commit_seq<=coalesce(publication,m.commit_seq) and (m.commit_seq,m.ordinal)<=(f.cut_seq,f.cut_ordinal);",
  );
  s = change(s, "least(coalesce(publication,point.commit_seq),point.cut_seq)", "point.commit_seq");
  s = change(
    s,
    "perform freeze_flow_segments(t,own,dest,point.flow_id,lane,anchor,last_seq,coalesce((point.metadata->>'position')::bigint,1),least(coverage,point.tail_coverage));",
    "perform freeze_source_segments(t,own,dest,point.flow_id,lane,last_seq,coalesce((point.metadata->>'position')::bigint,1),least(coverage,point.tail_coverage),point.ordinal,point.source_topic,point.source_partition,point.source_offset,null);",
  );
  await c.query(s);
  if (serving) {
    s = await definition(c, "prepare_history_prune");
    s = change(
      s,
      "prepare_history_prune(r history_prune_requests)",
      "prepare_history_prune(r history_prune_requests, point jsonb)",
    );
    s = change(s, "r.new_flow,r.address", "r.new_flow,point");
    const join = s.indexOf("select from turns w join flow_segments"),
      end = s.indexOf("\n    union all select", join);
    if (join < 0 || end < 0) throw Error("Unexpected child pruning membership");
    s =
      s.slice(0, join) +
      `select from flow_segments g join messages call on call.tenant_id=g.tenant_id and call.flow_id=g.source_flow
        and call.entry_id=c.parent_call_entry and call.conversation_id=g.conversation_id
      where g.tenant_id=r.tenant_id and g.destination_flow=r.new_flow and g.source_flow=c.parent_call_flow_id
        and call.source_topic=g.cut_topic and call.source_partition=g.cut_partition and call.entry_id>=g.first_entry
        and (call.source_offset,call.ordinal)<=(g.cut_offset,g.through_ordinal))` +
      s.slice(end);
    await c.query(s);
    s = await definition(c, "reserve_history_prune");
    s = change(s, "generation,anchor,address)", "generation,anchor)");
    s = change(s, "epoch,anchor_token,point)", "epoch,anchor_token)");
    await c.query(
      change(s, "prepare_history_prune(request)", "prepare_history_prune(request,point)"),
    );
    await c.query(
      "drop function prepare_history_prune(history_prune_requests) restrict; alter table history_prune_requests drop column address restrict",
    );
  }
  s = await definition(c, "detach_message_window");
  const start = s.indexOf(serving ? "    if policy in" : "    if policy='visible'"),
    old = s.indexOf("  -- Each retained", start);
  if (start < 0 || old < 0) throw Error("Unexpected detach selection");
  s =
    s.slice(0, start) +
    `    if policy<>'${serving ? "prepared" : "visible"}' then raise exception 'Missing prepared prune' using errcode='PZ004'; end if;
  end if;
` +
    s.slice(old);
  const i = s.indexOf("select c.id,c.flow_id from sessions"),
    j = s.indexOf("\n    union all select", i);
  if (i < 0 || j < 0) throw Error("Unexpected retirement membership");
  const byCall = `select c.id,c.flow_id from sessions c where c.tenant_id=t and
   ((dest is null and c.id=window_id) or (dest is not null and c.parent_session_id=window_id and not exists(
     select from flow_segments g join messages m on m.tenant_id=g.tenant_id and m.flow_id=g.source_flow and m.entry_id=c.parent_call_entry
       where g.tenant_id=t and g.destination_flow=dest and g.source_flow=c.parent_call_flow_id and m.conversation_id=g.conversation_id
         and m.source_topic=g.cut_topic and m.source_partition=g.cut_partition and (m.source_offset,m.ordinal)<=(g.cut_offset,g.through_ordinal))))`;
  await c.query(
    s.slice(0, i) +
      (serving
        ? "select c.id,c.flow_id from sessions c where c.tenant_id=t and c.id=window_id"
        : byCall) +
      s.slice(j),
  );
  s = await definition(c, "collect_flow_batch");
  s = change(
    s,
    "m.entry_id,m.document_id,m.conversation_id",
    "m.entry_id,m.document_id,m.conversation_id,m.source_topic,m.source_partition,m.source_offset",
  );
  s = change(
    s,
    "p.entry_id between g.first_entry and g.last_entry and (p.commit_seq,p.ordinal)<=(g.through_seq,g.through_ordinal)",
    "p.entry_id>=g.first_entry and p.source_topic=g.cut_topic and p.source_partition=g.cut_partition and (p.source_offset,p.ordinal)<=(g.cut_offset,g.through_ordinal)",
  );
  s = change(
    s,
    "e.entry_id between g.first_entry and g.last_entry and e.commit_seq<=g.through_seq",
    "e.entry_id>=g.first_entry and e.source_topic=g.cut_topic and e.source_partition=g.cut_partition and (e.source_offset,e.ordinal)<=(g.cut_offset,g.through_ordinal)",
  );
  await c.query(s);
  await c.query(`drop function fork_web_window(uuid,uuid,uuid,bigint,uuid,text,text),pin_message_fork(uuid,uuid,uuid,uuid,bigint,bigint,text,bigint),
   freeze_flow_segments(uuid,uuid,uuid,uuid,bigint,bigint,bigint,bigint,bigint) restrict;
   alter table flow_segments drop column last_entry restrict;
   create index flow_segment_source on flow_segments(tenant_id,source_flow,conversation_id,cut_offset,through_ordinal)`);
  const {
    rows: [tips],
  } = await c.query("select pg_get_viewdef('flow_session_tips'::regclass,true) ddl");
  await replaceView(
    c,
    "flow_session_tips",
    ["title", "parent_turn_id"],
    change(change(tips.ddl, "    title,", ""), "    parent_turn_id,", ""),
  );
  await c.query(
    "alter table sessions drop column title restrict,drop column parent_turn_id restrict",
  );
  if (serving) {
    await migrateReceiptPositions(
      c,
      "conversation_fork_operations",
      "source_session_id",
      "source_turn_id",
      "source_entry_id",
      "source_position",
    );
    await migrateReceiptPositions(
      c,
      "conversation_prune_operations",
      "session_id",
      "anchor_turn_id",
      "anchor_entry_id",
      "anchor_position",
    );
    const sourceCols = [
      "conversation_parent_session_id",
      "conversation_fork_turn_id",
      "conversation_fork_entry_id",
      "conversation_fork_position",
    ];
    const defaults = await readFile(
      new URL("./session-default-reads.sql", import.meta.url),
      "utf8",
    );
    const reads = defaults.split("create or replace view pma_session_reads.sessions as")[1];
    await replaceView(
      c,
      "pma_session_reads.sessions",
      sourceCols,
      change(
        change(
          reads,
          "p.conversation_parent_session_id,p.conversation_fork_turn_id,p.conversation_fork_entry_id,",
          "",
        ),
        "as workspace_directory_missing,\n  p.conversation_fork_position",
        "as workspace_directory_missing",
      ),
    );
    await c.query(`
   alter table public.sessions drop column conversation_parent_session_id restrict,drop column conversation_fork_turn_id restrict,
     drop column conversation_fork_entry_id restrict,drop column conversation_fork_position restrict;
   alter table public.conversation_fork_operations drop column source_turn_id restrict,drop column source_entry_id restrict;
   alter table public.conversation_prune_operations drop column anchor_turn_id restrict,drop column anchor_entry_id restrict`);
  }
  s = await definition(c, "finish_session_mail");
  await c.query(change(s, "arrival_position<=cutoff", "position<=cutoff"));
  await c.query(
    "drop trigger mail_arrival on user_or_agent_messages;drop function stamp_mail_arrival();alter table user_or_agent_messages drop column arrival_position restrict;create index session_mail_position on user_or_agent_messages(tenant_id,session_id,position desc)",
  );
}

async function removePublicSessionReadColumns(c, columns) {
  const view = "pma_session_reads.sessions";
  const {
    rows: [{ ddl }],
  } = await c.query("select pg_get_viewdef($1::regclass,true) as ddl", [view]);
  let reads = ddl;
  for (const col of columns) reads = change(reads, "p." + col + ",", "");
  await replaceView(c, view, columns, reads);
}

export async function retirePublicSessionConversationId(c) {
  await removePublicSessionReadColumns(c, ["pi_conversation_id"]);
  await c.query("alter table public.sessions drop column pi_conversation_id restrict");
}

export async function retirePublicSessionAgentRevision(c) {
  await removePublicSessionReadColumns(c, ["agent_revision_id"]);
  await c.query("alter table public.sessions drop column agent_revision_id restrict");
}

export async function retirePublicSessionCounters(c) {
  await removePublicSessionReadColumns(c, ["next_event_seq", "next_mailbox_position"]);
  const prune = await definition(c, "observe_history_prune");
  await c.query(change(prune, ",next_mailbox_position=1", ""));
  await c.query(
    "alter table public.sessions drop column next_event_seq restrict, drop column next_mailbox_position restrict",
  );
}

export async function retireSessionState(c) {
  await c.query(`lock table pma_segments.sessions in access exclusive mode;
    do $$ begin
      if exists(select from sessions child join sessions parent
          on parent.tenant_id=child.tenant_id and parent.id=child.parent_session_id
          where child.pruned_at is null and parent.pruned_at is not null) then
        raise exception 'A visible Agent still belongs to a hidden Session';
      end if;
    end $$`);
  const { rows: hidden } = await c.query(`select s.tenant_id,s.id from sessions s
    where s.pruned_at is not null and not exists(select from sessions parent
      where parent.tenant_id=s.tenant_id and parent.id=s.parent_session_id and parent.pruned_at is not null)
    order by s.tenant_id,s.id`);
  for (const { tenant_id: tenant, id } of hidden) {
    const {
      rows: [{ members }],
    } = await c.query(
      "select members from detach_message_window($1,$2,null,null,1,null,'web',null)",
      [tenant, id],
    );
    await c.query(
      "delete from public.session_leases where tenant_id=$1 and pi_session_id=any($2::text[]) and released_at is not null",
      [tenant, members],
    );
    await c.query("delete from public.pi_sessions where tenant_id=$1 and id=any($2::text[])", [
      tenant,
      members,
    ]);
  }

  const view = "public.sessions";
  const projection = settledSessionProjection();
  const acl = await viewPermissions(c, view, ["row_version"]);
  await c.query("alter view public.sessions rename to sessions_before_state_retirement");
  await c.query("create view public.sessions as " + projection);
  await restoreViewPermissions(c, acl);
  const { rows: dependents } =
    await c.query(`select distinct n.nspname ns,r.relname name,pg_get_viewdef(r.oid,true) ddl
    from pg_depend d join pg_rewrite rw on rw.oid=d.objid and d.classid='pg_rewrite'::regclass
    join pg_class r on r.oid=rw.ev_class join pg_namespace n on n.oid=r.relnamespace
    where d.refobjid='public.sessions_before_state_retirement'::regclass and r.oid<>d.refobjid`);
  for (const { ns, name, ddl } of dependents) {
    const target = '"' + ns.replaceAll('"', '""') + '"."' + name.replaceAll('"', '""') + '"';
    if (ns === "pma_session_reads" && name === "sessions")
      await replaceView(c, target, ["row_version"], "select * from public.sessions");
    else {
      const rebound = ddl.replace(
        /\b(?:public\.)?sessions_before_state_retirement\b/g,
        "public.sessions",
      );
      if (ddl === rebound) throw Error("Missing renamed Session parent for " + target);
      await c.query(`create or replace view ${target} as ${rebound}`);
    }
  }
  await c.query(
    `create or replace view public.session_workspace_targets as ${workspaceSessionTargets("null::timestamptz")}`,
  );
  const prune = await definition(c, "observe_history_prune");
  await c.query(
    change(
      prune,
      "  update public.sessions set state='idle',updated_at=stamp where tenant_id=t and id=r.session_id;\n",
      "",
    ),
  );
  await c.query(`drop view public.sessions_before_state_retirement restrict;
    drop index sessions_visible_activity_page;
    alter table sessions drop column state restrict,drop column row_version restrict,
      drop column updated_at restrict,drop column pruned_at restrict;
    create index sessions_visible_activity_page on sessions(tenant_id,last_active_at desc,id desc)
      where parent_session_id is null`);
}

function settledSessionProjection() {
  const state = `coalesce((select case
    when t.state in ('failed','timed_out') then 'failed'
    when t.state in ('completed','cancelled') then 'idle'
    when t.stop_request is not null or t.state='cancel_requested' then 'cancelling'
    else 'running' end
    from pma_segments.turns t where t.tenant_id=s.tenant_id and t.flow_id=s.flow_id
      order by t.mailbox_position desc limit 1),'cold') as state,`;
  let projection = change(publicProjection, "w.project_id", "w.id");
  projection = change(projection, "s.state,", state);
  projection = change(projection, "s.row_version,", "");
  projection = change(projection, "s.updated_at,", "s.last_active_at as updated_at,");
  return change(projection, "s.pruned_at,", "null::timestamptz as pruned_at,");
}

export async function retireParentCallId(c) {
  const view = "flow_session_tips";
  const {
    rows: [{ ddl }],
  } = await c.query("select pg_get_viewdef($1::regclass,true) ddl", [view]);
  const reads = ddl.replace(/^\s+(?:s\.)?parent_call_id(?: AS parent_call_id)?,\n/m, "");
  if (reads === ddl) throw Error("Missing retired call ID in " + view);
  await replaceView(c, view, ["parent_call_id"], reads);
  await c.query("alter table sessions drop column parent_call_id restrict");
}

export async function installDirectoryRecovery(c) {
  const opening = change(
    await definition(c, "open_next_session_turn"),
    "and id=target for no key update;",
    "and id=target and (desired_workspace is null or desired_workspace->>'cwd' is not null) for no key update;",
  );
  await c.query(opening);
  const settlement = change(
    await definition(c, "settle_session_seals"),
    "        update turns set state=result,stop_reason=case when operation_kind='compact' then",
    `        if result='failed' and b.seal#>>'{terminal,payload,code}'='workspace_directory_missing' then
          update sessions s set desired_workspace=jsonb_set(s.desired_workspace,'{cwd}','null'::jsonb)
          from turns t where t.tenant_id=b.tenant_id and t.id=work.id
            and s.tenant_id=t.tenant_id and s.flow_id=t.flow_id and s.id=(b.seal->>'sessionId')::uuid
            and s.desired_workspace->>'cwd' is not null
            and s.desired_workspace->>'cwd'=t.workspace_grant->>'cwd'
            and s.desired_workspace->>'workspaceId'=t.workspace_grant->>'workspaceId';
        end if;
        update turns set state=result,stop_reason=case when operation_kind='compact' then`,
  );
  await c.query(settlement);
  await c.query(`with blocked as (
      update turns t set state='cancelled',settled_at=clock_timestamp() from sessions s
      where s.tenant_id=t.tenant_id and s.flow_id=t.flow_id and s.workspace_directory_missing
        and s.desired_workspace is not null and t.state='queued' and t.started_at is null
      returning t.tenant_id,t.id
    ) update user_or_agent_messages m set turn_id=null,starts_turn=false,state='pending',boundary_task=null
      from blocked b where m.tenant_id=b.tenant_id and m.turn_id=b.id and m.state in ('pending','sending');
    update sessions set desired_workspace=jsonb_set(desired_workspace,'{cwd}','null'::jsonb)
    where workspace_directory_missing and desired_workspace is not null`);
  await c.query("create or replace view public.sessions as " + directoryRecoveryProjection());
  await c.query("alter table sessions drop column workspace_directory_missing restrict");
}

function directoryRecoveryProjection() {
  return change(
    change(
      settledSessionProjection(),
      "coalesce(s.desired_workspace->>'cwd','/workspace') as working_directory",
      "case when s.desired_workspace is null then '/workspace' else s.desired_workspace->>'cwd' end as working_directory",
    ),
    "s.workspace_directory_missing",
    "(s.desired_workspace is not null and s.desired_workspace->>'cwd' is null) as workspace_directory_missing",
  );
}

export async function installMachineFaultRecovery(c) {
  await c.query(`create function workspace_machine_faulted(tenant uuid, grant_snapshot jsonb)
    returns boolean language sql stable set search_path=pg_catalog,public as $$
      select case when grant_snapshot->>'executionMode'='development_environment' then exists(
        select from public.development_environments d where d.tenant_id=tenant
          and d.id=(grant_snapshot->>'developmentEnvironmentId')::uuid
          and d.workspace_id=(grant_snapshot->>'workspaceId')::uuid
          and d.state='failed' and d.failure_code='development_machine_faulted') else false end
    $$`);
  const opening = change(
    await definition(c, "open_next_session_turn"),
    "for no key update;",
    "and not workspace_machine_faulted(tenant,desired_workspace) for no key update;",
  );
  await c.query(opening);
  const projection = change(
    directoryRecoveryProjection(),
    "from pma_segments.sessions s",
    ",pma_segments.workspace_machine_faulted(s.tenant_id,s.desired_workspace) as development_machine_faulted\nfrom pma_segments.sessions s",
  );
  await c.query("create or replace view public.sessions as " + projection);
  await c.query(
    "create or replace view pma_session_reads.sessions as select * from public.sessions",
  );
}
