import { readFile } from "node:fs/promises";
// PostgreSQL tracks column dependencies in views, constraints and indexes. SQL
// and PL/pgSQL routine bodies are stored as text. Rebind the v38 routines once
// in the same migration transaction, retaining the installed schema and ACLs.
export async function installFlowIdentities(db) {
  await db.query(`alter table messages rename column pi_session_id to flow_id;
    alter table turns rename column session_id to flow_id;
    alter view message_entries rename column pi_session_id to flow_id;
    alter view chat_frozen_history rename column pi_session_id to flow_id;
    alter view chat_history_records rename column pi_session_id to flow_id;
    alter view settled_history_turns rename column session_id to flow_id`);
  const changes = new Map();
  function rename(routines, before, after) {
    for (const name of routines.split(" ")) {
      const list = changes.get(name) ?? [];
      list.push([before, after]);
      changes.set(name, list);
    }
  }
  const turns =
    "guard_segment_owner freeze_turn_settings freeze_turn_targets guard_new_flow_run set_turn_ready pin_followup_uploads pin_turn_header_uploads finish_session_mail";
  rename(turns, "new.session_id", "new.flow_id");
  rename(
    "pause_agent_mail signal_ready_turn promote_ready_turn turn_can_head flow_read_ranges",
    "session_id",
    "flow_id",
  );
  rename("notify_session_mail_head", "session_id=flow", "flow_id=flow");
  rename("notify_session_mail_head", "session_id=f.source_flow", "flow_id=f.source_flow");
  rename(
    "notify_session_mail_head register_turn_binding settle_session_seals",
    "t.session_id",
    "t.flow_id",
  );
  rename(
    "notify_segment_steer acknowledge_segment_steer pin_message_fork detach_message_window collect_flow_batch",
    "r.session_id",
    "r.flow_id",
  );
  rename(
    "pin_session_input_uploads release_mail_uploads",
    "select session_id from turns",
    "select flow_id from turns",
  );
  rename("pin_message_fork detach_message_window", "settled.session_id", "settled.flow_id");
  rename("pin_message_fork", "prev.session_id", "prev.flow_id");
  rename("detach_message_window", "session_id=any(streams)", "flow_id=any(streams)");
  rename("segment_previous_cut", "p.session_id", "p.flow_id");
  rename("segment_fault_cutoff", "prior.session_id", "prior.flow_id");
  rename("segment_fault_cutoff flow_delivery_allows_gc", "w.session_id", "w.flow_id");
  rename(
    "agent_config_at fork_agent_at pin_message_fork collect_flow_batch segment_previous_cut segment_next_native_id segment_fault_cutoff flow_delivery_allows_gc segment_cache_version append_flow_entries visible_message_attachment chat_frozen_text stamp_placed_input settle_input_range flow_display_through",
    "pi_session_id",
    "flow_id",
  );
  rename(
    "settle_session_seals",
    "tenant_id,pi_session_id,sealed_writer_id",
    "tenant_id,flow_id,sealed_writer_id",
  );
  rename("settle_session_seals", "b.pi_session_id", "b.flow_id");
  rename("project_flow_frames", "messages(tenant_id,pi_session_id", "messages(tenant_id,flow_id");
  rename(
    "project_flow_frames",
    "messages where tenant_id=t and pi_session_id",
    "messages where tenant_id=t and flow_id",
  );
  const { rows } = await db.query(
    `select p.proname as name,pg_get_functiondef(p.oid) as ddl from pg_proc p
    where p.pronamespace=current_schema()::regnamespace and p.proname=any($1::text[])`,
    [[...changes.keys()]],
  );
  for (const { name, ddl } of rows) {
    let body = ddl;
    for (const [before, after] of changes.get(name)) {
      // Whole identifiers only: never rewrite source_session_id or a lease's pi_session_id.
      const pattern = before.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      body = body.replace(
        new RegExp("(?<![A-Za-z0-9_])" + pattern + "(?![A-Za-z0-9_])", "g"),
        after,
      );
    }
    if (name === "detach_message_window") {
      body = body.replace(
        "if not pin_message_fork",
        `if policy='visible' then
        if exists(select from sessions where tenant_id=t and flow_id=dest) or not exists(
          select from flow_segments where tenant_id=t and destination_flow=dest and cut_offset is not null) then
          raise exception 'Missing private visible history prefix' using errcode='PZ005';
        end if;
      elsif not pin_message_fork`,
      );
    }
    if (name === "collect_flow_batch") {
      body = body.replace(
        "p.commit_seq<=g.through_seq",
        "(p.commit_seq,p.ordinal)<=(g.through_seq,g.through_ordinal)",
      );
      const oldBound = body.match(
        /m\.source_offset<=\(select max\(r\.output_seal_offset\) from turns r\s+where r\.tenant_id=t and r\.flow_id=g\.source_flow and r\.mailbox_position<=g\.through_position\)/,
      )?.[0];
      if (!oldBound) throw Error("Unexpected v38 history collection boundary");
      body = body.replace(
        oldBound,
        `case when g.cut_offset is null then ${oldBound}
        else m.source_topic=g.cut_topic and m.source_partition=g.cut_partition and m.source_offset<=coalesce(
          (select z.source_offset from messages z where z.tenant_id=t and z.flow_id=g.source_flow
           and z.source_topic=g.cut_topic and z.source_partition=g.cut_partition and z.sealed_writer_id is not null
           and z.source_offset>=g.cut_offset and z.content::jsonb->>'outcome'<>'worker_lost' order by z.source_offset limit 1),g.cut_offset) end`,
      );
    }
    await db.query(body);
  }
  await db.query(await readFile(new URL("message-positions.sql", import.meta.url), "utf8"));
}
