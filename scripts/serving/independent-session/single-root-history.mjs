const functions = [
  ["agent_config_at(uuid,uuid,bigint,bigint)", [["m.conversation_id=lane", "lane=1"]]],
  [
    "append_flow_batches(text,integer,jsonb[])",
    [
      ["entry_id,conversation_id,role", "entry_id,role"],
      ["v.id,v.conversation,v.role", "v.id,v.role"],
      [",messages.conversation_id", ""],
      [",excluded.conversation_id", ""],
      [
        "  order by b.position,v.ordinality",
        "  where v.conversation=1\n  order by b.position,v.ordinality",
      ],
    ],
  ],
  [
    "chat_frozen_text(uuid,uuid,bigint,bigint,bigint,bigint,text)",
    [[" and a.conversation_id=1", ""]],
  ],
  [
    "chat_history_ranges(uuid,uuid)",
    [
      ["source_lane bigint, ", ""],
      ["g.source_flow,g.conversation_id,g.first_entry", "g.source_flow,g.first_entry"],
      ["flow_id,1,1,9007199254740991", "flow_id,1,9007199254740991"],
      ["p.source_flow,p.conversation_id,p.first_entry", "p.source_flow,p.first_entry"],
    ],
  ],
  [
    "collect_flow_batch(uuid)",
    [
      [",m.conversation_id", ""],
      ["g.conversation_id=p.conversation_id and ", ""],
      [" and g.conversation_id=p.conversation_id", ""],
      [" and e.conversation_id=g.conversation_id", ""],
      [" and n.conversation_id=p.conversation_id", ""],
    ],
  ],
  [
    "flow_read_ranges(uuid,uuid)",
    [
      ["source_lane bigint, ", ""],
      [",conversation_id,tail_coverage", ",tail_coverage"],
      ["null,null,null,1,null from own", "null,null,null,null from own"],
    ],
  ],
  [
    "freeze_source_segments(uuid,uuid,uuid,uuid,bigint,bigint,bigint,bigint,integer,text,integer,bigint,bigint)",
    [
      [
        "  if src=dest",
        "  if lane<>1 then raise exception 'Expected the root conversation'; end if;\n  if src=dest",
      ],
      [" and conversation_id=lane", ""],
      ["source_flow,conversation_id,first_entry", "source_flow,first_entry"],
      ["g.source_flow,g.conversation_id,g.first_entry", "g.source_flow,g.first_entry"],
      ["dest,n,physical,lane,", "dest,n,physical,"],
    ],
  ],
  [
    "message_root_ranges(uuid,uuid,uuid,boolean)",
    [["g.source_flow,g.conversation_id,", "g.source_flow,1::bigint,"]],
  ],
  [
    "pin_request_prefix(uuid,uuid,uuid,bigint,bigint,bigint)",
    [["m.conversation_id=lane", "lane=1"]],
  ],
  ["pin_web_position(uuid,uuid,uuid,jsonb)", [[" and m.conversation_id=1", ""]]],
  [
    "prepare_history_prune(history_prune_requests,jsonb)",
    [[" and call.conversation_id=g.conversation_id", ""]],
  ],
  ["segment_previous_cut(uuid,uuid,bigint)", [[" and m.conversation_id=1", ""]]],
  ["visible_history_point(uuid,uuid,jsonb)", [[" and m.conversation_id=f.source_lane", ""]]],
  [
    "visible_message_attachment(uuid,uuid,uuid)",
    [
      ["  and m.conversation_id=f.source_lane and m.entry_id", "  and m.entry_id"],
      [" and m.conversation_id=f.source_lane", ""],
    ],
  ],
  ["web_history_ranges(uuid,uuid)", [["source_lane bigint, ", ""]]],
];

// Views backed by these columns have to be dropped before the physical change.
// Copy only their stored definitions, then remove the superseded join predicates.
const views = [
  ["chat_frozen_history", [["    (1)::bigint AS conversation_id,\n", ""]]],
  [
    "chat_history_records",
    [
      ["    messages.conversation_id,\n", ""],
      ["    chat_frozen_history.conversation_id,\n", ""],
    ],
  ],
  [
    "model_context_entries",
    [
      ["    messages.conversation_id,\n", ""],
      ["    (1)::bigint AS conversation_id,\n", ""],
      [" AND (i.conversation_id = 1)", ""],
      [" AND (r.conversation_id = i.conversation_id)", ""],
    ],
  ],
  [
    "flow_segment_ranges",
    [
      ["    conversation_id,\n", ""],
      [" AND (m.conversation_id = g.conversation_id)", ""],
    ],
  ],
];
function revise(name, body, replacements) {
  for (const [before, after] of replacements) {
    if (!body.includes(before)) throw Error("Unexpected independent history definition: " + name);
    body = body.replaceAll(before, after);
  }
  return body;
}

export async function installSingleRootHistory(db) {
  // The installer holds the drained-writer lock. Check retained history before
  // removing any identity so a multi-conversation installation cannot be folded.
  await db.query(`lock table messages, flow_segments in access exclusive mode;
    do $$ begin
      if exists(select from messages where conversation_id<>1)
        or exists(select from flow_segments where conversation_id<>1)
      then raise exception 'Independent Flow history contains a non-root conversation'; end if;
    end $$`);
  const replacements = [];
  for (const [signature, patches] of functions) {
    const {
      rows: [row],
    } = await db.query("select pg_get_functiondef($1::regprocedure) as definition", [signature]);
    replacements.push(revise(signature, row.definition, patches));
  }
  const viewDefinitions = [];
  for (const [name, patches] of views) {
    const {
      rows: [row],
    } = await db.query("select pg_get_viewdef($1::regclass) as definition", [name]);
    viewDefinitions.push(`create view ${name} as ${revise(name, row.definition, patches)}`);
  }
  await db.query(`drop function web_history_ranges(uuid,uuid),chat_history_ranges(uuid,uuid),flow_read_ranges(uuid,uuid) restrict;
    drop view chat_history_records,chat_frozen_history,model_context_entries,flow_segment_ranges,message_entries restrict;
    alter table messages drop constraint message_record_shape,drop column conversation_id restrict;
    alter table flow_segments drop column conversation_id restrict,
      add unique(tenant_id,destination_flow,source_flow);
    create index flow_segment_source on flow_segments(tenant_id,source_flow,cut_offset,through_ordinal);
    create index visible_context_markers on messages(tenant_id,flow_id,entry_id desc) include(context_head,commit_seq)
      where context_head is not null;
    create index messages_agent_at on messages(tenant_id,flow_id,commit_seq desc,ordinal desc) where document_id is not null;
    create unique index messages_input on messages(tenant_id,flow_id,source_input_id) where source_input_id is not null;
    create index message_input_navigation on messages(tenant_id,flow_id,entry_id) where input_display is not null;
    create index flow_tool_result on messages(tenant_id,flow_id,tool_task_id) where role='toolResult';
    create unique index flow_admitted_task on messages(tenant_id,flow_id,tool_task_id)
      where role in ('pma.delegation','pma.tool-intent');
    create view message_entries as select * from messages where entry_id is not null;
    grant select on message_entries to pma_history_projector`);
  for (const ddl of viewDefinitions) await db.query(ddl);
  // Install the range readers before functions that use them in SQL bodies.
  for (const prefix of ["chat_history_ranges", "web_history_ranges", "flow_read_ranges"]) {
    const index = functions.findIndex(([signature]) => signature.startsWith(prefix + "("));
    await db.query(replacements[index]);
    replacements[index] = null;
  }
  for (const ddl of replacements) if (ddl) await db.query(ddl);
  await db.query(`alter table messages add constraint message_record_shape check (
    (role<>'pma.history-prune'
      and (compact_task_id is not null)=(role in ('pma.compact-task','pma.compact-submission'))
      and (compact_request_id is null)=(role<>'pma.compact-request')
      and (
        (role='pi.native' and native_max_id>0 and ordinal=-1 and source_offset is not null
          and commit_seq is not null
          and num_nonnulls(sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,source_input_id)=0)
        or (role in ('pma.compact-task','pma.compact-submission') and compact_task_id>0
          and num_nonnulls(source_offset,commit_seq,ordinal) in (0,3)
          and num_nonnulls(sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,
            source_input_id,navigation_caption,attachment_refs)=0)
        or (role='pma.compact-request' and compact_request_id is not null and source_offset is not null
          and num_nonnulls(commit_seq,ordinal)=2
          and num_nonnulls(sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,
            source_input_id,navigation_caption,attachment_refs)=0)
        or (role='pma.writer-seal' and sealed_writer_id is not null and source_offset is not null
          and num_nonnulls(entry_id,document_id,commit_seq,ordinal,assistant_entry_id,tool_task_id,
            source_input_id,navigation_caption,attachment_refs)=0)
        or (role in ('pma.tool-catalog','pma.late-seal','pma.interrupted-text') and source_offset is not null
          and num_nonnulls(sealed_writer_id,entry_id,document_id,commit_seq,ordinal,assistant_entry_id,
            tool_task_id,source_input_id,navigation_caption,attachment_refs)=0)
        or (role in ('pma.delegation','pma.tool-intent')
          and num_nonnulls(commit_seq,ordinal,tool_task_id,assistant_entry_id,source_offset)=5
          and num_nonnulls(sealed_writer_id,entry_id,document_id,source_input_id,navigation_caption)=0)
        or (role not in ('pi.native','pma.compact-task','pma.compact-submission','pma.compact-request',
          'pma.writer-seal','pma.tool-catalog','pma.delegation','pma.tool-intent','pma.late-seal','pma.interrupted-text')
          and sealed_writer_id is null and commit_seq is not null and ordinal is not null
          and ((entry_id is not null and document_id is null)
            or (entry_id is null and document_id is not null and role='pi.agent' and source_input_id is null
              and navigation_caption is null and assistant_entry_id is null and tool_task_id is null)))
      ))
    or (role='pma.history-prune' and source_offset is not null and
      num_nonnulls(entry_id,document_id,commit_seq,ordinal,sealed_writer_id,source_input_id,source_writer_id)=0)
    or (role='pma.history-prune' and content::jsonb->>'origin'='import' and source_offset is null
      and num_nonnulls(commit_seq,ordinal,document_id,entry_id,source_input_id,source_writer_id,sealed_writer_id)=0)
    or (role in ('pma.tool-cancel','pma.tool-recovery') and ordinal>=0
      and num_nonnulls(source_offset,commit_seq,ordinal)=3
      and num_nonnulls(sealed_writer_id,entry_id,document_id,assistant_entry_id,tool_task_id,source_input_id,
        navigation_caption,attachment_refs,compact_task_id,compact_request_id)=0
      and content::jsonb ? 'delivery'))`);
}
