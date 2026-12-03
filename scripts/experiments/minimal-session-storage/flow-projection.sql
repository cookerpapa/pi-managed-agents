-- Canonical native append. No scheduling relation participates in the write.
create or replace function append_flow_entries(t uuid,physical uuid,seq bigint,entries jsonb,src text,part int,pos bigint)
returns integer language plpgsql set search_path from current as $$
declare written int;
begin
  insert into messages(tenant_id,pi_session_id,entry_id,conversation_id,role,content,source_input_id,
    commit_seq,ordinal,assistant_entry_id,tool_task_id,navigation_caption,document_id,attachment_refs,context_head,
    source_topic,source_partition,source_offset,display_through,source_session_id,source_generation,source_writer_id,
    source_first_offset,native_max_id,native_world_change,compact_request_id,compact_task_id,retry_task_id,retry_attempt)
  select t,physical,v.id,v.conversation,v.role,v.content,v.input,seq,v.ordinal,v.assistant,v.task,v.caption,
    v.document,v.refs,v.context_head,src,part,pos,v.display_through,v.source_session_id,v.source_generation,v.source_writer_id,
    v.source_first_offset,v.native_max_id,v.native_world_change,v.compact_request_id,v.compact_task_id,v.retry_task_id,v.retry_attempt
  from jsonb_to_recordset(entries) v(id bigint,conversation bigint,role text,content text,input text,ordinal int,
    assistant bigint,task bigint,caption text,document bigint,refs jsonb,context_head bigint,display_through bigint,
    source_session_id uuid,source_generation bigint,source_writer_id uuid,source_first_offset bigint,native_max_id bigint,
    native_world_change bigint,compact_request_id uuid,compact_task_id bigint,retry_task_id bigint,retry_attempt int)
  on conflict(tenant_id,pi_session_id,commit_seq,ordinal) do update set ordinal=excluded.ordinal
    where (messages.entry_id,messages.conversation_id,messages.role,messages.content,messages.source_input_id,
      messages.assistant_entry_id,messages.tool_task_id,messages.navigation_caption,messages.document_id,messages.attachment_refs,
      messages.context_head,messages.display_through,messages.source_topic,messages.source_partition,messages.native_max_id,
      messages.native_world_change,messages.compact_request_id,messages.compact_task_id,messages.retry_task_id,messages.retry_attempt)
    is not distinct from (excluded.entry_id,excluded.conversation_id,excluded.role,excluded.content,excluded.source_input_id,
      excluded.assistant_entry_id,excluded.tool_task_id,excluded.navigation_caption,excluded.document_id,excluded.attachment_refs,
      excluded.context_head,excluded.display_through,excluded.source_topic,excluded.source_partition,excluded.native_max_id,
      excluded.native_world_change,excluded.compact_request_id,excluded.compact_task_id,excluded.retry_task_id,excluded.retry_attempt)
    and messages.source_offset<=pos;
  get diagnostics written=row_count;
  if written<>jsonb_array_length(entries) then raise exception 'Conflicting native Flow record' using errcode='PZ002'; end if;
  return written;
end $$;

create or replace function project_flow_frames(src text,part int,frames jsonb) returns table(outcome text,mode text)
language plpgsql set search_path from current as $$
declare frame jsonb; op jsonb; a jsonb; t uuid; f uuid; pos bigint;
begin
  perform set_config('synchronous_commit','off',true);
  for frame in select value from jsonb_array_elements(frames) loop
    pos:=(frame->>'offset')::bigint;
    for op in select value from jsonb_array_elements(frame->'ops') loop
      a:=op->'args'; t:=(a->>0)::uuid; f:=(a->>1)::uuid;
      case op->>'kind'
      when 'message' then
        if op?'manualTask' and not exists(select from messages where tenant_id=t and pi_session_id=f and compact_task_id=(op->>'manualTask')::bigint and role='pma.compact-task') then continue; end if;
        perform append_flow_entries(t,f,(a->>2)::bigint,(a->>3)::jsonb,src,part,pos);
      when 'world' then
        insert into conversation_worlds as w(tenant_id,pi_session_id,conversation_id,seen_offset,state)
          values(t,f,(a->>2)::bigint,pos,op->'state') on conflict(tenant_id,pi_session_id,conversation_id) do update
          set seen_offset=excluded.seen_offset,state=excluded.state where w.seen_offset is null or w.seen_offset<pos;
      when 'inbox' then
        if (a->>2)::bigint<>1 or (a->>6)::jsonb<>'[]'::jsonb then raise exception 'Unexpected nonempty native Inbox'; end if;
        update flows set native_inbox_id=(a->>3)::bigint,native_inbox_created=coalesce(native_inbox_created,(a->>4)::bigint),
          native_inbox_seq=(a->>4)::bigint,native_inbox_ordinal=(a->>5)::int where tenant_id=t and flow_id=f and
          (native_inbox_id is null or (native_inbox_id=(a->>3)::bigint and (native_inbox_seq,native_inbox_ordinal)<((a->>4)::bigint,(a->>5)::int)));
        if not found and not exists(select from flows where tenant_id=t and flow_id=f and native_inbox_id=(a->>3)::bigint
          and (native_inbox_seq,native_inbox_ordinal)>=((a->>4)::bigint,(a->>5)::int)) then raise exception 'Conflicting native Inbox identity'; end if;
      when 'catalog-selection' then
        insert into messages(tenant_id,pi_session_id,role,content,source_topic,source_partition,source_offset,
          source_session_id,source_generation,source_writer_id,source_first_offset)
        values(t,f,'pma.tool-catalog',(a->2)::text,src,part,pos,(op#>>'{source,0}')::uuid,(op#>>'{source,1}')::bigint,
          (op#>>'{source,2}')::uuid,(op#>>'{source,3}')::bigint)
        on conflict(source_topic,source_partition,source_offset) where role='pma.tool-catalog' do nothing;
        if not found and not exists(select from messages where tenant_id=t and pi_session_id=f and source_topic=src
          and source_partition=part and source_offset=pos and role='pma.tool-catalog' and content=(a->2)::text)
          then raise exception 'Conflicting tool catalog'; end if;
      else raise exception 'Unexpected Flow projection operation %',op->>'kind';
      end case;
    end loop;
  end loop;
  return query select 'applied'::text,current_setting('synchronous_commit');
end $$;
