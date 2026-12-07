-- Each batch carries tenant, Flow, native commit, source offset and entry array.
create function append_flow_batches(src text, part integer, batches jsonb[]) returns void
language plpgsql set search_path from current as $$
declare written integer;
begin
  insert into messages(tenant_id,flow_id,entry_id,conversation_id,role,content,source_input_id,
    commit_seq,ordinal,assistant_entry_id,tool_task_id,navigation_caption,document_id,attachment_refs,context_head,
    source_topic,source_partition,source_offset,display_through,source_session_id,source_generation,source_writer_id,
    source_first_offset,native_max_id,native_world_change,compact_request_id,compact_task_id,retry_task_id,retry_attempt)
  select (b.item->>0)::uuid,(b.item->>1)::uuid,v.id,v.conversation,v.role,v.content,v.input,
    (b.item->>2)::bigint,v.ordinal,v.assistant,v.task,v.caption,v.document,v.refs,v.context_head,
    src,part,(b.item->>3)::bigint,v.display_through,v.source_session_id,v.source_generation,v.source_writer_id,
    v.source_first_offset,v.native_max_id,v.native_world_change,v.compact_request_id,v.compact_task_id,v.retry_task_id,v.retry_attempt
  from unnest(batches) with ordinality b(item,position)
  cross join lateral rows from (jsonb_to_recordset(b.item->4) as (
    id bigint,conversation bigint,role text,content text,input text,ordinal int,
    assistant bigint,task bigint,caption text,document bigint,refs jsonb,context_head bigint,display_through bigint,
    source_session_id uuid,source_generation bigint,source_writer_id uuid,source_first_offset bigint,native_max_id bigint,
    native_world_change bigint,compact_request_id uuid,compact_task_id bigint,retry_task_id bigint,retry_attempt int
  )) with ordinality v
  order by b.position,v.ordinality
  on conflict(tenant_id,flow_id,commit_seq,ordinal) do update set ordinal=excluded.ordinal
    where (messages.entry_id,messages.conversation_id,messages.role,messages.source_input_id,
      messages.assistant_entry_id,messages.tool_task_id,messages.navigation_caption,messages.document_id,messages.attachment_refs,
      messages.context_head,messages.display_through,messages.source_topic,messages.source_partition,messages.native_max_id,
      messages.native_world_change,messages.compact_request_id,messages.compact_task_id,messages.retry_task_id,messages.retry_attempt)
    is not distinct from (excluded.entry_id,excluded.conversation_id,excluded.role,excluded.source_input_id,
      excluded.assistant_entry_id,excluded.tool_task_id,excluded.navigation_caption,excluded.document_id,excluded.attachment_refs,
      excluded.context_head,excluded.display_through,excluded.source_topic,excluded.source_partition,excluded.native_max_id,
      excluded.native_world_change,excluded.compact_request_id,excluded.compact_task_id,excluded.retry_task_id,excluded.retry_attempt)
    and (messages.content=excluded.content or case when messages.role in ('pma.tool-intent','pma.delegation')
       and excluded.role=messages.role then not(messages.content::jsonb ? 'delivery')
       and messages.content::jsonb=excluded.content::jsonb-'delivery' else false end)
    and messages.source_offset<=excluded.source_offset;
  get diagnostics written=row_count;
  if written<>(select sum(jsonb_array_length(item->4)) from unnest(batches) b(item)) then
    raise exception 'Conflicting native Flow record' using errcode='PZ002';
  end if;
end $$;

create or replace function project_flow_frames(src text,part integer,frames jsonb) returns table(outcome text,mode text)
language plpgsql set search_path from current as $$
declare
  frame jsonb; op jsonb; a jsonb; t uuid; f uuid; pos bigint;
  batch jsonb[]:='{}'; commits text[]:='{}'; commit_key text;
begin
  perform set_config('synchronous_commit','off',true);
  for frame in select value from jsonb_array_elements(frames) loop
    pos:=(frame->>'offset')::bigint;
    for op in select value from jsonb_array_elements(frame->'ops') loop
      a:=op->'args'; t:=(a->>0)::uuid; f:=(a->>1)::uuid;
      commit_key:=case when op->>'kind'='message' and not(op?'manualTask')
        then t::text||'/'||f::text||'/'||(a->>2)::bigint::text end;
      -- A single ON CONFLICT statement cannot update a target row twice.
      -- Split conservatively by commit before inspecting its entry ordinals.
      if cardinality(batch)>0 and (commit_key is null or commit_key=any(commits)) then
        perform append_flow_batches(src,part,batch);
        batch:='{}'; commits:='{}';
      end if;
      if commit_key is not null then
        batch:=array_append(batch,jsonb_build_array(t,f,(a->>2)::bigint,pos,(a->>3)::jsonb));
        commits:=array_append(commits,commit_key);
        continue;
      end if;
      case op->>'kind'
      when 'message' then
        if op?'manualTask' and not exists(select from messages where tenant_id=t and flow_id=f and compact_task_id=(op->>'manualTask')::bigint and role='pma.compact-task') then continue; end if;
        perform append_flow_batches(src,part,array[jsonb_build_array(t,f,(a->>2)::bigint,pos,(a->>3)::jsonb)]);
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
        insert into messages(tenant_id,flow_id,role,content,source_topic,source_partition,source_offset,
          source_session_id,source_generation,source_writer_id,source_first_offset)
        values(t,f,'pma.tool-catalog',(a->2)::text,src,part,pos,(op#>>'{source,0}')::uuid,(op#>>'{source,1}')::bigint,
          (op#>>'{source,2}')::uuid,(op#>>'{source,3}')::bigint)
        on conflict(source_topic,source_partition,source_offset) where role='pma.tool-catalog' do nothing;
        if not found and not exists(select from messages where tenant_id=t and flow_id=f and source_topic=src
          and source_partition=part and source_offset=pos and role='pma.tool-catalog' and content=(a->2)::text) then
          raise exception 'Conflicting tool catalog';
        end if;
      else raise exception 'Unexpected Flow projection operation %',op->>'kind';
      end case;
    end loop;
  end loop;
  if cardinality(batch)>0 then perform append_flow_batches(src,part,batch); end if;
  return query select 'applied'::text,current_setting('synchronous_commit');
end $$;

drop function append_flow_entries(uuid,uuid,bigint,jsonb,text,integer,bigint) restrict;
