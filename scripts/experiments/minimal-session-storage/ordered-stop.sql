-- Only control-issued Stop may close work after a writer_lost boundary.
create index ordered_late_work_stops on messages(source_topic,source_partition,source_offset)
 where role='pma.late-seal' and content::jsonb->>'outcome'='cancelled';
create index pending_stop_publications on turns(created_at,id)
 where stop_request ? 'fact' and not stop_request ? 'published';
drop trigger agent_mail_stop on turns;
drop function notify_worker_stop() restrict;
alter table turns drop column stop_on_resume restrict;

create or replace view settled_history_turns as
 select p.tenant_id,p.flow_id,p.id,(b.content::jsonb->>'nativeSequence')::bigint as native_seq,
   (select case when h.role='user' then h.entry_id else (h.content::jsonb->>'taskId')::bigint end
      from messages h where h.tenant_id=p.tenant_id and h.flow_id=p.flow_id and h.input_display ? 'initial'
        and h.source_topic=b.source_topic and h.source_partition=b.source_partition and h.source_offset>b.source_offset
      order by h.source_offset,h.ordinal limit 1) as next_open_id,p.mailbox_position,p.state
 from turns p join messages b on b.tenant_id=p.tenant_id and b.flow_id=p.flow_id
   and (b.sealed_writer_id is not null or (b.role='pma.late-seal' and b.content::jsonb->>'outcome'='cancelled'))
   and b.source_offset=p.output_seal_offset and b.content::jsonb->>'sealId'=p.output_seal_id::text
 where p.state in ('completed','cancelled','failed','timed_out') and p.output_sealed_at is not null;


create index model_context_stops on messages(tenant_id,flow_id,source_offset)
 where role in ('pma.writer-seal','pma.late-seal') and (content::jsonb->>'controlStop'='true' or role='pma.late-seal')
   and content::jsonb->>'outcome'='cancelled';

-- Model-only Entries for public text a control Stop froze before native Pi
-- could append an assistant Entry. The sealed prefix determines its next free
-- object ID. MemoryStorage advances past the imported ID before the next write.
-- The next Turn therefore persists its actual allocations with no second draft.
create view model_context_entries as
 select tenant_id,flow_id,conversation_id,entry_id,commit_seq,ordinal,context_head,content,role,
        source_topic,source_partition,source_offset
 from messages where entry_id is not null
 union all
 select b.tenant_id,b.flow_id,1::bigint,x.id,x.seq,2147483647,null::bigint,
   jsonb_build_object('id',x.id,'conversationId',1,'kind','pi-cloud.interrupted-text-context',
     'model',coalesce(tools.results,'[]'::jsonb)||case when body.str is null then '[]'::jsonb else
      jsonb_build_array(jsonb_build_object('role','assistant','api','openai-responses','provider','openai-codex',
        'model','interrupted-history','timestamp',x.stamp,
        'content',jsonb_build_array(jsonb_build_object('type','text','text',body.str||E'\n\n[Reply interrupted]')),
        'stopReason','stop','usage',jsonb_build_object('input',0,'output',0,'cacheRead',0,'cacheWrite',0,'totalTokens',0,
          'cost',jsonb_build_object('input',0,'output',0,'cacheRead',0,'cacheWrite',0,'total',0)))) end)::text,
   'pma.interrupted-text-context',b.source_topic,b.source_partition,b.source_offset
 from messages b
 cross join lateral (select (b.content::jsonb->>'nativeSequence')::bigint as seq,floor(extract(epoch from b.created_at)*1000)::bigint as stamp,
   segment_next_native_id(b.tenant_id,b.flow_id,(b.content::jsonb->>'nativeSequence')::bigint) as id) x
 left join lateral (select prev.source_offset from messages prev where prev.tenant_id=b.tenant_id and prev.flow_id=b.flow_id
     and prev.source_topic=b.source_topic and prev.source_partition=b.source_partition and prev.source_offset<b.source_offset
     and (prev.sealed_writer_id is not null or prev.role='pma.late-seal') and prev.content::jsonb->>'outcome' in ('completed','cancelled','failed','timed_out')
     order by prev.source_offset desc limit 1) prior on true
 left join lateral (select d.content::jsonb as draft from messages d
    where d.role='pma.interrupted-text' and d.tenant_id=b.tenant_id and d.flow_id=b.flow_id and d.source_topic=b.source_topic
      and d.source_partition=b.source_partition and d.source_offset between coalesce(prior.source_offset,-1)+1 and b.source_offset
      and not exists(select from messages answer where answer.tenant_id=d.tenant_id and answer.flow_id=d.flow_id
        and answer.source_topic=d.source_topic and answer.source_partition=d.source_partition and answer.role='assistant'
        and answer.source_offset>d.source_offset and answer.source_offset<=b.source_offset)
    order by d.source_offset desc limit 1) frozen on true
 left join lateral (select string_agg(v->>'text','' order by n) as str
    from jsonb_array_elements(frozen.draft->'blocks') with ordinality blocks(v,n)) body on true
 left join lateral (select jsonb_agg(jsonb_build_object('role','toolResult','toolCallId',i.content::jsonb->>'nativeCallId',
        'toolName',i.content::jsonb->>'toolName','isError',true,'timestamp',x.stamp,'content',jsonb_build_array(jsonb_build_object(
          'type','text','text','Stopped waiting. The execution result is unknown. Check its effects before repeating this operation.')))
        order by i.source_offset,i.ordinal) as results
   from messages i where i.tenant_id=b.tenant_id and i.flow_id=b.flow_id and i.conversation_id=1
     and i.role in ('pma.tool-intent','pma.delegation') and i.source_topic=b.source_topic and i.source_partition=b.source_partition
     and i.source_offset between coalesce(prior.source_offset,-1)+1 and b.source_offset-1
     and not exists(select from messages r where r.tenant_id=i.tenant_id and r.flow_id=i.flow_id and r.conversation_id=i.conversation_id
       and r.role='toolResult' and r.tool_task_id=i.tool_task_id and r.source_offset<=b.source_offset)
 ) tools on true
 where b.role in ('pma.writer-seal','pma.late-seal') and (b.content::jsonb->>'controlStop'='true' or b.role='pma.late-seal')
   and b.content::jsonb->>'outcome'='cancelled' and x.seq>0 and (body.str<>'' or tools.results is not null);

do $$
declare f record; definition text; updated text;
begin
  for f in select oid,proname from pg_proc where pronamespace=current_schema()::regnamespace
     and proname in ('previous_execution','pin_web_position') loop
    definition:=pg_get_functiondef(f.oid);
    if f.proname='previous_execution' then
      updated:=replace(definition,'seal.sealed_writer_id is not null', '(seal.sealed_writer_id is not null or (seal.role=''pma.late-seal'' and seal.content::jsonb->>''outcome''=''cancelled''))');
      updated:=replace(updated,'draft.source_offset=seal.source_offset','draft.source_offset=coalesce((seal.content::jsonb->>''draftOffset'')::bigint,seal.source_offset)');
    else
      updated:=replace(definition,'b.sealed_writer_id is not null','(b.sealed_writer_id is not null or (b.role=''pma.late-seal'' and b.content::jsonb->>''outcome''=''cancelled''))');
    end if;
    if updated=definition then raise exception 'Unexpected work boundary reader %',f.proname; end if;
    execute updated;
  end loop;
end $$;
create or replace function settle_session_seals(src text,part integer,replay_floor bigint,
  certified bigint,db_start text,page_size integer) returns bigint
language plpgsql set search_path from current as $$
declare
  last_pos bigint;
  b record;
  owner record;
  work record;
  cutoff bigint;
  page_end bigint;
  result text;
  seal_id uuid;
begin
  if page_size not between 1 and 256 or part<0 or replay_floor<0 or certified<0 then
    raise exception 'Invalid control seal range'; end if;
  if db_start is distinct from (extract(epoch from pg_postmaster_start_time())*1000000)::bigint::text then
    raise exception 'Seal observation belongs to a different database incarnation'; end if;
  select through_offset into last_pos from control_seal_positions where topic=src and partition=part for update;
  if not found then
    insert into control_seal_positions values(src,part,-1) on conflict do nothing;
    select through_offset into strict last_pos from control_seal_positions where topic=src and partition=part for update;
  end if;
  -- An older owner can deliver an already-settled bound after reassignment.
  if last_pos>=certified then return last_pos; end if;
  if last_pos+1<replay_floor then
    raise exception 'Uncertified control seal prefix before Kafka floor' using errcode='PZS01';
  end if;
  -- A page contains complete Kafka positions, even with multiple adoptions
  -- at its last position. Settle each adopted prefix before its closing seal.
  select max(source_offset) into page_end from (
    select distinct source_offset from messages where source_topic=src and source_partition=part
      and source_offset>last_pos and source_offset<=certified
      and (sealed_writer_id is not null or (role='pma.late-seal' and content::jsonb->>'outcome'='cancelled') or source_input_id is not null or compact_request_id is not null)
    order by source_offset limit page_size) p;
  if page_end is null then raise exception 'Certified observer evidence is missing'; end if;
  cutoff:=last_pos;
  for b in select tenant_id,flow_id,sealed_writer_id,content::jsonb as seal,source_offset,display_through
    from messages where source_topic=src and source_partition=part and source_offset>last_pos and source_offset<=page_end
      and (sealed_writer_id is not null or (role='pma.late-seal' and content::jsonb->>'outcome'='cancelled')) order by source_offset
  loop
    perform settle_input_range(src,part,cutoff,b.source_offset);
    result:=b.seal->>'outcome'; seal_id:=(b.seal->>'sealId')::uuid;
    -- Acquire the same Session lock used by admission and Stop.
    perform from sessions where tenant_id=b.tenant_id and id=(b.seal->>'sessionId')::uuid and flow_id=b.flow_id for no key update;
    if b.sealed_writer_id is null then
      -- The preceding worker_lost record already closed this lease. Stop still
      -- ends the original work, even if both positions landed in one page.
      update turns set state='cancelled',stop_reason='user_request',settled_at=clock_timestamp(),
        output_seal_id=seal_id,output_seal_offset=b.source_offset,output_sealed_at=clock_timestamp(),
        recovery_requested_at=null,seal_offer_after=null
        where tenant_id=b.tenant_id and flow_id=b.flow_id and state='queued' and started_at is not null
          and lease_id is null and stop_request#>>'{receipt,controlRequestId}'=seal_id::text returning id into work;
      if not found then raise exception 'Stop does not own the faulted work'; end if;
      perform pg_notify('pma_segment_ready_'||md5(current_schema()),
        'stopped:'||b.tenant_id||':'||(b.seal->>'sessionId')||':'||work.id||':'||seal_id||':'||b.source_offset);
      cutoff:=b.source_offset;
      continue;
    end if;
    select l.released_at,l.writer_seal_offset,l.fencing_token into strict owner from session_leases l
      where l.tenant_id=b.tenant_id and l.pi_session_id=b.seal->>'sessionId'
        and l.fencing_token=(b.seal->>'fencingToken')::bigint and l.lease_id=b.sealed_writer_id for update;
    if owner.released_at is not null then
      if owner.writer_seal_offset is distinct from b.source_offset then raise exception 'Conflicting settled seal'; end if;
    else
      select t.id,t.state,t.stop_request into strict work from turns t where t.tenant_id=b.tenant_id and t.flow_id=b.flow_id
        and t.lease_id=b.sealed_writer_id and t.fencing_token=owner.fencing_token for update;
      if work.state not in ('running','cancel_requested') then raise exception 'Seal does not own the active work'; end if;
      update session_leases set writer_seal_offset=b.source_offset,writer_sealed_at=clock_timestamp(),
        tool_bindings_closed_at=coalesce(tool_bindings_closed_at,clock_timestamp()),released_at=clock_timestamp()
        where lease_id=b.sealed_writer_id;
      if result='worker_lost' then
        update user_or_agent_messages set state=case when withdrawing then 'withdrawn' else 'pending' end,
          withdrawing=false,boundary_task=case when withdrawing and mode='follow_up' then boundary_task end,
          turn_id=case when starts_turn or mode='compact' or (withdrawing and mode='follow_up') then turn_id end
          where tenant_id=b.tenant_id and session_id=(b.seal->>'sessionId')::uuid and turn_id=work.id and state='sending'
            and (mode<>'follow_up' or boundary_task is null or withdrawing);
        update user_or_agent_messages set steer_seen_epoch=null where tenant_id=b.tenant_id and session_id=(b.seal->>'sessionId')::uuid
          and (turn_id is null or turn_id=work.id) and mode='steer' and state='pending'
          and steer_seen_epoch=owner.fencing_token;
        update turns set state='queued',lease_id=null,fencing_token=null,
          recovery_requested_at=null,seal_offer_after=null,output_seal_id=null,output_sealed_at=null,output_seal_offset=null where id=work.id;
      elsif result in ('completed','cancelled','failed') then
        if result='cancelled' and b.seal->>'controlStop'='true'
           and (work.stop_request#>>'{receipt,controlRequestId}') is distinct from seal_id::text then
          raise exception 'Stop does not own the active work';
        end if;
        update turns set state=result,stop_reason=case when operation_kind='compact' then
          b.seal#>>'{terminal,payload,stopReason}'
          else stop_reason end,
          settled_at=clock_timestamp(),output_seal_id=seal_id,output_sealed_at=clock_timestamp(),output_seal_offset=b.source_offset,
          recovery_requested_at=null,seal_offer_after=null where id=work.id;
        if b.seal->>'controlStop'='true' then
          perform pg_notify('pma_segment_ready_'||md5(current_schema()),
            'stopped:'||b.tenant_id||':'||(b.seal->>'sessionId')||':'||work.id||':'||seal_id||':'||b.source_offset);
        end if;
      else raise exception 'Unknown writer seal outcome'; end if;
    end if;
    cutoff:=b.source_offset;
  end loop;
  if page_end>cutoff then perform settle_input_range(src,part,cutoff,page_end); end if;
  update control_seal_positions set through_offset=page_end where topic=src and partition=part;
  return page_end;
end $$;

create function notify_session_work() returns trigger language plpgsql set search_path from current as $$
begin
  perform pg_notify('pma_segment_ready_'||md5(current_schema()),'work:'||s.tenant_id||':'||s.id)
    from sessions s where s.tenant_id=new.tenant_id and s.flow_id=new.flow_id;
  return null;
end $$;
create trigger session_work_opened after insert on turns for each row execute function notify_session_work();
create trigger session_work_changed after update of state on turns for each row
 when(old.state is distinct from new.state) execute function notify_session_work();

create view session_work_status as select s.tenant_id,s.id as session_id,s.flow_id,t.id as turn_id,
  coalesce(t.mailbox_position,0)::text as position,case when t.id is null then 'idle'
    when t.state in ('completed','cancelled','failed','timed_out') then 'closed'
    when t.started_at is null then 'waiting' else 'running' end as phase
  from sessions s left join lateral(select id,mailbox_position,state,started_at from turns
    where tenant_id=s.tenant_id and flow_id=s.flow_id order by mailbox_position desc limit 1) t on true;
