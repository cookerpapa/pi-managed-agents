-- A frozen segment can terminate on a native row or on an interrupted-text seal.
-- All new fields are populated only when a reference to history is created.
alter table flow_segments add column through_ordinal integer not null default 2147483647,
  add column cut_topic text, add column cut_partition integer, add column cut_offset bigint,
  add column interrupted_entry_id bigint,
  add check(num_nonnulls(cut_topic,cut_partition,cut_offset) in (0,3)),
  add check(interrupted_entry_id is null or (cut_offset is not null and interrupted_entry_id>last_entry));
create or replace function web_history_ranges(t uuid, win uuid)
returns table(segment_no int,physical uuid,source_lane bigint,entry_lo bigint,entry_hi bigint,cut_seq bigint,
 prior_positions bigint,through_position bigint,tail_coverage bigint,cut_ordinal int,cut_topic text,cut_partition int,cut_offset bigint)
language sql stable set search_path from current as $$
 select f.*,coalesce(g.through_ordinal,2147483647),g.cut_topic,g.cut_partition,g.cut_offset
 from chat_history_ranges(t,win) f left join sessions s on s.tenant_id=t and s.id=win
 left join flow_segments g on g.tenant_id=t and g.destination_flow=s.flow_id and g.segment_no=f.segment_no
$$;

-- Compaction/opening entries, input entries and seals are indexed independently.
create or replace function history_opening(t uuid, src uuid, seq bigint, ord int)
returns table(input_id uuid, metadata jsonb, at_seq bigint, at_ordinal int, at_offset bigint)
language sql stable set search_path from current as $$
 select coalesce(h.source_input_id::uuid,h.compact_request_id),h.input_display,h.commit_seq,h.ordinal,h.source_offset
 from messages h where h.tenant_id=t and h.flow_id=src and h.input_display ? 'initial'
   and (h.commit_seq,h.ordinal)<=(seq,ord) order by h.commit_seq desc,h.ordinal desc limit 1
$$;

create or replace function freeze_flow_segments(t uuid, src uuid, dest uuid, physical uuid, lane bigint,
  anchor bigint, ceiling bigint, mailbox bigint, partial_coverage bigint) returns void language plpgsql set search_path from current as $$
declare boundary flow_segments%rowtype; last_no int;
begin
  if src=dest or exists(select from flow_segments where tenant_id=t and destination_flow=dest) then
    raise exception 'Fork destination is not empty';
  end if;
  if physical<>src then
    select * into strict boundary from flow_segments where tenant_id=t and destination_flow=src
      and source_flow=physical and conversation_id=lane and anchor between first_entry and last_entry;
  end if;
  insert into flow_segments select t,dest,g.segment_no,g.source_flow,g.conversation_id,g.first_entry,g.last_entry,
    g.through_seq,g.through_position,g.tail_coverage,g.through_ordinal,g.cut_topic,g.cut_partition,g.cut_offset,g.interrupted_entry_id
    from flow_segments g where g.tenant_id=t and g.destination_flow=src and (physical=src or g.segment_no<boundary.segment_no);
  select coalesce(max(segment_no),0)+1 into last_no from flow_segments where tenant_id=t and destination_flow=dest;
  insert into flow_segments(tenant_id,destination_flow,segment_no,source_flow,conversation_id,first_entry,last_entry,
    through_seq,through_position,tail_coverage,through_ordinal,cut_topic,cut_partition,cut_offset,interrupted_entry_id)
    values(t,dest,last_no,physical,lane,coalesce(boundary.first_entry,1),anchor,least(ceiling,boundary.through_seq),mailbox,
    coalesce(partial_coverage,case when mailbox=boundary.through_position then boundary.tail_coverage end),
    case when ceiling>=boundary.through_seq then boundary.through_ordinal else 2147483647 end,
    case when ceiling>=boundary.through_seq then boundary.cut_topic end,
    case when ceiling>=boundary.through_seq then boundary.cut_partition end,
    case when ceiling>=boundary.through_seq then boundary.cut_offset end,
    case when ceiling>=boundary.through_seq and anchor=boundary.last_entry then boundary.interrupted_entry_id end);
end $$;


create function visible_history_point(t uuid, win uuid, address jsonb)
returns table(physical uuid,segment_no int,seq bigint,ord int,pos bigint,role text,entry bigint,topic text,part int)
language sql stable set search_path from current as $$
 select f.physical,f.segment_no,m.commit_seq,m.ordinal,m.source_offset,m.role,m.entry_id,m.source_topic,m.source_partition
 from web_history_ranges(t,win) f join chat_history_records m on m.tenant_id=t and m.flow_id=f.physical
   and m.conversation_id=f.source_lane
 where exists(select from sessions s where s.tenant_id=t and s.id=win and s.flow_id=(address->>'window')::uuid)
   and f.physical=(address->>'source')::uuid and (m.commit_seq,m.ordinal)<=(f.cut_seq,f.cut_ordinal)
   and ((address->>'kind'='message' and m.role<>'pma.interrupted-text'
      and (m.commit_seq,m.ordinal)=((address->>'seq')::bigint,(address->>'ordinal')::int)
      and (m.entry_id between f.entry_lo and f.entry_hi or (m.role='pma.compact-request' and m.input_display ? 'initial')
        or (f.through_position is null and m.role in ('pma.tool-intent','pma.delegation','pma.bash-intent'))))
     or (address->>'kind'='interrupted' and m.role='pma.interrupted-text'
       and (m.source_topic,m.source_partition,m.source_offset)=(address->>'topic',(address->>'partition')::int,(address->>'offset')::bigint)
       and (f.cut_offset is null or (m.source_topic=f.cut_topic and m.source_partition=f.cut_partition and m.source_offset<=f.cut_offset))
       and (m.commit_seq<f.cut_seq or f.tail_coverage is null or m.display_through<=f.tail_coverage)
       and jsonb_array_length(chat_frozen_text(t,f.physical,m.commit_seq,f.entry_lo,f.entry_hi,f.cut_seq,m.content)::jsonb->'blocks')>0))
   and m.role not in ('pi.system','system')
$$;

-- Check the control boundary while holding the logical Session lock also used
-- by claim. Locate the selected message exclusively through the visible history.
create function pin_web_position(t uuid, win uuid, dest uuid, address jsonb) returns bigint
language plpgsql set search_path from current as $$
declare own sessions%rowtype; point record; opening record; fence record; config record;
        last_id bigint; reserved bigint; kind text;
begin
  perform pg_advisory_xact_lock_shared(hashtextextended(t::text,17));
  select * into own from sessions where tenant_id=t and id=win for update;
  if not found or own.flow_id<>(address->>'window')::uuid or win<>(address->>'session')::uuid then
    raise exception 'History view changed' using errcode='PZ005';
  end if;
  if exists(select from turns w where w.tenant_id=t and w.flow_id=own.flow_id and
    (w.state not in ('completed','cancelled','failed','timed_out') or (w.output_seal_id is not null and w.output_sealed_at is null)))
    or exists(select from public.session_leases l where l.tenant_id=t and l.pi_session_id=win::text and l.released_at is null)
    or coalesce((select w.state from turns w where w.tenant_id=t and w.flow_id=own.flow_id
         order by w.mailbox_position desc limit 1),'completed') not in ('completed','cancelled') then
    raise exception 'Source has unfinished work' using errcode='PZ004';
  end if;
  select * into point from visible_history_point(t,win,address);
  if not found or point.role not in ('assistant','pma.interrupted-text') then
    raise exception 'Invisible or ineligible answer' using errcode='PZ005';
  end if;
  select * into strict opening from history_opening(t,point.physical,point.seq,point.ord);
  select b.content::jsonb->>'outcome' as outcome,b.source_offset into fence from messages b
    where b.tenant_id=t and b.flow_id=point.physical and b.source_topic=point.topic and b.source_partition=point.part
      and b.source_offset>=point.pos and b.sealed_writer_id is not null and
      (point.role='pma.interrupted-text' or b.content::jsonb->>'outcome'<>'worker_lost')
    order by b.source_offset limit 1;
  if fence.outcome is null then raise exception 'Unsealed answer' using errcode='PZ005'; end if;
  if point.role='assistant' then
    select content::jsonb#>>'{model,0,stopReason}' into kind from messages where tenant_id=t and flow_id=point.physical
      and (commit_seq,ordinal)=(point.seq,point.ord);
    if kind is null or kind not in ('length','stop','aborted') or fence.outcome not in ('completed','cancelled') or (kind<>'aborted' and exists(
      select from messages m where m.tenant_id=t and m.flow_id=point.physical and m.role='assistant'
      and m.source_offset between point.pos and fence.source_offset and (m.commit_seq,m.ordinal)>(point.seq,point.ord)
      and m.content::jsonb#>>'{model,0,stopReason}' in ('length','stop','aborted'))) then
      raise exception 'Not the settled answer' using errcode='PZ005';
    end if;
  end if;
  -- The largest visible native ID can precede the clicked answer in publication order.
  select max(m.entry_id) into last_id from messages m join web_history_ranges(t,win) f on f.physical=m.flow_id
    where m.tenant_id=t and m.flow_id=point.physical and m.conversation_id=f.source_lane
    and m.entry_id between f.entry_lo and f.entry_hi and (m.commit_seq,m.ordinal)<=(point.seq,point.ord);
  if last_id is null then raise exception 'Missing native prefix' using errcode='PZ005'; end if;
  select * into config from fork_agent_at(t,point.physical,1,point.seq);
  select greatest(native_id_floor,last_id+1) into strict reserved from flows where tenant_id=t and flow_id=point.physical;
  insert into flows(tenant_id,flow_id,native_id_floor,agent_base_stream,agent_base_seq,agent_base_ordinal)
    values(t,dest,reserved+case when point.role='pma.interrupted-text' then 1 else 0 end,
      config.flow_id,config.commit_seq,config.ordinal);
  perform freeze_flow_segments(t,own.flow_id,dest,point.physical,1,last_id,point.seq,
    (opening.metadata->>'position')::bigint,null);
  update flow_segments set through_ordinal=point.ord,cut_topic=point.topic,cut_partition=point.part,cut_offset=point.pos,
     interrupted_entry_id=case when point.role='pma.interrupted-text' then reserved end
    where tenant_id=t and destination_flow=dest and source_flow=point.physical;
  return last_id;
end $$;

alter table session_history_edits drop constraint session_history_edits_check,
  add check(num_nonnulls(new_flow_id,anchor_flow_id,anchor_lane,anchor_entry_id,through_seq)=case kind when 'prune' then 5 else 0 end);

-- A child inheriting the model request can start while its parent is busy. The
-- caller establishes command authority; this function only freezes the request's visible data.
create function pin_request_prefix(t uuid, win uuid, dest uuid, lane bigint, anchor bigint, publication bigint)
returns boolean language plpgsql set search_path from current as $$
declare own uuid; point record; config record; last_seq bigint; coverage bigint;
begin
  select flow_id into strict own from sessions where tenant_id=t and id=win for share;
  select m.flow_id,m.commit_seq,m.ordinal,f.cut_seq,f.cut_ordinal,f.tail_coverage,
    f.through_position,h.metadata into point from web_history_ranges(t,win) f join messages m
    on m.tenant_id=t and m.flow_id=f.physical and m.conversation_id=lane and m.entry_id=anchor
    and m.entry_id between f.entry_lo and f.entry_hi and (m.commit_seq,m.ordinal)<=(f.cut_seq,f.cut_ordinal)
    left join lateral history_opening(t,m.flow_id,m.commit_seq,m.ordinal) h on true
    where m.commit_seq<=coalesce(publication,m.commit_seq);
  if not found then return false; end if;
  last_seq:=least(coalesce(publication,point.commit_seq),point.cut_seq);
  select * into config from fork_agent_at(t,point.flow_id,lane,point.commit_seq);
  select greatest(1,coalesce(max(display_through),0)) into coverage from messages
    where tenant_id=t and flow_id=point.flow_id and commit_seq<=last_seq;
  insert into flows(tenant_id,flow_id,native_id_floor,agent_base_stream,agent_base_seq,agent_base_ordinal)
    select t,dest,greatest(native_id_floor,anchor+1),config.flow_id,config.commit_seq,config.ordinal
      from flows where tenant_id=t and flow_id=point.flow_id;
  perform freeze_flow_segments(t,own,dest,point.flow_id,lane,anchor,last_seq,coalesce((point.metadata->>'position')::bigint,1),least(coverage,point.tail_coverage));
  return true;
end $$;

-- Attachments follow the same within-commit boundary as the displayed input.
create or replace function visible_message_attachment(t uuid,win uuid,asset uuid) returns boolean language sql stable set search_path from current as $$
 with visible as materialized (select * from web_history_ranges(t,win))
 select exists(select from visible f join messages m on m.tenant_id=t and m.flow_id=f.physical
  and m.conversation_id=f.source_lane and m.entry_id between f.entry_lo and f.entry_hi and (m.commit_seq,m.ordinal)<=(f.cut_seq,f.cut_ordinal)
  where m.attachment_refs ? asset::text)
 or exists(select from flow_input_assets a join visible f on f.physical=a.source_flow
  join messages m on m.tenant_id=a.tenant_id and m.flow_id=f.physical and m.conversation_id=f.source_lane
  and m.entry_id between f.entry_lo and f.entry_hi and (m.commit_seq,m.ordinal)<=(f.cut_seq,f.cut_ordinal)
  where a.tenant_id=t and a.attachment_id=asset and (m.source_input_id=a.request_key
    or (a.request_key=a.run_id::text and exists(select from jsonb_array_elements(coalesce(m.input_display->'uploads','[]')) u
      where coalesce(u#>>'{image,id}',u#>>'{original,attachment,id}')=asset::text))))
$$;
