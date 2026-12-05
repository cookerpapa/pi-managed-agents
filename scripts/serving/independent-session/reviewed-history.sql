-- Recover a missing native-row source only from unambiguous evidence for that
-- exact Flow and Pi commit. A source-less import of a fence is internal history.
with missing as (
 select distinct tenant_id,flow_id,commit_seq from messages where source_offset is null and entry_id is not null
), known as (
 select m.tenant_id,m.flow_id,m.commit_seq,min(m.source_topic) topic,min(m.source_partition) part,min(m.source_offset) pos
 from missing x join messages m using(tenant_id,flow_id,commit_seq) where m.source_offset is not null
 group by m.tenant_id,m.flow_id,m.commit_seq having count(distinct (m.source_topic,m.source_partition,m.source_offset))=1
)
update messages m set source_topic=k.topic,source_partition=k.part,source_offset=k.pos from known k
 where (m.tenant_id,m.flow_id,m.commit_seq)=(k.tenant_id,k.flow_id,k.commit_seq) and m.entry_id is not null and m.source_offset is null;
do $$ declare bad uuid; begin
 select m.flow_id into bad from messages m
   where m.entry_id is not null or m.role in ('pma.compact-request','pma.tool-intent','pma.bash-intent','pma.delegation')
   group by m.tenant_id,m.flow_id,m.source_topic,m.source_partition,m.source_offset,m.ordinal
   having m.source_offset is null or m.ordinal is null or m.ordinal not between 0 and 2147483646 or count(*)>1 limit 1;
 if found then raise exception 'Missing or ambiguous source position for native history on Flow %',bad; end if;
end $$;

-- Check the previous and replacement membership in the same drained snapshot.
-- Ordinary pins name the last native entry; interrupted pins already carry their seal.
create temporary table previous_segment_limits on commit drop as
 select tenant_id,destination_flow,segment_no,last_entry,through_seq,through_ordinal from flow_segments;
update flow_segments g set cut_topic=m.source_topic,cut_partition=m.source_partition,cut_offset=m.source_offset,
  through_seq=m.commit_seq,through_ordinal=m.ordinal
from messages m where g.interrupted_entry_id is null and m.tenant_id=g.tenant_id and m.flow_id=g.source_flow
  and m.conversation_id=g.conversation_id and m.entry_id=g.last_entry and m.commit_seq<=g.through_seq
  and m.source_offset is not null;
do $$ declare bad uuid; begin
  select g.destination_flow into bad from flow_segments g join previous_segment_limits p using(tenant_id,destination_flow,segment_no)
    where g.cut_offset is null or exists(
      select from messages m where m.tenant_id=g.tenant_id and m.flow_id=g.source_flow and m.conversation_id=g.conversation_id
        and m.entry_id>=g.first_entry and ((m.entry_id<=p.last_entry and (m.commit_seq,m.ordinal)<=(p.through_seq,p.through_ordinal)) is distinct from
        coalesce(m.source_topic=g.cut_topic and m.source_partition=g.cut_partition and (m.source_offset,m.ordinal)<=(g.cut_offset,g.through_ordinal),false))) limit 1;
  if found then raise exception 'Cannot preserve the pinned source interval for Flow %',bad; end if;
end $$;
alter table flow_segments alter column cut_topic set not null,alter column cut_partition set not null,alter column cut_offset set not null,
  add check(interrupted_entry_id is null or through_ordinal=2147483647);

-- Preserve the exact founding call for both fresh and branch children. A missing
-- Turn can still be resolved from the parent's pinned history if the call is unique.
alter table sessions add column parent_call_flow_id uuid;
with matches as (
 select c.tenant_id,c.id,m.flow_id,m.entry_id,m.commit_seq,b.ordinality,b.block->>'id' call_id
 from sessions c left join turns w on w.tenant_id=c.tenant_id and w.id=c.parent_turn_id
 cross join lateral web_history_ranges(c.tenant_id,c.parent_session_id) g
 join messages m on m.tenant_id=c.tenant_id and m.flow_id=g.physical and m.role='assistant'
   and m.entry_id between g.entry_lo and g.entry_hi and (m.commit_seq,m.ordinal)<=(g.cut_seq,g.cut_ordinal)
   and (w.flow_id is null or m.flow_id=w.flow_id) and (c.parent_call_entry is null or c.parent_call_entry=m.entry_id)
   and (c.parent_call_seq is null or c.parent_call_seq=m.commit_seq)
 cross join lateral jsonb_array_elements(m.content::jsonb#>'{model,0,content}') with ordinality b(block,ordinality)
 where c.parent_session_id is not null and b.block->>'type'='toolCall' and b.block->>'name'='subagent'
   and (c.parent_call_block is null or c.parent_call_block=b.ordinality)
   and case when c.parent_call_id is not null then c.parent_call_id=b.block->>'id'
       else (w.id is not null or num_nonnulls(c.parent_call_entry,c.parent_call_seq,c.parent_call_block)=3)
         and b.block#>>'{arguments,name}'=c.agent_name end
), unique_call as (select *,count(*) over(partition by tenant_id,id) n from matches)
update sessions c set parent_call_flow_id=u.flow_id,parent_call_entry=u.entry_id,parent_call_seq=u.commit_seq,
  parent_call_block=u.ordinality,parent_call_id=u.call_id
from unique_call u where u.n=1 and c.id=u.id and c.tenant_id=u.tenant_id;
do $$ declare missing uuid;begin
 select id into missing from sessions where parent_session_id is not null and parent_call_flow_id is null limit 1;
 if found then raise exception 'Cannot uniquely locate the founding subagent call for Session %',missing;end if;
end $$;
alter table sessions add check ((parent_session_id is null)=(parent_call_flow_id is null));

-- Native ID readers derive their upper ID from the retained source. Only rows
-- addressable in a single Flow are compared, including the original native slot.
create view flow_segment_ranges as
 select g.tenant_id,g.destination_flow,g.segment_no,g.source_flow,g.conversation_id,g.first_entry,
   g.through_seq,g.through_position,g.tail_coverage,g.through_ordinal,g.cut_topic,g.cut_partition,g.cut_offset,g.interrupted_entry_id,
   case when g.interrupted_entry_id is null then (
    select m.entry_id from messages m where m.tenant_id=g.tenant_id and m.flow_id=g.source_flow and m.conversation_id=g.conversation_id
      and m.source_topic=g.cut_topic and m.source_partition=g.cut_partition and m.source_offset=g.cut_offset and m.ordinal=g.through_ordinal
      and m.entry_id is not null
   ) else (
    select m.entry_id from messages m where m.tenant_id=g.tenant_id and m.flow_id=g.source_flow and m.conversation_id=g.conversation_id
      and m.entry_id is not null and m.source_topic=g.cut_topic and m.source_partition=g.cut_partition
      and (m.source_offset,m.ordinal)<=(g.cut_offset,g.through_ordinal) order by m.source_offset desc,m.ordinal desc limit 1
   ) end as entry_hi
 from flow_segments g;


create function freeze_source_segments(t uuid,src uuid,dest uuid,physical uuid,lane bigint,
  ceiling bigint,mailbox bigint,coverage bigint,slot int,topic text,part int,pos bigint,interrupted bigint)
returns void language plpgsql set search_path from current as $$
declare boundary flow_segments%rowtype; n int;
begin
  if src=dest or exists(select from flow_segments where tenant_id=t and destination_flow=dest) then
    raise exception 'Fork destination is not empty'; end if;
  if physical<>src then
    select * into strict boundary from flow_segments where tenant_id=t and destination_flow=src and source_flow=physical and conversation_id=lane
      and cut_topic=topic and cut_partition=part and (pos,slot)<=(cut_offset,through_ordinal);
  end if;
  insert into flow_segments(tenant_id,destination_flow,segment_no,source_flow,conversation_id,first_entry,through_seq,through_position,tail_coverage,through_ordinal,cut_topic,cut_partition,cut_offset,interrupted_entry_id)
    select t,dest,g.segment_no,g.source_flow,g.conversation_id,g.first_entry,g.through_seq,g.through_position,
      g.tail_coverage,g.through_ordinal,g.cut_topic,g.cut_partition,g.cut_offset,g.interrupted_entry_id
    from flow_segments g where g.tenant_id=t and g.destination_flow=src and (src=physical or g.segment_no<boundary.segment_no);
  select coalesce(max(segment_no),0)+1 into n from flow_segments where tenant_id=t and destination_flow=dest;
  insert into flow_segments(tenant_id,destination_flow,segment_no,source_flow,conversation_id,first_entry,through_seq,through_position,tail_coverage,through_ordinal,cut_topic,cut_partition,cut_offset,interrupted_entry_id)
    values(t,dest,n,physical,lane,coalesce(boundary.first_entry,1),ceiling,mailbox,
      coalesce(coverage,case when mailbox=boundary.through_position then boundary.tail_coverage end),slot,topic,part,pos,interrupted);
end $$;

create or replace function visible_history_point(t uuid,win uuid,address jsonb)
returns table(physical uuid,segment_no int,seq bigint,ord int,pos bigint,role text,entry bigint,topic text,part int)
language sql stable set search_path from current as $$
 select f.physical,f.segment_no,m.commit_seq,m.ordinal,m.source_offset,m.role,m.entry_id,m.source_topic,m.source_partition
 from web_history_ranges(t,win) f join chat_history_records m on m.tenant_id=t and m.flow_id=f.physical and m.conversation_id=f.source_lane
 where exists(select from sessions where tenant_id=t and id=win and flow_id=(address->>'window')::uuid)
   and f.physical=(address->>'source')::uuid and m.source_topic=address->>'topic'
   and m.source_partition=(address->>'partition')::int and m.source_offset=(address->>'offset')::bigint and m.ordinal=(address->>'slot')::int
   and (f.cut_offset is null or (m.source_topic=f.cut_topic and m.source_partition=f.cut_partition and (m.source_offset,m.ordinal)<=(f.cut_offset,f.cut_ordinal)))
   and ((m.entry_id between f.entry_lo and f.entry_hi and m.role not in ('pi.system','system'))
     or (m.role='pma.compact-request' and m.input_display ? 'initial')
     or (f.through_position is null and m.role in ('pma.tool-intent','pma.delegation','pma.bash-intent'))
     or (m.role='pma.interrupted-text' and (m.commit_seq<f.cut_seq or f.tail_coverage is null or m.display_through<=f.tail_coverage)
        and jsonb_array_length(chat_frozen_text(t,f.physical,m.commit_seq,f.entry_lo,f.entry_hi,f.cut_seq,m.content)::jsonb->'blocks')>0))
$$;
