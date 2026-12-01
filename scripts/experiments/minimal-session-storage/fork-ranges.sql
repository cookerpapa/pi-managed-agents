create or replace function flow_read_ranges(t uuid,window_id uuid)
returns table(physical uuid,through_position bigint,prior_positions bigint,entry_lo bigint,entry_hi bigint,cut_seq bigint,source_lane bigint,tail_coverage bigint)
language sql stable set search_path from current as $$
  with own as (select flow_id from sessions where tenant_id=t and id=window_id),
  path as (select segment_no,source_flow,through_position,first_entry,last_entry,through_seq,conversation_id,tail_coverage
    from flow_segments g join own on own.flow_id=g.destination_flow where tenant_id=t
    union all select 2147483647,flow_id,coalesce((select r.mailbox_position from TURN_RELATION r
       where r.tenant_id=t and r.session_id=own.flow_id and r.mailbox_position is not null order by r.mailbox_position desc limit 1),0),
       null,null,null,1,null from own)
  select source_flow,through_position,coalesce(sum(through_position) over(order by segment_no rows between unbounded preceding and 1 preceding),0)::bigint,
    first_entry,last_entry,through_seq,conversation_id,tail_coverage from path where through_position>0
$$;

create or replace function visible_message_attachment(t uuid,win uuid,asset uuid) returns boolean
language sql stable set search_path from current as $$
 select exists(select from flow_read_ranges(t,win) f join messages m
   on m.tenant_id=t and m.pi_session_id=f.physical and m.conversation_id=f.source_lane
   and m.entry_id between coalesce(f.entry_lo,1) and coalesce(f.entry_hi,9223372036854775807)
   and (f.cut_seq is null or m.commit_seq<=f.cut_seq) where m.attachment_refs is not null and m.attachment_refs ? asset::text)
   or exists(select from flow_input_assets a join TURN_RELATION r on r.tenant_id=a.tenant_id and r.id=a.run_id
     join flow_read_ranges(t,win) f on f.physical=a.source_flow and r.mailbox_position<=f.through_position
     where a.tenant_id=t and a.attachment_id=asset and (a.request_key=r.id::text or exists(
       select from messages m where m.tenant_id=t and m.pi_session_id=f.physical and m.run_id=r.id
       and m.conversation_id=f.source_lane and m.source_input_id=a.request_key
       and m.entry_id between coalesce(f.entry_lo,1) and coalesce(f.entry_hi,9223372036854775807)
       and (f.cut_seq is null or m.commit_seq<=f.cut_seq))))
$$;
