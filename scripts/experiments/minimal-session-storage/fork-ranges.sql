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

create or replace function chat_history_ranges(t uuid, win uuid)
returns table(segment_no integer,physical uuid,source_lane bigint,entry_lo bigint,entry_hi bigint,
  cut_seq bigint,prior_positions bigint,through_position bigint,tail_coverage bigint)
language sql stable set search_path from current as $$
  with own as (select flow_id from sessions where tenant_id=t and id=win),
  path as (
    select g.segment_no,g.source_flow,g.conversation_id,g.first_entry,g.last_entry,g.through_seq,g.through_position,g.tail_coverage
    from flow_segments g join own on own.flow_id=g.destination_flow where g.tenant_id=t
    union all select 2147483647,flow_id,1,1,9007199254740991,9007199254740991,null,null from own
  ) select p.segment_no,p.source_flow,p.conversation_id,p.first_entry,p.last_entry,p.through_seq,
    coalesce(sum(p.through_position) over(order by p.segment_no rows between unbounded preceding and 1 preceding),0)::bigint,
    p.through_position,p.tail_coverage from path p
$$;

-- Apply the same entry and commit ceilings as the transcript. The separately
-- pinned original upload can differ from the normalized image in model history.
create or replace function visible_message_attachment(t uuid, win uuid, asset uuid)
returns boolean language sql stable set search_path from current as $$
  with visible as materialized (select * from chat_history_ranges(t, win))
  select exists (
    select from visible f join messages m on m.tenant_id=t and m.pi_session_id=f.physical
      and m.conversation_id=f.source_lane and m.entry_id between f.entry_lo and f.entry_hi
      and m.commit_seq<=f.cut_seq
    where m.attachment_refs is not null and m.attachment_refs ? asset::text
  ) or exists (
    select from flow_input_assets a join visible f on f.physical=a.source_flow
      join messages m on m.tenant_id=a.tenant_id and m.pi_session_id=a.source_flow
        and m.run_id=a.run_id and m.conversation_id=f.source_lane
        and m.entry_id between f.entry_lo and f.entry_hi and m.commit_seq<=f.cut_seq
    where a.tenant_id=t and a.attachment_id=asset
      and (m.source_input_id=a.request_key or a.request_key=a.run_id::text)
  )
$$;
