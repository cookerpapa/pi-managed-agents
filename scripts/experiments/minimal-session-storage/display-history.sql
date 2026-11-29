-- Web reconstruction uses only positions backed by a stable fact. An outstanding
-- remote intent already has a receipt; its result supersedes that receipt.
alter table messages add column if not exists display_through bigint;
create index if not exists messages_turn_display on messages(run_id,display_through desc)
  where display_through is not null;

create or replace function segment_display_seq(t uuid,r uuid,refs jsonb)
returns bigint language sql stable set search_path from current as $$
  select greatest(0::bigint,
    (select display_through from messages where tenant_id=t and run_id=r and display_through is not null
       order by display_through desc limit 1),
    case when refs<>'{}'::jsonb then (select max((v->>'displayThrough')::bigint) from jsonb_each(refs) x(k,v)) end)
$$;
create or replace function segment_display_native_seq(t uuid,r uuid,refs jsonb,head jsonb)
returns bigint language sql stable set search_path from current as $$
  select greatest(0::bigint,coalesce((head->>'seq')::bigint,
    (select coalesce((m.content::jsonb->>'nativeSequence')::bigint,(m.content::jsonb->>'displayNativeThrough')::bigint)
       from messages m where m.tenant_id=t and m.run_id=r and m.sealed_writer_id is not null order by source_offset desc limit 1)),
    (select commit_seq from messages where tenant_id=t and run_id=r and commit_seq is not null order by commit_seq desc limit 1),
    case when refs<>'{}'::jsonb then (select max((v->>'seq')::bigint) from jsonb_each(refs) x(k,v) where v?'displayThrough') end)
$$;

-- A fault before the first native publication has cutoff zero. An absent
-- predecessor is a fresh Turn. Both can bootstrap Pi from settled history.
create index if not exists writer_seal_position on messages(run_id,source_offset desc) where sealed_writer_id is not null;
create index if not exists sealed_flow_display on messages(tenant_id,pi_session_id,display_through desc) where sealed_writer_id is not null and display_through is not null;
create or replace function segment_fault_cutoff(t uuid,r uuid)
returns bigint language sql stable set search_path from current as $$
  select (content::jsonb->>'nativeSequence')::bigint from messages where tenant_id=t and run_id=r
    and sealed_writer_id is not null and content::jsonb->>'outcome'='worker_lost'
    order by source_offset desc limit 1
$$;
