create table flow_attachment_positions (
  tenant_id uuid not null,flow_id uuid not null,commit_seq bigint not null,ordinal int not null,attachment_id uuid not null,
  primary key(tenant_id,flow_id,commit_seq,ordinal,attachment_id),
  foreign key(tenant_id,flow_id,commit_seq,ordinal) references messages(tenant_id,flow_id,commit_seq,ordinal) on delete cascade
);
create index flow_attachment_object on flow_attachment_positions(tenant_id,attachment_id);
grant select,insert on flow_attachment_positions to pma_history_projector;

create function message_history_content(body text,input_id text,display jsonb) returns text
language plpgsql immutable parallel safe as $$
declare metadata jsonb;
begin
  if input_id is null and display is null then return body; end if;
  if left(body,1)<>'{' or left(body,14)='{"pmaHistory":' then
    raise exception 'Unsupported message history content';
  end if;
  metadata:=case when input_id is null then '{}'::jsonb else jsonb_build_object('inputId',input_id) end
    ||case when display is null then '{}'::jsonb else jsonb_build_object('inputDisplay',display) end;
  return '{"pmaHistory":'||metadata::text||E'\n'||case
    when body='{}' then '}' else ','||substring(body from 2) end;
end $$;

-- User upload originals and tool images can arrive in different parts of the
-- same publication. All are retained at the position of their message.
create function history_attachment_ids(refs jsonb,display jsonb) returns setof uuid
language sql immutable parallel safe as $$
  select ref::uuid from jsonb_object_keys(refs) ref
  union
  select coalesce(u#>>'{image,id}',u#>>'{original,attachment,id}')::uuid
  from jsonb_array_elements(display->'uploads') u
  where coalesce(u#>>'{image,id}',u#>>'{original,attachment,id}') is not null
$$;

insert into flow_attachment_positions(tenant_id,flow_id,commit_seq,ordinal,attachment_id)
select m.tenant_id,m.flow_id,m.commit_seq,m.ordinal,a.id
from messages m cross join lateral (select message_history_metadata(m.content) as meta) p
cross join lateral history_attachment_ids(p.meta->'attachments',p.meta->'inputDisplay') a(id)
where m.entry_id is not null and m.commit_seq is not null;

insert into flow_attachment_positions(tenant_id,flow_id,commit_seq,ordinal,attachment_id)
select m.tenant_id,m.flow_id,m.commit_seq,m.ordinal,a.attachment_id
from flow_input_assets a join messages m on m.tenant_id=a.tenant_id and m.flow_id=a.source_flow
  and m.entry_id is not null and m.commit_seq is not null
cross join lateral (select message_history_metadata(m.content) as meta) p
where p.meta->>'inputId'=a.request_key or (a.request_key=a.run_id::text and exists(
  select from history_attachment_ids(null,p.meta->'inputDisplay') id where id=a.attachment_id
))
on conflict do nothing;

update messages m set content=message_history_content(message_history_body(m.content),
  message_history_metadata(m.content)->>'inputId', message_history_metadata(m.content)->'inputDisplay')
where (message_history_metadata(m.content)->'attachments') is not null;
drop index fork_attachment_refs;

create or replace function visible_message_attachment(t uuid,win uuid,asset uuid) returns boolean
language sql stable set search_path from current as $$
  select exists(
    select from flow_attachment_positions a
    join messages m on (m.tenant_id,m.flow_id,m.commit_seq,m.ordinal)=(a.tenant_id,a.flow_id,a.commit_seq,a.ordinal)
    join web_history_ranges(t,win) f on f.physical=m.flow_id
      and m.entry_id between f.entry_lo and f.entry_hi and (m.commit_seq,m.ordinal)<=(f.cut_seq,f.cut_ordinal)
    where a.tenant_id=t and a.attachment_id=asset
  )
$$;
