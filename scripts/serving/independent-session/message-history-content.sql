-- The metadata line is independent of the serialized Pi record. In particular,
-- inspecting that line does not parse native escapes as PostgreSQL jsonb.
create function message_history_metadata(body text) returns jsonb
language sql immutable strict parallel safe as $$
  select case when left(body,14)='{"pmaHistory":' then substring(split_part(body,E'\n',1) from 15)::jsonb end
$$;

create function message_history_body(body text) returns text
language sql immutable strict parallel safe as $$
  select case when left(body,14)<>'{"pmaHistory":' then body
    when substring(body from strpos(body,E'\n')+1 for 1)=',' then '{'||substring(body from strpos(body,E'\n')+2)
    else '{}' end
$$;

create function message_history_content(body text,input_id text,display jsonb,attachments jsonb) returns text
language plpgsql immutable parallel safe as $$
declare metadata jsonb;
begin
  if input_id is null and display is null and attachments is null then return body; end if;
  if left(body,1)<>'{' or left(body,14)='{"pmaHistory":' then
    raise exception 'Unsupported message history content';
  end if;
  metadata:=case when input_id is null then '{}'::jsonb else jsonb_build_object('inputId',input_id) end
    ||case when display is null then '{}'::jsonb else jsonb_build_object('inputDisplay',display) end
    ||case when attachments is null then '{}'::jsonb else jsonb_build_object('attachments',attachments) end;
  return '{"pmaHistory":'||metadata::text||E'\n'||case
    when body='{}' then '}' else ','||substring(body from 2) end;
end $$;
