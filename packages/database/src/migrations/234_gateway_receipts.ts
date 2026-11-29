import { sql, type Kysely } from "kysely";

export async function up(db: Kysely<unknown>): Promise<void> {
  await sql`
create function public.pi_usage_canonical(v jsonb) returns text
language plpgsql immutable strict parallel safe set search_path = pg_catalog, pg_temp as $$
declare result text;
begin
  case jsonb_typeof(v)
    when 'object' then
      select '{'||coalesce(string_agg(to_jsonb(key)::text||':'||public.pi_usage_canonical(value),',' order by key collate "C"),'')||'}'
      into result from jsonb_each(v);
    when 'array' then
      select '['||coalesce(string_agg(public.pi_usage_canonical(value),',' order by ordinal),'')||']'
      into result from jsonb_array_elements(v) with ordinality a(value,ordinal);
    when 'number' then
      if (v::text)::numeric<>trunc((v::text)::numeric) or abs((v::text)::numeric)>9007199254740991 then
        raise exception 'Usage receipt contains an invalid count' using errcode='22023';
      end if;
      result:=trunc((v::text)::numeric)::text;
    else result:=v::text;
  end case;
  return result;
end $$;
create function public.pi_usage_hash(v jsonb) returns text language sql immutable strict parallel safe set search_path = pg_catalog, pg_temp
  return encode(sha256(convert_to(public.pi_usage_canonical(v),'UTF8')),'hex');

create function public.pi_record_model_usage(events jsonb) returns integer
language plpgsql security definer set search_path = pg_catalog, pg_temp as $$
declare event jsonb; c jsonb; receipt_id text; previous jsonb;
begin
  if events is null or jsonb_typeof(events)<>'array' or jsonb_array_length(events) not between 1 and 128 then
    raise exception 'Invalid model receipt batch' using errcode='22023';
  end if;
  for event in select value from jsonb_array_elements(events)
    order by value->'context'->>'invocationId',value->>'kind',value->>'executionId'
  loop
    c:=event->'context';
    if coalesce(c->>'version','')<>'1' or coalesce(event->>'kind','') not in ('started','attempt','usage','finished','interrupted')
      or coalesce(c->>'purpose','') not in ('agent','context_maintenance','image')
      or coalesce(c->>'provider','')='' or coalesce(c->>'model','')=''
      or (event->>'kind' in ('attempt','usage') and event->>'executionId' is null) then
      raise exception 'Invalid model source receipt' using errcode='22023';
    end if;
    if not (event ?& array['context','kind','occurredAt']) or
      event - array['context','kind','occurredAt','executionId','usage','cancelled','statusCode'] <> '{}'::jsonb or
      c - array['version','invocationId','tenantId','sessionId','runId','requestedAt','piSessionId','conversationId','provider','model','purpose','operationId','execution'] <> '{}'::jsonb or
      ((event->>'kind' in ('attempt','usage')) <> (event ? 'executionId')) or
      ((event->>'kind'='usage') <> (event ? 'usage')) or
      ((event->>'kind'='finished') <> (event ? 'statusCode')) or
      ((event->>'kind'='finished') <> (event ? 'cancelled')) then
      raise exception 'Invalid model receipt fields' using errcode='22023';
    end if;
    if c ? 'execution' and (not (c->'execution' ?& array['writerId','fencingToken'])
      or (c->'execution') - array['writerId','fencingToken','taskId'] <> '{}'::jsonb
      or (c->'execution'->>'writerId')::uuid is null or (c->'execution'->>'fencingToken')::bigint < 1) then
      raise exception 'Invalid model writer identity' using errcode='22023';
    end if;
    if event->>'kind'='usage' and (
      jsonb_typeof(event->'usage') is distinct from 'object'
      or not (event->'usage' ?& array['model','provider','serviceTier','failed','quality','tokens','unsupportedDimensions'])
      or (event->'usage') - array['model','provider','serviceTier','failed','quality','tokens','unsupportedDimensions','imageCount','webSearchRequests'] <> '{}'::jsonb
      or coalesce(event->'usage'->>'quality','') not in ('complete','inconsistent','unclassified')
      or jsonb_typeof(event->'usage'->'tokens') is distinct from 'object'
      or not (event->'usage'->'tokens' ?& array['input','cacheRead','cacheWrite','output','reasoning','unclassified','total'])
      or (event->'usage'->'tokens') - array['input','cacheRead','cacheWrite','output','reasoning','unclassified','total'] <> '{}'::jsonb
      or (event->'usage'->>'quality'='complete' and (event->'usage'->'tokens'->>'unclassified')::numeric<>0)
      or exists(select from jsonb_each(event->'usage') f where
        (f.key in ('model','provider','serviceTier') and (jsonb_typeof(f.value)<>'string' or length(f.value #>> '{}') not between 1 and 256))
        or (f.key in ('failed','unsupportedDimensions') and jsonb_typeof(f.value)<>'boolean')
        or (f.key in ('imageCount','webSearchRequests') and (jsonb_typeof(f.value)<>'number' or (f.value::text)::numeric<0)))
      or exists(select from jsonb_each(event->'usage'->'tokens') n where jsonb_typeof(n.value)<>'number' or (n.value::text)::numeric<0)
      or (select sum(value::numeric) from jsonb_each_text(event->'usage'->'tokens') where key<>'total')
        is distinct from (event->'usage'->'tokens'->>'total')::numeric
    ) then raise exception 'Invalid model usage' using errcode='22023'; end if;
    insert into public.model_invocations(id,tenant_id,session_id,run_id,requested_at,provider,model,purpose,context,context_hash)
      values((c->>'invocationId')::uuid,(c->>'tenantId')::uuid,(c->>'sessionId')::uuid,(c->>'runId')::uuid,
        (c->>'requestedAt')::timestamptz,c->>'provider',c->>'model',c->>'purpose',c,public.pi_usage_hash(c))
      on conflict(id) do nothing;
    if not found and not exists(select 1 from public.model_invocations where id=(c->>'invocationId')::uuid and context=c) then
      raise exception 'Model invocation identity changed' using errcode='23514';
    end if;
    receipt_id:=(c->>'invocationId')||':'||(event->>'kind')||case when event ? 'executionId' then ':'||(event->>'executionId') else '' end;
    insert into public.model_metering_events(id,invocation_id,kind,execution_id,occurred_at,payload,payload_hash,valuation)
      values(receipt_id,(c->>'invocationId')::uuid,event->>'kind',(event->>'executionId')::uuid,
        (event->>'occurredAt')::timestamptz,event,public.pi_usage_hash(event),null)
      on conflict(id) do nothing;
    if not found then
      select payload into previous from public.model_metering_events where id=receipt_id;
      if previous is distinct from event then raise exception 'Model receipt identity changed' using errcode='23514'; end if;
    end if;
  end loop;
  return jsonb_array_length(events);
end $$;

revoke all on function public.pi_record_model_usage(jsonb) from public;
create index model_usage_pending_valuation on public.model_metering_events(received_at,id) where kind='usage' and valuation is null;
`.execute(db);
}
