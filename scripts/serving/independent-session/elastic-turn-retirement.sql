-- Resource reservations can outlive the Session and its history. A control
-- settlement and a first reservation can arrive in either order.
create unique index managed_turn_open_binding on public.sandbox_tool_bindings(tenant_id,run_id) where not dispatch_closed;

create table elastic_turn_uses (
  tenant_id uuid not null,turn_id uuid not null,workspace_id uuid not null,compute_session_id uuid not null,
  environment_version_id uuid,allocation_id uuid,seal_topic text,seal_partition integer,seal_offset bigint,due_at timestamptz,
  primary key(tenant_id,turn_id),
  check(num_nonnulls(seal_topic,seal_partition,seal_offset,due_at) in (0,4))
);
create index elastic_turn_uses_due on elastic_turn_uses(due_at) where due_at is not null;
create index elastic_turn_uses_compute on elastic_turn_uses(tenant_id,workspace_id,compute_session_id,due_at);
create index elastic_turn_uses_allocation on elastic_turn_uses(allocation_id) where allocation_id is not null;
create index observed_workspace_intents on messages(tenant_id,flow_id,source_topic,source_partition,source_offset)
  where role='pma.tool-intent' and content::jsonb->>'toolName' in ('bash','read','write','edit');

-- Every non-empty writer Flow maps to one partition of the installed topic.
-- Compare the previous terminal only if it belongs to this source coordinate.
create function has_workspace_intent(t uuid,physical uuid,work_position bigint,src text,part int,through_offset bigint)
returns boolean language sql stable set search_path from current as $$
 select exists(select from messages m
   where m.tenant_id=t and m.flow_id=physical and m.source_topic=src and m.source_partition=part
     and m.source_offset<=through_offset and m.source_offset>coalesce((
       select p.output_seal_offset from turns p
       where p.tenant_id=t and p.flow_id=physical and p.mailbox_position<work_position and p.output_sealed_at is not null
         and exists(select from messages b where b.tenant_id=t and b.flow_id=physical and b.source_topic=src
           and b.source_partition=part and b.source_offset=p.output_seal_offset and b.content::jsonb->>'sealId'=p.output_seal_id::text)
       order by p.mailbox_position desc limit 1),-1)
     and m.role='pma.tool-intent' and m.content::jsonb->>'toolName' in ('bash','read','write','edit'))
$$;

create function schedule_elastic_retirement() returns trigger language plpgsql set search_path from current as $$
declare seal record;
begin
  select source_topic,source_partition,source_offset,created_at into strict seal from messages
    where tenant_id=new.tenant_id and flow_id=new.flow_id and source_offset=new.output_seal_offset
      and (sealed_writer_id is not null or role='pma.late-seal')
      and content::jsonb->>'outcome' in ('completed','cancelled','failed','timed_out') and content::jsonb->>'sealId'=new.output_seal_id::text;
  if has_workspace_intent(new.tenant_id,new.flow_id,new.mailbox_position,seal.source_topic,seal.source_partition,seal.source_offset)
    or exists(select from elastic_turn_uses where tenant_id=new.tenant_id and turn_id=new.id) then
    insert into elastic_turn_uses(tenant_id,turn_id,workspace_id,compute_session_id,environment_version_id,seal_topic,seal_partition,seal_offset,due_at)
    values(new.tenant_id,new.id,(new.workspace_grant->>'workspaceId')::uuid,(new.workspace_grant->>'computeSessionId')::uuid,
      (new.workspace_grant->>'environmentVersionId')::uuid,seal.source_topic,seal.source_partition,seal.source_offset,seal.created_at+interval '30 minutes')
    on conflict(tenant_id,turn_id) do update set seal_topic=excluded.seal_topic,seal_partition=excluded.seal_partition,
      seal_offset=excluded.seal_offset,due_at=excluded.due_at where elastic_turn_uses.due_at is null;
  end if;
  return null;
end $$;
create trigger observed_elastic_retirement after update of output_sealed_at on turns for each row
  when (new.output_sealed_at is not null and old.output_sealed_at is null
    and new.state in ('completed','cancelled','failed','timed_out') and new.workspace_grant->>'executionMode'='elastic')
  execute function schedule_elastic_retirement();

-- Called within the resource owner's existing workspace-locked transaction.
create function bind_elastic_turn(t uuid,work uuid,ws uuid,compute uuid,allocation uuid) returns void
language plpgsql set search_path from current as $$
declare ended timestamptz; env uuid;
begin
  select output_sealed_at,(workspace_grant->>'environmentVersionId')::uuid into strict ended,env from turns where tenant_id=t and id=work for share;
  if ended is not null and not exists(select from elastic_turn_uses u
      where u.tenant_id=t and u.turn_id=work and u.due_at>clock_timestamp()) then
    raise exception 'Sandbox retention expired for this Turn';
  end if;
  insert into elastic_turn_uses(tenant_id,turn_id,workspace_id,compute_session_id,environment_version_id,allocation_id)
    values(t,work,ws,compute,env,allocation)
    on conflict(tenant_id,turn_id) do update set allocation_id=excluded.allocation_id
      where elastic_turn_uses.workspace_id=ws and elastic_turn_uses.compute_session_id=compute
        and (elastic_turn_uses.due_at is null or elastic_turn_uses.due_at>clock_timestamp());
  if not found then raise exception 'Sandbox retirement or target changed before reservation'; end if;
end $$;

-- A newer user of the same compute may have an admitted intent whose first
-- reservation is still in flight. Source positions are compared only within
-- that user's Flow and Kafka partition; a writer fault does not end a Turn.
create index active_elastic_turn_targets on turns(tenant_id,(workspace_grant->>'workspaceId'),(workspace_grant->>'computeSessionId'))
  where workspace_grant->>'executionMode'='elastic' and output_sealed_at is null;
create function elastic_compute_held(t uuid,ws uuid,compute uuid,physical uuid) returns boolean
language sql stable set search_path from current as $$
 with versions as (select distinct environment_version_id as env from elastic_turn_uses where allocation_id=physical)
 select exists(select from elastic_turn_uses u where u.tenant_id=t and u.workspace_id=ws and u.compute_session_id=compute
    and (u.allocation_id=physical or (u.allocation_id is null and u.environment_version_id in (select env from versions)))
    and (u.due_at is null or u.due_at>statement_timestamp()))
 or exists(select from turns a where a.tenant_id=t and a.workspace_grant->>'workspaceId'=ws::text
    and a.workspace_grant->>'computeSessionId'=compute::text and a.workspace_grant->>'executionMode'='elastic'
    and (a.workspace_grant->>'environmentVersionId')::uuid in (select env from versions)
    and a.output_sealed_at is null and a.state not in ('completed','cancelled','failed','timed_out')
    and has_workspace_intent(t,a.flow_id,a.mailbox_position,(select topic from installation),
      (select m.source_partition from messages m where m.tenant_id=t and m.flow_id=a.flow_id
        and m.source_topic=(select topic from installation) and m.source_partition is not null limit 1),
      9223372036854775807))

$$;

-- Only management may close a resource. Lock in reservation order; retest
-- claims in a new statement after acquiring the workspace lock.
create function claim_observed_elastic(domain_id text,owner_id uuid,batch_size integer)
returns setof public.workspace_runtimes language plpgsql set search_path from current as $$
declare ws_ids uuid[];
begin
  with candidates as (
    select w.id from public.workspace_runtimes r join public.workspaces w on w.id=r.workspace_id
      where r.sandbox_domain_id=domain_id and r.owner_instance_id=owner_id and r.state='allocated' and not r.allocation_closed
        and exists(select from elastic_turn_uses u where u.allocation_id=r.workspace_runtime_id and u.due_at<=statement_timestamp())
        and not elastic_compute_held(r.tenant_id,r.workspace_id,r.compute_session_id,r.workspace_runtime_id)
      order by r.workspace_runtime_id limit batch_size for update of w skip locked
  ) select array_agg(id) into ws_ids from candidates;
  if ws_ids is not null then
    return query
      with expired as (
        select r.workspace_runtime_id,max(u.due_at) as cutoff
        from public.workspace_runtimes r join elastic_turn_uses u on u.tenant_id=r.tenant_id and u.allocation_id=r.workspace_runtime_id
        where r.workspace_id=any(ws_ids) and r.sandbox_domain_id=domain_id and r.owner_instance_id=owner_id
          and r.state='allocated' and not r.allocation_closed
          and not elastic_compute_held(r.tenant_id,r.workspace_id,r.compute_session_id,r.workspace_runtime_id)
        group by r.workspace_runtime_id limit batch_size
      ) update public.workspace_runtimes r set state='cleaning',allocation_closed=true,
          idle_expires_at=e.cutoff,failure_code='runtime_idle_expired',updated_at=clock_timestamp()
        from expired e where r.workspace_runtime_id=e.workspace_runtime_id returning r.*;
  end if;
  -- Keep unresolved physical creations until management has confirmed absence.
  delete from elastic_turn_uses where (tenant_id,turn_id) in (
    select u.tenant_id,u.turn_id from elastic_turn_uses u where u.due_at<=statement_timestamp()
      and not exists(select from public.workspace_runtimes r where r.workspace_runtime_id=u.allocation_id and r.state<>'released')
    order by u.due_at limit batch_size for update of u skip locked);
end $$;
