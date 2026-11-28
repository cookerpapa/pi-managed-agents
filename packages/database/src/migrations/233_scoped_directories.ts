import { sql, type Kysely } from "kysely";

/** Catalog publication and user edits rarely change. Readers never advance these revisions. */
export async function up(db: Kysely<unknown>) {
  await sql`
    create table directory_revisions(
      tenant_id uuid not null references tenants(id) on delete cascade,
      directory text not null check(directory in ('skill','mcp')),
      scope_kind text not null check(scope_kind in ('tenant','personal','project')),
      scope_id uuid not null, revision bigint not null,
      primary key(tenant_id,directory,scope_kind,scope_id)
    );
    create function advance_directory(t uuid,d text,k text,s uuid) returns bigint
    language plpgsql set search_path=public,pg_catalog as $$
    declare n bigint;
    begin
      insert into directory_revisions values(t,d,k,s,1) on conflict(tenant_id,directory,scope_kind,scope_id)
        do update set revision=directory_revisions.revision+1 returning revision into n;
      perform pg_notify('pi_cloud_scoped_directories',concat_ws('/',t,k,s,d,n));
      return n;
    end $$;
    create function skill_directory_changed() returns trigger language plpgsql set search_path=public,pg_catalog as $$
    begin
      if tg_op='DELETE' then perform advance_directory(old.tenant_id,'skill',old.scope_kind,old.scope_id);
      else perform advance_directory(new.tenant_id,'skill',new.scope_kind,new.scope_id);
      end if;
      return null;
    end $$;
    create trigger skill_directory_changed after insert or update or delete on skill_installations
      for each row execute function skill_directory_changed();

    alter table mcp_connections add admission_generation bigint not null default 1,
      add tool_generations jsonb not null default '{}';
    update mcp_connections c set admission_generation=case when c.enabled and c.status='ready' and c.checked_revision=c.revision
      then p.generation else p.generation+1 end from tool_catalog_publication p where p.scope='mcp:'||c.id;
    create function maintain_mcp_admission() returns trigger language plpgsql set search_path=public,pg_catalog as $$
    declare floor bigint; item jsonb; prior jsonb; limits jsonb:='{}';
    begin
      if (old.endpoint,old.credential_revision,old.visibility,old.enabled,old.deleted_at,old.tools,old.allowed_tools)
         is not distinct from (new.endpoint,new.credential_revision,new.visibility,new.enabled,new.deleted_at,new.tools,new.allowed_tools)
         then return new; end if;
      select coalesce((select generation from tool_catalog_publication where scope='mcp:'||new.id),0)+1 into floor;
      if (old.endpoint,old.credential_revision,old.visibility,old.enabled,old.deleted_at)
          is distinct from (new.endpoint,new.credential_revision,new.visibility,new.enabled,new.deleted_at)
        then new.admission_generation:=floor; end if;
      select coalesce(jsonb_object_agg(v->>'platformName',v),'{}') into prior
        from jsonb_array_elements(old.tools) v where old.allowed_tools is null or old.allowed_tools ? (v->>'name');
      for item in select v from jsonb_array_elements(new.tools) v where new.allowed_tools is null or new.allowed_tools ? (v->>'name') loop
        if (prior->(item->>'platformName')) is distinct from item then
          limits:=limits||jsonb_build_object(item->>'platformName',floor);
        elsif old.tool_generations ? (item->>'platformName') then
          limits:=limits||jsonb_build_object(item->>'platformName',old.tool_generations->(item->>'platformName'));
        end if;
      end loop;
      new.tool_generations:=limits;
      return new;
    end $$;
    create trigger mcp_admission_changed before update of endpoint,credential_revision,visibility,enabled,deleted_at,tools,allowed_tools on mcp_connections
      for each row execute function maintain_mcp_admission();

    create function mcp_directory_changed() returns trigger language plpgsql set search_path=public,pg_catalog as $$
    declare t uuid; u uuid; old_kind text; new_kind text;
    begin
      t:=(new.mcp->>'tenantId')::uuid; u:=(new.mcp->>'ownerUserId')::uuid;
      new_kind:=case when new.mcp->>'visibility'='organization' then 'tenant' else 'personal' end;
      if tg_op='UPDATE' then
        old_kind:=case when old.mcp->>'visibility'='organization' then 'tenant' else 'personal' end;
        if old_kind<>new_kind then perform advance_directory(t,'mcp',old_kind,case when old_kind='tenant' then t else u end); end if;
      end if;
      perform advance_directory(t,'mcp',new_kind,case when new_kind='tenant' then t else u end);
      return null;
    end $$;
    create trigger mcp_scope_changed after insert or update of generation on tool_catalog_publication
      for each row when(new.mcp is not null) execute function mcp_directory_changed();
    create trigger mcp_scope_ready after update of published_generation on tool_catalog_publication
      for each row when(new.mcp is not null and new.published_generation=new.generation and old.published_generation is distinct from new.published_generation)
      execute function mcp_directory_changed();
  `.execute(db);
}
export async function down(db: Kysely<unknown>) {
  await sql`drop trigger mcp_scope_ready on tool_catalog_publication; drop trigger mcp_scope_changed on tool_catalog_publication;
    drop function mcp_directory_changed(); drop trigger mcp_admission_changed on mcp_connections; drop function maintain_mcp_admission();
    alter table mcp_connections drop column admission_generation, drop column tool_generations;
    drop trigger skill_directory_changed on skill_installations; drop function skill_directory_changed();
    drop function advance_directory(uuid,text,text,uuid); drop table directory_revisions`.execute(
    db,
  );
}
