import { sql, type Kysely } from "kysely";

export async function up(db: Kysely<unknown>): Promise<void> {
  await sql`
    lock table public.development_environments in access exclusive mode;
    do $$ begin
      if exists(select 1 from public.development_environments
        where generation<>1 and state<>'released' and not allocation_absent)
      then raise exception 'Release older dedicated allocation generations before retiring their identity field'; end if;
    end $$;

    create or replace function public.pi_cloud_native_resource_identity() returns trigger language plpgsql as $$
    begin
      if TG_OP='UPDATE' then
        if (OLD.creation_spec is not null and NEW.creation_spec is distinct from OLD.creation_spec)
          or (OLD.provider_create_started_at is not null and NEW.provider_create_started_at is distinct from OLD.provider_create_started_at)
          or (OLD.allocation_closed and not NEW.allocation_closed)
          or (OLD.runtime_id is not null and NEW.runtime_id is not null and NEW.runtime_id is distinct from OLD.runtime_id)
          or (OLD.runtime_name is not null and NEW.runtime_name is not null and NEW.runtime_name is distinct from OLD.runtime_name)
        then raise exception 'Native resource identity cannot change or reopen'; end if;

        if TG_TABLE_NAME='development_environments' then
          if NEW.allocation_id is distinct from OLD.allocation_id
          then raise exception 'Dedicated machine allocation identity cannot change'; end if;
          if NEW.intent_revision<OLD.intent_revision
            or (NEW.desired_state is distinct from OLD.desired_state and NEW.intent_revision<>OLD.intent_revision+1)
          then raise exception 'Machine intent revision must advance'; end if;
          if OLD.allocation_absent and not NEW.allocation_absent
          then raise exception 'Confirmed provider removal cannot be undone'; end if;
        end if;
      end if;
      if NEW.provider_create_started_at is not null and NEW.creation_spec is null
      then raise exception 'Native create requires a retained request'; end if;
      if NEW.provider_receipt is not null and (NEW.provider_create_started_at is null or NEW.runtime_name is null)
      then raise exception 'Native creation receipt requires its original request and identity'; end if;
      return NEW;
    end $$;

    alter table public.development_environments drop column generation restrict;
  `.execute(db);
}

export async function down(): Promise<void> {
  throw new Error("Dedicated machine identity requires a matched release");
}
