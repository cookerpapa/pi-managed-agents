import { sql, type Kysely } from "kysely";

export async function up(db: Kysely<unknown>) {
  await sql`lock table public.execution_targets,public.execution_target_bindings, public.session_leases in share row exclusive mode;
    do $$ declare work regclass; has_device_work boolean; begin
      if exists(select from public.session_leases where released_at is null) then
        raise exception 'Drain Session writers before retiring device execution';
      end if;
      foreach work in array array[to_regclass('public.runs'),to_regclass('pma_segments.turns')] loop
        if exists(select from pg_attribute where attrelid=work and attname='execution_target_snapshot' and not attisdropped) then
          execute format('select exists(select from %s where execution_target_snapshot<>''[]''::jsonb and (state not in (''completed'',''cancelled'',''failed'',''timed_out'') or recovery_requested_at is not null or (output_seal_id is not null and output_sealed_at is null)))',work)
            into has_device_work;
          if has_device_work then raise exception 'Settle work with a frozen device grant before retirement'; end if;
        end if;
      end loop;
      if exists(select from public.execution_target_bindings) then
        raise exception 'Confirm executor binding closure with the previous release before retirement';
      end if;
      if exists(select from public.execution_targets where kind='android') then
        raise exception 'Retire Android registrations after decommissioning operator-managed compute; preserve userdata';
      end if;
      if to_regclass('pma_segments.turns') is not null then
        drop trigger if exists close_segment_target_bindings on public.session_leases;
        drop trigger if exists guard_turn_target_binding on public.execution_target_bindings;
        drop trigger if exists freeze_turn_targets on pma_segments.turns;
        drop function if exists pma_segments.close_segment_target_bindings() restrict;
        drop function if exists pma_segments.guard_turn_target_binding() restrict;
        drop function if exists pma_segments.freeze_turn_targets() restrict;
        if exists(select from pg_attribute where attrelid=to_regclass('pma_session_reads.turn_tool_contexts')
          and attname='execution_target_snapshot' and not attisdropped) then
          drop view pma_session_reads.turn_tool_contexts restrict;
          execute format('create view pma_session_reads.turn_tool_contexts as
            select t.id,t.tenant_id,s.id as session_id,s.parent_session_id,coalesce(t.workspace_grant->''tools'',''[]''::jsonb) as tools
            from pma_segments.turns t join pma_segments.sessions s on s.tenant_id=t.tenant_id and s.flow_id=t.%I',
            case when exists(select from pg_attribute where attrelid='pma_segments.turns'::regclass and attname='flow_id' and not attisdropped)
              then 'flow_id' else 'session_id' end);
        end if;
        alter table pma_segments.turns drop column if exists execution_target_snapshot restrict;
      end if;
    end $$;
    drop table public.execution_target_bindings restrict;
    drop table public.execution_targets restrict;
    drop function public.publish_execution_binding_change() restrict;
    drop function public.pi_cloud_close_device_service() restrict;
    alter table if exists public.runs drop column if exists execution_target_snapshot restrict;`.execute(
    db,
  );
}
export async function down(): Promise<void> {
  throw new Error("Device retirement requires a matched release");
}
