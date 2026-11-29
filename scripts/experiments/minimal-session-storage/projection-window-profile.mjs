import { insertSourceMessages } from "./projection-statements.mjs";
// Optional instrumentation on a disposable load DB. SQL times are inclusive
// elapsed times; top-level and nested values must not be added as CPU seconds.
export async function projectionWindowProfile(pool) {
  await pool.query("create extension if not exists pg_stat_statements");
  await pool.query("select pg_stat_statements_reset()");
  const client = await pool.connect();
  await client.query(`create function pg_temp.fixed_cpu_ms() returns float8 language plpgsql as $$
    declare started timestamptz:=clock_timestamp();
    begin perform sum(hashint8(i)) from generate_series(1::bigint,60000::bigint) i;
      return extract(epoch from clock_timestamp()-started)*1000; end $$`);
  const started = performance.now();
  let due = 0;
  return {
    async sample(lag, partitionLag) {
      const ms = Math.round(performance.now() - started);
      if (ms < due) return;
      due = ms + 5000;
      const {
        rows: [r],
      } = await client.query(`select pg_temp.fixed_cpu_ms() as fixed_ms,
        (select jsonb_build_array(wal_sync,wal_sync_time,wal_write_time) from pg_stat_wal) as wal,
        (select jsonb_build_object('total_us',substring(s from 'usage_usec ([0-9]+)')::bigint,
          'throttled_us',substring(s from 'throttled_usec ([0-9]+)')::bigint) from pg_read_file('/sys/fs/cgroup/cpu.stat') s) as cpu,
        (select jsonb_object_agg(relname,array[autovacuum_count,autoanalyze_count]) from pg_stat_user_tables
          where schemaname='pma_segments' and relname in ('turns','messages','user_or_agent_messages')) as maintenance,
        (select jsonb_agg(jsonb_build_array(queryid::text,calls,plans,round(total_exec_time::numeric),shared_blks_hit,
          round(jit_generation_time::numeric),round(jit_emission_time::numeric))) from pg_stat_statements
          where dbid=(select oid from pg_database where datname=current_database()) and
          (query like 'insert into messages(tenant_id,pi_session_id,%' or query like 'with result as materialized (select project_ready(%'
           or query like 'select r.id,r.tenant_id,r.session_id as flow_id,%')) as work`);
      console.log(
        JSON.stringify({ event: "window.sql_sample", ms, at: Date.now(), lag, partitionLag, ...r }),
      );
    },
    async report() {
      const { rows } =
        await client.query(`select toplevel,queryid::text as id,left(regexp_replace(query,'[[:space:]]+',' ','g'),220) as statement,
        calls::int,plans::int,round(total_plan_time::numeric) as plan_ms,round(total_exec_time::numeric) as exec_ms,
        rows,shared_blks_hit,shared_blks_read,temp_blks_written,wal_bytes,round(jit_generation_time::numeric) as jit_gen_ms,
        round(jit_emission_time::numeric) as jit_emit_ms
        from pg_stat_statements where dbid=(select oid from pg_database where datname=current_database())
        order by total_exec_time+total_plan_time desc limit 35`);
      console.log(JSON.stringify({ event: "window.sql_profile", rows }));
    },
    close() {
      client.release();
    },
  };
}

// The control changes only the function language in a disposable installation.
export async function restoreReferenceAppend(pool) {
  const client = await pool.connect();
  try {
    await client.query("begin");
    await client.query("set local search_path=pma_segments,public");
    await client.query(`create or replace function append_source_messages(uuid,uuid,uuid,bigint,text,text,int,bigint)
      returns setof bigint language sql volatile as $fn$ ${insertSourceMessages} $fn$`);
    await client.query("commit");
  } catch (error) {
    await client.query("rollback");
    throw error;
  } finally {
    client.release();
  }
}
