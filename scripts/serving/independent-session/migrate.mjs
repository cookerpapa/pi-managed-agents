import { retireProjects } from "./retire-projects.mjs";
import { installObservedSessionControl } from "./observed-session-control.mjs";
import { recordObserverCutover } from "./observer-cutover.mjs";
import { mergeSessions } from "./merge-sessions.mjs";
import { installSingleRootHistory } from "./single-root-history.mjs";
import { mcpSessionGrantDdl } from "../../../packages/database/src/migrations/241_mcp_session_grants.ts";
import { installReviewedWorkspaceTargets } from "./accepted-review.mjs";
import {
  installReviewedHistory,
  retirePublicSessionCounters,
  retirePublicSessionAgentRevision,
  retirePublicSessionConversationId,
  retireParentCallId,
  installDirectoryRecovery,
  installMachineFaultRecovery,
  retireSessionState,
} from "./reviewed-history.mjs";
import { installFlowIdentities } from "../../experiments/minimal-session-storage/flow-identities.mjs";

import { Admin } from "@platformatic/kafka";
import { setTimeout as delay } from "node:timers/promises";
import { KafkaDraftLog } from "../../experiments/minimal-session-storage/kafka-draft-log.mjs";
import { ExecutionLogTopic } from "../../../packages/runtime-core/src/execution-log-topic.ts";
import {
  installSealSettlement,
  installRetiredFlowFence,
  installFlowPruneFloor,
  installFlowMessages,
  installSessionMailBoundaries,
  installSessionMailPause,
  installControlTurnAdmission,
  installOrderedStop,
  installSessionStopPosition,
  installSessionControlActions,
} from "../../experiments/minimal-session-storage/independent-session-leases.mjs";
import {
  installFlowDisplayCoverage,
  installForkSql,
} from "../../experiments/minimal-session-storage/fork-sql.mjs";
import { configureReceiptWriter } from "../../../packages/control-plane/src/model-receipt-writer.ts";
import { isDeepStrictEqual } from "node:util";
import pg from "pg";
import { legacyInventory, retireLegacyAndInstall } from "./legacy-retirement.mjs";
import { readFile, writeFile } from "node:fs/promises";
// The supervised connection that runs the append path cannot read or mutate
// scheduling tables, even through a newly introduced invoker-rights SQL function.
async function installProjectionPrivileges(db) {
  await db.query(`do $$ begin
      if not exists(select from pg_roles where rolname='pma_history_projector') then
        begin create role pma_history_projector nologin; exception when duplicate_object then null; end;
      end if;
      if not pg_has_role(current_user,'pma_history_projector','MEMBER') then
        grant pma_history_projector to current_user;
      end if;
    end $$;
    -- The existing attachment validator only locks matching ready objects.
    -- Keep UPDATE privileges on the object registry out of the projection role.
    alter function pma_segments.validate_message_attachments() security definer;
    alter function pma_segments.validate_message_attachments() set search_path=pg_catalog;
    grant usage on schema pma_segments to pma_history_projector;
    grant select on pma_segments.installation,pma_segments.sessions,pma_segments.flows,pma_segments.flow_segments,
      pma_segments.messages,pma_segments.message_entries,pma_segments.inboxes,pma_segments.conversation_worlds,
      pma_segments.user_or_agent_messages to pma_history_projector;
    grant insert,update on pma_segments.messages,pma_segments.conversation_worlds to pma_history_projector;
    grant update(native_inbox_id,native_inbox_created,native_inbox_seq,native_inbox_ordinal) on pma_segments.flows to pma_history_projector`);
}
async function reviseFunction(c, signature, replacements) {
  const {
    rows: [row],
  } = await c.query("select pg_get_functiondef($1::regprocedure) as definition", [signature]);
  let ddl = row.definition;
  for (const [before, after] of replacements) {
    if (!ddl.includes(before))
      throw Error("Unexpected history function while upgrading " + signature);
    ddl = ddl.replaceAll(before, after);
  }
  await c.query(ddl);
}
async function installHumanChatActivity(c) {
  await c.query(`create or replace function lock_user_mail_session(t uuid,target uuid)
    returns table(flow_id uuid,pending_prune uuid,desired_workspace jsonb)
    language plpgsql set search_path from current as $$
    begin
      -- Match prune and deletion: lock the product header before the logical Session.
      perform from public.sessions p where p.tenant_id=t and p.id=target and p.pruned_at is null for no key update;
      if not found then return; end if;
      return query select s.flow_id,s.pending_prune,s.desired_workspace from sessions s
        where s.tenant_id=t and s.id=target for no key update;
    end $$;
    create function record_human_chat_activity() returns trigger language plpgsql set search_path from current as $$
    begin
      update public.sessions set last_active_at=greatest(last_active_at,new.accepted_at)
        where tenant_id=new.tenant_id and id=new.session_id;
      return null;
    end $$;
    create trigger record_human_chat_activity after insert on user_or_agent_messages for each row
      when (new.source='user' and new.mode in ('input','steer','follow_up'))
      execute function record_human_chat_activity();
    with latest as (
      select m.tenant_id,m.session_id,max(m.accepted_at) as accepted_at from user_or_agent_messages m
      where m.source='user' and m.mode in ('input','steer','follow_up') group by m.tenant_id,m.session_id
    ), activity as (
      select p.tenant_id,p.id,greatest(p.created_at,l.accepted_at) as at from public.sessions p
      join sessions s on s.tenant_id=p.tenant_id and s.id=p.id
      left join latest l on l.tenant_id=p.tenant_id and l.session_id=p.id
    ) update public.sessions p set last_active_at=a.at from activity a
      where p.tenant_id=a.tenant_id and p.id=a.id and p.last_active_at is distinct from a.at`);
  await reviseFunction(c, "observe_history_prune(uuid,uuid,text,integer,bigint)", [
    [",last_active_at=stamp", ""],
  ]);
}
async function installBindingEnvironments(c) {
  await c.query(mcpSessionGrantDdl);
  await c.query(await readFile(new URL("./binding-environments.sql", import.meta.url), "utf8"));
  await reviseFunction(c, "schedule_elastic_retirement()", [
    ["compute_session_id,environment_version_id,seal_topic", "compute_session_id,seal_topic"],
    ["(new.workspace_grant->>'environmentVersionId')::uuid,seal.source_topic", "seal.source_topic"],
  ]);
  await reviseFunction(c, "bind_elastic_turn(uuid,uuid,uuid,uuid,uuid)", [
    ["ended timestamptz; env uuid;", "ended timestamptz;"],
    [
      "output_sealed_at,(workspace_grant->>'environmentVersionId')::uuid into strict ended,env",
      "output_sealed_at into strict ended",
    ],
    ["compute_session_id,environment_version_id,allocation_id", "compute_session_id,allocation_id"],
    ["values(t,work,ws,compute,env,allocation)", "values(t,work,ws,compute,allocation)"],
  ]);
  await reviseFunction(c, "register_turn_binding()", [
    ["and e.environment_version_id=(target->>'environmentVersionId')::uuid", ""],
  ]);
  await c.query("alter table elastic_turn_uses drop column environment_version_id restrict");
}
async function installOrderedPrune(c) {
  await c.query(await readFile(new URL("./ordered-prune.sql", import.meta.url), "utf8"));
  await reviseFunction(c, "open_next_session_turn(uuid,uuid)", [
    ["declare physical uuid;", "declare maintenance uuid; physical uuid;"],
    [
      "select flow_id,agent_mail_paused into physical,paused",
      "select flow_id,agent_mail_paused,pending_prune into physical,paused,maintenance",
    ],
    [
      "if not found or exists(select from turns",
      "if not found or maintenance is not null or exists(select from turns",
    ],
  ]);
  await reviseFunction(c, "settle_session_seals(text,integer,bigint,bigint,text,integer)", [
    [
      "and (sealed_writer_id is not null or (role='pma.late-seal'",
      "and (role='pma.history-prune' or sealed_writer_id is not null or (role='pma.late-seal'",
    ],
    [
      "for b in select tenant_id,flow_id,sealed_writer_id",
      "for b in select role,tenant_id,flow_id,sealed_writer_id",
    ],
    [
      "result:=b.seal->>'outcome';",
      `if b.role='pma.history-prune' then
       perform observe_history_prune(b.tenant_id,(b.seal->>'operationId')::uuid,b.seal->>'sourceId',part,b.source_offset);
       cutoff:=b.source_offset; continue; end if;
     result:=b.seal->>'outcome';`,
    ],
  ]);
  await reviseFunction(c, "collect_flow_batch(uuid)", [
    [
      "m.role in ('pma.writer-seal','pma.late-seal'",
      "m.role in ('pma.history-prune','pma.writer-seal','pma.late-seal'",
    ],
  ]);
}
async function installPreparedPrune(c) {
  await c.query(await readFile(new URL("./prepared-history-prune.sql", import.meta.url), "utf8"));
  await installFlowPruneFloor(c);
  await reviseFunction(c, "reserve_history_prune(uuid,uuid,text,text,text,jsonb,uuid)", [
    [
      "  perform from public.sessions",
      "  perform pg_advisory_xact_lock(hashtextextended(t::text,17));\n  perform from public.sessions",
    ],
    [
      "  update sessions set pending_prune=request.operation_id",
      "  perform prepare_history_prune(request);\n  update sessions set pending_prune=request.operation_id",
    ],
  ]);
  await reviseFunction(c, "detach_message_window(uuid,uuid,uuid,uuid,bigint,bigint,text,text)", [
    [
      "if dest is not null and to_regclass",
      "if policy<>'prepared' and dest is not null and to_regclass",
    ],
    ["if policy='visible' then", "if policy in ('visible','prepared') then"],
    [
      "  with recursive tree(id,flow_id) as (",
      `  if policy='prepared' then
       if own.pending_prune is null or own.pending_prune::text is distinct from current_setting('pma.observed_prune',true) then
         raise exception 'Missing prune reservation'; end if;
       select coalesce(array_agg(id),'{}'),coalesce(array_agg(flow_id),'{}') into members,streams from sessions
         where tenant_id=t and pending_prune=own.pending_prune and id<>window_id;
     else
       with recursive tree(id,flow_id) as (`,
    ],
    ["into members,streams from tree;", "into members,streams from tree; end if;"],
  ]);
  await reviseFunction(c, "collect_flow_batch(uuid)", [
    [
      "and not exists(select from flow_segments g where g.tenant_id=t and g.source_flow=work.flow_id and (",
      "and not exists(select from flow_segments g where m.role<>'pma.history-prune' and g.tenant_id=t and g.source_flow=work.flow_id and (",
    ],
  ]);
}
// v49 did not publish prune facts. Its pending GC jobs can conservatively use the
// drained Kafka end in each partition. No retroactive changes to visible history.
async function protectLegacyGc(c, config) {
  if (!(await c.query("select from fork_gc limit 1")).rowCount) return;
  const source = new ExecutionLogTopic(
    {
      ...config,
      clientId: "pma-prune-upgrade",
      manageTopic: false,
      independentSessionLog: true,
      replicas: Number(process.env.PI_CLOUD_KAFKA_REPLICAS ?? 3),
    },
    7 * 24 * 60 * 60 * 1000,
  );
  try {
    await source.start();
    const positions = await source.partitionOffsets(
      Array.from({ length: config.partitions }, (_, i) => i),
      "latest",
    );
    await c.query(
      `insert into prune_gc_bounds(tenant_id,flow_id,source_id,partition,through_offset)
      select q.tenant_id,q.flow_id,i.key,p.key::int,p.value::bigint-1 from fork_gc q
      cross join jsonb_each($1::jsonb) i cross join lateral jsonb_each_text(i.value) p where p.value::bigint>0`,
      [JSON.stringify(positions)],
    );
  } finally {
    await source.close();
  }
}
async function installObservedResources(c) {
  await c.query(
    "lock table public.workspace_runtimes,public.sandbox_tool_bindings in share row exclusive mode",
  );
  // A physical Guest still recognizes its original binding ID. Drain it
  // before switching the addressing contract.
  if (
    (await c.query("select from public.sandbox_tool_bindings limit 1")).rowCount ||
    (await c.query("select from public.workspace_runtimes where state<>'released' limit 1"))
      .rowCount
  )
    throw Error(
      "Retire live elastic allocations and managed bindings before the Turn binding upgrade",
    );
  await c.query(await readFile(new URL("./granted-resource-binding.sql", import.meta.url), "utf8"));
  await c.query(await readFile(new URL("./session-default-reads.sql", import.meta.url), "utf8"));
  await c.query(await readFile(new URL("./elastic-turn-retirement.sql", import.meta.url), "utf8"));
}
const physicalTurnBinding = () =>
  readFile(new URL("./physical-turn-binding.sql", import.meta.url), "utf8");
const workspaceComputeGrants = () =>
  readFile(new URL("./workspace-compute-grants.sql", import.meta.url), "utf8");
export async function installPublicPositionMetadata(db) {
  await db.query(`alter table public.sessions add column conversation_fork_position text;
    alter table public.conversation_fork_operations add column source_position text,
      alter column source_turn_id drop not null, alter column source_entry_id drop not null,
      add check ((source_position is not null and num_nonnulls(source_turn_id,source_entry_id)=0)
             or (source_position is null and num_nonnulls(source_turn_id,source_entry_id)=2));
    alter table public.conversation_prune_operations add column anchor_position text,
      alter column anchor_turn_id drop not null, alter column anchor_entry_id drop not null,
      add check ((anchor_position is not null and num_nonnulls(anchor_turn_id,anchor_entry_id)=0)
             or (anchor_position is null and num_nonnulls(anchor_turn_id,anchor_entry_id)=2));
    do $$ declare c name; begin select conname into strict c from pg_constraint
      where conrelid='public.sessions'::regclass and contype='c' and pg_get_constraintdef(oid) like '%conversation_parent_session_id%';
      execute format('alter table public.sessions drop constraint %I',c); end $$;
    alter table public.sessions add check ((conversation_parent_session_id is null and
      num_nonnulls(conversation_fork_turn_id,conversation_fork_entry_id,conversation_fork_position)=0)
      or (conversation_parent_session_id is not null and ((conversation_fork_position is not null and
      num_nonnulls(conversation_fork_turn_id,conversation_fork_entry_id)=0) or (conversation_fork_position is null and
      num_nonnulls(conversation_fork_turn_id,conversation_fork_entry_id)=2))));
    `);
}
// Translate retained v38 source links while the old Turn association is still
// available. Deleted sources and already-pruned anchors may have no visible target.
async function migrateForkSourcePositions(db) {
  let after = null;
  for (;;) {
    const { rows } = await db.query(
      `select c.id,c.conversation_parent_session_id parent,s.flow_id as window,
      m.flow_id source,m.commit_seq::text seq,m.ordinal from public.sessions c
      join pma_segments.sessions s on s.tenant_id=c.tenant_id and s.id=c.conversation_parent_session_id
      join pma_segments.turns w on w.tenant_id=c.tenant_id and w.id=c.conversation_fork_turn_id
      join pma_segments.messages m on m.tenant_id=c.tenant_id and m.flow_id=w.flow_id and m.entry_id=
        case when c.conversation_fork_entry_id ~ '^[1-9][0-9]{0,15}$' then c.conversation_fork_entry_id::bigint end
      where c.conversation_fork_position is null and ($1::uuid is null or c.id>$1)
      order by c.id limit 256`,
      [after],
    );
    if (!rows.length) return;
    const positions = rows.map((r) =>
      Buffer.from(
        JSON.stringify({
          version: 3,
          session: r.parent,
          window: r.window,
          source: r.source,
          kind: "message",
          seq: r.seq,
          ordinal: r.ordinal,
        }),
      ).toString("base64url"),
    );
    await db.query(
      `update public.sessions c set conversation_fork_position=p.token,
      conversation_fork_turn_id=null,conversation_fork_entry_id=null from unnest($1::uuid[],$2::text[]) p(id,token) where c.id=p.id`,
      [rows.map((r) => r.id), positions],
    );
    after = rows.at(-1).id;
  }
}
async function replaceExecutionScopes(db, beforeFlowRename = false) {
  // Removing a view column requires a new relation. Preserve the owner and
  // effective relation/column grants, including grants to PUBLIC. Discard
  // privileges on the retired column only.
  const {
    rows: [access],
  } = await db.query(`with v as (
    select * from pg_class where oid='public.active_execution_scopes'::regclass
  ), permissions as (
    select null::name as col,p.* from v cross join lateral aclexplode(coalesce(v.relacl,acldefault('r',v.relowner))) p
    union all
    select a.attname,p.* from v join pg_attribute a on a.attrelid=v.oid
      cross join lateral aclexplode(a.attacl) p where a.attnum>0 and not a.attisdropped and a.attname<>'run_id'
  ) select format('alter view public.active_execution_scopes owner to %I',pg_get_userbyid(v.relowner)) as owner,
    (select array_agg(format('alter view public.active_execution_scopes set (%I = %L)',option_name,option_value))
      from pg_options_to_table(v.reloptions)) as options,
    (select array_agg(format('grant %s%s on public.active_execution_scopes to %s%s',privilege_type,
      case when col is null then '' else format(' (%I)',col) end,
      case when grantee=0 then 'PUBLIC' else quote_ident(pg_get_userbyid(grantee)) end,
      case when is_grantable then ' with grant option' else '' end)) from permissions) as grants from v`);
  const ddl = await readFile(new URL("./execution-scopes.sql", import.meta.url), "utf8");
  await db.query(beforeFlowRename ? ddl.replaceAll("t.flow_id", "t.session_id") : ddl);
  await db.query(access.owner);
  for (const option of access.options ?? []) await db.query(option);
  // A newer installation may have different ALTER DEFAULT PRIVILEGES.
  const { rows: fresh } =
    await db.query(`select distinct format('revoke all on public.active_execution_scopes from %s',
    case when p.grantee=0 then 'PUBLIC' else quote_ident(pg_get_userbyid(p.grantee)) end) as revoke
    from pg_class v cross join lateral aclexplode(coalesce(v.relacl,acldefault('r',v.relowner))) p
    where v.oid='public.active_execution_scopes'::regclass`);
  for (const row of fresh) await db.query(row.revoke);
  for (const grant of access.grants ?? []) await db.query(grant);
}
async function installExecutionScopes(db) {
  await installFlowDisplayCoverage(db);
  await replaceExecutionScopes(db, true);
}
const turnReferences = () => readFile(new URL("./turn-references.sql", import.meta.url), "utf8");
import { createDatabase, runMigrations } from "@pi-cloud/database";
import { installation, installationVersion, schema, readSchema } from "./config.mjs";
import { installSessionTables } from "../../experiments/minimal-session-storage/segment-schema.mjs";
import { installPrefixSql } from "../../experiments/minimal-session-storage/ready-projection-sql.mjs";
import { projectionTemplates } from "../../experiments/minimal-session-storage/projection-statements.mjs";
import {
  installForkTables,
  installForkMaintenance,
  installForkLayout,
  installForkAttachmentChecks,
} from "../../experiments/minimal-session-storage/fork-storage.mjs";
import {
  createUnsettledTurnIndex,
  installIndependentSessionLeases,
  retireTurnInputCopies,
  retireCompactAggregate,
  installSerialInbox,
  installMailboxClaims,
  installCompactMail,
  installWriterHistory,
  installCatalogHistory,
  installSessionFenceIndex,
  installDisplayHistory,
  dropTurnReadView,
  retireTurnHistoryHead,
  installDisplayReadLayout,
  installRetainedProjection,
  installTurnQueue,
  installCacheLocality,
  installWebHistory,
  installSettledHistoryBoundary,
  createFrozenTextIndex,
  installLocalityWakes,
} from "../../experiments/minimal-session-storage/independent-session-leases.mjs";
import { pathToFileURL } from "node:url";
async function migratePublicStore(config) {
  const database = createDatabase({ connectionString: config.url });
  try {
    await runMigrations(database, "up");
    await configureReceiptWriter(database, config.receiptPasswordFile);
  } finally {
    await database.destroy();
  }
}

// Called only inside the drained installation transaction. DeleteRecords preserves
// the topic UUID and offsets already stored by PG. The operation is retryable
// after Kafka cut the prefix but before the PG migration committed.
async function retirePreviousWire(c, config) {
  if (!config.brokers?.length)
    throw Error("Session wire retirement requires the installation's Kafka brokers");
  const { topic, partitions, brokers } = config,
    replicas = Number(process.env.PI_CLOUD_KAFKA_REPLICAS ?? 3);
  const admin = new Admin({
    bootstrapBrokers: brokers,
    clientId: "pma-session-wire-retirement",
    autocreateTopics: false,
  });
  let source, journal;
  try {
    const { rows: heads } = await c.query(
      `select source_partition as part,max(source_offset) as pos from messages where source_topic=$1 group by source_partition
      union all select partition,through_offset from control_seal_positions where topic=$1 and through_offset>=0`,
      [topic],
    );
    if (!(await admin.listTopics()).includes(topic)) {
      if (heads.length) throw Error("Retained Session positions refer to a missing source topic");
      return;
    }
    source = new ExecutionLogTopic(
      {
        brokers,
        topic,
        partitions,
        replicas,
        manageTopic: false,
        independentSessionLog: true,
        clientId: "pma-wire-retirement",
      },
      7 * 24 * 60 * 60 * 1000,
    );
    await source.start();
    const sourceIdentity = await source.identity();
    const group = topic + "-projector";
    const assertOffline = async () => {
      const info = (await admin.describeGroups({ groups: [group] })).get(group);
      if (info?.members.size)
        throw Error("Stop the old Session Projectors before retiring their wire");
    };
    await assertOffline();
    const positions = async (timestamp) => {
      const [data] = await admin.listOffsets({
        topics: [
          {
            name: topic,
            partitions: Array.from({ length: partitions }, (_, partitionIndex) => ({
              partitionIndex,
              timestamp,
            })),
          },
        ],
      });
      if (data?.name !== topic || data.partitions.length !== partitions)
        throw Error("Incomplete Session partition inventory");
      return data.partitions
        .toSorted((a, b) => a.partitionIndex - b.partitionIndex)
        .map((p, i) => {
          if (p.partitionIndex !== i || p.offset < 0n) throw Error("Invalid Session log bounds");
          return p.offset;
        });
    };
    const high = await positions(-1n);
    if (heads.some((h) => high[h.part] === undefined || BigInt(h.pos) >= high[h.part]))
      throw Error("Session broker ends before retained history");
    // Prior asynchronous commits must survive even if the primary loses power
    // between the broker's trim and the installer's synchronous commit.
    const {
      rows: [wal],
    } = await c.query("select pg_current_wal_insert_lsn()::text as barrier");
    while (
      !(await c.query("select pg_current_wal_flush_lsn()>=$1::pg_lsn as ready", [wal.barrier]))
        .rows[0].ready
    )
      await delay(20);
    if (high.some((h) => h > 0n)) {
      journal = await KafkaDraftLog.start(source, { brokers, topic, partitions, replicas });
      for (const [partition, end] of high.entries()) {
        if (!end) continue;
        const log = await journal.open({
          partition,
          sourceLow: 0n,
          current: () => true,
          canWrite: () => true,
          confirmRetirement: async () => {},
          commit: async (_p, producer, write) => {
            await assertOffline();
            await write();
            await new Promise((ok, fail) =>
              producer.commitTransaction(15000, (e) => (e ? fail(e) : ok())),
            );
          },
          onError: () => {},
        });
        try {
          if (log.restoredThrough !== null && log.restoredThrough >= end)
            throw Error("Draft coverage exceeds Session source");
          await log.reconcile([], () => {
            throw Error("Drained installation still needs live text");
          });
          await log.record(end - 1n, []);
          await log.flush();
          if (
            (log.restoredThrough !== end - 1n && log.durableThrough !== end - 1n) ||
            log.durableChunks !== 0
          )
            throw Error("Missing drained draft certificate");
        } finally {
          await log.close();
        }
      }
    }
    if ((await source.identity()) !== sourceIdentity)
      throw Error("Session topic changed during retirement");
    await assertOffline();
    if (!(await positions(-1n)).every((end, i) => end === high[i]))
      throw Error("Old Session publisher is still active");
    await admin.deleteRecords({
      topics: [
        { name: topic, partitions: high.map((offset, partition) => ({ partition, offset })) },
      ],
    });
    if (!(await positions(-2n)).every((floor, i) => floor === high[i]))
      throw Error("Incomplete old-format Session prefix retirement");
    if (
      !(await positions(-1n)).every((end, i) => end === high[i]) ||
      (await source.identity()) !== sourceIdentity
    )
      throw Error("Session source changed during retirement");
    for (const [part, end] of high.entries())
      if (end > 0n)
        await c.query(
          "insert into control_seal_positions(topic,partition,through_offset) values($1,$2,$3) on conflict(topic,partition) do update set through_offset=greatest(control_seal_positions.through_offset,excluded.through_offset)",
          [topic, part, String(end - 1n)],
        );
  } finally {
    await Promise.all([admin.close(), source?.close(), journal?.close()]);
  }
}

async function installScopedSkills(c) {
  await c.query(`drop trigger if exists capture_turn_skills on pma_segments.turns;
    drop function if exists pma_segments.capture_turn_skills();
    drop table if exists public.run_skill_catalogs restrict;
    create or replace function public.session_selected_skills(t uuid,actor uuid,project uuid)
    returns table(package_id uuid,version_id uuid) language sql stable as $$
      select chosen.package_id,chosen.version_id from (
        select distinct on(i.package_id) i.package_id,i.version_id,i.enabled
        from public.skill_installations i where i.tenant_id=t and ((i.scope_kind='personal' and i.scope_id=actor)
          or (i.scope_kind='project' and i.scope_id=project) or (i.scope_kind='tenant' and i.scope_id=t))
        order by i.package_id,case i.scope_kind when 'project' then 0 when 'personal' then 1 else 2 end
      ) chosen where chosen.enabled
    $$`);
}

async function lockDrainedWriters(c) {
  await c.query(
    "lock table turns, sessions, public.supervisor_connections, public.session_leases in share row exclusive mode",
  );
  if (
    (
      await c.query(`select from turns where (state not in ('completed','cancelled','failed','timed_out') and (state<>'queued' or started_at is not null))
          or (output_seal_id is not null and output_sealed_at is null)
          union all select from public.session_leases where released_at is null
          union all select from public.supervisor_connections where state='active' and expires_at>clock_timestamp() limit 1`)
    ).rowCount
  )
    throw Error("Drain old writers before changing the independent Session installation");
}

// The family-only views describe extinct Run/child-lane rows. The independent
// API reads its own Flow history. RESTRICT makes a new dependent reader a
// migration error instead of silently removing it.
async function retireFamilyRelations(c) {
  await c.query(await readFile(new URL("./granted-resource-binding.sql", import.meta.url), "utf8"));
  await c.query(`drop function if exists pma_segments.prefix_finish(uuid,uuid,uuid,uuid,text) restrict;
    drop view public.pi_history_turns restrict;
    drop view public.pi_history_live_turns restrict;
    drop view public.conversation_turns restrict;
    drop view public.subagent_executions restrict;
    lock table public.subagent_supervisor_requests in access exclusive mode;
    do $$ begin
      if exists(select from public.subagent_supervisor_requests) then raise exception 'Unretired family supervisor requests'; end if;
    end $$;
    drop table public.subagent_supervisor_requests restrict;
    drop function public.pi_cloud_subagent_supervisor_change() restrict;
    drop function public.pi_cloud_subagent_change(uuid,uuid,text,uuid,bigint) restrict;
    drop table public.turn_control_requests, public.session_terminal_events, public.run_transitions,
      public.subagent_conversations, public.runs restrict`);
}

export async function migrate(config) {
  const c = new pg.Client({ connectionString: config.url });
  await c.connect();
  try {
    await c.query("select pg_advisory_lock(379052,1)");
    const {
      rows: [known],
    } = await c.query(
      "select to_regclass('pma_segments.installation') marker,to_regclass('public.sessions') existing",
    );
    if (known.marker) {
      const {
        rows: [row],
      } = await c.query("select * from pma_segments.installation");
      if (
        !Number.isInteger(row?.version) ||
        row.version < 1 ||
        row.version > installationVersion ||
        (row.version >= 18 && row.topic !== config.topic) ||
        row.partitions !== config.partitions
      )
        throw Error("Mismatched installation");
      // The advisory lock serializes installers. Both Worker revisions can use
      // the same data while PG builds this additive index outside a transaction.
      await c.query("set search_path=pma_segments,public");
      if (row.version < 21)
        await c.query("alter table messages add column if not exists context_head bigint");
      if (row.version < 18) {
        if (row.topic === config.topic)
          throw Error(
            "Matched cutover requires a fresh Session topic after draining the old installation",
          );
        if (
          (
            await c.query(
              "select 1 from turns where (state not in ('completed','cancelled','failed','timed_out') and (state<>'queued' or started_at is not null)) or (output_seal_id is not null and output_sealed_at is null) limit 1",
            )
          ).rowCount
        )
          throw Error("Drain active Session writers before replacing the source protocol");
      }
      const {
        rows: [index],
      } = await c.query(`select i.indisvalid,
        i.indrelid='pma_segments.turns'::regclass as on_turns
        from pg_class c left join pg_index i on i.indexrelid=c.oid
        where c.oid=to_regclass('pma_segments.turns_unsettled_by_session')`);
      if (index && !index.on_turns) throw Error("Unexpected object at Turn claim index name");
      if (!index?.indisvalid) {
        // Cancellation can leave an invalid index with the final name.
        if (index) await c.query("drop index concurrently pma_segments.turns_unsettled_by_session");
        await createUnsettledTurnIndex(c, true, row.version);
      }
      const legacyOpenings =
        row.version < 17 &&
        (
          await c.query(
            "select from pg_attribute where attrelid='messages'::regclass and attname='opening_writer_id' and not attisdropped",
          )
        ).rowCount > 0;
      if (row.version === 1) {
        await c.query("begin");
        await c.query("lock table turns,sessions in access exclusive mode");
        if (
          (await c.query("select 1 from public.session_leases where released_at is null limit 1"))
            .rowCount ||
          (
            await c.query(
              "select 1 from public.supervisor_connections where state='active' and expires_at>clock_timestamp() limit 1",
            )
          ).rowCount
        )
          throw Error("Drain old Session Workers before the matched Turn queue upgrade");
        await c.query(`create temporary table prior_ready_heads on commit drop as
          select r.id from ready_agent_sessions q join sessions s on s.tenant_id=q.tenant_id and s.id=q.session_id
          join turns r on r.tenant_id=s.tenant_id and r.session_id=s.flow_id
          where r.state='queued' and r.lease_id is null and r.output_seal_id is null and not exists
          (select from turns p where p.tenant_id=r.tenant_id and p.session_id=r.session_id and p.mailbox_position<r.mailbox_position
          and (p.state not in ('completed','failed','timed_out','cancelled') or (p.output_seal_id is not null and p.output_sealed_at is null)))`);
        await c.query(`update user_or_agent_messages m set starts_turn=true from (
          select distinct on(r.id) r.id as turn_id,p.id from turns r join user_or_agent_messages p on p.turn_id=r.id
          where r.state='queued' and r.started_at is null and p.state='pending' and not exists(
            select from user_or_agent_messages z where z.turn_id=r.id and z.state<>'withdrawn' and z.starts_turn)
          order by r.id,p.position) first where m.turn_id=first.turn_id and m.id=first.id`);
        await c.query(`drop trigger independent_turn_ready on pma_segments.turns;
          drop trigger independent_successor_ready on pma_segments.turns;
          drop function pma_segments.notify_segment_work();
          drop trigger finish_agent_session_inputs on pma_segments.turns`);
        await installLocalityWakes(c);
        await installTurnQueue(c);
        const mismatch = await c.query(`select 1 from prior_ready_heads p full join
          (select id from turns where ready_at is not null) n using(id) where p.id is null or n.id is null limit 1`);
        if (mismatch.rowCount)
          throw Error("Turn queue backfill differs from eligible Session heads");
        await c.query("drop table pma_segments.ready_agent_sessions");
        await c.query("update installation set version=2");
        await c.query("commit");
      }
      if (row.version < 3) {
        await c.query("begin");
        await c.query(await turnReferences());
        await installScopedSkills(c);
        await c.query(await physicalTurnBinding());
        await c.query("update pma_segments.installation set version=3");
        await c.query("commit");
      }
      if (row.version < 4) {
        // The public schedule header retains the last stable input identity.
        const publicDb = createDatabase({ connectionString: config.url });
        try {
          await runMigrations(publicDb, "up");
        } finally {
          await publicDb.destroy();
        }
        await c.query("begin");
        await c.query("set local synchronous_commit=on");
        await c.query(
          "lock table turns,sessions,user_or_agent_messages,public.session_leases,public.supervisor_connections in share row exclusive mode",
        );
        if (
          (await c.query("select from public.session_leases where released_at is null limit 1"))
            .rowCount ||
          (
            await c.query(
              "select from public.supervisor_connections where state='active' and expires_at>clock_timestamp() limit 1",
            )
          ).rowCount
        )
          throw Error("Drain writers before switching mailbox admission");
        await installLocalityWakes(c);
        await installMailboxClaims(c);
        await c.query("update installation set version=4");
        await c.query("commit");
      }
      if (row.version < 6) {
        const metadata = createDatabase({ connectionString: config.url });
        try {
          await runMigrations(metadata, "up");
        } finally {
          await metadata.destroy();
        }
        await c.query("begin");
        await c.query("set local synchronous_commit=on");
        await c.query(
          "lock table turns,sessions,public.session_leases,public.supervisor_connections in share row exclusive mode",
        );
        if (
          (
            await c.query(`select from public.session_leases where released_at is null
          union all select from public.supervisor_connections where state='active' and expires_at>clock_timestamp() limit 1`)
          ).rowCount
        )
          throw Error("Drain writers before switching ordered history");
        if (
          (
            await c.query(
              `select from turns where started_at is not null and state in ('queued','running','cancel_requested') limit 1`,
            )
          ).rowCount
        )
          throw Error("Settle interrupted Turns before switching catalog recovery");
        if (row.version < 5) await installWriterHistory(c);
        if (!legacyOpenings) await installCatalogHistory(c);
        await installForkSql(c, "fork-pin.sql", false);
        await installForkMaintenance(c);
        await c.query("update installation set version=6");
        await c.query("commit");
      }
      if (row.version < 7) {
        const publicDb = createDatabase({ connectionString: config.url });
        try {
          await runMigrations(publicDb, "up");
        } finally {
          await publicDb.destroy();
        }
        await c.query("update installation set version=7");
      }
      if (row.version < 8) {
        await c.query("begin");
        await c.query("set local synchronous_commit=on");
        await c.query(
          "lock table public.supervisor_connections,public.session_leases,turns in share row exclusive mode",
        );
        if (
          (
            await c.query(`select from public.session_leases where released_at is null union all
          select from public.supervisor_connections where state='active' and expires_at>clock_timestamp() union all
          select from turns where started_at is not null and state in ('queued','running','cancel_requested') limit 1`)
          ).rowCount
        )
          throw Error(
            "Drain all writers and settle interrupted Turns before switching delegation history",
          );
        if (!legacyOpenings) await installCatalogHistory(c);
        await installDisplayHistory(c);
        await installExecutionScopes(c);
        await c.query("update installation set version=8");
        await c.query("commit");
      }
      if (row.version < 11) {
        await c.query("begin");
        await c.query(
          "lock table public.supervisor_connections,public.session_leases,turns in share row exclusive mode",
        );
        if (
          (
            await c.query(`select from public.session_leases where released_at is null union all
          select from public.supervisor_connections where state='active' and expires_at>clock_timestamp() union all
          select from turns where started_at is not null and state in ('queued','running','cancel_requested') limit 1`)
          ).rowCount
        )
          throw Error(
            "Drain existing writers and settle interrupted Turns before installing compaction range history",
          );
        await installDisplayHistory(c);
        if (!legacyOpenings) await installCatalogHistory(c);
        await installExecutionScopes(c);
        await installForkMaintenance(c);
        if (row.version < 10) await c.query("drop view pma_segments.runs");
        if (row.version < 9)
          await c.query(
            await readFile(
              new URL(
                "../../experiments/minimal-session-storage/turn-history-layout.sql",
                import.meta.url,
              ),
              "utf8",
            ),
          );
        if (row.version < 10) await installDisplayReadLayout(c);
        await c.query("update installation set version=11");
        await c.query("commit");
      }
      if (row.version < 14) {
        await c.query("begin");
        await c.query("set local synchronous_commit=on");
        await c.query(
          "lock table turns, public.supervisor_connections, public.session_leases in share row exclusive mode",
        );
        if (
          (
            await c.query(`select from public.session_leases where released_at is null union all
          select from public.supervisor_connections where state='active' and expires_at>clock_timestamp() limit 1`)
          ).rowCount
        )
          throw Error("Drain writers before removing the serving projection cursor");
        if (!legacyOpenings) await installCatalogHistory(c);
        await installForkMaintenance(c);
        if (
          (
            await c.query(
              "select 1 from turns where started_at is not null and state in ('queued','running','cancel_requested') limit 1",
            )
          ).rowCount
        )
          throw Error("Settle existing writers before switching the live text format");
        await installRetainedProjection(c);
        await c.query("update installation set version=14");
        await c.query("commit");
      }
      if (row.version < 15) {
        await c.query("begin");
        await c.query("set local synchronous_commit=on");
        await c.query(
          "lock table public.supervisor_connections,public.session_leases,turns,public.sandbox_tool_bindings in share row exclusive mode",
        );
        if (
          (
            await c.query(`select from public.session_leases where released_at is null union all
          select from public.supervisor_connections where state='active' and expires_at>clock_timestamp()
          union all select from turns where started_at is not null and state in ('queued','running','cancel_requested')
          union all select from public.sandbox_tool_bindings where not dispatch_closed limit 1`)
          ).rowCount
        )
          throw Error(
            "Drain writers and close active tool bindings before switching Turn allocation ownership",
          );
        await c.query(await physicalTurnBinding());
        await c.query("update installation set version=15");
        await c.query("commit");
      }
      if (row.version < 16) {
        await c.query("begin");
        if (!legacyOpenings) await installSessionFenceIndex(c);
        await c.query("update installation set version=16");
        await c.query("commit");
      }
      if (row.version < 17) {
        await c.query("begin");
        await lockDrainedWriters(c);
        if (legacyOpenings)
          await c.query(`lock table messages in share row exclusive mode;
          alter table messages add column if not exists source_session_id uuid, add column if not exists source_generation bigint,
            add column if not exists source_writer_id uuid, add column if not exists source_first_offset bigint;
          with stamps as (
            select o.opening_writer_id,o.source_offset as floor,(o.content::jsonb->>'sessionId')::uuid as session,
              (o.content::jsonb->>'fencingToken')::bigint as epoch,first_real.target
            from messages o cross join lateral (
              select m.ctid as target from messages m
              where m.tenant_id=o.tenant_id and m.run_id=o.run_id and m.source_topic=o.source_topic
                and m.source_partition=o.source_partition and m.source_offset>o.source_offset
                and m.opening_writer_id is null and m.sealed_writer_id is null
                and m.role not in ('pma.late-seal','pma.interrupted-text')
                and not exists(select from messages fence where fence.run_id=o.run_id and
                  (fence.opening_writer_id is not null or fence.sealed_writer_id is not null) and
                  fence.source_offset>o.source_offset and fence.source_offset<=m.source_offset)
              order by m.source_offset,m.ordinal nulls last,m.ctid limit 1
            ) first_real where o.opening_writer_id is not null
          ) update messages m set source_session_id=s.session,source_generation=s.epoch,
            source_writer_id=s.opening_writer_id,source_first_offset=s.floor from stamps s where m.ctid=s.target;
          delete from messages where opening_writer_id is not null;
          alter table messages drop constraint message_record_shape, drop column opening_writer_id;
          drop index if exists logical_session_fence`);
        await installCatalogHistory(c);
        await installForkMaintenance(c);
        await installRetainedProjection(c);
        await c.query("update installation set version=17,topic=$1", [config.topic]);
        await c.query("commit");
      }
      if (row.version < 18) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installCatalogHistory(c);
        await installRetainedProjection(c);
        await c.query("update installation set version=18,topic=$1", [config.topic]);
        await c.query("commit");
      }
      if (row.version < 19) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installCompactMail(c);
        await installRetainedProjection(c);
        await c.query("update installation set version=19,topic=$1", [config.topic]);
        await c.query("commit");
      }
      if (row.version < 20) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await c.query("drop trigger if exists retain_collected_projection_evidence on messages");
        await c.query("drop function if exists remember_removed_source()");
        await installRetainedProjection(c);
        await c.query(`alter table session_history_edits drop column if exists removed_topic,
          drop column if exists removed_partition, drop column if exists removed_through`);
        await c.query("update installation set version=20");
        await c.query("commit");
      }
      if (row.version < 21) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await c.query(`update messages set context_head=(content::jsonb->>'head')::bigint
          where entry_id is not null and context_head is null and content::jsonb->>'head' is not null`);
        await c.query(`create index if not exists visible_context_markers
          on messages(tenant_id,pi_session_id,conversation_id,entry_id desc) include(context_head,commit_seq)
          where context_head is not null`);
        await c.query("update installation set version=21");
        await c.query("commit");
      }
      if (row.version < 22) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installCatalogHistory(c);
        await installForkMaintenance(c);
        await installCompactMail(c);
        await installRetainedProjection(c);
        await retireCompactAggregate(c);
        await c.query("update installation set version=22");
        await c.query("commit");
      }
      if (row.version < 23) {
        await c.query("begin");
        await lockDrainedWriters(c);
        if ((await c.query("select 1 from native_inbox_payloads limit 1")).rowCount)
          throw Error("Settle outstanding native Inbox writes before serial compaction cutover");
        await installSerialInbox(c);
        await installRetainedProjection(c);
        await c.query("drop table native_inbox_payloads");
        await c.query("update installation set version=23");
        await c.query("commit");
      }
      if (row.version < 24) {
        await c.query("begin");
        await installCacheLocality(c);
        await c.query("update installation set version=24");
        await c.query("commit");
      }
      if (row.version < 25) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installWebHistory(c);
        await c.query(
          "drop function if exists flow_page_turns_asc(uuid,uuid,bigint,bigint,boolean,integer),flow_page_turns_desc(uuid,uuid,bigint,bigint,boolean,integer)",
        );
        await c.query(`update user_or_agent_messages m set command_flow=coalesce(
          (select t.session_id from turns t where t.tenant_id=m.tenant_id and t.id=m.turn_id),s.flow_id)
          from sessions s where m.mode='compact' and s.id=m.session_id and s.tenant_id=m.tenant_id`);
        await c.query(`update messages m set input_display=coalesce(m.input_display,'{}'::jsonb)||
          jsonb_strip_nulls(jsonb_build_object('initial',true,'position',t.mailbox_position,'acceptedAt',t.created_at,
          'source',case when m.role='pma.compact-request' then 'command' else m.input_display->>'source' end,'scheduledOrigin',t.scheduled_origin)) from turns t where m.tenant_id=t.tenant_id and m.run_id=t.id
          and (m.input_display ? 'initial' or (m.compact_request_id=t.idempotency_key and t.operation_kind='compact'))`);
        await c.query(`update messages m set input_display=m.input_display||jsonb_build_object('scheduledOrigin',u.scheduled_origin)
          from user_or_agent_messages u where m.tenant_id=u.tenant_id and m.run_id=u.turn_id and m.source_input_id=u.id::text
          and u.source='schedule' and m.input_display->>'source'='schedule' and not(m.input_display ? 'scheduledOrigin')`);
        await c.query("update installation set version=25");
        await c.query("commit");
      }
      if (row.version < 26) {
        const {
          rows: [index],
        } = await c.query(`select i.indisvalid,i.indrelid='messages'::regclass as on_messages
          from pg_class c left join pg_index i on i.indexrelid=c.oid where c.oid=to_regclass('pma_segments.frozen_text_by_flow')`);
        if (index && !index.on_messages) throw Error("Unexpected frozen text index target");
        if (index && !index.indisvalid)
          await c.query("drop index concurrently pma_segments.frozen_text_by_flow");
        if (!index?.indisvalid) await createFrozenTextIndex(c, true);
        await c.query("begin");
        await c.query(
          await readFile(
            new URL("../../experiments/minimal-session-storage/web-history.sql", import.meta.url),
            "utf8",
          ),
        );
        await c.query("update installation set version=26");
        await c.query("commit");
      }
      if (row.version < 27) {
        await c.query("begin");
        await installSettledHistoryBoundary(c);
        await c.query("update installation set version=27");
        await c.query("commit");
      }
      if (row.version < 28) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installDisplayHistory(c);
        await dropTurnReadView(c);
        await c.query("drop function if exists segment_display_native_seq(uuid,uuid,jsonb,jsonb)");
        await c.query("update installation set version=28");
        await c.query("commit");
      }
      if (row.version < 29) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installCatalogHistory(c);
        await installWebHistory(c);
        await installSettledHistoryBoundary(c);
        await retireTurnHistoryHead(c);
        await c.query("update installation set version=29");
        await c.query("commit");
      }
      if (row.version < 30) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await c.query("alter table turns drop column native_work_handoff");
        await c.query("update installation set version=30");
        await c.query("commit");
      }
      if (row.version < 31) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installSealSettlement(c);
        // All previous boundaries settled in their own projection transaction.
        await c.query(`insert into control_seal_positions(topic,partition,through_offset)
          select source_topic,source_partition,max(source_offset) from messages where sealed_writer_id is not null
          group by source_topic,source_partition on conflict do nothing`);
        await c.query("update installation set version=31");
        await c.query("commit");
      }
      if (row.version < 32) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await migratePublicStore(config);
        await c.query(await workspaceComputeGrants());
        await c.query("drop table if exists pma_segments.workspace_route_spans");
        await c.query("update installation set version=32");
        await c.query("commit");
      }
      if (row.version < 33) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installLocalityWakes(c);
        await installSessionMailBoundaries(c);
        await installSealSettlement(c);
        await c.query("update installation set version=33");
        await c.query("commit");
      }
      if (row.version < 34) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installSealSettlement(c);
        // v33 confirmed ordinary adoption in the projection transaction. Reconcile
        // any still-reserved legacy input below a previously settled seal before
        // treating that seal cursor as an adoption cursor as well.
        await c.query(`do $$ declare p record; begin
          if exists(select from user_or_agent_messages where state='sending') then
            for p in select * from control_seal_positions loop
              perform settle_input_range(p.topic,p.partition,-1,p.through_offset);
            end loop;
          end if;
        end $$`);
        await c.query("update installation set version=34");
        await c.query("commit");
      }
      if (row.version < 35) {
        await c.query("begin");
        await installForkSql(c, "fork-ranges.sql", true);
        await c.query("update installation set version=35");
        await c.query("commit");
      }
      if (row.version < 36) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installRetiredFlowFence(c);
        // Writers have drained. GC may already have removed the newest seal on v35.
        await c.query(`update sessions s set retired_flow_fence=p.lease_epoch from public.pi_sessions p
          where p.tenant_id=s.tenant_id and p.id=s.id::text and exists(
          select from session_history_edits e where (e.tenant_id,e.session_id)=(s.tenant_id,s.id) and e.kind='prune')`);
        await c.query("update installation set version=36");
        await c.query("commit");
      }
      if (row.version < 37) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installExecutionScopes(c);
        // Preserve the public terminal payload exactly once on its original
        // accepted seal before retiring the duplicate presentation table.
        await c.query(`update messages b set content=(b.content::jsonb || jsonb_build_object(
          'terminal',jsonb_build_object('type',e.type,'payload',e.payload),'agentId',e.agent_id,'occurredAt',e.occurred_at))::text
          from pma_segments.session_terminal_events e where b.tenant_id=e.tenant_id and b.sealed_writer_id is not null
          and b.content::jsonb->>'sealId'=e.event_id::text and not b.content::jsonb?'terminal'`);
        await c.query("drop table pma_segments.session_terminal_events restrict");
        await installFlowMessages(c);
        await c.query(await workspaceComputeGrants());
        await c.query(await physicalTurnBinding());
        await c.query("alter table turns drop column if exists workspace_allocation_id restrict");
        await installProjectionPrivileges(c);
        await c.query("update installation set version=37");
        await c.query("commit");
      }
      if (row.version < 38) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installScopedSkills(c);
        await c.query(await workspaceComputeGrants());
        await c.query("alter table turns drop column turn_id restrict");
        await retirePreviousWire(c, config);
        await c.query("update installation set version=38");
        await c.query("commit");
      }
      if (row.version < 39) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installFlowIdentities(c);
        await installPublicPositionMetadata(c);
        await c.query(
          "create or replace view pma_session_reads.sessions as select * from public.sessions",
        );
        await migrateForkSourcePositions(c);
        await c.query("update installation set version=39");
        await c.query("commit");
      }
      if (row.version < 40) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await retireTurnInputCopies(c);
        await c.query("update installation set version=40");
        await c.query("commit");
      }
      if (row.version < 41) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await migratePublicStore(config);
        await retireFamilyRelations(c);
        await c.query("update installation set version=41");
        await c.query("commit");
      }
      if (row.version < 42) await c.query("update installation set version=42");
      if (row.version < 43) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installSessionMailPause(c);
        await c.query("update installation set version=43");
        await c.query("commit");
      }
      if (row.version < 44) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installControlTurnAdmission(c);
        await c.query("update installation set version=44");
        await c.query("commit");
      }
      if (row.version < 45) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installOrderedStop(c);
        await c.query("update installation set version=45");
        await c.query("commit");
      }
      if (row.version < 46) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installSessionStopPosition(c);
        await c.query("update installation set version=46");
        await c.query("commit");
      }
      if (row.version < 47) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installSessionControlActions(c);
        await c.query("update installation set version=47");
        await c.query("commit");
      }
      if (row.version < 48) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await replaceExecutionScopes(c);
        await c.query("drop table if exists public.subagent_supervisor_requests restrict");
        await c.query("update installation set version=48");
        await c.query("commit");
      }
      if (row.version < 49) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installObservedResources(c);
        await c.query("update installation set version=49");
        await c.query("commit");
      }
      if (row.version < 50) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installOrderedPrune(c);
        await protectLegacyGc(c, config);
        await c.query("update installation set version=50");
        await c.query("commit");
      }
      if (row.version < 51) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installPreparedPrune(c);
        await c.query("update installation set version=51");
        await c.query("commit");
      }
      if (row.version < 52) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installReviewedHistory(c);
        await c.query("update installation set version=52");
        await c.query("commit");
      }
      if (row.version < 53) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await retirePublicSessionCounters(c);
        await c.query("update installation set version=53");
        await c.query("commit");
      }
      if (row.version < 54) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installReviewedWorkspaceTargets(c);
        await replaceExecutionScopes(c);
        await installBindingEnvironments(c);
        await c.query(
          await readFile(new URL("./session-directories.sql", import.meta.url), "utf8"),
        );
        await c.query("update installation set version=54");
        await c.query("commit");
      }
      if (row.version < 55) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installHumanChatActivity(c);
        await c.query("update installation set version=55");
        await c.query("commit");
      }
      if (row.version < 56) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await retirePublicSessionAgentRevision(c);
        await c.query("update installation set version=56");
        await c.query("commit");
      }
      if (row.version < 57) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await retirePublicSessionConversationId(c);
        await c.query("update installation set version=57");
        await c.query("commit");
      }
      if (row.version < 58) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await migratePublicStore(config);
        await c.query("update installation set version=58");
        await c.query("commit");
      }
      if (row.version < 59) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await migratePublicStore(config);
        await mergeSessions(c);
        await c.query("update installation set version=59");
        await c.query("commit");
      }
      if (row.version < 60) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await retireProjects(c);
        await c.query("update installation set version=60");
        await c.query("commit");
      }
      if (row.version < 61) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await retireSessionState(c);
        await c.query("update installation set version=61");
        await c.query("commit");
      }
      if (row.version < 62) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await retireParentCallId(c);
        await c.query("update installation set version=62");
        await c.query("commit");
      }
      if (row.version < 63) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installDirectoryRecovery(c);
        await c.query("update installation set version=63");
        await c.query("commit");
      }
      if (row.version < 64) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installMachineFaultRecovery(c);
        await c.query("update installation set version=64");
        await c.query("commit");
      }
      if (row.version < 65) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installSessionObservation(c);
        await c.query("update installation set version=65");
        await c.query("commit");
      }
      if (row.version < 66) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installUnifiedObservation(c);
        await c.query("update installation set version=66");
        await c.query("commit");
      }
      if (row.version < 67) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await retirePartitionSettlement(c, config);
        await c.query("update installation set version=67");
        await c.query("commit");
      }
      if (row.version < 68) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installBatchedFlowAppend(c);
        await c.query("update installation set version=68");
        await c.query("commit");
      }
      if (row.version < 69) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await retireStandaloneCompactRange(c);
        await c.query("update installation set version=69");
        await c.query("commit");
      }
      if (row.version < 70) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installBatchedFlowAppend(c);
        await retireModelRetryCopy(c);
        await c.query("update installation set version=70");
        await c.query("commit");
      }
      if (row.version < 71) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installSingleRootHistory(c);
        await c.query("update installation set version=71");
        await c.query("commit");
      }
      if (row.version < 72) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await embedAgentDocuments(c);
        await c.query("update installation set version=72");
        await c.query("commit");
      }
      if (row.version < 73) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await deriveNativeIds(c);
        await c.query("update installation set version=73");
        await c.query("commit");
      }
      if (row.version < 74) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await deriveHistoryMarkers(c);
        await c.query("update installation set version=74");
        await c.query("commit");
      }
      if (row.version < 75) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await retainGrantedBindingOwnership(c);
        await c.query("update installation set version=75");
        await c.query("commit");
      }
      if (row.version < 76) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installWorkspaceHandoffs(c);
        await c.query("update installation set version=76");
        await c.query("commit");
      }
      if (row.version < 77) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installMessageGenerations(c);
        await c.query("update installation set version=77");
        await c.query("commit");
      }
      if (row.version < 78) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await embedMessageHistoryMetadata(c);
        await c.query("update installation set version=78");
        await c.query("commit");
      }
      if (row.version < 79) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await installAttachmentPositions(c);
        await c.query("update installation set version=79");
        await c.query("commit");
      }
      if (row.version < 80) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await retireMessageDisplayCoverage(c);
        await c.query("update installation set version=80");
        await c.query("commit");
      }
      if (row.version < 81) {
        await c.query("begin");
        await installNativeTasksTable(c);
        await c.query("update installation set version=81");
        await c.query("commit");
      }
      if (row.version < 82) {
        await c.query("begin");
        await lockDrainedWriters(c);
        await embedNativeToolIntents(c);
        await c.query("update installation set version=82");
        await c.query("commit");
      }
      if (row.version >= 59) await migratePublicStore(config);
      return;
    }
    const planPath = config.retirementPlanFile;
    const approved = planPath ? JSON.parse(await readFile(planPath, "utf8")) : undefined;
    if (known.existing) {
      const old = await legacyInventory(c);
      if ((old.sessions.length || approved) && !isDeepStrictEqual(old, approved))
        throw Error("Legacy Session inventory differs from the approved cutover plan");
    }
    await migratePublicStore(config);
    await retireLegacyAndInstall(c, approved, async () => {
      await c.query(
        "create schema " +
          schema +
          ";create schema " +
          readSchema +
          ";set local search_path=" +
          schema +
          ",public",
      );
      await installSessionTables(c);
      await installPrefixSql(c, projectionTemplates, { familyFinish: false });
      await installForkTables(c, { turnPaging: false });
      await installForkLayout(c, true, false, { familyFinish: false });
      await installForkAttachmentChecks(c);
      await installIndependentSessionLeases(c, { deferFlowNames: true });
      await c.query("create view " + readSchema + ".sessions as select * from public.sessions");
      await c.query(
        "create table installation(singleton boolean primary key default true check(singleton),version int not null,topic text not null,partitions int not null)",
      );
      await c.query(await turnReferences());
      await installScopedSkills(c);
      await c.query(await physicalTurnBinding());
      await installExecutionScopes(c);
      await c.query(await workspaceComputeGrants());
      await installProjectionPrivileges(c);
      await c.query("alter table turns drop column turn_id restrict");
      await installFlowIdentities(c);
      await installPublicPositionMetadata(c);
      await c.query(
        "create or replace view pma_session_reads.sessions as select * from public.sessions",
      );
      await retireTurnInputCopies(c);
      await retireFamilyRelations(c);
      await installSessionMailPause(c);
      await installControlTurnAdmission(c);
      await installOrderedStop(c);
      await installSessionStopPosition(c);
      await installSessionControlActions(c);
      await installObservedResources(c);
      await installOrderedPrune(c);
      await installPreparedPrune(c);
      await installReviewedHistory(c);
      await retirePublicSessionCounters(c);
      await installReviewedWorkspaceTargets(c);
      await installBindingEnvironments(c);
      await c.query(await readFile(new URL("./session-directories.sql", import.meta.url), "utf8"));
      await installHumanChatActivity(c);
      await retirePublicSessionAgentRevision(c);
      await retirePublicSessionConversationId(c);
      await mergeSessions(c);
      await retireProjects(c);
      await retireSessionState(c);
      await retireParentCallId(c);
      await installDirectoryRecovery(c);
      await installMachineFaultRecovery(c);
      await installSessionObservation(c);
      await installUnifiedObservation(c);
      await c.query("insert into installation(version,topic,partitions) values($3,$1,$2)", [
        config.topic,
        config.partitions,
        installationVersion,
      ]);
      await retirePartitionSettlement(c, config);
      await installBatchedFlowAppend(c);
      await retireStandaloneCompactRange(c);
      await retireModelRetryCopy(c);
      await installSingleRootHistory(c);
      await embedAgentDocuments(c);
      await deriveNativeIds(c);
      await deriveHistoryMarkers(c);
      await retainGrantedBindingOwnership(c);
      await installWorkspaceHandoffs(c);
      await installMessageGenerations(c);
      await embedMessageHistoryMetadata(c);
      await installAttachmentPositions(c);
      await retireMessageDisplayCoverage(c);
      await installNativeTasksTable(c);
      await embedNativeToolIntents(c);
    });
  } catch (e) {
    await c.query("rollback").catch(() => {});
    throw e;
  } finally {
    await c.end();
  }
}

async function installSessionObservation(db) {
  for (const name of ["observed-tool-delivery.sql", "session-observation.sql"])
    await db.query(await readFile(new URL("./" + name, import.meta.url), "utf8"));
  await installObservedSessionControl(db);
}

async function installUnifiedObservation(db) {
  await db.query(await readFile(new URL("./unified-observation.sql", import.meta.url), "utf8"));
}

async function retirePartitionSettlement(db, config) {
  await recordObserverCutover(db, config);
  await db.query(
    await readFile(new URL("./retire-partition-settlement.sql", import.meta.url), "utf8"),
  );
}

async function installBatchedFlowAppend(db) {
  await db.query(await readFile(new URL("./batched-flow-append.sql", import.meta.url), "utf8"));
}
async function retireStandaloneCompactRange(db) {
  await db.query(await readFile(new URL("./retire-compact-range.sql", import.meta.url), "utf8"));
}
async function retireModelRetryCopy(db) {
  await db.query(await readFile(new URL("./retire-model-retry.sql", import.meta.url), "utf8"));
}
async function embedAgentDocuments(db) {
  await reviseFunction(db, "collect_flow_batch(uuid)", [
    ["m.ordinal,m.entry_id,m.document_id", "m.ordinal,m.entry_id,m.role"],
    ["p.document_id is null", "p.role<>'pi.agent'"],
    ["n.document_id is not null", "n.role='pi.agent'"],
  ]);
  await reviseFunction(db, "append_flow_batches(text,integer,jsonb[])", [
    ["navigation_caption,document_id,attachment_refs", "navigation_caption,attachment_refs"],
    ["v.caption,v.document,v.refs", "v.caption,v.refs"],
    [",document bigint", ""],
    [",messages.document_id", ""],
    [",excluded.document_id", ""],
    [
      "case when messages.role in ('pma.tool-intent','pma.delegation')",
      `case when messages.role='pi.agent' then messages.content::jsonb=excluded.content::jsonb
       when messages.role in ('pma.tool-intent','pma.delegation')`,
    ],
  ]);
  await db.query(await readFile(new URL("./embed-agent-document.sql", import.meta.url), "utf8"));
}
async function deriveNativeIds(db) {
  await reviseFunction(db, "append_flow_batches(text,integer,jsonb[])", [
    [",native_max_id bigint", ""],
    [",native_max_id", ""],
    [",v.native_max_id", ""],
    [",messages.native_max_id", ""],
    [",excluded.native_max_id", ""],
  ]);
  await db.query(await readFile(new URL("./derive-native-ids.sql", import.meta.url), "utf8"));
}
async function deriveHistoryMarkers(db) {
  const {
    rows: [{ definition }],
  } = await db.query("select pg_get_viewdef('model_context_entries'::regclass) as definition");
  if (
    !definition.includes("messages.context_head,") ||
    !definition.includes("NULL::bigint AS context_head,")
  )
    throw Error("Unexpected model context view");
  const view = definition
    .replace("    messages.context_head,\n", "")
    .replace("    NULL::bigint AS context_head,\n", "");
  await db.query("drop view model_context_entries restrict");
  await reviseFunction(db, "append_flow_batches(text,integer,jsonb[])", [
    [",context_head bigint", ""],
    [",context_head", ""],
    [",v.context_head", ""],
    ["messages.context_head,", ""],
    ["excluded.context_head,", ""],
    ["native_world_change bigint,", ""],
    [",native_world_change", ""],
    [",v.native_world_change", ""],
    ["messages.native_world_change,", ""],
    ["excluded.native_world_change,", ""],
  ]);
  await db.query(await readFile(new URL("./derive-history-markers.sql", import.meta.url), "utf8"));
  await reviseFunction(db, "segment_previous_cut(uuid,uuid,bigint)", [
    [
      "m.context_head is not null",
      "m.entry_id is not null and m.role in ('pi.compaction','pi.reset')",
    ],
    ["select m.context_head", "select (native_metadata_json(m.content)->>'head')::bigint"],
  ]);
  await db.query("create view model_context_entries as " + view);
}
async function retainGrantedBindingOwnership(db) {
  await reviseFunction(db, "register_turn_binding()", [
    [
      "where m.tenant_id=t.tenant_id and m.flow_id=t.flow_id and m.source_session_id=window_id and m.source_writer_id=new.writer_id",
      `where m.tenant_id=t.tenant_id and m.flow_id=t.flow_id and m.role='pma.tool-intent'
          and m.content::jsonb @> jsonb_build_object('delivery',jsonb_build_object(
            'kind','workspace','scope',jsonb_build_object('tenantId',t.tenant_id,'sessionId',window_id,'turnId',t.id),
            'reference',jsonb_build_object('action','execute')))`,
    ],
  ]);
}
async function installWorkspaceHandoffs(db) {
  await db.query(await readFile(new URL("./workspace-handoffs.sql", import.meta.url), "utf8"));
}
async function installMessageGenerations(db) {
  const install = async (name) =>
    db.query(await readFile(new URL("./" + name + ".sql", import.meta.url), "utf8"));
  await install("message-generations");
  await install("project-message-generations");
  for (const [signature, alias] of [
    ["collect_flow_batch(uuid)", "z."],
    ["pin_web_position(uuid,uuid,uuid,jsonb)", "b."],
    ["previous_execution(uuid,uuid,bigint)", "seal."],
    ["schedule_elastic_retirement()", ""],
    ["segment_cache_version(uuid,uuid,text,uuid,bigint)", "b."],
    ["segment_fault_cutoff(uuid,uuid)", "b."],
  ]) {
    await reviseFunction(db, signature, [
      [alias + "sealed_writer_id is not null", alias + "role='pma.writer-seal'"],
    ]);
  }
  await reviseFunction(db, "flow_delivery_settled(uuid,uuid)", [
    [
      "b.sealed_writer_id=w.lease_id",
      "b.role='pma.writer-seal' and b.source_generation=w.fencing_token",
    ],
  ]);
  await reviseFunction(db, "settle_session_terminal(text,integer,uuid,uuid,uuid,bigint)", [
    ["flow_id,sealed_writer_id,content", "flow_id,source_generation,content"],
    ["sealed_writer_id is not null", "role='pma.writer-seal'"],
    ["b.sealed_writer_id is null", "b.role='pma.late-seal'"],
    [
      "select l.released_at,l.writer_seal_offset,l.fencing_token",
      "select l.lease_id,l.released_at,l.writer_seal_offset,l.fencing_token",
    ],
    [
      "l.fencing_token=(b.seal->>'fencingToken')::bigint and l.lease_id=b.sealed_writer_id",
      "l.fencing_token=b.source_generation",
    ],
    ["b.sealed_writer_id", "owner.lease_id"],
  ]);
  for (const [view, alias] of [
    ["settled_history_turns", "b"],
    ["session_stop_windows", "m"],
    ["chat_frozen_history", "b"],
    ["model_context_entries", "prev"],
  ]) {
    const {
      rows: [{ definition }],
    } = await db.query("select pg_get_viewdef($1::regclass) as definition", [view]);
    const old = alias + ".sealed_writer_id IS NOT NULL";
    if (!definition.includes(old)) throw Error("Unexpected history view while upgrading " + view);
    await db.query(
      "create or replace view " +
        view +
        " as " +
        definition.replaceAll(old, alias + ".role = 'pma.writer-seal'::text"),
    );
  }
  await install("drop-writer-history-columns");
}
async function embedMessageHistoryMetadata(db) {
  const install = async (name) =>
    db.query(await readFile(new URL("./" + name + ".sql", import.meta.url), "utf8"));
  await install("message-history-content");
  await db.query(`update messages set content=message_history_content(content,source_input_id,input_display,attachment_refs)
    where num_nonnulls(source_input_id,input_display,attachment_refs)>0`);
  await install("append-message-history-content");

  const inputId = (alias) => `(message_history_metadata(${alias}.content)->>'inputId')`;
  const display = (alias) => `(message_history_metadata(${alias}.content)->'inputDisplay')`;
  await reviseFunction(db, "collect_flow_batch(uuid)", [["m.source_input_id", inputId("m")]]);
  await reviseFunction(db, "history_opening(uuid,uuid,bigint,integer)", [
    ["h.source_input_id", inputId("h")],
    ["h.input_display", display("h")],
  ]);
  await reviseFunction(db, "settle_session_inputs(text,integer,bigint,bigint,uuid,uuid,integer)", [
    ["m.source_offset,m.source_input_id from", `m.source_offset,${inputId("m")} as input_id from`],
    ["m.source_input_id", inputId("m")],
    ["e.source_input_id", "e.input_id"],
  ]);
  await reviseFunction(db, "visible_history_point(uuid,uuid,jsonb)", [
    ["m.input_display", display("m")],
  ]);
  await reviseFunction(db, "visible_message_attachment(uuid,uuid,uuid)", [
    [
      "m.attachment_refs ? asset::text",
      `(message_history_metadata(m.content)->'attachments') is not null
      and (message_history_metadata(m.content)->'attachments') ? asset::text`,
    ],
    ["m.source_input_id", inputId("m")],
    ["m.input_display", display("m")],
  ]);

  const readView = async (name) =>
    (await db.query("select pg_get_viewdef($1::regclass) as ddl", [name])).rows[0].ddl;
  const boundaries = await readView("settled_history_turns");
  await db.query(
    "create or replace view settled_history_turns as " +
      boundaries.replaceAll("h.input_display", display("h")),
  );
  const chat = await readView("chat_history_records");
  const frozen = await readView("chat_frozen_history");
  await db.query("drop view chat_history_records,chat_frozen_history,message_entries restrict");
  for (const [name, definition] of [
    ["chat_frozen_history", frozen],
    ["chat_history_records", chat],
  ]) {
    await db.query(
      "create view " +
        name +
        " as " +
        definition.replaceAll(/^ +\w+\.(?:input_display|source_input_id),\n/gm, ""),
    );
  }
  const {
    rows: [{ shape }],
  } = await db.query(`select pg_get_expr(conbin,conrelid) as shape from pg_constraint
    where conrelid='messages'::regclass and conname='message_record_shape'`);
  const compact = shape.replaceAll(/ AND \((?:source_input_id|navigation_caption) IS NULL\)/g, "");
  const revised = compact
    .replaceAll(/(?:source_input_id|navigation_caption|attachment_refs), /g, "")
    .replaceAll(/, (?:source_input_id|navigation_caption|attachment_refs)\b/g, "");
  await db.query("alter table messages drop constraint message_record_shape");
  await db.query(
    "alter table messages add constraint message_record_shape check (" + revised + ")",
  );
  await install("retire-message-metadata-columns");
}
async function installAttachmentPositions(db) {
  for (const name of [
    "flow-attachment-positions",
    "append-flow-attachment-positions",
    "release-upload-tickets",
  ]) {
    await db.query(await readFile(new URL("./" + name + ".sql", import.meta.url), "utf8"));
  }
  await reviseFunction(db, "collect_flow_batch(uuid)", [
    [
      `  delete from flow_input_assets a where a.tenant_id=t and a.source_flow=work.flow_id and a.request_key<>a.run_id::text
    and not exists(select from messages m where m.tenant_id=t and m.flow_id=a.source_flow
       and (message_history_metadata(m.content)->>'inputId')=a.request_key);
`,
      "",
    ],
  ]);
  await db.query(`drop function pin_session_input_uploads();
    drop function pin_input_assets(uuid,uuid,uuid,text,json);
    drop function message_history_content(text,text,jsonb,jsonb);
    drop table flow_input_assets restrict`);
}
async function retireMessageDisplayCoverage(db) {
  await db.query(`update messages set content=(content::jsonb||jsonb_build_object(
    'eventSequence',coalesce(display_through,0)))::text
    where role='pma.writer-seal' or (role='pma.late-seal' and content::jsonb->>'outcome'='cancelled')`);
  await db.query(
    await readFile(new URL("./append-flow-source-positions.sql", import.meta.url), "utf8"),
  );
  await db.query(`create or replace function flow_display_through(t uuid,physical uuid,cut bigint)
    returns bigint language sql stable set search_path from current as $$
      select coalesce((select (m.content::jsonb->>'eventSequence')::bigint from messages m
        where m.tenant_id=t and m.flow_id=physical and m.source_offset is not null
          and (m.role='pma.writer-seal' or (m.role='pma.late-seal' and m.content::jsonb->>'outcome'='cancelled'))
          and (cut is null or m.source_offset<=cut)
        order by m.source_offset desc limit 1),0)
    $$`);
  await db.query(
    "alter function flow_display_through(uuid,uuid,bigint) rename to flow_seal_event_sequence",
  );
  await reviseFunction(db, "settle_session_terminal(text,integer,uuid,uuid,uuid,bigint)", [
    ["as seal,source_offset,display_through", "as seal,source_offset"],
  ]);
  await reviseFunction(db, "pin_request_prefix(uuid,uuid,uuid,bigint,bigint,bigint)", [
    ["last_seq bigint; coverage bigint;", "last_seq bigint;"],
    [
      `  select greatest(1,coalesce(max(display_through),0)) into coverage from messages
    where tenant_id=t and flow_id=point.flow_id and commit_seq<=last_seq;
`,
      "",
    ],
    ["least(coverage,point.tail_coverage)", "1"],
  ]);
  await reviseFunction(db, "visible_history_point(uuid,uuid,jsonb)", [
    [
      "and (m.commit_seq<f.cut_seq or f.tail_coverage is null or m.display_through<=f.tail_coverage)",
      "",
    ],
  ]);

  const views = [];
  for (const name of ["chat_frozen_history", "chat_history_records"]) {
    const {
      rows: [{ ddl }],
    } = await db.query("select pg_get_viewdef($1::regclass) as ddl", [name]);
    views.push([name, ddl.replaceAll(/^ +\w+\.display_through,\n/gm, "")]);
  }
  await db.query("drop view chat_history_records,chat_frozen_history,message_entries restrict");
  await db.query("alter table messages drop column display_through restrict");
  for (const [name, definition] of views)
    await db.query("create view " + name + " as " + definition);
  await db.query(`create view message_entries as select * from messages where entry_id is not null;
    grant select on message_entries to pma_history_projector`);
}
async function installNativeTasksTable(db) {
  await db.query(await readFile(new URL("./native-tasks-table.sql", import.meta.url), "utf8"));
}
async function embedNativeToolIntents(db) {
  await db.query(await readFile(new URL("./native-tool-intents.sql", import.meta.url), "utf8"));
  await reviseFunction(db, "append_flow_batches(text,integer,jsonb[])", [
    [
      "assistant bigint,task bigint,refs jsonb,",
      "assistant bigint,task bigint,refs jsonb,tool_intents jsonb,",
    ],
    [
      "when input is null and display is null then content",
      "when input is null and display is null then embed_native_tool_intents(content,tool_intents)",
    ],
    [
      "when messages.role in ('pma.tool-intent','pma.delegation')",
      "when messages.role='pma.delegation'",
    ],
    [
      "    and messages.source_offset<=excluded.source_offset",
      `    and (messages.role<>'pi.native' or same_native_tool_intents(
        message_history_metadata(messages.content)->'toolIntents',message_history_metadata(excluded.content)->'toolIntents'))
    and messages.source_offset<=excluded.source_offset`,
    ],
  ]);
  await reviseFunction(db, "register_turn_binding()", [
    [
      "exists(select from pma_segments.messages m",
      "exists(select from pma_segments.native_tool_intents m",
    ],
    ["m.flow_id=t.flow_id and m.role='pma.tool-intent'", "m.flow_id=t.flow_id"],
  ]);
  await reviseFunction(db, "has_workspace_intent(uuid,uuid,bigint,text,integer,bigint)", [
    ["select exists(select from messages m", "select exists(select from native_tool_intents m"],
    ["and m.role='pma.tool-intent' and m.content", "and m.content"],
  ]);
  const {
    rows: [{ definition }],
  } = await db.query("select pg_get_viewdef('model_context_entries'::regclass) as definition");
  const tools = "FROM messages i\n";
  if (!definition.includes(tools)) throw Error("Missing interrupted tool history reader");
  await db.query(
    "create or replace view model_context_entries as " +
      definition
        .replace(tools, "FROM flow_tool_admissions i\n")
        .replace(
          " AND (i.role = ANY (ARRAY['pma.tool-intent'::text, 'pma.delegation'::text]))",
          "",
        ),
  );
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const config = await installation();
  if (process.argv[2] === "--inventory" && process.argv[3]) {
    const c = new pg.Client({ connectionString: config.url });
    await c.connect();
    try {
      await writeFile(process.argv[3], JSON.stringify(await legacyInventory(c)) + "\n", {
        mode: 0o600,
        flag: "wx",
      });
    } finally {
      await c.end();
    }
  } else {
    if (process.argv.length !== 2) throw Error("Unknown Session migration option");
    await migrate({
      ...config,
      retirementPlanFile: process.env.PI_CLOUD_SEGMENT_RETIREMENT_PLAN_FILE,
    });
  }
}
