// Each SQL helper executes the original parameterized mutation. The ordered
// loop and partition checkpoint execute in one synchronous autocommit call.
import { insertSourceMessages, projectionTemplatesFor } from "./projection-statements.mjs";

// Recovery scans the active owners of a partition and reads their checkpoint
// state from the heap. Indexing the moving offset defeats HOT on every advance.
export const activePartitionIndex = (table, concurrently = false) =>
  `create index ${concurrently ? "concurrently " : ""}active_projection_partition on ${table}(projection_partition)
   where state in ('running','cancel_requested') and projection_partition is not null`;

export async function installPrefixSql(db, templates) {
  await db.query(`create table accepted_fact_projection_offsets(topic text,partition int,next_offset bigint not null,primary key(topic,partition));
    alter table runs add column projection_first bigint,add column projection_partition int,add column projection_state jsonb,add column native_work_handoff jsonb,add column root_compacts jsonb,add column root_input_receipts jsonb,add column root_human_inputs text,add column root_input_seq bigint not null default 0,
      add column cancel_positions jsonb not null default '{}',add column projection_tools jsonb not null default '{}',add column projection_pin bigint;
    ${activePartitionIndex("runs")};`);
  await installProjectionFunctions(db, templates, "runs");
}

export function installPhysicalTurnProjection(db) {
  return installProjectionFunctions(db, projectionTemplatesFor(true), "turns");
}

// Keep the INSERT plan in the PG backend across Projector batches. The
// set-returning function has the same signature and conflict checks on upgrade.
export function installSourceMessageAppend(db) {
  return db.query(`create or replace function append_source_messages(uuid,uuid,uuid,bigint,text,text,int,bigint)
    returns setof bigint language plpgsql volatile as $fn$
    begin return query ${insertSourceMessages}; end $fn$`);
}

async function installProjectionFunctions(
  db,
  { message, presentedMessage, inbox, finishAndRelease },
  relation,
) {
  const replaceUsage = `on conflict(tenant_id,pi_session_id,conversation_id) do update
    set commit_seq=excluded.commit_seq,ordinal=excluded.ordinal,value=excluded.value
    where u.doc_id=excluded.doc_id and (u.commit_seq,u.ordinal)<(excluded.commit_seq,excluded.ordinal)`;
  const usageValues = (
    row,
  ) => `(${row}->>'tenant')::uuid,(${row}->>'session')::uuid,(${row}->>'conversation')::bigint,
    (${row}->>'document')::bigint,(${row}->>'seq')::bigint,(${row}->>'ordinal')::int,${row}->'value'`;
  const waitAssignment = `projection_tools=case when op->>'kind'='tool'
                then jsonb_set(projection_tools,array[a->>4],a->5) else projection_tools-(a->>4) end,
                cancel_positions=case when op->>'kind'='tool-settled' and a->6 is null then cancel_positions-(a#>>'{5,operationId}') else cancel_positions end`;
  const independent = relation === "turns";
  const stampColumns = "source_session_id,source_generation,source_writer_id,source_first_offset";
  const stampValues =
    "(op#>>'{source,0}')::uuid,(op#>>'{source,1}')::bigint,(op#>>'{source,2}')::uuid,(op#>>'{source,3}')::bigint";

  const advance = independent
    ? ""
    : "update accepted_fact_projection_offsets set next_offset=p_next where topic=p_topic and partition=p_partition;";
  // Only the earlier shared-Run layout materializes display counters on its owner.
  const displayAssignment = `output_first_topic=coalesce(output_first_topic,p_topic),
    output_first_partition=coalesce(output_first_partition,p_partition),output_first_offset=coalesce(output_first_offset,(frame->>'offset')::bigint),
    output_display_seq=greatest(output_display_seq,(d->>'through')::bigint),output_display_native_seq=greatest(output_display_native_seq,(d->>'seq')::bigint)`;
  if (independent) await installSourceMessageAppend(db);
  await db.query(`create or replace function prefix_message(uuid,uuid,uuid,bigint,text,uuid) returns table(accepted boolean,writes int)
      language sql volatile as $fn$ ${message} $fn$;
    ${
      independent
        ? ""
        : `create or replace function prefix_presented_message(uuid,uuid,uuid,bigint,text,uuid,text,int,bigint,bigint) returns table(accepted boolean,writes int)
      language plpgsql volatile as $fn$ begin return query ${presentedMessage}; end $fn$;`
    }
    ${
      independent
        ? ""
        : `create or replace function prefix_inbox(uuid,uuid,bigint,bigint,bigint,int,text,uuid,uuid) returns table(accepted boolean,writes int)
      language sql volatile as $fn$ ${inbox} $fn$;`
    }
    ${
      independent
        ? "drop function if exists prefix_finish(uuid,uuid,uuid,uuid,text);"
        : `create or replace function prefix_finish(uuid,uuid,uuid,uuid,text) returns setof uuid language sql volatile as $fn$ ${finishAndRelease} $fn$;`
    }
    create or replace function project_ready(p_topic text,p_partition int,p_expected bigint,p_next bigint,p_frames jsonb,p_relaxed boolean default false,p_allow_finish boolean default false,p_bulk_usage boolean default false)
    returns text language plpgsql as $body$
    declare saved bigint; frame jsonb; op jsonb; a jsonb; ok boolean; n int; applied int; owner_state text; suppress_dispatch boolean := false; suppress_this boolean; snap jsonb; pending_usage jsonb[]; display_written boolean; combine_wait_display boolean; d jsonb;
    begin
      ${
        independent
          ? "perform set_config('synchronous_commit','off',true);"
          : `select next_offset into strict saved from accepted_fact_projection_offsets
       where topic=p_topic and partition=p_partition for update;
      if p_next<=saved then return 'covered'; end if;
      if saved<>p_expected then raise exception 'Partition owner or prefix changed' using errcode='40001'; end if;`
      }
      for frame in select value from jsonb_array_elements(p_frames) loop
        ${
          independent
            ? ""
            : `if p_relaxed and (coalesce((frame->>'strict')::boolean,false) or
          (jsonb_array_length(frame->'ops')>0 and (frame->>'history')::boolean is distinct from true)) then
          raise exception 'Control boundary in asynchronous transaction'; end if;`
        }
        if frame?'sessionMail' then
          perform id from sessions where tenant_id=(frame#>>'{sessionMail,0}')::uuid and flow_id=(frame#>>'{sessionMail,1}')::uuid for no key update;
          if not found then raise exception 'Missing admitted input Session'; end if;
        end if;
        applied:=0;
        ${
          independent
            ? ""
            : `display_written:=false; d:=frame->'rootDisplay';
        combine_wait_display:=d is not null and (frame->'ops' @> '[{"kind":"tool"}]' or frame->'ops' @> '[{"kind":"tool-settled"}]');`
        }
        for op in select value from jsonb_array_elements(frame->'ops') loop
          a:=op->'args';
          ${
            independent
              ? ""
              : `if p_relaxed and ((op->>'kind' not in ('message','tool','logged-entry','bash-intent','inbox','pin','world') and not (op->>'kind' in ('finish','log-finish') and p_allow_finish)) or
            (op->>'kind'='inbox' and (a->>6)::jsonb <> '[]'::jsonb)) then raise exception 'Control operation in asynchronous transaction'; end if;`
          }
          case op->>'kind'
          ${
            independent
              ? `when 'model-retry' then
            insert into messages(tenant_id,pi_session_id,run_id,conversation_id,commit_seq,ordinal,retry_task_id,retry_attempt,content,role,source_topic,source_partition,source_offset,${stampColumns})
              values((a->>0)::uuid,(a->>1)::uuid,(a->>2)::uuid,(a->>3)::bigint,(a->>4)::bigint,(a->>5)::int,(a->>6)::bigint,(a->>7)::int,
                a->>8,'pma.model-retry',p_topic,p_partition,(frame->>'offset')::bigint,${stampValues})
              on conflict(run_id,retry_task_id,retry_attempt) where retry_task_id is not null do nothing;
            if not found and not exists(select from messages m where m.run_id=(a->>2)::uuid and m.retry_task_id=(a->>6)::bigint and m.retry_attempt=(a->>7)::int
              and m.tenant_id=(a->>0)::uuid and m.pi_session_id=(a->>1)::uuid and m.conversation_id=(a->>3)::bigint and m.content=a->>8
              and m.source_topic=p_topic and m.source_partition=p_partition and m.source_offset<=(frame->>'offset')::bigint)
              then raise exception 'Conflicting model retry deadline' using errcode='PZ002'; end if;
            ok:=true; n:=1;
          when 'compact-transition' then
            if a->>7='pma.compact-submission' and not exists(
              select from messages m where m.run_id=(a->>2)::uuid and m.compact_task_id=(a->>6)::bigint and m.role='pma.compact-task') then
              continue;
            end if;
            insert into messages(tenant_id,pi_session_id,run_id,conversation_id,commit_seq,ordinal,compact_task_id,role,content,source_topic,source_partition,source_offset,${stampColumns})
              values((a->>0)::uuid,(a->>1)::uuid,(a->>2)::uuid,(a->>3)::bigint,(a->>4)::bigint,(a->>5)::int,
                (a->>6)::bigint,a->>7,a->>8,p_topic,p_partition,(frame->>'offset')::bigint,${stampValues})
              on conflict(tenant_id,pi_session_id,commit_seq,ordinal) do nothing;
            if not found and not exists(select from messages m where m.tenant_id=(a->>0)::uuid and m.pi_session_id=(a->>1)::uuid
              and m.commit_seq=(a->>4)::bigint and m.ordinal=(a->>5)::int and m.run_id=(a->>2)::uuid and m.conversation_id=(a->>3)::bigint
              and m.compact_task_id=(a->>6)::bigint and m.role=a->>7 and m.content=a->>8 and m.source_topic=p_topic and m.source_partition=p_partition)
              then raise exception 'Conflicting manual compaction transition' using errcode='PZ002'; end if;
            ok:=true; n:=1;
          when 'compact-command' then
            insert into messages(tenant_id,pi_session_id,run_id,conversation_id,commit_seq,ordinal,compact_request_id,content,role,source_topic,source_partition,source_offset,${stampColumns})
            values((a->>0)::uuid,(a->>1)::uuid,(a->>2)::uuid,(a->>3)::bigint,(a->>4)::bigint,(a->>5)::int,(a->>6)::uuid,a->>7,
              'pma.compact-request',p_topic,p_partition,(frame->>'offset')::bigint,${stampValues})
            on conflict(run_id,compact_request_id) where compact_request_id is not null do nothing;
            if not found and not exists(select from messages m where m.run_id=(a->>2)::uuid and m.compact_request_id=(a->>6)::uuid
              and m.tenant_id=(a->>0)::uuid and m.pi_session_id=(a->>1)::uuid and m.conversation_id=(a->>3)::bigint
              and m.commit_seq=(a->>4)::bigint and m.ordinal=(a->>5)::int and m.content=a->>7 and m.source_topic=p_topic and m.source_partition=p_partition)
              then raise exception 'Conflicting manual compaction receipt' using errcode='PZ002'; end if;
            update user_or_agent_messages set state='placed',body='',native_id=((a->>7)::jsonb->>'taskId')::bigint
              where tenant_id=(a->>0)::uuid and turn_id=(a->>2)::uuid and id=(a->>6)::uuid and mode='compact' and state='sending' and fingerprint=(a->>7)::jsonb->>'fingerprint';
            if not found and exists(select from user_or_agent_messages m where m.tenant_id=(a->>0)::uuid and m.turn_id=(a->>2)::uuid
              and m.id=(a->>6)::uuid and m.mode='compact' and (m.state<>'placed' or m.fingerprint is distinct from ((a->>7)::jsonb->>'fingerprint')
              or m.native_id is distinct from ((a->>7)::jsonb->>'taskId')::bigint))
              then raise exception 'Conflicting compact mailbox adoption' using errcode='PZ002'; end if;
            ok:=true; n:=1;
          when 'delegation-intent','tool-admission' then
            insert into messages(tenant_id,pi_session_id,run_id,role,content,source_topic,source_partition,source_offset,commit_seq,ordinal,conversation_id,tool_task_id,assistant_entry_id,display_through,${stampColumns})
            values((a->>0)::uuid,(a->>1)::uuid,(a->>2)::uuid,case when op->>'kind'='delegation-intent' then 'pma.delegation' else 'pma.tool-intent' end,(a->4)::text,p_topic,p_partition,(frame->>'offset')::bigint,
              (a#>>'{4,sequence}')::bigint,(a->>3)::int,(a#>>'{4,conversationId}')::bigint,(a#>>'{4,taskId}')::bigint,(a#>>'{4,assistantEntry}')::bigint,(a->>5)::bigint,${stampValues})
            on conflict(tenant_id,pi_session_id,commit_seq,ordinal) do nothing;
            if not found and not exists(select from messages m where m.run_id=(a->>2)::uuid and m.tool_task_id=(a#>>'{4,taskId}')::bigint
              and m.tenant_id=(a->>0)::uuid and m.pi_session_id=(a->>1)::uuid and m.content=(a->4)::text
              and m.commit_seq=(a#>>'{4,sequence}')::bigint and m.ordinal=(a->>3)::int and m.role=(case when op->>'kind'='delegation-intent' then 'pma.delegation' else 'pma.tool-intent' end)
              and m.source_topic=p_topic and m.source_partition=p_partition) then raise exception 'Conflicting admitted tool' using errcode='PZ002'; end if;
            ok:=true; n:=1;
          when 'catalog-selection' then
            insert into messages(tenant_id,pi_session_id,run_id,role,content,source_topic,source_partition,source_offset,${stampColumns})
            values((a->>0)::uuid,(a->>1)::uuid,(a->>2)::uuid,'pma.tool-catalog',(a->3)::text,p_topic,p_partition,(frame->>'offset')::bigint,${stampValues})
            on conflict(source_topic,source_partition,source_offset) where role='pma.tool-catalog' do nothing;
            ok:=true; n:=1;`
              : ""
          }
          when 'child-outcomes','delegated-outcomes' then
            perform 1 from ${relation} where tenant_id=(a->>0)::uuid and session_id=(a->>1)::uuid and id=(a->>2)::uuid
              and lease_id=(a->>3)::uuid and state in ('running','cancel_requested') for share;
            ok:=found; n:=1;
            if ok then
              for snap in select value from jsonb_array_elements(op->'changes') loop
                if op->>'kind'='delegated-outcomes' then
                  if not project_delegated_outcome(a,snap,(op->>'seq')::bigint,(op->>'at')::timestamptz)
                    and (snap?'activity' or snap?'stopped' or snap?'lane') then
                    raise exception 'Missing delegated Run or conflicting outcome' using errcode='PZ002';
                  end if;
                  continue;
                end if;
                update subagent_conversations e set native_activity=case when snap?'activity' then snap->>'activity' else e.native_activity end,
                  native_stop_seen=e.native_stop_seen or (snap?'stopped'),
                  native_caller=case when e.native_caller='aborted' then 'aborted' else coalesce(snap->>'caller',e.native_caller) end,
                  native_answer_id=coalesce((snap->>'answer')::bigint,e.native_answer_id),
                  native_outcome_seq=(op->>'seq')::bigint,native_outcome_at=(op->>'at')::timestamptz
                where e.tenant_id=(a->>0)::uuid and e.root_run_id=(a->>2)::uuid and e.id=(snap->>'id')::uuid
                  and e.native_outcome_seq<(op->>'seq')::bigint
                  and (not (snap?'answer') or e.native_answer_id is null or e.native_answer_id=(snap->>'answer')::bigint);
                if not found and (snap?'activity' or snap?'stopped') then raise exception 'Missing child outcome target or changed order' using errcode='PZ002'; end if;
              end loop;
            end if;
          when 'world' then
            perform 1 from ${relation} where tenant_id=(a->>0)::uuid and session_id=(a->>1)::uuid
              and id=(a->>2)::uuid and lease_id=(a->>3)::uuid and state in ('running','cancel_requested') for share;
            ok:=found; n:=1;
            if ok then
              insert into conversation_worlds as w(tenant_id,pi_session_id,conversation_id,seen_offset,state)
              values ((a->>0)::uuid,(a->>1)::uuid,(a->>4)::bigint,(frame->>'offset')::bigint,op->'state')
              on conflict(tenant_id,pi_session_id,conversation_id) do update set state=excluded.state,seen_offset=excluded.seen_offset
                where (w.seen_offset is null or w.seen_offset<=excluded.seen_offset) and w.state is distinct from excluded.state;
            end if;
${
  independent
    ? ""
    : `          when 'root-compact' then
            update ${relation} set root_compacts=jsonb_build_object('requests',coalesce(root_compacts->'requests','{}'::jsonb)||(op->'requests'),
              'tasks',coalesce(root_compacts->'tasks','{}'::jsonb)||(op->'tasks'),'submissions',coalesce(root_compacts->'submissions','{}'::jsonb)||(op->'submissions'),
              'latest',coalesce(op->>'latest',root_compacts->>'latest'),'seq',frame->'nativeSeq')
              where id=(a->>2)::uuid and tenant_id=(a->>0)::uuid and session_id=(a->>1)::uuid and lease_id=(a->>3)::uuid and state in ('running','cancel_requested');
            ok:=found;n:=1;
`
}
          when 'session-input' then
            perform segment_input_receipts((a->>0)::uuid,(a->>1)::uuid,op->'receipts');
            ok:=true; n:=1;
          when 'root-input' then
            update ${relation} set root_input_receipts=coalesce(root_input_receipts,'{}'::jsonb)||(op->'receipts'),
              root_human_inputs=coalesce(op->>'document',root_human_inputs),root_input_seq=(frame->>'nativeSeq')::bigint
              where id=(a->>2)::uuid and tenant_id=(a->>0)::uuid and session_id=(a->>1)::uuid and lease_id=(a->>3)::uuid and state in ('running','cancel_requested');
            ok:=found;n:=1;
          when 'logged-entry' then
            if op?'snapshot' then
              select accepted,writes into strict ok,n from log_checkpoint_entry((a->>0)::uuid,(a->>1)::uuid,(a->>2)::uuid,(a->>3)::bigint,a->>4,(a->>5)::uuid,(op->>'displayOrdinal')::int,(op->>'through')::bigint,p_partition,(frame->>'offset')::bigint,op->'snapshot');
            else
            select accepted,writes into strict ok,n from log_covered_entry((a->>0)::uuid,(a->>1)::uuid,(a->>2)::uuid,(a->>3)::bigint,a->>4,(a->>5)::uuid,(op->>'displayOrdinal')::int,(op->>'through')::bigint);
            end if;
          when 'bash-intent','bash-settlement','log-cancel' then
            select admitted,affected,blocked into strict ok,n,suppress_this from project_bash_log_op(p_topic,p_partition,op,frame->>'offset');
            if suppress_this then
              if frame?'intentPrefix' and jsonb_array_length(p_frames)>1 then raise exception 'Isolate cancelling tool owner' using errcode='PZ001'; end if;
              suppress_dispatch:=true;
            end if;
          ${
            independent
              ? ""
              : `when 'log-finish' then
            if exists(select from pending_bash_intents i join ${relation} r on r.id=i.run_id and r.lease_id=(a->>3)::uuid and r.state='running' where i.tenant_id=(a->>0)::uuid and i.pi_session_id=(a->>1)::uuid and i.run_id=(a->>2)::uuid)
              then raise exception 'Unsettled Bash at Run completion' using errcode='PZ002'; end if;
            select count(*)::int into n from prefix_finish((a->>0)::uuid,(a->>1)::uuid,(a->>2)::uuid,(a->>3)::uuid,a->>4);
            ok:=n=1;`
          }
          when 'message' then
            ${
              independent
                ? `select count(*) into n from append_source_messages(
              (a->>0)::uuid,(a->>1)::uuid,(a->>2)::uuid,(a->>3)::bigint,a->>4,p_topic,p_partition,(frame->>'offset')::bigint);
            ok:=true;`
                : `if d is not null and not display_written and not combine_wait_display and d->>'tenant'=a->>0 and d->>'session'=a->>1
              and d->>'run'=a->>2 and d->>'writer'=a->>5 and (d->>'seq')::bigint=(a->>3)::bigint then
              select accepted,writes into strict ok,n from prefix_presented_message(
                (a->>0)::uuid,(a->>1)::uuid,(a->>2)::uuid,(a->>3)::bigint,a->>4,(a->>5)::uuid,
                p_topic,p_partition,(frame->>'offset')::bigint,(d->>'through')::bigint);
              display_written:=true;
            else
              select accepted,writes into strict ok,n from prefix_message((a->>0)::uuid,(a->>1)::uuid,(a->>2)::uuid,(a->>3)::bigint,a->>4,(a->>5)::uuid);
            end if;`
            }
          when 'inbox' then
            select accepted,writes into strict ok,n from prefix_inbox((a->>0)::uuid,(a->>1)::uuid,(a->>2)::bigint,(a->>3)::bigint,(a->>4)::bigint,(a->>5)::int,a->>6,(a->>7)::uuid,(a->>8)::uuid);
          ${
            independent
              ? "when 'finish','log-finish' then raise exception 'Control settlement requires an observed seal';"
              : `when 'finish' then
            select count(*)::int into n from prefix_finish((a->>0)::uuid,(a->>1)::uuid,(a->>2)::uuid,(a->>3)::uuid,a->>4);
            ok:=n=1;
            if not ok and exists(select 1 from ${relation} where id=(a->>2)::uuid and lease_id=(a->>3)::uuid
              and state in ('running','cancel_requested') and projection_tools<>'{}'::jsonb)
              then raise exception 'Incomplete native Tool at Run settlement' using errcode='PZ002'; end if;`
          }
          when 'tool','tool-settled' then
            select projection_tools->(a->>4),state into snap,owner_state from ${relation} where tenant_id=(a->>0)::uuid
              and session_id=(a->>1)::uuid and id=(a->>2)::uuid and lease_id=(a->>3)::uuid and state in ('running','cancel_requested') for no key update;
            ok:=found; n:=0;
            if ok then
              ${
                independent
                  ? `-- Another Projector may have settled this task while this SQL was in flight.
              -- The native result is final even if both statements saw the same writer.
              if snap is null and exists(select from messages m where m.run_id=(a->>2)::uuid
                and m.tool_task_id=(a->>4)::bigint and m.role='toolResult'
                and m.source_partition=p_partition and m.source_topic=p_topic and m.source_offset>=(a#>>'{5,offset}')::bigint)
              then
                if op->>'kind'='tool' then suppress_dispatch:=true; end if;
                n:=1; applied:=applied+1; continue;
              end if;`
                  : ""
              }
              if op->>'kind'='tool' and owner_state='cancel_requested' then
                if frame?'intentPrefix' and jsonb_array_length(p_frames)>1 then
                  raise exception 'Isolate cancelling tool owner' using errcode='PZ001';
                end if;
                suppress_dispatch:=true;
              end if;
              if (snap is not null and snap is distinct from (a->5)) or (op->>'kind'='tool-settled' and snap is null)
                then raise exception 'Conflicting native task reference' using errcode='PZ002'; end if;
              ${
                independent
                  ? `if op->'confirmUse'='true'::jsonb and op->>'kind'='tool-settled' then
                insert into conversation_worlds as w(tenant_id,pi_session_id,conversation_id,seen_offset,state)
                  select tenant_id,session_id,(snap->>'conversationId')::bigint,(snap->>'offset')::bigint,
                    jsonb_build_object('sandbox',jsonb_build_object('status','active','continuityId',workspace_allocation_id::text))
                  from turns where tenant_id=(a->>0)::uuid and session_id=(a->>1)::uuid and id=(a->>2)::uuid and workspace_allocation_id is not null
                  on conflict(tenant_id,pi_session_id,conversation_id) do update set state=excluded.state,seen_offset=excluded.seen_offset
                    where (w.seen_offset is null or w.seen_offset<=excluded.seen_offset) and w.state#>>'{sandbox,continuityId}' is distinct from excluded.state#>>'{sandbox,continuityId}';
              end if;`
                  : `if op->'confirmUse'='true'::jsonb and op->>'kind'='tool-settled' then
                insert into conversation_worlds as w (tenant_id,pi_session_id,conversation_id,seen_offset,state)
                select span.tenant_id,(a->>1)::uuid,span.conversation_id,(snap->>'offset')::bigint,
                  jsonb_build_object('sandbox',jsonb_build_object('status','active','continuityId',span.allocation_id::text))
                from workspace_route_spans span where span.run_id=(a->>2)::uuid and span.tenant_id=(a->>0)::uuid
                  and span.pi_session_id=(a->>1) and span.conversation_id=(snap->>'conversationId')::bigint
                  and span.topic=p_topic and span.partition=p_partition and span.first_offset=(snap->>'allocationSpanStart')::bigint
                  and span.allocation_id is not null
                on conflict(tenant_id,pi_session_id,conversation_id) do update set state=excluded.state,seen_offset=excluded.seen_offset
                  where (w.seen_offset is null or w.seen_offset<=excluded.seen_offset) and w.state#>>'{sandbox,continuityId}' is distinct from excluded.state#>>'{sandbox,continuityId}';
              end if;`
              }
              ${
                independent
                  ? `update turns set ${waitAssignment} where id=(a->>2)::uuid;`
                  : `if combine_wait_display and not display_written and d->>'tenant'=a->>0 and d->>'session'=a->>1
                and d->>'run'=a->>2 and d->>'writer'=a->>3 then
                update ${relation} set ${waitAssignment}, ${displayAssignment} where id=(a->>2)::uuid;
                display_written:=true;
              else
                update ${relation} set ${waitAssignment} where id=(a->>2)::uuid;
              end if;`
              }
              n:=1;
            end if;
          when 'cancel' then
            update ${relation} set cancel_positions=case when projection_tools->(a->>5)->>'operationId'=a->>4 then
                jsonb_set(cancel_positions,array[a->>4],jsonb_build_object('taskId',a->5,'operationId',a->4,
                  'conversationId',projection_tools->(a->>5)->'conversationId','offset',projection_tools->(a->>5)->'offset'))
                else cancel_positions end
              where tenant_id=(a->>0)::uuid and session_id=(a->>1)::uuid and id=(a->>2)::uuid
                and lease_id=(a->>3)::uuid and state in ('running','cancel_requested')
                and (not (cancel_positions ? (a->>4)) or cancel_positions->(a->>4)->'taskId'=a->5);
            ok:=found; n:=1;
          when 'anchor' then
            update ${relation} set projection_first=(frame->>'offset')::bigint,projection_partition=p_partition
              where tenant_id=(a->>0)::uuid and session_id=(a->>1)::uuid and id=(a->>2)::uuid
                and lease_id=(a->>3)::uuid and state in ('running','cancel_requested') and projection_first is null;
            get diagnostics n = row_count;
            ok:=n=1;
          when 'pin' then
            update ${relation} set projection_pin=(frame->>'offset')::bigint
              where tenant_id=(a->>0)::uuid and session_id=(a->>1)::uuid and id=(a->>2)::uuid and lease_id=(a->>3)::uuid and state in ('running','cancel_requested');
            get diagnostics n = row_count;
            ok:=n=1;
          else raise exception 'Unknown projection operation';
          end case;
          if not ok then
            if jsonb_array_length(p_frames)>1 or applied>0 then raise exception 'Isolate obsolete candidate' using errcode='PZ001'; end if;
            ${advance}
            return 'obsolete';
          end if;
          if n<>(op->>'count')::int then raise exception 'Conflicting projection' using errcode='PZ002'; end if;
          applied:=applied+1;
        end loop;
        if frame?'usage' then
          if applied=0 then raise exception 'Usage lacks admitted source'; end if;
          for op in select value from jsonb_array_elements(frame->'usage') loop
            if p_bulk_usage then
              pending_usage:=array_append(pending_usage,op);
            else
              insert into usage_latest as u values (${usageValues("op")}) ${replaceUsage};
              if not found then raise exception 'Conflicting accepted usage position' using errcode='PZ002'; end if;
            end if;
          end loop;
        end if;
        ${
          independent
            ? ""
            : `if frame?'namedDisplays' then
          if applied=0 then raise exception 'Child display lacks admitted source'; end if;
          for a in select value from jsonb_array_elements(frame->'namedDisplays') loop
            update ${relation} set output_display_seq=greatest(output_display_seq,(a->>'through')::bigint),
              output_display_native_seq=greatest(output_display_native_seq,(a->>'seq')::bigint)
              where tenant_id=(a->>'tenant')::uuid and root_run_id=(a->>'run')::uuid and agent_id=(a->>'session')::uuid and id=(a->>'turn')::uuid;
            if not found then raise exception 'Named child display scope changed' using errcode='40001'; end if;
          end loop;
        end if;
        if frame?'childDisplays' then
          if applied=0 then raise exception 'Child display lacks admitted source'; end if;
          for a in select value from jsonb_array_elements(frame->'childDisplays') loop
            update subagent_conversations set output_display_seq=greatest(output_display_seq,(a->>'through')::bigint),
              output_display_native_seq=greatest(output_display_native_seq,(a->>'seq')::bigint)
            where tenant_id=(a->>'tenant')::uuid and root_run_id=(a->>'run')::uuid and child_session_id=(a->>'session')::uuid and child_turn_id=(a->>'turn')::uuid;
            if not found then raise exception 'Child display scope changed' using errcode='40001'; end if;
          end loop;
        end if;
        if d is not null and not display_written then
          update ${relation} set ${displayAssignment}
            where id=(d->>'run')::uuid and tenant_id=(d->>'tenant')::uuid and session_id=(d->>'session')::uuid and lease_id=(d->>'writer')::uuid and state in ('running','cancel_requested');
          if not found then raise exception 'Root display owner changed' using errcode='40001'; end if;
        end if;`
        }
        if frame?'snapshot' then
          snap:=frame->'snapshot';
          update ${relation} set projection_first=(frame->>'offset')::bigint+1,projection_partition=p_partition,projection_pin=null,
            projection_state=snap->'state' where id=(snap->>'run')::uuid and lease_id=(snap->>'writer')::uuid and state in ('running','cancel_requested');
          if not found then raise exception 'Checkpoint owner changed' using errcode='40001'; end if;
        elsif frame?'anchor' and frame->'ops'->0->>'kind'<>'anchor' then
          a:=frame->'anchor';
          update ${relation} set projection_first=(frame->>'offset')::bigint,projection_partition=p_partition
            where id=(a->>2)::uuid and lease_id=(a->>3)::uuid and projection_first is null;
        end if;
        if frame?'pin' and frame->'ops'->0->>'kind'<>'pin' then
          a:=frame->'pin';
          update ${relation} set projection_pin=(frame->>'offset')::bigint
            where id=(a->>2)::uuid and lease_id=(a->>3)::uuid and state in ('running','cancel_requested');
          if not found then raise exception 'Pin owner changed' using errcode='40001'; end if;
        end if;
      end loop;
      if pending_usage is not null then
        insert into usage_latest as u select ${usageValues("item")}
          from unnest(pending_usage) as v(item) ${replaceUsage};
        get diagnostics n = row_count;
        if n<>cardinality(pending_usage) then raise exception 'Conflicting accepted usage position' using errcode='PZ002'; end if;
      end if;
      ${advance}
      ${independent ? "" : "if p_relaxed then perform set_config('synchronous_commit','off',true); end if;"}
      return case when suppress_dispatch then 'recorded_without_dispatch' else 'applied' end;
    end $body$;`);
}
export const applyPrefixSql = "select project_ready($1,$2,$3,$4,$5::jsonb) as outcome";
// The function has no SET clause. The local setting survives function return
// through the implicit COMMIT, then reverts before the pooled client is reused.
const movingSql = (
  bulk,
) => `with result as materialized (select project_ready($1,$2,$3,$4,$5::jsonb,$6,$7,${bulk}) as outcome)
  select outcome,current_setting('synchronous_commit') as mode from result`;
export const applyMovingSql = movingSql(false);
export const applyBulkUsageSql = movingSql(true);
export async function projectionStarts(db, topic, bounds) {
  const { rows } = await db.query(
    `select h.partition,h.next_offset,min(r.projection_first) as first
    from accepted_fact_projection_offsets h left join runs r on r.projection_partition=h.partition
    and r.state in ('running','cancel_requested') and r.projection_first is not null
    where h.topic=$1 and h.partition=any($2::int[]) group by h.partition,h.next_offset`,
    [topic, bounds.map((b) => b.partition)],
  );
  const map = new Map(rows.map((r) => [r.partition, r]));
  return bounds.map((b) => {
    const row = map.get(b.partition),
      next = row ? BigInt(row.next_offset) : b.low;
    const first = row?.first == null ? next : BigInt(row.first);
    const start = first < next ? first : next;
    return [
      b.partition,
      next,
      !row || start < b.low || next > b.high
        ? new Error("Required projection prefix is unavailable")
        : start,
    ];
  });
}
