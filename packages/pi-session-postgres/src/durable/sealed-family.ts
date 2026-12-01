// Candidate cold-open contract for an interrupted Run. Only the sealed
// native current values cross the ownership boundary. Guest addresses do not.
import type {
  ConversationRecord,
  EntryRecord,
  MemoryStorage,
  Seq,
  StorageWrite,
} from "@earendil-works/pi-durable";
import { type Database } from "@pi-cloud/database";
import {
  durableToolState,
  parseToolReplyRecovery,
  type DurableSessionCommit,
  type ToolReplyRecovery,
  type OriginalRemoteToolIntent,
  type ToolImplementation,
} from "@pi-cloud/protocol";
import { sql, type Kysely, type Transaction } from "kysely";
import { compactFingerprint, type NativeCompactReceipt } from "./compaction-commands.ts";
import type { JsonValue } from "@earendil-works/chord";
import { nativeDelegationIntent } from "./task-delegation.ts";
import { AcceptedFamilyCheckpoint, type SealedNativeState } from "./accepted-family-checkpoint.ts";

type FamilyScope = {
  /** Stable lease owner when a retained history Flow has another ID. */
  leaseSessionId?: string;
  tenantId: string;
  piSessionId: string;
  sessionId: string;
  turnId: string;
  runId: string;
  writerId: string;
  fencingToken: number;
};
type NativeWrite = DurableSessionCommit["writes"][number];
type StoredHandoff = Omit<Handoff, "state"> & { nativeText: string };
type Handoff = {
  scope: FamilyScope;
  topic: string;
  partition: number;
  offset: string;
  sealId: string;
  state: SealedNativeState;
};
type PendingNativeTool = {
  seq?: number;
  mcp?: {
    scope: Extract<OriginalRemoteToolIntent["command"], { kind: "control_tool" }>["scope"];
    implementation: ToolImplementation;
  };
  taskId: number;
  conversationId: number;
  operationId: string;
  reply: ToolReplyRecovery;
};

function pendingReferences(state: SealedNativeState, refs: Record<string, PendingNativeTool>) {
  const tasks = new Map(
    state.records.flatMap(({ write }) =>
      write.type === "task" ? [[Number(write.value.id), write.value] as const] : [],
    ),
  );
  const operations = new Set<string>();
  return Object.entries(refs).map(([id, op]) => {
    if (String(op.taskId) !== id || !Number.isSafeInteger(op.conversationId) || !op.operationId)
      throw Error("Invalid sealed tool reference");
    const task = tasks.get(op.taskId),
      reply = parseToolReplyRecovery(op.reply);
    if (
      !task ||
      task.conversationId !== op.conversationId ||
      durableToolState(task)?.intent?.callId !== reply.toolCallId ||
      operations.has(op.operationId)
    )
      throw Error("Unmatched pending native tool at seal");
    operations.add(op.operationId);
    const original: OriginalRemoteToolIntent | undefined = op.mcp
      ? {
          sequence: op.seq!,
          taskId: op.taskId,
          conversationId: op.conversationId,
          reply,
          command: {
            kind: "control_tool",
            target: "control",
            scope: op.mcp.scope,
            implementation: op.mcp.implementation,
            taskId: op.taskId,
            operationId: op.operationId,
            conversationId: op.conversationId,
            toolName: reply.toolName,
            nativeCallId: reply.toolCallId,
            arguments: durableToolState(task)!.intent!.arguments,
            contextAnchor: null,
            replyTopic: reply.topic,
            replyRecovery: reply,
          },
        }
      : undefined;
    return {
      ...(original ? { original } : {}),
      taskId: op.taskId,
      conversationId: op.conversationId,
      operationId: op.operationId,
      reply,
    };
  });
}

// A matched append-layout handoff returns only task identity. The successor
// settles these Bash tasks without opening a predecessor reply topic.
async function pendingBashAtSeal(
  tx: Transaction<Database>,
  scope: FamilyScope,
  state: SealedNativeState,
  loaded?: readonly { entry_id: string; conversation_id: string; content: string }[],
) {
  const active = state.records.flatMap(({ write }) => {
    if (write.type !== "task") return [];
    // A requested cancellation still needs its original target until the
    // native task commits its terminal result. It never authorizes dispatch.
    const record = write.value;
    const task = durableToolState(
      record.abortRequested ? { ...record, abortRequested: false } : record,
    );
    if (!task?.intent) return [];
    return [
      {
        taskId: task.id,
        conversationId: task.conversationId,
        assistant: (write.value.input as { assistant: number }).assistant,
        callId: task.intent.callId,
      },
    ];
  });
  const proposals =
    loaded ??
    (
      await sql<{
        entry_id: string;
        conversation_id: string;
        content: string;
      }>`select entry_id::text,conversation_id::text,content from message_entries where tenant_id=${scope.tenantId}::uuid and pi_session_id=${scope.piSessionId}::uuid and run_id=${scope.runId}::uuid and entry_id=any(${active.map((a) => a.assistant)}::bigint[])`.execute(
        tx,
      )
    ).rows;
  const byId = new Map(proposals.map((p) => [Number(p.entry_id), p]));
  const expected = new Map<number, { conversationId: number; callId: string }>();
  for (const a of active) {
    const p = byId.get(a.assistant);
    const blocks = p && JSON.parse(p.content).model?.[0]?.content;
    const call =
      Array.isArray(blocks) && blocks.find((b) => b.type === "toolCall" && b.id === a.callId);
    if (!call || Number(p?.conversation_id) !== a.conversationId)
      throw Error("Missing sealed native Tool proposal");
    if (call.name === "bash") expected.set(a.taskId, a);
  }
  const { rows } = await sql<{
    taskId: number;
    conversationId: number;
    callId: string;
  }>`select tool_task_id::float8 as "taskId",conversation_id::float8 as "conversationId",content::jsonb->>'callId' as "callId"
    from pending_bash_intents where tenant_id=${scope.tenantId}::uuid and pi_session_id=${scope.piSessionId}::uuid and run_id=${scope.runId}::uuid`.execute(
    tx,
  );
  if (
    rows.length !== expected.size ||
    rows.some(
      (r) =>
        expected.get(r.taskId)?.callId !== r.callId ||
        expected.get(r.taskId)?.conversationId !== r.conversationId,
    )
  )
    throw Error("Unmatched logged Bash intent at seal");
  return rows;
}

// The candidate worker and projector both require the same immediate predecessor.
// At a recoverable seal the current lease may already be marked closed inside
// this transaction, so only a Worker cold-read also requires an active writer.
function predecessor(scope: FamilyScope) {
  const source = scope.leaseSessionId
    ? sql`join messages b on b.tenant_id=r.tenant_id and b.pi_session_id=r.session_id and b.run_id=r.id
          and b.role='pma.writer-seal' and b.content::jsonb->>'outcome'='worker_lost'
        join session_leases old on old.tenant_id=b.tenant_id and old.pi_session_id=active.pi_session_id
          and old.lease_id=b.sealed_writer_id and old.writer_seal_offset=b.source_offset`
    : sql`join session_leases old on old.tenant_id=r.tenant_id and old.pi_session_id=active.pi_session_id
          and old.lease_id=(r.native_work_handoff#>>'{scope,writerId}')::uuid
          and old.writer_seal_offset=(r.native_work_handoff->>'offset')::bigint`;
  return sql`from ${scope.leaseSessionId ? sql`turns` : sql`runs`} r join session_leases active on active.tenant_id=r.tenant_id and active.lease_id=r.lease_id
      ${source} and old.fencing_token+1=active.fencing_token and old.writer_sealed_at is not null and old.released_at is not null
      where r.id=${scope.runId}::uuid and r.tenant_id=${scope.tenantId}::uuid and r.session_id=${scope.sessionId}::uuid
        and r.turn_id=${scope.turnId}::uuid
        and active.pi_session_id=${scope.leaseSessionId ?? scope.piSessionId} and active.lease_id=${scope.writerId}::uuid
        and r.fencing_token=active.fencing_token and active.fencing_token=${scope.fencingToken}`;
}

function decodePredecessor(stored: StoredHandoff, scope: FamilyScope, topic: string): Handoff {
  const { nativeText, ...source } = stored;
  for (const k of ["tenantId", "piSessionId", "sessionId", "turnId", "runId"] as const)
    if (source.scope[k] !== scope[k]) throw Error("Sealed family identity changed");
  if (source.topic !== topic || source.scope.fencingToken + 1 !== scope.fencingToken)
    throw Error("Sealed family source changed");
  return { ...source, state: JSON.parse(nativeText) };
}

// In #52 the native task keeps its identity and phase during the transition
// away from the envelope. Its user-supplied arguments have one durable owner.
function manualReceipts(state: SealedNativeState, runId: string) {
  const result = new Map<number, NativeCompactReceipt>();
  for (const { write } of state.records) {
    if (
      write.type !== "document.create" ||
      write.record.kind !== "pi-cloud.compact-request" ||
      write.content.kind !== "base"
    )
      continue;
    const receipt = write.content.value as NativeCompactReceipt;
    if (receipt.runId !== runId) continue;
    if (receipt.requestId !== write.record.key || result.has(receipt.taskId))
      throw Error("Conflicting manual compact task identity");
    result.set(receipt.taskId, receipt);
  }
  return result;
}
function withoutManualTransitions(state: SealedNativeState, runId: string): SealedNativeState {
  const receipts = manualReceipts(state, runId);
  if (!receipts.size) return state;
  return {
    ...state,
    records: state.records.filter(({ write }) => {
      if (write.type === "task") return !receipts.has(write.value.id);
      if (write.type === "submission" && write.value.requestId?.startsWith("compaction:"))
        return !receipts.has(Number(write.value.requestId.slice("compaction:".length)));
      return true;
    }),
  };
}

type RetryFact = { attempt: number; until: number };
function modelRetryFacts(
  state: SealedNativeState,
  restore?: ReadonlyMap<number, RetryFact>,
): SealedNativeState {
  return {
    ...state,
    records: state.records.map((row) => {
      const w = row.write;
      if (
        w.type !== "task" ||
        !["pi.generation", "pi.compaction"].includes(w.value.kind) ||
        (w.value.kind === "pi.compaction" &&
          (w.value.input as { reason?: string }).reason === "manual") ||
        w.value.state.status !== "running"
      )
        return row;
      const cp = w.value.state.checkpoint as Record<string, JsonValue>;
      if (cp?.phase !== "retry") return row;
      const { attempt, until, ...rest } = cp;
      const selected = restore?.get(w.value.id);
      if (restore && !selected) throw Error("Missing model retry decision before writer seal");
      return {
        ...row,
        write: {
          ...w,
          value: {
            ...w.value,
            state: { ...w.value.state, checkpoint: selected ? { ...rest, ...selected } : rest },
          },
        },
      };
    }),
  };
}

async function restoreModelRetries(db: Kysely<Database>, h: Handoff) {
  if (!h.scope.leaseSessionId) return;
  const ids = h.state.records.flatMap(({ write: w }) =>
    w.type === "task" &&
    ["pi.generation", "pi.compaction"].includes(w.value.kind) &&
    !(
      w.value.kind === "pi.compaction" && (w.value.input as { reason?: string }).reason === "manual"
    ) &&
    w.value.state.status === "running" &&
    (w.value.state.checkpoint as Record<string, JsonValue>)?.phase === "retry"
      ? [w.value.id]
      : [],
  );
  if (!ids.length) return;
  const { rows } = await sql<{
    task: string;
    attempt: number;
    deadline: string;
  }>`select distinct on(m.retry_task_id)
    m.retry_task_id::text as task,m.retry_attempt as attempt,m.content as deadline from messages m
    where m.tenant_id=${h.scope.tenantId}::uuid and m.pi_session_id=${h.scope.piSessionId}::uuid and m.run_id=${h.scope.runId}::uuid
      and m.retry_task_id=any(${ids}::bigint[]) and m.source_topic=${h.topic} and m.source_partition=${h.partition}
      and m.source_offset<${h.offset}::bigint and m.commit_seq<=${h.state.seq}::bigint order by m.retry_task_id,m.retry_attempt desc`.execute(
    db,
  );
  const found = new Map<number, RetryFact>();
  for (const r of rows) {
    const until = Number(r.deadline);
    if (
      !Number.isSafeInteger(until) ||
      until < 0 ||
      !Number.isSafeInteger(r.attempt) ||
      r.attempt < 1
    )
      throw Error("Invalid stored model retry decision");
    found.set(Number(r.task), { attempt: r.attempt, until });
  }
  h.state = modelRetryFacts(h.state, found);
}
async function restoreCompactSources(db: Kysely<Database>, h: Handoff) {
  if (!h.scope.leaseSessionId) return;
  const receipts = manualReceipts(h.state, h.scope.runId);
  if (!receipts.size) return;
  const wanted = [...receipts.values()];
  const { rows } = await sql<{
    task_id: string;
    command: string;
    role: string;
    content: string;
    commit_seq: string;
    conversation_id: string;
  }>`
    select wanted.task_id, m.content as command, z.role,z.content,z.commit_seq,z.conversation_id
    from unnest(${wanted.map((r) => r.requestId)}::uuid[], ${wanted.map((r) => r.taskId)}::bigint[]) wanted(request,task_id)
    join messages m on m.compact_request_id=wanted.request and m.run_id=${h.scope.runId}::uuid
      and m.tenant_id=${h.scope.tenantId}::uuid and m.pi_session_id=${h.scope.piSessionId}::uuid
      and m.source_topic=${h.topic} and m.source_partition=${h.partition} and m.source_offset<${h.offset}::bigint
      and m.commit_seq<=${h.state.seq}
    cross join lateral (select distinct on(z.role) z.role,z.content,z.commit_seq,z.conversation_id from messages z
      where z.run_id=m.run_id and z.tenant_id=m.tenant_id and z.pi_session_id=m.pi_session_id and z.compact_task_id=wanted.task_id
        and z.source_topic=${h.topic} and z.source_partition=${h.partition} and z.source_offset<${h.offset}::bigint
        and z.commit_seq<=${h.state.seq} order by z.role,z.commit_seq desc nulls last,z.ordinal desc nulls last) z`.execute(
    db,
  );
  const records = [...h.state.records];
  const restored = new Set<number>();
  const expectedSubmissions = new Map<number, number>();
  const foundSubmissions = new Map<number, number>();
  for (const row of rows) {
    const taskId = Number(row.task_id),
      receipt = receipts.get(taskId)!;
    const cmd = JSON.parse(row.command) as NativeCompactReceipt & { instructions?: string };
    if (
      cmd.taskId !== taskId ||
      cmd.requestId !== receipt.requestId ||
      cmd.runId !== receipt.runId ||
      cmd.requestedAt !== receipt.requestedAt ||
      cmd.fingerprint !== receipt.fingerprint ||
      compactFingerprint(cmd.instructions) !== receipt.fingerprint
    )
      throw Error("Manual compact command differs from its native receipt");
    const value = JSON.parse(row.content) as { seq: number; nextId: number; record: unknown };
    if (
      value.seq !== Number(row.commit_seq) ||
      !Number.isSafeInteger(value.nextId) ||
      value.nextId > h.state.nextId ||
      value.nextId <= taskId
    )
      throw Error("Compaction transition outside sealed native history");
    if (row.role === "pma.compact-task") {
      const task = value.record as Extract<StorageWrite, { type: "task" }>["value"];
      if (
        task.id !== taskId ||
        task.conversationId !== Number(row.conversation_id) ||
        task.kind !== "pi.compaction"
      )
        throw Error("Invalid sealed manual compaction task");
      if (
        task.state.status === "pending" ||
        task.state.status === "running" ||
        task.state.status === "waiting"
      ) {
        const cp = task.state.checkpoint as Record<string, JsonValue>;
        if (!cp || !["select", "summarize", "retry"].includes(String(cp.phase)))
          throw Error("Invalid manual compaction phase");
        if (cp.phase === "summarize" || cp.phase === "retry") {
          if (
            typeof cp.firstKept !== "number" ||
            typeof cp.tail !== "number" ||
            !Number.isSafeInteger(cp.firstKept) ||
            !Number.isSafeInteger(cp.tail) ||
            cp.firstKept < 1 ||
            cp.tail < cp.firstKept ||
            cp.tail >= value.nextId
          )
            throw Error("Missing selected manual compaction range");
        }
        if (
          cp.phase === "retry" &&
          (typeof cp.until !== "number" ||
            !Number.isSafeInteger(cp.until) ||
            cp.until < 0 ||
            typeof cp.attempt !== "number" ||
            !Number.isSafeInteger(cp.attempt) ||
            cp.attempt < 1)
        )
          throw Error("Missing manual compaction retry decision");
      }
      records.push({
        seq: value.seq,
        write: {
          type: "task",
          value: {
            ...task,
            input: {
              reason: "manual",
              ...(cmd.instructions !== undefined ? { instructions: cmd.instructions } : {}),
            },
          },
        },
      });
      if (task.state.status === "terminal" && task.state.outcome.status === "completed") {
        const result = task.state.outcome.result as { submissionId?: number };
        if (result.submissionId !== undefined) expectedSubmissions.set(taskId, result.submissionId);
      }
      restored.add(taskId);
    } else {
      const submission = value.record as Extract<StorageWrite, { type: "submission" }>["value"];
      if (
        row.role !== "pma.compact-submission" ||
        submission.id >= value.nextId ||
        submission.conversationId !== Number(row.conversation_id) ||
        submission.type !== "write" ||
        submission.requestId !== "compaction:" + taskId
      )
        throw Error("Invalid sealed manual compaction submission");
      foundSubmissions.set(taskId, submission.id);
      records.push({ seq: value.seq, write: { type: "submission", value: submission } });
    }
  }
  if (restored.size !== receipts.size)
    throw Error("Missing manual compaction transition before writer seal");
  for (const [task, id] of expectedSubmissions)
    if (foundSubmissions.get(task) !== id) throw Error("Missing original manual summary placement");
  h.state = { ...h.state, records };
}

/** Validate one recovered control task using the immutable predecessor and its
 * indexed assistant entry. A control retry does not reload every child transcript. */
export function readSealedDelegationIntent(
  db: Kysely<Database>,
  scope: FamilyScope,
  topic: string,
  conversationId: number,
  taskId: number,
) {
  return db
    .transaction()
    .setIsolationLevel("repeatable read")
    .setAccessMode("read only")
    .execute(async (tx) => {
      const {
        rows: [row],
      } = await sql<{
        handoff: StoredHandoff;
        session: string;
        turn: string;
      }>`select native_work_handoff as handoff,session_id as session,turn_id as turn from ${scope.leaseSessionId ? sql`turns` : sql`runs`}
        where tenant_id=${scope.tenantId}::uuid and session_id=${scope.piSessionId}::uuid
          and id=${scope.runId}::uuid and native_work_handoff is not null`.execute(tx);
      if (!row) throw Error("Sealed native delegation source is unavailable");
      // Only validate the immutable root-seal evidence. Ordered dispatch and the
      // child registration transaction own admission, including writer retirement.
      const { state } = decodePredecessor(
        row.handoff,
        { ...scope, sessionId: row.session, turnId: row.turn },
        topic,
      );
      const task = state.records.find(
        ({ write }) => write.type === "task" && write.value.id === taskId,
      );
      if (task?.write.type !== "task") throw Error("Delegation task absent from predecessor seal");
      return nativeDelegationIntent(
        { ...scope, piSessionId: scope.leaseSessionId ?? scope.piSessionId },
        conversationId,
        taskId,
        task.write.value,
        {
          sequence: async () => task.seq,
          assistant: async (id) => {
            const {
              rows: [entry],
            } = await sql<{
              content: string;
            }>`select content from messages where tenant_id=${scope.tenantId}::uuid and pi_session_id=${scope.piSessionId}
          and entry_id=${id} and conversation_id=${conversationId} and run_id=${scope.runId}::uuid and commit_seq<=${task.seq}`.execute(
              tx,
            );
            return entry ? (JSON.parse(entry.content) as EntryRecord) : undefined;
          },
          frozenRun: async () => {
            for (const { write } of state.records)
              if (
                write.type === "document.create" &&
                write.record.kind === "pi-cloud.run" &&
                write.record.scope.kind === "conversation" &&
                write.record.scope.conversationId === conversationId &&
                write.content.kind === "base"
              )
                return write.content.value;
          },
        },
      );
    });
}

// An admitted, non-replayable Tool uses its original validated arguments, but
// its right to execute is determined by the sender's ordered history. Guest,
// MCP and direct delegation have their own recovery evidence.
async function hostAdmissionPhases(
  db: Kysely<Database>,
  scope: FamilyScope,
  topic: string,
  partition: number,
  before: string,
  state: SealedNativeState,
  restoring: boolean,
): Promise<SealedNativeState> {
  if (!scope.leaseSessionId) return state;
  const tasks = state.records.flatMap(({ write }) =>
    write.type === "task" &&
    write.value.kind === "pi.tool" &&
    write.value.state.status === "running"
      ? [write.value.id]
      : [],
  );
  if (!tasks.length) return state;
  const { rows } = await sql<{ task: string; lane: string; assistant: string; call: string }>`
    select tool_task_id::text as task,conversation_id::text as lane,assistant_entry_id::text as assistant,content::jsonb->>'nativeCallId' as call
    from messages where tenant_id=${scope.tenantId}::uuid and pi_session_id=${scope.piSessionId}::uuid and run_id=${scope.runId}::uuid
      and role='pma.tool-intent' and tool_task_id=any(${tasks}::bigint[])
      and source_topic=${topic} and source_partition=${partition} and source_offset<${before}::bigint and commit_seq<=${state.seq}`.execute(
    db,
  );
  const admitted = new Map(rows.map((r) => [Number(r.task), r]));
  return {
    ...state,
    records: state.records.map((row) => {
      const w = row.write;
      if (w.type !== "task" || w.value.kind !== "pi.tool" || w.value.state.status !== "running")
        return row;
      const cp = w.value.state.checkpoint as Record<string, JsonValue>;
      const fact = admitted.get(w.value.id);
      if (!fact) {
        if (restoring && cp.phase === "call" && cp.replay === "unsafe")
          throw Error("Missing original tool admission before seal");
        return row;
      }
      const input = w.value.input as Record<string, JsonValue>;
      if (
        input.callId !== fact.call ||
        input.assistant !== Number(fact.assistant) ||
        w.value.conversationId !== Number(fact.lane) ||
        cp.replay !== "unsafe" ||
        cp.phase !== (restoring ? "call" : "execute")
      )
        throw Error("Conflicting original tool admission before seal");
      return {
        ...row,
        write: {
          ...w,
          value: {
            ...w.value,
            state: {
              ...w.value.state,
              checkpoint: { ...cp, phase: restoring ? "execute" : "call" },
            },
          },
        },
      };
    }),
  };
}

export async function resumeFamilyCheckpoint(
  db: Kysely<Database>,
  scope: FamilyScope,
  position: { topic: string; partition: number; offset: bigint },
  atEmptySeal = false,
) {
  const {
    rows: [row],
  } = await sql<{ handoff: StoredHandoff; inboxes: { id: string; created: string }[] | null }>`
    select r.native_work_handoff as handoff,
      (select jsonb_agg(jsonb_build_object('id',i.doc_id::text,'created',i.created_seq::text))
       from inboxes i where i.tenant_id=r.tenant_id and i.pi_session_id=${scope.piSessionId}) as inboxes
    ${predecessor(scope)} and r.state in ('running','cancel_requested')
    and (not ${atEmptySeal}::boolean or ${scope.leaseSessionId ? sql`r.projection_first is null` : sql`r.output_first_offset is null`})`.execute(
    db,
  );
  if (!row) throw Error("No matched predecessor for the admitted family prefix");
  const h = decodePredecessor(row.handoff, scope, position.topic);
  if (h.partition !== position.partition || BigInt(h.offset) >= position.offset)
    throw Error("Invalid predecessor seal position");
  h.state = await hostAdmissionPhases(db, h.scope, h.topic, h.partition, h.offset, h.state, true);
  await restoreCompactSources(db, h);
  await restoreModelRetries(db, h);
  return AcceptedFamilyCheckpoint.resume(
    scope.writerId,
    h.state,
    (row.inboxes ?? [])
      .filter((i) => BigInt(i.created) <= BigInt(h.state.seq))
      .map((i) => Number(i.id)),
  );
}

export async function saveSealedFamily(
  tx: Transaction<Database>,
  scope: FamilyScope,
  position: { topic: string; partition: number; offset: bigint },
  sealId: string,
  state: SealedNativeState,
  {
    bashIntentLog = false,
    firstSourceOffset,
  }: { bashIntentLog?: boolean; firstSourceOffset?: bigint } = {},
): Promise<void> {
  // Keeping the encoded native values as text inside the envelope preserves
  // NUL and lone surrogates across PostgreSQL jsonb conversion.
  const handoff: StoredHandoff = {
    scope,
    topic: position.topic,
    partition: position.partition,
    offset: String(position.offset),
    sealId,
    nativeText: JSON.stringify(
      scope.leaseSessionId
        ? modelRetryFacts(
            withoutManualTransitions(
              await hostAdmissionPhases(
                tx,
                scope,
                position.topic,
                position.partition,
                String(position.offset),
                state,
                false,
              ),
              scope.runId,
            ),
          )
        : state,
    ),
  };
  const result = await sql<{
    refs: Record<string, PendingNativeTool>;
  }>`with durable as materialized (select set_config('synchronous_commit','on',true), ${JSON.stringify(handoff)}::jsonb as handoff)
      update ${scope.leaseSessionId ? sql`turns` : sql`runs`} as target set native_work_handoff=durable.handoff from durable
    where id=${scope.runId}::uuid and tenant_id=${scope.tenantId}::uuid and session_id=${scope.sessionId}::uuid
      and turn_id=${scope.turnId}::uuid and lease_id=${scope.writerId}::uuid and fencing_token=${scope.fencingToken}
      and output_seal_id=${sealId}::uuid and recovery_requested_at is not null
      and (target.mailbox_position=1 or exists (${
        scope.leaseSessionId
          ? sql`select from segment_previous_cut(target.tenant_id,target.session_id,target.mailbox_position)
              where native_seq between 0 and ${state.seq - 1}
              and not exists(select from messages m where m.tenant_id=target.tenant_id and m.pi_session_id=target.session_id
                and m.conversation_id=1 and m.entry_id>=${state.nextId} and m.commit_seq<=${state.seq})`
          : sql`select from runs prior where prior.tenant_id=target.tenant_id and prior.session_id=target.session_id
              and prior.mailbox_position=target.mailbox_position-1 and prior.state in ('completed','cancelled','failed')
              and (prior.history_head->>'seq')::bigint between 1 and ${state.seq - 1}
              and (prior.history_head->>'nextId')::bigint between 2 and ${state.nextId}`
      }))
      and (${
        scope.leaseSessionId
          ? sql`${firstSourceOffset === undefined ? null : String(firstSourceOffset)}::bigint between 0 and ${String(position.offset)}::bigint-1`
          : sql`(output_first_topic=${position.topic} and output_first_partition=${position.partition} and output_first_offset<=${String(position.offset)}::bigint)`
      }
        or (${scope.leaseSessionId ? sql`target.projection_first is null` : sql`output_first_offset is null and output_first_topic is null and output_first_partition is null`}
          and exists (select 1 ${predecessor(scope)}
            and r.native_work_handoff->>'topic'=${position.topic}
            and (r.native_work_handoff->>'partition')::int=${position.partition}
            and old.writer_seal_offset<${String(position.offset)}::bigint
            and r.native_work_handoff->>'nativeText'=durable.handoff->>'nativeText')))
      returning projection_tools as refs`.execute(tx);
  if (result.rows.length !== 1) throw Error("Native handoff does not match the requested Run seal");
  pendingReferences(state, result.rows[0]!.refs);
  if (bashIntentLog) await pendingBashAtSeal(tx, scope, state);
}

// Match Pi's nearest visible head at each native request cutoff, including an
// inherited prefix. Outstanding Tasks may also reference individual older Entries.
function sealedHistorySelection(
  state: SealedNativeState,
  delegatedRuns = false,
  previousNextId = 0,
) {
  const conversations = new Map<number, ConversationRecord>(),
    activeTasks = new Set<number>(),
    pendingBranches = new Set<number>(),
    points = new Map<number, Set<number>>(),
    pinned = new Set<number>();
  function goal(lane: number, through: number = state.nextId - 1) {
    const set = points.get(lane) ?? new Set<number>();
    set.add(through);
    points.set(lane, set);
  }
  goal(1);
  for (const { write } of state.records) {
    if (write.type === "conversation") conversations.set(write.value.id, write.value);
    if (write.type === "submission" && ["queued", "placed"].includes(write.value.status)) {
      goal(write.value.conversationId);
      if (write.value.entry !== undefined) pinned.add(write.value.entry);
    }
    if (write.type !== "task" || write.value.state.status === "terminal") continue;
    const t = write.value;
    goal(t.conversationId);
    activeTasks.add(t.id);
    const input = t.input as { assistant?: number } | null;
    if (t.kind === "pi.tool" && typeof input?.assistant === "number") pinned.add(input.assistant);
    const cp = ("checkpoint" in t.state ? t.state.checkpoint : undefined) as
      { cutoff?: number; tail?: number; assistant?: number } | undefined;
    if (
      delegatedRuns &&
      t.kind === "pi.tool" &&
      durableToolState(t)?.intent?.arguments.context === "branch" &&
      (cp as { replay?: string } | undefined)?.replay === "safe"
    )
      pendingBranches.add(t.conversationId);
    if (t.kind === "pi.generation") {
      if (typeof cp?.assistant === "number") pinned.add(cp.assistant);
      if (typeof cp?.cutoff === "number") goal(t.conversationId, cp.cutoff);
    }
    if (t.kind === "pi.compaction" && typeof cp?.tail === "number") goal(t.conversationId, cp.tail);
  }
  // A pending branch may still need to fork from the start of this Run,
  // even when a later compaction changed the parent's visible context.
  if (pendingBranches.size)
    for (const { write } of state.records) {
      if (
        write.type !== "document.create" ||
        write.record.kind !== "pi-cloud.run" ||
        write.record.scope.kind !== "conversation" ||
        !pendingBranches.has(write.record.scope.conversationId) ||
        write.content.kind !== "base"
      )
        continue;
      const anchor = write.content.value.baseEntry;
      if (typeof anchor === "number" && Number.isSafeInteger(anchor) && anchor > 0) {
        pinned.add(anchor);
        goal(write.record.scope.conversationId, anchor);
      }
    }
  // Several children can share one generation owner. Only a still-live
  // delegation Tool needs its child's original submission to return a result.
  const callers = new Map<number, { task: number; request: string }>();
  if (delegatedRuns)
    for (const { write } of state.records) {
      if (
        write.type !== "document.create" ||
        write.record.kind !== "pi-cloud.conversation-creation" ||
        write.content.kind !== "base"
      )
        continue;
      const v = write.content.value;
      if (
        typeof v.conversationId === "number" &&
        typeof v.ownerTaskId === "number" &&
        typeof write.record.key === "string"
      )
        callers.set(v.conversationId, { task: v.ownerTaskId, request: write.record.key });
    }
  for (const { write } of delegatedRuns ? state.records : []) {
    if (
      write.type !== "submission" ||
      write.value.type !== "input" ||
      write.value.status !== "done"
    )
      continue;
    const caller = callers.get(write.value.conversationId);
    if (caller && activeTasks.has(caller.task) && caller.request === write.value.requestId)
      pinned.add(write.value.answer);
  }
  const archives = new Map<number, { at: number; cuts: Set<number> }>();
  for (const c of conversations.values()) {
    const owner = callers.get(c.id)?.task ?? c.owner?.taskId;
    if (owner !== undefined && activeTasks.has(owner)) goal(c.id);
    if (!delegatedRuns && c.parent) pinned.add(c.parent.at);
  }
  const ranges: { lane: number; lo: number; hi: number }[] = [];
  for (const [lane, cutoffs] of points)
    for (const cutoff of cutoffs) {
      const path: { lane: number; hi: number }[] = [],
        seen = new Set<number>();
      let id = lane,
        hi = cutoff,
        head: SealedNativeState["heads"][number] | undefined;
      for (;;) {
        const c = conversations.get(id);
        if (
          !c &&
          delegatedRuns &&
          path.length &&
          id > 1 &&
          id < previousNextId &&
          hi < previousNextId
        ) {
          // The direct child fixes the fork point. A live task may also need
          // an older cutoff on that path, e.g. while compacting the child.
          const at = conversations.get(path[path.length - 1]!.lane)!.parent!.at;
          if (at >= previousNextId) throw Error("Invalid archived fork position");
          const source = archives.get(id) ?? { at, cuts: new Set<number>() };
          if (source.at !== at) throw Error("Inconsistent delegated continuation anchor");
          source.cuts.add(hi);
          archives.set(id, source);
          break;
        }
        if (!c || seen.has(id)) throw Error("Incomplete sealed Conversation ancestry");
        seen.add(id);
        path.push({ lane: id, hi });
        if (!head)
          for (const m of state.heads)
            if (m.conversationId === id && m.id <= hi && (!head || m.id > head.id)) head = m;
        if (!c.parent) break;
        if (delegatedRuns && conversations.has(c.parent.conversationId)) pinned.add(c.parent.at);
        id = c.parent.conversationId;
        hi = Math.min(hi, c.parent.at);
      }
      if (head) pinned.add(head.id);
      for (const r of path)
        if (r.hi >= (head?.floor ?? 1)) ranges.push({ ...r, lo: head?.floor ?? 1 });
    }
  return {
    ranges,
    pinned: [...pinned],
    archives: [...archives].map(([lane, { at, cuts }]) => ({ lane, at, cuts: [...cuts] })),
    deferred: [...conversations.keys()].filter((lane) => !points.has(lane)),
    lanes: [...conversations.keys()],
  };
}

export async function readSealedFamily(
  db: Kysely<Database>,
  scope: FamilyScope,
  topic: string,
  { delegatedRuns = false, bashIntentLog = false } = {},
) {
  return db
    .transaction()
    .setIsolationLevel("repeatable read")
    .setAccessMode("read only")
    .execute(async (tx) => {
      const {
        rows: [row],
      } = await sql<{
        handoff: StoredHandoff;
        refs: Record<string, PendingNativeTool>;
        slot: string;
        cut: { seq: number; floor: number } | null;
        prior: { seq: number; nextId: number; floor: number; count: number; bytes: number } | null;
      }>`select r.native_work_handoff as handoff,r.projection_tools as refs,r.mailbox_position as slot,
       ${
         scope.leaseSessionId
           ? sql`(select jsonb_build_object('seq',native_seq,'floor',entry_floor)
             from segment_previous_cut(r.tenant_id,r.session_id,r.mailbox_position)) as cut,null as prior`
           : sql`null as cut,(select p.history_head from runs p where p.tenant_id=r.tenant_id and p.session_id=r.session_id and
             r.mailbox_position>1 and p.mailbox_position=r.mailbox_position-1 and p.state in ('completed','cancelled','failed')) as prior`
       }
      ${predecessor(scope)} and r.state in ('running','cancel_requested') and active.released_at is null
        and active.writer_failed_at is null and active.writer_sealed_at is null`.execute(tx);
      if (!row) throw Error("No matching sealed native handoff for the claimed Run");
      const h = decodePredecessor(row.handoff, scope, topic);
      h.state = await hostAdmissionPhases(
        tx,
        h.scope,
        h.topic,
        h.partition,
        h.offset,
        h.state,
        true,
      );
      await restoreCompactSources(tx, h);
      await restoreModelRetries(tx, h);
      const { ranges, pinned, archives, deferred, lanes } = sealedHistorySelection(
        h.state,
        delegatedRuns,
        row.prior?.nextId,
      );
      const prior = scope.leaseSessionId ? row.cut : row.prior;
      if (
        Number(row.slot) > 1 &&
        (!prior ||
          !Number.isSafeInteger(prior.seq) ||
          prior.seq < 0 ||
          prior.seq >= h.state.seq ||
          !Number.isSafeInteger(prior.floor) ||
          prior.floor < 1 ||
          prior.floor >= h.state.nextId)
      )
        throw Error("Missing matched settled root before family handoff");
      const legacy = row.prior;
      if (
        legacy &&
        (legacy.seq < 1 ||
          !Number.isSafeInteger(legacy.nextId) ||
          legacy.nextId <= legacy.floor ||
          legacy.nextId > h.state.nextId ||
          !Number.isSafeInteger(legacy.count) ||
          legacy.count < 0 ||
          (legacy.count === 0 && legacy.bytes !== 0) ||
          !Number.isSafeInteger(legacy.bytes) ||
          legacy.bytes < 0)
      )
        throw Error("Missing matched settled root before family handoff");
      const selected = sql`(entry_id=any(${pinned}::bigint[]) or exists(select 1 from
        unnest(${ranges.map((r) => r.lane)}::bigint[],${ranges.map((r) => r.lo)}::bigint[],${ranges.map((r) => r.hi)}::bigint[])
        as v(lane,lo,hi) where v.lane=messages.conversation_id and messages.entry_id between v.lo and v.hi))`;
      const bodies = sql`select entry_id,conversation_id,commit_seq,ordinal,content from messages
        where tenant_id=${scope.tenantId}::uuid and pi_session_id=${scope.piSessionId}`;
      // Each arm can use its own index: this Run's ID, or the inherited root Entry range.
      // Their native sequence intervals are disjoint.
      const inheritedRoot = delegatedRuns
        ? sql`true`
        : sql`conversation_id=1 and entry_id>=${prior?.floor ?? 1}`;
      const inherited = prior
        ? sql`union all ${bodies} and ${inheritedRoot}
        and ${legacy ? sql`entry_id<${legacy.nextId} and` : sql``} commit_seq<=${prior.seq} and ${selected}`
        : sql``;
      const { rows: entries } = await sql<{
        entry_id: string;
        conversation_id: string;
        commit_seq: string;
        ordinal: number;
        content: string;
      }>`${bodies} and run_id=${scope.runId}::uuid and commit_seq>${prior?.seq ?? 0}
        and commit_seq<=${h.state.seq} and ${selected}
        ${inherited} order by commit_seq,ordinal`.execute(tx);
      if (
        legacy &&
        ranges.some((r) => r.lane === 1 && r.lo <= legacy.floor && r.hi >= legacy.nextId - 1)
      ) {
        const prefix = entries.filter(
          (e) =>
            Number(e.commit_seq) <= legacy.seq &&
            Number(e.conversation_id) === 1 &&
            Number(e.entry_id) >= legacy.floor,
        );
        if (
          prefix.length !== legacy.count ||
          prefix.reduce((n, e) => n + Buffer.byteLength(e.content), 0) !== legacy.bytes
        )
          throw Error("Incomplete inherited root at the sealed boundary");
      }
      const ids = new Set(entries.map((r) => Number(r.entry_id)));
      if (pinned.some((id) => !ids.has(id)))
        throw Error("Referenced native history is missing at the sealed boundary");
      const { rows: queues } = await sql<{
        doc_id: string;
        conversation_id: string;
        created_seq: string;
        commit_seq: string;
        items: unknown[];
      }>`select doc_id,conversation_id,created_seq,commit_seq,items
      from inboxes where tenant_id=${scope.tenantId}::uuid and pi_session_id=${scope.piSessionId}
        ${delegatedRuns ? sql`and conversation_id=any(${lanes}::bigint[])` : sql``}`.execute(tx);
      const intents = pendingReferences(h.state, row.refs);
      const bash = bashIntentLog ? await pendingBashAtSeal(tx, scope, h.state, entries) : undefined;
      return {
        handoff: h,
        entries,
        queues,
        intents,
        ...(bash ? { bash } : {}),
        ...(delegatedRuns ? { archives, deferred } : {}),
        settledThrough: prior?.seq ?? 0,
      };
    });
}

export type SealedFamilyRead = Awaited<ReturnType<typeof readSealedFamily>>;

// Feed a new Worker storage instance using native commit order, keeping Entry and
// Inbox bodies in their own tables. The adapter also restores Pi's allocation head.
function sealedFamilyWrites(family: SealedFamilyRead) {
  const { state } = family.handoff;
  if (
    !Number.isSafeInteger(state.seq) ||
    state.seq < 1 ||
    !Number.isSafeInteger(state.nextId) ||
    state.nextId < 2
  )
    throw Error("Invalid sealed native head");
  const batches = new Map<number, NativeWrite[]>();
  function add(seq: number, write: NativeWrite) {
    if (!Number.isSafeInteger(seq) || seq < 1 || seq > state.seq)
      throw Error("Write outside the sealed native prefix");
    const batch = batches.get(seq) ?? [];
    batch.push(write);
    batches.set(seq, batch);
  }
  for (const r of family.entries)
    add(Number(r.commit_seq), { type: "entry", value: JSON.parse(r.content) });
  for (const q of family.queues) {
    const id = Number(q.doc_id),
      conversationId = Number(q.conversation_id),
      created = Number(q.created_seq),
      updated = Number(q.commit_seq);
    if (updated < created) throw Error("Inbox update preceded creation");
    const content = { kind: "base", version: 1, value: { items: q.items } };
    add(created, {
      type: "document.create",
      record: {
        id,
        kind: "pi.inbox",
        scope: { kind: "conversation", conversationId },
        history: "latest",
        fork: "initial",
      },
      content: created === updated ? content : { ...content, value: { items: [] } },
    });
    if (created !== updated) add(updated, { type: "document.change", id, content });
  }
  for (const r of state.records) add(r.seq, r.write);
  return [...batches.entries()].sort(([a], [b]) => a - b);
}

// A fresh storage can rebuild this checkpoint without allocating a native Entry,
// publishing a commit, or assigning new identities to reserved-but-unwritten IDs.
export async function hydrateSealedFamily(
  family: SealedFamilyRead,
  store: Pick<MemoryStorage, "prepareCommit" | "mintId">,
) {
  const positions = new Map<number, number>(),
    state = family.handoff.state;
  let highestId = 1,
    lastSeq = 0;
  for (const [seq, raw] of sealedFamilyWrites(family)) {
    const writes = raw as unknown as readonly StorageWrite[];
    for (const w of writes) {
      const id = "value" in w ? w.value.id : "record" in w ? w.record.id : w.id;
      if (!Number.isSafeInteger(id) || id < 1 || id >= state.nextId)
        throw Error("Native ID outside sealed allocation");
      highestId = Math.max(highestId, id);
      positions.set(id, seq);
    }
    store.prepareCommit(writes, seq as Seq).apply();
    lastSeq = seq;
  }
  if (lastSeq < state.seq) store.prepareCommit([], state.seq as Seq).apply();
  for (let id = highestId + 1; id < state.nextId; id++)
    if (Number(await store.mintId()) !== id)
      throw Error("Native allocation changed during handoff");
  return positions;
}
