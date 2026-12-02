import { CLOUD_TOOL_NAMES } from "@pi-cloud/protocol";
// Reopen one independent root at its ordered predecessor seal. The repeatable
// read covers the native writes, visible entry ranges and original tool routes.
import assert from "node:assert/strict";
import { sql } from "kysely";
import { UsageDoc } from "@earendil-works/pi-durable";
import { pendingReferences } from "@pi-cloud/pi-session-postgres/durable";
import { agentBaseWrite } from "./agent-configuration.mjs";
import { foldLive } from "./moving-checkpoint.mjs";
import { foldWorld, worldKind, worldBaseWrite, worldToken } from "./conversation-world.mjs";

const active = (task) => !["terminal", "completing"].includes(task.state.status);

function interruptedMessage(blocks, model, when) {
  // Only public text survived. This is an interrupted context message, never a
  // provider usage receipt. Preserve block positions used by Web deduplication.
  const content = [];
  for (const block of blocks) {
    const index = Number(block.messageId.split(":")[4]);
    assert(Number.isSafeInteger(index) && index >= 0 && index < 4 * 1024 * 1024);
    while (content.length < index) content.push({ type: "text", text: "" });
    content[index] = {
      type: "text",
      text: block.text,
      ...(block.phase ? { textSignature: JSON.stringify({ v: 1, phase: block.phase }) } : {}),
    };
  }
  return {
    role: "assistant",
    ...(model.api ? { api: model.api } : {}),
    provider: model.provider,
    model: model.modelId,
    content,
    timestamp: Date.parse(when),
    stopReason: "aborted",
    usage: {
      input: 0,
      output: 0,
      cacheRead: 0,
      cacheWrite: 0,
      totalTokens: 0,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
    },
  };
}

function liveState(tasks, submissions, entries, frozen, model, when) {
  const live = {};
  const generations = tasks.filter((t) => t.kind === "pi.generation" && active(t));
  assert(generations.length <= 1, "Ambiguous foreground Pi generation");
  const generation = generations[0];
  const inputs = submissions
    .filter((s) => s.type === "input" && s.status === "placed")
    .map((s) => s.id);
  assert(!inputs.length || generation, "Placed Pi inputs lost their generation");
  if (generation) {
    live.run = { taskId: generation.id, inputs };
    const cp = generation.state.checkpoint;
    if (cp.phase === "tools") {
      const proposal = entries.find((e) => e.id === cp.assistant);
      assert(proposal?.model?.[0]?.role === "assistant", "Missing tool round proposal");
      const round = new Map(
        tasks
          .filter(
            (t) =>
              t.kind === "pi.tool" &&
              t.owner === generation.id &&
              t.input.assistant === proposal.id,
          )
          .map((t) => [t.input.callId, t]),
      );
      const results = new Map(
        entries.flatMap((e) =>
          e.kind === "pi.tool-result" && e.id > proposal.id ? [[e.model[0].toolCallId, e.id]] : [],
        ),
      );
      live.tools = proposal.model[0].content
        .filter((b) => b.type === "toolCall")
        .map((b) => {
          const task = round.get(b.id);
          if (task) {
            const done = ["terminal", "completing"].includes(task.state.status);
            const entry = task.state.outcome?.result?.entryId;
            return {
              callId: b.id,
              name: b.name,
              taskId: task.id,
              status: done
                ? "done"
                : task.state.checkpoint?.phase === "execute"
                  ? "running"
                  : "pending",
              ...(entry !== undefined ? { entry } : {}),
            };
          }
          if (cp.pending.includes(b.id)) return { callId: b.id, name: b.name, status: "pending" };
          assert(results.has(b.id), "Missing result for unavailable native tool");
          return { callId: b.id, name: b.name, status: "done", entry: results.get(b.id) };
        });
    } else if (["request", "poll", "retry"].includes(cp.phase)) {
      const attempt = cp.attempt;
      const blocks = frozen.filter((b) =>
        b.messageId.startsWith("live:1:" + generation.id + ":" + attempt + ":"),
      );
      live.generation = {
        attempt,
        ...(cp.phase === "retry" ? { retry: { at: cp.until, error: "" } } : {}),
        ...(cp.phase === "poll" ? { deferred: { pollAt: cp.pollAt } } : {}),
        ...(blocks.length ? { message: interruptedMessage(blocks, model, when) } : {}),
      };
    }
  }
  const compactions = tasks
    .filter((t) => t.kind === "pi.compaction" && active(t))
    .sort((a, b) => a.id - b.id);
  if (compactions.length)
    live.compactions = compactions.map((t) => ({
      taskId: t.id,
      reason: t.input.reason,
      blocking: t.owner !== undefined,
      attempt: t.state.checkpoint.attempt ?? 1,
      ...(t.state.checkpoint.phase === "retry"
        ? { retry: { at: t.state.checkpoint.until, error: "" } }
        : {}),
    }));
  return live;
}

async function readRecoveryCut(tx, scope, topic, projection) {
  const {
    rows: [cut],
  } =
    await sql`select b.content::jsonb as seal,b.source_offset,b.source_partition,b.sealed_writer_id,
      t.projection_tools,t.model_snapshot,prev.native_seq as prior_seq,world.native_world_change as world_id,world.commit_seq as world_seq,w.state as world_state,
      (select m.content::jsonb from messages m where m.tenant_id=b.tenant_id and m.pi_session_id=b.pi_session_id and m.run_id=b.run_id and m.role='pma.tool-catalog'
        and m.source_topic=b.source_topic and m.source_partition=b.source_partition and m.source_offset<b.source_offset order by m.source_offset desc limit 1) as selection,
      segment_next_native_id(t.tenant_id,t.session_id,(b.content::jsonb->>'nativeSequence')::bigint) as next_id
      from turns t join messages b on b.tenant_id=t.tenant_id and b.pi_session_id=t.session_id and b.run_id=t.id and b.sealed_writer_id is not null
      ${
        projection
          ? sql``
          : sql`      join session_leases old on old.tenant_id=t.tenant_id and old.pi_session_id=${scope.leaseSessionId} and old.lease_id=b.sealed_writer_id
        and old.fencing_token=${scope.fencingToken - 1} and old.writer_seal_offset=b.source_offset and old.released_at is not null
      join session_leases owner on owner.tenant_id=t.tenant_id and owner.pi_session_id=old.pi_session_id and owner.lease_id=t.lease_id and owner.fencing_token=t.fencing_token`
      }
      left join lateral segment_previous_cut(t.tenant_id,t.session_id,t.mailbox_position) prev on true
      left join lateral (select m.native_world_change,m.commit_seq from messages m where m.tenant_id=t.tenant_id and m.pi_session_id=t.session_id
        and m.native_world_change is not null and m.commit_seq<=(b.content::jsonb->>'nativeSequence')::bigint order by m.commit_seq desc limit 1) world on true
      left join conversation_worlds w on world.native_world_change>0 and w.tenant_id=t.tenant_id and w.pi_session_id=t.session_id and w.conversation_id=1
        and (w.seen_offset is null or w.seen_offset<b.source_offset)
      where t.tenant_id=${scope.tenantId}::uuid and t.session_id=${scope.piSessionId}::uuid and t.id=${scope.runId}::uuid and t.turn_id=${scope.turnId}::uuid
        and b.source_topic=${topic} and b.content::jsonb->>'fencingToken'=${String(scope.fencingToken - 1)}
        and b.content::jsonb->>'sessionId'=${scope.leaseSessionId} and b.content::jsonb->>'outcome'='worker_lost'
        ${projection ? sql`` : sql`and t.lease_id=${scope.writerId}::uuid and t.fencing_token=${scope.fencingToken} and t.state in ('running','cancel_requested') and owner.released_at is null and owner.writer_failed_at is null and owner.writer_sealed_at is null`}`.execute(
      tx,
    );
  assert(
    cut && Number(cut.seal.fencingToken) === scope.fencingToken - 1,
    "Missing effective predecessor seal",
  );
  return cut;
}

async function readNativeObjects(tx, turn, seq, sealOffset) {
  const { rows: native } =
    await sql`select distinct on (id) id,commit_seq,write::text as content from (
      select coalesce(o.write#>>'{value,id}',o.write#>>'{record,id}',o.write->>'id')::bigint id, m.commit_seq,o.ordinal,o.write
      from messages m cross join lateral json_to_recordset(m.content::json->'writes') o(ordinal int,write json)
      where ${turn} and role='pi.native' and commit_seq<=${seq} and source_offset<${sealOffset}::bigint
      ) n order by id,commit_seq desc,ordinal desc`.execute(tx);
  const records = [],
    documents = [],
    tasks = [],
    submissions = [];
  for (const row of native) {
    const write = JSON.parse(row.content);
    if (write.type === "document.create")
      documents.push({ seq: Number(row.commit_seq), record: write.record });
    else if (write.type !== "document.retire") {
      records.push({ seq: Number(row.commit_seq), write });
      if (write.type === "task") tasks.push(write.value);
      if (write.type === "submission") submissions.push(write.value);
    }
  }
  if (!records.some((r) => r.write.type === "conversation"))
    records.push({ seq: 1, write: { type: "conversation", value: { id: 1 } } });
  return { records, documents, tasks, submissions };
}

function restoreDocuments(records, documents, live, receipts, agent, admitted, cut) {
  const doc = (at, record, value) =>
    records.push({
      seq: at,
      write: { type: "document.create", record, content: { kind: "base", version: 1, value } },
    });
  for (const { record, seq: at } of documents) {
    switch (record.kind) {
      case "pi.live":
        doc(at, record, live);
        break;
      case "pi.usage":
        doc(at, record, UsageDoc.definition.initial());
        break;
      case "pi.inbox":
      case "pi.agent":
        break;
      case "pi-cloud.compact-head": {
        const last = receipts.at(-1);
        doc(at, record, last ? { taskId: last.taskId, requestId: last.requestId } : {});
        break;
      }
      case "pi-cloud.compact-request": {
        const original = receipts.find((r) => r.requestId === record.key);
        assert(original, "Missing original compact command");
        doc(at, record, original);
        break;
      }
      case "pi-cloud.tool-recovery": {
        const op = admitted.get(record.scope.taskId);
        assert(op, "Missing admitted control tool");
        doc(at, record, { sequence: op.sequence, operationId: op.operationId });
        break;
      }
      case worldKind:
        break;
      default:
        throw Error("Unsupported document on independent takeover: " + record.kind);
    }
  }
  if (agent && agent.content !== "null")
    records.push({
      seq: Number(agent.commit_seq),
      write: agentBaseWrite(Number(agent.document_id), JSON.parse(agent.content)),
    });
  if (Number(cut.world_id) > 0) {
    const world = cut.world_state;
    const state =
      world?.schemaVersion === 3 && world.sandbox?.continuityId
        ? {
            ...world,
            sandbox: { ...world.sandbox, continuityId: worldToken(world.sandbox.continuityId) },
          }
        : null;
    records.push({
      seq: Number(cut.world_seq),
      write: worldBaseWrite(Number(cut.world_id), state),
    });
  }
}

export async function readIndependentRecovery(
  db,
  scope,
  topic,
  { projection = false, readInherited, modelApi } = {},
) {
  assert(scope.leaseSessionId && scope.fencingToken > 1);
  return db
    .transaction()
    .setIsolationLevel("repeatable read")
    .setAccessMode("read only")
    .execute(async (tx) => {
      const cut = await readRecoveryCut(tx, scope, topic, projection);
      const seq = Number(cut.seal.nativeSequence),
        nextId = Number(cut.next_id),
        prior = Number(cut.prior_seq ?? 0);
      assert(Number.isSafeInteger(seq) && seq > 0 && Number.isSafeInteger(nextId) && nextId >= 2);
      const source = sql`tenant_id=${scope.tenantId}::uuid and pi_session_id=${scope.piSessionId}::uuid`;
      const turn = sql`${source} and run_id=${scope.runId}::uuid and source_topic=${topic} and source_partition=${cut.source_partition}`;
      const { records, documents, tasks, submissions } = await readNativeObjects(
        tx,
        turn,
        seq,
        cut.source_offset,
      );
      const proposals = new Set(),
        bounds = [nextId - 1];
      for (const t of tasks.filter(active)) {
        const cp = t.state.checkpoint;
        if (t.kind === "pi.tool" && t.input.assistant) proposals.add(t.input.assistant);
        if (t.kind === "pi.generation" && cp.assistant) proposals.add(cp.assistant);
        if (cp.cutoff) bounds.push(cp.cutoff);
        if (cp.tail) bounds.push(cp.tail);
      }
      const pins = new Set(proposals);
      if (!projection)
        for (const input of submissions)
          if (["placed", "queued"].includes(input.status) && input.entry !== undefined)
            pins.add(input.entry);
      const {
        rows: [marker],
      } =
        await sql`select min(coalesce((select context_head from messages where ${source} and conversation_id=1
       and context_head is not null and entry_id<=goal and commit_seq<=${seq} order by entry_id desc limit 1),1)) as floor
       from unnest(${bounds}::bigint[]) goal`.execute(tx);
      const floor = Number(marker.floor);
      assert(
        Number.isSafeInteger(floor) && floor > 0 && floor < nextId && prior <= seq,
        "Invalid sealed history bounds",
      );
      const firstProposal = [...proposals].reduce((first, id) => Math.min(first, id), nextId);
      const { rows: entries } =
        await sql`select entry_id,conversation_id,commit_seq,ordinal,content,role from messages
      where ${source} and conversation_id=1 and commit_seq<=${seq} and entry_id is not null and
        (entry_id=any(${[...pins]}::bigint[]) or ${projection ? sql`(role='toolResult' and entry_id>=${firstProposal})` : sql`entry_id>=${floor}`})
      order by commit_seq,ordinal`.execute(tx);
      // Loading a large context must not decode every image-bearing entry twice.
      const values = entries
        .filter(
          (r) =>
            proposals.has(Number(r.entry_id)) ||
            (r.role === "toolResult" && Number(r.entry_id) > firstProposal),
        )
        .map((r) => JSON.parse(r.content));
      const { rows: queues } =
        await sql`select doc_id,conversation_id,created_seq,case when commit_seq<=${seq} then commit_seq else created_seq end as commit_seq,items from inboxes
      where tenant_id=${scope.tenantId}::uuid and pi_session_id=${scope.piSessionId}::uuid and created_seq<=${seq}`.execute(
          tx,
        );
      const {
        rows: [agent],
      } =
        await sql`select document_id,commit_seq,content from agent_config_at(${scope.tenantId}::uuid,${scope.piSessionId}::uuid,1,${seq})`.execute(
          tx,
        );
      const hasCompact = documents.some(
        (d) =>
          d.record.kind === "pi-cloud.compact-request" || d.record.kind === "pi-cloud.compact-head",
      );
      const compact = hasCompact
        ? (
            await sql`select content from messages where ${turn} and compact_request_id is not null and commit_seq<=${seq}
        order by commit_seq,ordinal`.execute(tx)
          ).rows
        : [];
      const receipts = compact.map((row) => {
        const { instructions, ...receipt } = JSON.parse(row.content);
        return receipt;
      });
      const awaiting = tasks.filter(
        (t) => active(t) && t.kind === "pi.tool" && t.state.checkpoint.phase === "execute",
      );
      const addressed = documents
        .filter((d) => d.record.kind === "pi-cloud.tool-recovery")
        .map((d) => d.record.scope.taskId);
      const ids = [...new Set([...awaiting.map((t) => t.id), ...addressed])];
      const originals = ids.length
        ? (
            await sql`select tool_task_id,content from messages where ${turn} and tool_task_id=any(${ids}::bigint[])
        and role in ('pma.delegation','pma.tool-intent') and commit_seq<=${seq} and source_offset<${cut.source_offset}::bigint`.execute(
              tx,
            )
          ).rows
        : [];
      const admitted = new Map(
        originals.map((row) => [Number(row.tool_task_id), JSON.parse(row.content)]),
      );
      for (const task of awaiting) {
        const intent = admitted.get(task.id);
        const ref = cut.projection_tools[task.id];
        assert(intent || ref, "Missing original tool admission before writer seal");
        if (intent)
          assert(
            intent.nativeCallId === task.input.callId &&
              intent.assistantEntry === task.input.assistant,
            "Conflicting original tool admission",
          );
        if (ref)
          assert(ref.reply.toolCallId === task.input.callId, "Conflicting original tool reply");
      }
      for (const receipt of receipts) {
        const task = tasks.find((t) => t.id === receipt.taskId && t.kind === "pi.compaction");
        assert(task, "Missing manual compaction transition before writer seal");
        const cp = task.state.checkpoint;
        if (cp && ["summarize", "retry"].includes(cp.phase))
          assert(
            Number.isSafeInteger(cp.firstKept) &&
              cp.firstKept > 0 &&
              Number.isSafeInteger(cp.tail) &&
              cp.tail >= cp.firstKept &&
              cp.tail < nextId,
            "Missing selected manual compaction range",
          );
      }
      const generation = tasks.find((t) => active(t) && t.kind === "pi.generation");
      let text;
      if (generation && ["request", "poll"].includes(generation.state.checkpoint.phase)) {
        const result =
          await sql`select i.content,b.content::jsonb->>'occurredAt' as at from messages i join messages b
        on b.tenant_id=i.tenant_id and b.run_id=i.run_id and b.source_topic=i.source_topic and b.source_partition=i.source_partition
        and b.source_offset=i.source_offset and b.sealed_writer_id is not null
        where i.tenant_id=${scope.tenantId}::uuid and i.pi_session_id=${scope.piSessionId}::uuid and i.run_id=${scope.runId}::uuid
        and i.source_topic=${topic} and i.source_partition=${cut.source_partition} and i.role='pma.interrupted-text' and i.source_offset<=${cut.source_offset}::bigint
        and not exists(select from messages e where e.tenant_id=i.tenant_id and e.run_id=i.run_id and e.role='assistant'
          and e.source_offset>i.source_offset and e.source_offset<${cut.source_offset}::bigint and e.content::json->>'byTaskId'=${String(generation.id)})
        order by i.source_offset desc limit 1`.execute(tx);
        text = result.rows[0];
      }
      // A configured Turn freezes its API. Deterministic registrations can
      // supply the matching registry API on the Worker. Projector only folds
      // text and never sends a model request.
      const model = { ...cut.model_snapshot, api: cut.model_snapshot.runtime?.api ?? modelApi };
      if (text && !projection) assert(model.api, "Missing API for the interrupted model");
      const live = liveState(
        tasks,
        submissions,
        values,
        text ? JSON.parse(text.content).blocks : [],
        model,
        text?.at,
      );
      restoreDocuments(records, documents, live, receipts, agent, admitted, cut);
      const activeIds = new Set(awaiting.map((t) => t.id));
      const refs = projection
        ? Object.fromEntries(
            Object.entries(cut.projection_tools).filter(
              ([, op]) => activeIds.has(op.taskId) && op.seq <= seq,
            ),
          )
        : cut.projection_tools;
      const intents = projection ? [] : pendingReferences({ records }, refs);
      const interruptedTools = [];
      for (const t of tasks) {
        if (!active(t) || t.kind !== "pi.tool" || t.state.checkpoint?.phase !== "execute") continue;
        const call = values
          .find((e) => e.id === t.input.assistant)
          ?.model?.[0]?.content?.find((b) => b.type === "toolCall" && b.id === t.input.callId);
        if (call && CLOUD_TOOL_NAMES.includes(call.name))
          interruptedTools.push({
            taskId: t.id,
            conversationId: t.conversationId,
            callId: t.input.callId,
            name: call.name,
          });
      }
      return {
        seq,
        nextId,
        records,
        flowId: scope.piSessionId,
        partition: cut.source_partition,
        offset: cut.source_offset,
        entries,
        inherited: readInherited ? await readInherited(tx, floor) : [],
        queues,
        intents,
        interruptedTools,
        settledThrough: prior,
        floor,
        refs,
        catalogSelection: cut.selection,
      };
    });
}

export async function reopenIndependentProjection(db, scope, position, sequence) {
  const family = await readIndependentRecovery(db, scope, position.topic, { projection: true });

  assert(
    family.seq === sequence &&
      position.partition === family.partition &&
      BigInt(family.offset) < position.offset,
  );
  const writes = family.records.map((r) => r.write),
    worlds = {};
  foldWorld(worlds, writes);
  const liveDocs = foldLive({}, writes);
  const id = Object.keys(liveDocs)[0];
  return {
    ...worlds,
    agentRoutes: Object.fromEntries(
      writes.filter((w) => w.record?.kind === "pi.agent").map((w) => [w.record.id, 1]),
    ),
    writer: scope.writerId,
    settledAnswers: writes
      .filter((w) => w.type === "submission" && w.value.status === "done" && w.value.answer)
      .map((w) => w.value.answer),
    seq: family.seq,
    nextId: family.nextId,
    baseSeq: family.settledThrough,
    floor: family.floor,
    liveDocs,
    ...(id === undefined ? {} : { liveId: Number(id) }),
    inboxes: Object.fromEntries(
      family.queues.map((q) => [q.doc_id, { conversation: 1, value: { items: [] } }]),
    ),
    pendingTools: family.refs,
  };
}
