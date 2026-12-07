import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { MemoryStorage } from "@earendil-works/pi-durable";
import { CompiledQuery } from "kysely";
import { hydrateNativeHistory } from "@pi-cloud/pi-session-postgres/durable";
import { readIndependentRecovery } from "./native-recovery.mjs";
import { record } from "./session-prefix.mjs";
import { containsImage } from "@pi-cloud/session-attachments";
import { loadPriorRoot } from "./retained-family-read.mjs";
export const historyScope = (s, flow) => ({
  ...s,
  piSessionId: flow,
  sessionId: flow,
  leaseSessionId: s.sessionId,
});
export function readDelegationIntent(pool, s, topic, lane, task) {
  return readSealedDelegation((text, values) => pool.query(text, values), s, topic, lane, task);
}
export function readDelegationIntentIn(tx, s, topic, lane, task) {
  return readSealedDelegation(
    (text, values) => tx.executeQuery(CompiledQuery.raw(text, values)),
    s,
    topic,
    lane,
    task,
  );
}
async function readSealedDelegation(query, s, topic, lane, task) {
  const {
    rows: [r],
  } = await query(
    `select i.content from messages i
    join messages b on b.tenant_id=i.tenant_id and b.flow_id=i.flow_id and b.source_topic=i.source_topic
      and b.source_partition=i.source_partition and b.sealed_writer_id is not null and b.source_offset>i.source_offset
    where i.tenant_id=$1 and i.flow_id=$2 and i.role='pma.delegation' and i.tool_task_id=$3
      and i.conversation_id=$4 and i.source_topic=$5 and b.content::jsonb->>'sessionId'=$6
      and b.content::jsonb->>'fencingToken'=$7 and b.content::jsonb->>'outcome'='worker_lost'
      and not exists(select from messages stop where stop.tenant_id=i.tenant_id and stop.flow_id=i.flow_id
        and stop.sealed_writer_id is not null and stop.source_topic=i.source_topic and stop.source_partition=i.source_partition
        and stop.source_offset between i.source_offset and b.source_offset and stop.content::jsonb->>'outcome'<>'worker_lost')`,
    [
      s.tenantId,
      s.piSessionId,
      task,
      lane,
      topic,
      s.leaseSessionId ?? s.sessionId,
      String(s.fencingToken - 1),
    ],
  );
  if (!r) throw Error("Missing sealed delegation intent");
  return JSON.parse(r.content);
}
// Imported messages remain physically in their ancestor. Only the destination's
// native roots/documents and its subsequent writes enter its own Kafka stream.
export async function openSegmentNative(
  store,
  job,
  topic,
  publish,
  { onRestoreCommit, modelApi, decodeImages } = {},
) {
  const s = historyScope(job.scope, job.flow_id);
  const capture =
    job.recovering || job.started_at != null ? undefined : job.warmHistory?.capture(job);
  const load = {
    path: job.recovering ? "recovery" : "cold",
    diskEntryBytes: 0,
    pgEntryBytes: job.recovering ? null : 0,
  };
  class Published extends MemoryStorage {
    lastWorkspaceInstance;
    #previousWorkspace;
    async previousWorkspaceInstance() {
      if (this.lastWorkspaceInstance) return this.lastWorkspaceInstance;
      // Compaction can omit the last tool receipt from the model context.
      // Resolve only on the first workspace call, across the same visible Fork ranges.
      this.#previousWorkspace ??= store.pool
        .query(
          `select receipt.instance from chat_history_ranges($1,$2) f cross join lateral (
          select m.content::jsonb#>>'{model,0,details,pmaWorkspaceInstance}' as instance from messages m
          where m.tenant_id=$1 and m.flow_id=f.physical and m.conversation_id=f.source_lane
            and m.entry_id between f.entry_lo and f.entry_hi and m.commit_seq<=f.cut_seq and m.role='toolResult'
            and m.content::jsonb#>>'{model,0,toolName}' in ('read','write','edit','bash')
            and m.content::jsonb#>>'{model,0,details,pmaWorkspaceInstance}' ~ '^[0-9a-f]{64}$'
          order by m.entry_id desc limit 1) receipt order by f.segment_no desc limit 1`,
          [job.scope.tenantId, job.scope.sessionId],
        )
        .then(({ rows }) => rows[0]?.instance)
        .catch((error) => {
          this.#previousWorkspace = undefined;
          throw error;
        });
      const prior = await this.#previousWorkspace;
      return this.lastWorkspaceInstance ?? prior;
    }
    prepareCommit(writes, seq) {
      const batch = super.prepareCommit(writes, seq);
      let instance;
      for (const w of writes) {
        if (w.type !== "entry") continue;
        for (const m of w.value.model ?? []) {
          if (
            m.role === "toolResult" &&
            ["bash", "read", "write", "edit"].includes(m.toolName) &&
            typeof m.details?.pmaWorkspaceInstance === "string" &&
            /^[0-9a-f]{64}$/.test(m.details.pmaWorkspaceInstance)
          )
            instance = m.details.pmaWorkspaceInstance;
        }
      }
      if (!instance) return batch;
      return {
        ...batch,
        apply: () => {
          const applied = batch.apply();
          this.lastWorkspaceInstance = instance;
          return applied;
        },
      };
    }
    async commit(writes) {
      job.authority.assertActive();
      const batch = this.prepareCommit(writes);
      await publish({ seq: batch.seq, nextId: this.nextId, writes: batch.writes });
      const applied = batch.apply();
      capture?.append(batch);
      return applied;
    }
  }
  const mem = new Published();
  // The hot cache keeps model-ready entries, including their full byte cost.
  // Imported references are resolved after the history read transaction ends.
  async function openRecords(records) {
    if (!decodeImages || !records.some((r) => containsImage(r.entry, true))) return records;
    const opened = [];
    for (const r of records) {
      const value = await decodeImages(r.entry);
      opened.push(value === r.entry ? r : { ...r, ...record(value, r.seq) });
    }
    return opened;
  }
  if (job.recovering || job.previous_turn_id) {
    let entries = [];
    const importEntries = (rows) => {
      entries = rows.map((r) => ({ type: "entry", value: r.entry }));
    };
    const restored = {
      prepareCommit(writes, seq) {
        const first = entries.length ? [...entries.splice(0), ...writes] : writes;
        const batch = mem.prepareCommit(first, seq);
        if (!job.recovering || !onRestoreCommit) return batch;
        return {
          ...batch,
          apply() {
            const applied = batch.apply();
            onRestoreCommit(batch);
            return applied;
          },
        };
      },
      mintId: () => mem.mintId(),
      get nextId() {
        return mem.nextId;
      },
      set nextId(value) {
        mem.nextId = value;
      },
    };
    if (job.recovering) {
      const family = await readIndependentRecovery(store.db, s, topic, {
        modelApi,
        modelSnapshot: job.model_snapshot,
        readInherited: (tx, floor) =>
          store.coldRecords(tx, s.tenantId, { flow_id: job.flow_id }, true, undefined, floor),
      });
      importEntries(await openRecords(family.inherited));
      await hydrateNativeHistory(family, restored, decodeImages);
      const interrupted = new Map(family.interruptedTools.map((t) => [t.taskId, t]));
      return {
        storage: mem,
        resumed: true,
        catalogSelection: family.catalogSelection,
        sealedSequence: family.seq,
        isInterruptedWorkspaceTool: (id, lane, call, name) => {
          const original = interrupted.get(id);
          return (
            original?.conversationId === lane && original.callId === call && original.name === name
          );
        },
        interruptedMcpNames: family.interruptedTools
          .filter((t) => t.name.startsWith("mcp_"))
          .map((t) => t.name),
        load,
        // Pi serializes mailbox adoption and manual compaction at tool/answer boundaries.
        // A pending tool task names its own assistant proposal, even for sequential
        // siblings whose tasks were minted later. Never use the current chat tail.
        async pendingProposalPoint(lane, taskId, callId, toolName) {
          const task = await mem.task(taskId, BACKGROUND_CONTEXT);
          const assistant = task?.input?.assistant;
          if (
            task?.kind !== "pi.tool" ||
            task.conversationId !== lane ||
            task.input.callId !== callId ||
            !Number.isSafeInteger(assistant)
          )
            throw Error("Missing original tool proposal");
          const proposal = await mem.entry(lane, assistant, BACKGROUND_CONTEXT);
          const entry = proposal?.entry;
          if (
            entry?.byTaskId !== task.owner ||
            !entry?.model?.[0]?.content?.some(
              (b) => b.type === "toolCall" && b.name === toolName && b.id === callId,
            )
          )
            throw Error("Tool proposal does not match its generation");
          // Pi fixed this cutoff when preparing the request, before a deferred
          // response or a later retry. Only read the generation for this proposal.
          const {
            rows: [point],
          } = await store.pool.query(
            `select (o.write#>>'{value,state,checkpoint,cutoff}')::bigint as entry_id,m.commit_seq as through
               from messages m cross join lateral json_to_recordset(m.content::json->'writes') o(ordinal int,write json)
              where m.tenant_id=$1 and m.flow_id=$2 and m.role='pi.native'
                and m.commit_seq<$3 and o.write->>'type'='task' and o.write#>>'{value,kind}'='pi.generation'
                and o.write#>>'{value,id}'=$4 and o.write#>>'{value,conversationId}'=$5
                and o.write#>>'{value,state,checkpoint,phase}'='request'
              order by m.commit_seq desc,o.ordinal desc limit 1`,
            [s.tenantId, s.piSessionId, proposal.commitSeq, String(task.owner), String(lane)],
          );
          if (!point) throw Error("Original tool request history is missing");
          return { requestEntry: Number(point.entry_id), through: Number(point.through) };
        },
        originalControlIntent(lane, task) {
          const original = family.admitted.get(task);
          assert(original?.conversationId === lane, "Missing sealed control tool admission");
          return original;
        },
      };
    }
    await loadPriorRoot(store.pool, s, restored, {
      cache: capture,
      beforeRestore: async (prefix, head) => {
        let received = 0;
        const inherited =
          prefix.hit?.inherited ??
          (await store.contextPrefix(
            s.tenantId,
            job.logical_id,
            true,
            (bytes) => {
              received = bytes;
            },
            head.floor,
          ));
        const ancestors = await openRecords(inherited);
        prefix.records = await openRecords(prefix.records);
        importEntries(ancestors);
        capture?.seed(ancestors, prefix.records, head.floor, prefix.hit ? head.version : null);
        load.diskEntryBytes = prefix.hit?.diskReadBytes ?? 0;
        load.path =
          prefix.hit?.diskReadBytes !== undefined
            ? "disk"
            : prefix.status === "hit"
              ? "warm"
              : "cold";
        load.pgEntryBytes = prefix.readBytes + received;
      },
    });
  } else {
    const imported = [];
    let forkRecords;
    await store.hydrate(
      s.tenantId,
      job.logical_id,
      {
        prepareCommit(writes) {
          return { apply: () => imported.push(...writes) };
        },
      },
      (records, received, hit) => {
        if (hit) {
          load.path = hit.diskBytes ? "fork-disk" : "fork-warm";
          load.diskEntryBytes = hit.diskBytes;
        }
        forkRecords = records;
        load.pgEntryBytes = received;
      },
      job.warmHistory,
    );
    if (imported.length) {
      const opened = await openRecords(forkRecords);
      capture?.seed(opened);
      let local = imported;
      if (opened !== forkRecords) {
        const entries = new Map(opened.map((r) => [r.entry.id, r.entry]));
        local = imported.map((w) =>
          w.type === "entry" ? { ...w, value: entries.get(w.value.id) } : w,
        );
      }
      const batch = mem.prepareCommit(local, 1);
      job.authority.assertActive();
      const nextId =
        Math.max(
          ...imported.filter((w) => w.type !== "entry").map((w) => (w.record ?? w.value).id),
        ) + 1;
      await publish({ seq: 1, nextId, writes: batch.writes.filter((w) => w.type !== "entry") });
      batch.apply();
    }
  }
  return {
    storage: mem,
    resumed: false,
    load,
    rememberCompletion: (fact) => capture?.finish(fact),
  };
}
