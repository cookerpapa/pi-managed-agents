import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { MemoryStorage } from "@earendil-works/pi-durable";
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
export async function readDelegationIntent(pool, s, topic, lane, task) {
  const {
    rows: [r],
  } = await pool.query(
    `select i.content from messages i where i.tenant_id=$1 and i.pi_session_id=$2 and i.run_id=$3
    and i.role='pma.delegation' and i.tool_task_id=$4 and i.conversation_id=$5 and i.source_topic=$6 and exists(
      select from messages b join session_leases old on old.tenant_id=b.tenant_id and old.lease_id=b.sealed_writer_id
      where b.tenant_id=i.tenant_id and b.pi_session_id=i.pi_session_id and b.run_id=i.run_id and b.role='pma.writer-seal'
        and b.source_topic=i.source_topic and b.source_partition=i.source_partition and b.source_offset>i.source_offset
        and old.pi_session_id=$7 and old.fencing_token=$8 and old.writer_seal_offset=b.source_offset and old.released_at is not null)`,
    [
      s.tenantId,
      s.piSessionId,
      s.runId,
      task,
      lane,
      topic,
      s.leaseSessionId ?? s.sessionId,
      s.fencingToken - 1,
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
  if (job.recovering || Number(job.mailbox_position) > 1) {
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
        originalToolIntents: family.intents.flatMap((item) =>
          item.original ? [item.original] : [],
        ),
        load,
        // Pi serializes mailbox adoption and manual compaction at tool/answer boundaries.
        // A pending tool task names its own assistant proposal, even for sequential
        // siblings whose tasks were minted later. Never use the current chat tail.
        async pendingDelegationPoint(lane, taskId, callId) {
          const task = await mem.task(taskId, BACKGROUND_CONTEXT);
          const assistant = task?.input?.assistant;
          if (
            task?.kind !== "pi.tool" ||
            task.conversationId !== lane ||
            task.input.callId !== callId ||
            !Number.isSafeInteger(assistant)
          )
            throw Error("Missing original subagent proposal");
          const proposal = await mem.entry(lane, assistant, BACKGROUND_CONTEXT);
          const entry = proposal?.entry;
          if (
            entry?.byTaskId !== task.owner ||
            !entry?.model?.[0]?.content?.some(
              (b) => b.type === "toolCall" && b.name === "subagent" && b.id === callId,
            )
          )
            throw Error("Subagent proposal does not match its generation");
          // Pi fixed this cutoff when preparing the request, before a deferred
          // response or a later retry. Only read the generation for this proposal.
          const {
            rows: [point],
          } = await store.pool.query(
            `select (o.write#>>'{value,state,checkpoint,cutoff}')::bigint as entry_id,m.commit_seq as through
               from messages m cross join lateral json_to_recordset(m.content::json->'writes') o(ordinal int,write json)
              where m.tenant_id=$1 and m.pi_session_id=$2 and m.run_id=$3 and m.role='pi.native'
                and m.commit_seq<$4 and o.write->>'type'='task' and o.write#>>'{value,kind}'='pi.generation'
                and o.write#>>'{value,id}'=$5 and o.write#>>'{value,conversationId}'=$6
                and o.write#>>'{value,state,checkpoint,phase}'='request'
              order by m.commit_seq desc,o.ordinal desc limit 1`,
            [
              s.tenantId,
              s.piSessionId,
              s.runId,
              proposal.commitSeq,
              String(task.owner),
              String(lane),
            ],
          );
          if (!point) throw Error("Original subagent request history is missing");
          return { requestEntry: Number(point.entry_id), through: Number(point.through) };
        },
        originalControlIntent: (lane, task) =>
          readDelegationIntent(store.pool, s, topic, lane, task),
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
