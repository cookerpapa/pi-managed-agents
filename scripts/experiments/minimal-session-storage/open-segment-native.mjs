import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { MemoryStorage } from "@earendil-works/pi-durable";
import { readSealedFamily, hydrateSealedFamily } from "@pi-cloud/pi-session-postgres/durable";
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
  { bashIntentLog = false, onRestoreCommit } = {},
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
      importEntries(await store.contextPrefix(s.tenantId, job.logical_id, true));
      const {
        rows: [boundary],
      } = await store.pool.query(
        `select b.content::jsonb->>'sealId' as seal_id,b.sealed_writer_id,b.source_offset,b.source_partition,
          (b.content::jsonb->>'nativeSequence')::bigint as native_cutoff,
          (select m.content::jsonb from messages m where m.tenant_id=b.tenant_id and m.pi_session_id=b.pi_session_id
          and m.run_id=b.run_id and m.role='pma.tool-catalog' and m.source_topic=b.source_topic
          and m.source_partition=b.source_partition and m.source_offset<b.source_offset
          order by m.source_offset desc limit 1) as selection
        from messages b join session_leases l on l.tenant_id=b.tenant_id and l.lease_id=b.sealed_writer_id
        where b.run_id=$3 and b.tenant_id=$1 and b.pi_session_id=$2 and b.role='pma.writer-seal' and b.source_topic=$4
          and l.pi_session_id=$5 and l.fencing_token=$6 and l.writer_seal_offset=b.source_offset and l.released_at is not null
          and b.content::jsonb->>'outcome'='worker_lost'`,
        [
          s.tenantId,
          s.piSessionId,
          s.runId,
          topic,
          job.scope.sessionId,
          job.scope.fencingToken - 1,
        ],
      );
      if (!boundary) throw Error("Missing ordered predecessor boundary");
      const family = await readSealedFamily(store.db, s, topic, { bashIntentLog });
      const h = family.handoff;
      if (
        h.sealId !== boundary.seal_id ||
        h.scope.writerId !== boundary.sealed_writer_id ||
        h.offset !== boundary.source_offset ||
        h.partition !== boundary.source_partition ||
        h.state.seq !== Number(boundary.native_cutoff)
      )
        throw Error("Native state differs from the accepted writer seal");
      await hydrateSealedFamily(family, restored);
      return {
        storage: mem,
        resumed: true,
        catalogSelection: boundary.selection,
        sealedSequence: Number(boundary.native_cutoff),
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
          // A resumed request can turn its own partial response into an aborted
          // entry after Pi chose its cutoff. A retry or blocking compaction
          // prepares a new request and can include the earlier attempt.
          const {
            rows: [point],
          } = await store.pool.query(
            `with last_prepare as (
                select coalesce(max(commit_seq),0) as seq from messages where tenant_id=$1 and pi_session_id=$2
                  and run_id=$3 and conversation_id=$4 and commit_seq<$5 and
                  (retry_task_id=$6 or context_head is not null or role='system')
              ), boundary as (
                select coalesce(min(commit_seq),$5::bigint)-1 as through from messages where tenant_id=$1
                  and pi_session_id=$2 and run_id=$3 and conversation_id=$4 and role='assistant'
                  and entry_id>$6 and commit_seq>(select seq from last_prepare) and commit_seq<$5
                  and content::jsonb->>'byTaskId'=$6::bigint::text
                  and content::jsonb#>>'{model,0,stopReason}'='aborted'
              )
              select entry_id,through from messages cross join boundary where tenant_id=$1 and pi_session_id=$2
                and conversation_id=$4 and entry_id is not null and commit_seq<=through
                order by entry_id desc limit 1`,
            [s.tenantId, s.piSessionId, s.runId, lane, proposal.commitSeq, task.owner],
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
        importEntries(inherited);
        capture?.seed(inherited, prefix.records, head.floor, prefix.hit ? head.version : null);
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
        capture?.seed(records);
        load.pgEntryBytes = received;
      },
      job.warmHistory,
    );
    if (imported.length) {
      const batch = mem.prepareCommit(imported, 1);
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
