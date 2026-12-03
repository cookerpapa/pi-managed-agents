import {
  ImageAttachmentCodec,
  PostgresAttachmentStore,
  encodeSessionImages,
  decodeSessionImages,
} from "@pi-cloud/session-attachments";
import { consumeFixtureRecord } from "./seal-observation-fixture.mjs";
// Real PG queue/leases, two independent slot pools, a real Pi context and a
// deterministic local model. Seed image bodies directly to time the read leg.
import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fixturePng as png } from "../../lib/fixture-png.mjs";
import pg from "pg";
import { it } from "vitest";
import { createDatabase, runMigrations } from "@pi-cloud/database";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { Harness, LiveDoc, createRegistry } from "@earendil-works/pi-durable";
import { createModels } from "@earendil-works/pi-ai/models";
import {
  fauxProvider,
  fauxAssistantMessage,
  fauxToolCall,
} from "@earendil-works/pi-ai/providers/faux";
import { createPrivateTenant } from "../../../packages/control-plane/src/tenant-administration.ts";
import { registerTestWorker } from "../../../packages/control-plane/test/fixtures/registered-worker.ts";
import { IndependentSessionRuntime, openSegmentNative } from "./independent-session-runtime.mjs";
import { installIndependentSessionLeases } from "./independent-session-leases.mjs";
import { installForkTables, setForkLayout } from "./fork-storage.mjs";
import { installPagingProjection } from "./flow-paging-fixture.mjs";

import { FamilyPresentation } from "./family-presentation.mjs";
import { preserveInterruptedText } from "../../../packages/sandbox-supervisor/src/durable/interrupted-text.ts";

const endpoint = process.env.PI_CLOUD_POSTGRES_INTEGRATION_URL;
it.skipIf(!endpoint).each(["memory", "ssd", "stop-memory", "stop-ssd"])(
  "uses verified %s image history and bounds Worker affinity",
  async (scenario) => {
    const stopCase = scenario.startsWith("stop-");
    const tier = scenario.replace(/^stop-/, "");
    const directory = await mkdtemp(join(tmpdir(), "segment-disk-integration-"));
    let clockOffset = 0;
    const now = () => Date.now() + clockOffset;
    const controls = new Map();
    const admin = createDatabase({ connectionString: endpoint }),
      schema = "warm_" + randomUUID().replaceAll("-", "");
    const url = new URL(endpoint);
    url.searchParams.set("options", "-c search_path=" + schema + ",public");
    const pool = new pg.Pool({ connectionString: url.href, max: 12 }),
      topic = "warm";
    const rt = new IndependentSessionRuntime({ pool, topic });
    const blobs = new Map();
    const referenceImages = process.env.PMA_WARM_REFERENCE_IMAGES === "1";
    let imageReads = 0,
      imageBytes = 0;
    const codec = new ImageAttachmentCodec(
      new PostgresAttachmentStore(admin, {
        async put(key, bytes) {
          blobs.set(key, Buffer.from(bytes));
        },
        async *readStream(key) {
          const bytes = blobs.get(key);
          imageReads++;
          imageBytes += bytes.byteLength;
          yield bytes;
        },
      }),
    );

    const root = randomUUID(),
      side = randomUUID(),
      token = randomUUID() + randomUUID();
    const workers = [],
      loops = [],
      gates = new Map(),
      abort = new AbortController();
    let scheduler,
      tenant,
      failure,
      offset = 0n,
      observedBytes = 0;
    const rawQuery = pool.query.bind(pool);
    pool.query = async (...args) => {
      const result = await rawQuery(...args);
      if (
        typeof args[0] === "string" &&
        args[0].includes("select entry_id,commit_seq,content from messages")
      )
        for (const row of result.rows)
          if (row.content !== undefined) observedBytes += Buffer.byteLength(row.content);
      return result;
    };
    const readPage = rt.store.readPage.bind(rt.store);
    rt.store.readPage = async (...args) => {
      const rows = await readPage(...args);
      for (const row of rows)
        if (row.content !== undefined) observedBytes += Buffer.byteLength(row.content);
      return rows;
    };
    async function until(read) {
      const until = Date.now() + 15000;
      while (Date.now() < until) {
        if (failure) throw failure;
        const value = await read();
        if (value) return value;
        await delay(5);
      }
      throw Error("Timed out waiting for a warm Session claim");
    }
    async function worker(diskDirectory = false) {
      const workerId = randomUUID(),
        bootId = randomUUID(),
        capacity = 1;
      await admin
        .insertInto("workers")
        .values({
          id: workerId,
          boot_id: bootId,
          supervisor_id: workerId,
          max_concurrent_sessions: capacity,
          state: "ready",
        })
        .execute();
      await registerTestWorker(admin, workerId);
      const w = rt.worker({
        workerId,
        bootId,
        capacity,
        leaseDurationMs: 30000,
        historyCache: { minBytes: 1, diskDirectory, now },
      });
      workers.push(w);
      const stop = new AbortController();
      controls.set(w, stop);
      loops.push(
        w
          .serve({
            scheduler: { url: scheduler.url, token },
            signal: AbortSignal.any([abort.signal, stop.signal]),
            onError: (e) => {
              failure = e;
            },
            execute: async (job) => {
              const gate = Promise.withResolvers();
              gates.set(job.id, { job, w, gate, at: performance.now() });
              await gate.promise;
            },
          })
          .catch((e) => {
            failure = e;
          }),
      );
      return w;
    }
    async function enqueue(session, n, prompt = "Continue " + n) {
      const id = randomUUID();
      await pool.query(
        `with created as (insert into turns(id,tenant_id,flow_id,mailbox_position,idempotency_key,state)
          select $1,$2,s.flow_id,$4,$1,'queued' from sessions s where s.id=$3 and s.tenant_id=$2 returning id)
          insert into user_or_agent_messages(tenant_id,session_id,id,sender_id,source,mode,request_key,body,fingerprint,turn_id,starts_turn)
          select $2,$3,id,$3,'user','input',id::text,$5,'fixture',id,true from created`,
        [id, tenant, session, n, prompt],
      );
      return id;
    }
    async function run(
      job,
      {
        coldCopy = false,
        sample = false,
        compact = false,
        addImage = false,
        userStop = false,
      } = {},
    ) {
      let seq = 0,
        modelContext,
        images = 0;
      const publish = async (fact) => {
        assert(
          await consumeFixtureRecord(
            rt,
            { topic, partition: 0, offset: offset++, fact },
            () => true,
            async () => true,
          ),
        );
      };

      const presenter = new FamilyPresentation();
      presenter.bind(1, job.scope);
      presenter.sequences.set(job.scope.sessionId, Number(job.display_base));
      const priorBytes = observedBytes,
        priorImageReads = imageReads,
        priorImageBytes = imageBytes,
        started = performance.now();
      const opened = await openSegmentNative(
        rt.store,
        coldCopy ? { ...job, warmHistory: undefined } : job,
        topic,
        async (commit) => {
          if (!sample) {
            assert(commit.writes.every((w) => w.type !== "entry"));
            return;
          }
          seq = commit.seq;
          const display = userStop && presenter.prepare(commit);
          const stored = await encodeSessionImages(
            codec,
            { tenantId: tenant, runId: job.id },
            commit,
          );
          if (stored !== commit) {
            assert(JSON.stringify(stored).includes("pi_cloud_image_v1"));
            assert(Buffer.byteLength(JSON.stringify(stored)) < 65536);
          }
          await publish({
            kind: "durable_commit",
            scope: job.scope,
            commit: stored,
            factId: randomUUID(),
            occurredAt: new Date().toISOString(),
            display: display ? display.display : [],
            tools: [],
            cancellations: [],
            origins: [],
          });
          if (display) display.confirmed();
        },
        {
          decodeImages: (writes) =>
            decodeSessionImages(codec, { tenantId: tenant, runId: job.id }, writes),
        },
      );
      const models = createModels(),
        fake = fauxProvider(
          userStop
            ? { tokensPerSecond: 100, tokenSize: { min: 4, max: 4 } }
            : { tokensPerSecond: 0 },
        );
      models.setProvider(fake.provider);
      const harness = await Harness.open(
        opened.storage,
        { models, registry: createRegistry(), settings: { compaction: { enabled: false } } },
        ctx,
      );
      try {
        const convo = await harness.root(ctx);
        const { messages } = await convo.context(ctx);
        const loadMs = Math.round(performance.now() - started);
        const hash = createHash("sha256");
        for (const m of messages) {
          // Key order is not part of Pi's image content. Include every field
          // and every byte, across both native memory and decoded references.
          hash.update(
            JSON.stringify(m, (_key, part) =>
              part?.type === "image"
                ? Object.fromEntries(
                    Object.keys(part)
                      .sort()
                      .map((key) => [key, part[key]]),
                  )
                : part,
            ),
          );
          if (Array.isArray(m.content))
            images += m.content.filter((b) => b.type === "image").length;
        }
        modelContext = hash.digest("hex");
        const bytes = observedBytes - priorBytes;
        assert.equal(opened.load.pgEntryBytes, bytes);
        const result = {
          path: opened.load.path,
          bytes,
          images,
          objectReads: imageReads - priorImageReads,
          objectBytes: imageBytes - priorImageBytes,
          digest: modelContext,
          diskReadBytes: opened.load.diskEntryBytes,
          ms: loadMs,
        };
        if (sample) {
          if (addImage)
            for (const label of ["4", "5", "6"]) {
              await convo.commit(
                (tx) =>
                  tx.appendEntry(convo.id, {
                    kind: "pi.user",
                    model: [{ role: "user", timestamp: 1, content: label }],
                  }),
                ctx,
              );
            }
          if (addImage)
            await convo.commit(
              (tx) =>
                tx.appendEntry(convo.id, {
                  kind: "pi.user",
                  model: [
                    {
                      role: "user",
                      timestamp: 1,
                      content: [{ type: "image", mimeType: "image/png", data: png() }],
                    },
                  ],
                }),
              ctx,
            );
          if (compact) {
            await convo.commit(
              (tx) =>
                tx.appendEntry(convo.id, {
                  kind: "pi.compaction",
                  head: "self",
                  model: [{ role: "user", content: "Condensed image session", timestamp: 1 }],
                  data: { reason: "manual" },
                }),
              ctx,
            );
          }
          const m = fake.getModel();
          await convo.configure({ model: { provider: m.provider, modelId: m.id } }, ctx);
          const answer = fauxAssistantMessage(userStop ? "partial answer ".repeat(120) : "Done");
          fake.setResponses([answer]);
          const mail = await rt.inputs.selectAt(job.scope, "start");
          assert(mail, "Expected the opening mailbox input");
          const sub = await convo.submit(
            {
              type: "input",
              requestId: mail.id,
              content: mail.body,
            },
            ctx,
          );
          if (userStop) {
            await until(async () =>
              (await harness.snapshot(LiveDoc, convo.id, ctx))?.generation?.message?.content?.some(
                (b) => b.type === "text" && b.text.length >= 12,
              ),
            );
            await rt.inputs.stop({ tenant, session: job.logical_id }, job.id, randomUUID(), 30000);
            await convo.abort(ctx);
            await preserveInterruptedText({
              conversation: convo,
              context: ctx,
              assertCurrent: () => job.authority.assertCurrent(),
            });
          }
          await convo.waitForIdle(ctx);
          const settled = await sub.wait(ctx);
          assert.equal(
            settled.status,
            userStop ? "unanswered" : "done",
            settled.reason + ": " + String(settled.detail ?? "").slice(0, 300),
          );
          if (mail.body === "X") {
            const labels = (await convo.context(ctx)).messages
              .flatMap((m) =>
                typeof m.content === "string"
                  ? [m.content]
                  : m.content.filter((b) => b.type === "text").map((b) => b.text),
              )
              .filter((text) => ["1", "2", "3", "4", "5", "6", "X"].includes(text));
            assert.deepEqual(labels, ["1", "2", "3", "X"]);
          }
          if (userStop) assert.equal(settled.reason, "aborted");
          const fact = {
            kind: "work_finished",
            scope: job.scope,
            factId: randomUUID(),
            agentId: "root",
            nativeSequence: seq,
            baseSequence: userStop
              ? presenter.sequences.get(job.scope.sessionId)
              : Number(job.display_base),
            terminal: userStop
              ? { type: "turn.cancelled", payload: { reason: "user_request", forced: false } }
              : { type: "turn.completed", payload: { stopReason: "stop" } },
            occurredAt: new Date().toISOString(),
          };
          const writing = opened.rememberCompletion(fact);
          await publish(fact);
          result.diskWrite = await writing;
          result.seal = fact.factId;
        }
        return result;
      } finally {
        await harness.close(ctx);
      }
    }
    try {
      await runMigrations(admin, "up");
      tenant = (
        await createPrivateTenant(admin, {
          slug: schema.replace("_", "-"),
          ownerDisplayName: "Warm history",
        })
      ).tenantId;
      await pool.query("create schema " + schema);
      await installPagingProjection(pool);
      await installForkTables(pool);
      await setForkLayout(pool, true, false);
      await installIndependentSessionLeases(pool);
      await rt.store.register(tenant, [root, side]);
      await rt.replayOffsets([{ partition: 0, low: 0n, high: 0n }]);
      const first = randomUUID(),
        version = randomUUID(),
        count = process.env.PMA_WARM_LARGE === "1" ? 104 : 17;
      await pool.query(
        "insert into turns(id,tenant_id,flow_id,mailbox_position,idempotency_key,state,settled_at) values($1,$2,$3,1,$1,'completed',clock_timestamp())",
        [first, tenant, root],
      );
      let id = 3,
        totalBytes = 0,
        entries = 0;
      async function add(kind, message) {
        const value = { id, conversationId: 1, kind, model: [message] },
          body = JSON.stringify(
            referenceImages || id === 3
              ? await encodeSessionImages(codec, { tenantId: tenant, runId: first }, value)
              : value,
          );
        await pool.query(
          "insert into messages(tenant_id,flow_id,entry_id,conversation_id,role,content,commit_seq,ordinal) values($1,$2,$3,1,$4,$5,$3,0)",
          [tenant, root, id, message.role, body],
        );
        totalBytes += Buffer.byteLength(body);
        entries++;
        id++;
      }
      for (let i = 0; i < count - 1; i++) {
        const image = { type: "image", mimeType: "image/png", data: png() };
        if (i % 2 === 0) await add("pi.user", { role: "user", timestamp: i, content: [image] });
        else {
          const call = "image-" + i;
          await add(
            "pi.assistant",
            fauxAssistantMessage(
              fauxToolCall("read", { path: "/workspace/image-" + i + ".png" }, { id: call }),
              { stopReason: "toolUse" },
            ),
          );
          await add("pi.tool-result", {
            role: "toolResult",
            toolCallId: call,
            toolName: "read",
            timestamp: i,
            isError: false,
            content: [image],
          });
        }
      }
      await add("pi.user", { role: "user", content: "1", timestamp: 1 });
      await add("pi.assistant", fauxAssistantMessage("2"));
      await add("pi.assistant", fauxAssistantMessage("3"));
      const cutThree = id - 1;
      const seedOffset = String(offset++);
      await pool.query("insert into control_seal_positions values($1,0,$2)", [topic, seedOffset]);
      await pool.query(
        `insert into messages(tenant_id,flow_id,role,content,sealed_writer_id,source_topic,source_partition,source_offset)
        values($1,$2,'pma.writer-seal',$3,$4,$5,0,$6)`,
        [
          tenant,
          root,
          JSON.stringify({
            sealId: version,
            outcome: "completed",
            nativeTerminal: "turn.completed",
            nativeSequence: id - 1,
          }),
          randomUUID(),
          topic,
          seedOffset,
        ],
      );
      await pool.query(
        "update turns set output_seal_id=$2,output_seal_offset=$3,output_sealed_at=clock_timestamp() where id=$1",
        [first, version, seedOffset],
      );
      await pool.query(
        "update flows set native_inbox_id=2,native_inbox_created=1,native_inbox_seq=1,native_inbox_ordinal=0 where tenant_id=$1 and flow_id=$2",
        [tenant, root],
      );
      scheduler = await rt.serveScheduler({ connectionString: url.href, token, tickMs: 60000 });
      const a = await worker(tier === "ssd" ? directory : false);
      await until(() => scheduler.snapshot().waiting === 1);
      const second = await enqueue(root, 2),
        two = await until(() => gates.get(second));
      const initial = await run(two.job, { sample: true, addImage: true, userStop: stopCase });
      if (stopCase) {
        const proof = (
          await pool.query(
            `select r.state,segment_cache_version(r.tenant_id,r.id,r.state::text,r.output_seal_id,r.output_seal_offset) as version,
          (select count(*)::int from messages where flow_id=r.flow_id and role='pma.interrupted-text') as uncovered,
          (select count(*)::int from messages where flow_id=r.flow_id and entry_id is not null and content like '%[Reply interrupted]%') as preserved
          from turns r where r.id=$1`,
            [second],
          )
        ).rows[0];
        assert.deepEqual(proof, {
          state: "cancelled",
          version: initial.seal,
          uncovered: 0,
          preserved: 1,
        });
        const verification = await pool.connect();
        try {
          await verification.query("begin");
          await verification.query(
            `insert into messages(tenant_id,flow_id,role,content,source_topic,source_partition,source_offset)
            select tenant_id,flow_id,'pma.interrupted-text','{}',source_topic,source_partition,source_offset
            from messages where sealed_writer_id=(select lease_id from turns where id=$1)`,
            [second],
          );
          const accepted = () =>
            verification.query(
              `select segment_cache_version(tenant_id,id,state::text,output_seal_id,output_seal_offset) as version from turns where id=$1`,
              [second],
            );
          assert.equal((await accepted()).rows[0].version, null);
          await verification.query(
            "delete from messages where flow_id=(select flow_id from turns where id=$1) and role='pma.interrupted-text'",
            [second],
          );
          await verification.query(
            `update messages set content=jsonb_set(content::jsonb,'{nativeTerminal}','"turn.completed"')::text where sealed_writer_id=(select lease_id from turns where id=$1)`,
            [second],
          );
          assert.equal((await accepted()).rows[0].version, null);
        } finally {
          await verification.query("rollback");
          verification.release();
        }
        two.gate.resolve();
        await until(() => scheduler.snapshot().waiting === 1);
        if (tier === "ssd") {
          clockOffset += 31 * 60000;
          a.warmHistory.cache.expire();
        }
        const next = await enqueue(root, 3);
        const holder = await until(() => gates.get(next));
        assert.equal(holder.job.previous_cache_version, initial.seal);
        const cold = await run(holder.job, { coldCopy: true });
        const hit = await run(holder.job, { sample: true });
        assert.equal(hit.path, tier === "ssd" ? "disk" : "warm");
        assert.equal(hit.bytes, 0);
        assert(cold.bytes >= totalBytes);
        assert.equal(hit.digest, cold.digest);
        assert.equal(hit.images, count);
        holder.gate.resolve();
        process.stdout.write(
          "stop-image-continuation " +
            JSON.stringify({
              tier,
              count,
              pgColdBytes: cold.bytes,
              pgHitBytes: hit.bytes,
              diskBytes: hit.diskReadBytes,
              ...proof,
            }) +
            "\n",
        );
        return;
      }
      assert.equal(initial.bytes, totalBytes);
      assert.equal(initial.images, count - 1);
      assert(imageReads > 0);
      const storedMedia = await pool.query(
        "select octet_length(content) n from messages where flow_id=(select flow_id from turns where id=$1) and role='user' and attachment_refs is not null",
        [two.job.id],
      );
      assert(storedMedia.rows.length > 0 && storedMedia.rows.every((row) => row.n < 65536));

      const b = await worker();
      await until(() => scheduler.snapshot().waiting === 1);
      if (tier === "ssd") {
        assert(initial.diskWrite && !initial.diskWrite.delta);
        // Advance only the cache clock. Queue and PG lease timing stay real.
        clockOffset += 31 * 60 * 1000;
        a.warmHistory.cache.expire();
        assert.equal(a.warmHistory.cache.bytes, 0);
        two.gate.resolve();
        await until(() => scheduler.snapshot().waiting === 2);
        const third = await enqueue(root, 3);
        const three = await until(() => gates.get(third));
        assert.equal(three.w.workerId, a.workerId);
        const cold = await run(three.job, { coldCopy: true });
        const diskBefore = await a.warmHistory.disk.usage();
        const ssd = await run(three.job, { sample: true });
        const diskAfter = await a.warmHistory.disk.usage();
        const turnWriteBytes =
          diskBefore.threadWriteBytes === null || diskAfter.threadWriteBytes === null
            ? null
            : diskAfter.threadWriteBytes - diskBefore.threadWriteBytes;
        assert(turnWriteBytes === null || turnWriteBytes < 1024 * 1024);
        assert.equal(ssd.path, "disk");
        assert.equal(ssd.bytes, 0);
        assert.equal(ssd.objectReads, 0);
        assert.equal(ssd.objectBytes, 0);
        assert.equal(ssd.images, count);
        assert.equal(ssd.digest, cold.digest);
        assert(ssd.diskWrite.delta && ssd.diskWrite.payloadBytes < 65536);
        assert(
          ssd.diskWrite.deviceWriteBytes === null || ssd.diskWrite.deviceWriteBytes < 1024 * 1024,
        );
        three.gate.resolve();
        await until(() => scheduler.snapshot().waiting === 2);
        const fourth = await enqueue(root, 4),
          four = await until(() => gates.get(fourth));
        assert.equal(four.w.workerId, a.workerId);
        const memory = await run(four.job, { sample: true });
        assert.equal(memory.path, "warm");
        assert.equal(memory.diskReadBytes, 0);
        four.gate.resolve();
        await until(() => scheduler.snapshot().waiting === 2);
        controls.get(a).abort();
        await loops[0];
        await a.close();
        const restarted = await worker(directory);
        await restarted.warmHistory.disk.tail;
        await until(() => scheduler.snapshot().waiting === 2);
        const fifth = await enqueue(root, 5),
          five = await until(() => gates.get(fifth));
        assert.equal(five.w.workerId, restarted.workerId);
        const diskFork = await rt.store.fork(tenant, root, {
          lane: 1,
          run: first,
          entry: cutThree,
        });
        let verified;
        await rt.store.hydrate(
          tenant,
          diskFork,
          {
            prepareCommit() {
              return { apply() {} };
            },
          },
          (records, bytes, hit) => {
            verified = { bytes, disk: hit?.diskBytes, ids: records.map((r) => r.entry.id) };
          },
          restarted.warmHistory,
        );
        assert.equal(verified.bytes, 0);
        assert(verified.disk > 0);
        assert.equal(Math.max(...verified.ids), cutThree);
        const beforeCompact = await run(five.job, { coldCopy: true }),
          afterRestart = await run(five.job, { sample: true, compact: true });
        assert.equal(afterRestart.path, "disk");
        assert.equal(afterRestart.bytes, 0);
        assert.equal(afterRestart.digest, beforeCompact.digest);
        let coldBodyBytes = 0;
        const coldAfterCompact = await rt.store.contextPrefix(tenant, root, false, (bytes) => {
          coldBodyBytes = bytes;
        });
        assert(coldAfterCompact.some((r) => r.entry.head !== undefined));
        assert(
          coldBodyBytes < 65536,
          "Indexed cold lookup must not fetch images before the retained floor",
        );
        five.gate.resolve();
        await until(() => scheduler.snapshot().waiting === 2);
        // This next prefix is under 1 KiB; ordinary FIFO can legitimately
        // claim it ahead of a cache notice. Isolate the disk reader here;
        // both Workers competed for the preceding large restart claim.
        controls.get(b).abort();
        await loops[1];
        await b.close();
        await until(() => scheduler.snapshot().waiting === 1);
        clockOffset += 31 * 60 * 1000;
        restarted.warmHistory.cache.expire();
        const sixth = await enqueue(root, 6),
          six = await until(() => gates.get(sixth));
        assert.equal(six.w.workerId, restarted.workerId);
        const compacted = await run(six.job, { sample: true });
        assert.equal(compacted.images, 0);
        assert.equal(compacted.path, "disk");
        assert(compacted.diskReadBytes < 65536);
        six.gate.resolve();
        await until(() => scheduler.snapshot().waiting === 1);
        // The Fork's immutable inherited range belongs to its own directory key.
        const anchor = Number(
          (
            await pool.query(
              "select max(entry_id) id from messages m join settled_history_turns t on t.tenant_id=m.tenant_id and t.flow_id=m.flow_id and m.commit_seq<=t.native_seq where t.id=$1 and m.role='assistant'",
              [second],
            )
          ).rows[0].id,
        );
        const peer = await rt.store.fork(tenant, root, { lane: 1, run: second, entry: anchor });
        const p1 = await enqueue(peer, 1),
          claimedPeer = await until(() => gates.get(p1));
        const firstPeer = await run(claimedPeer.job, { sample: true });
        assert.equal(firstPeer.path, "cold");
        assert.equal(firstPeer.images, count);
        claimedPeer.gate.resolve();
        await until(() => scheduler.snapshot().waiting === 1);
        clockOffset += 31 * 60 * 1000;
        restarted.warmHistory.cache.expire();
        const p2 = await enqueue(peer, 2),
          continuePeer = await until(() => gates.get(p2));
        const peerCold = await run(continuePeer.job, { coldCopy: true }),
          peerDisk = await run(continuePeer.job, { sample: true });
        assert.equal(peerDisk.path, "disk");
        assert.equal(peerCold.digest, peerDisk.digest);
        assert.equal(peerDisk.bytes, 0);
        assert.equal(peerDisk.images, count);
        assert(peerDisk.diskWrite.delta && peerDisk.diskWrite.payloadBytes < 65536);
        continuePeer.gate.resolve();
        await until(() => scheduler.snapshot().waiting === 1);
        clockOffset += 24 * 60 * 60 * 1000 + 1;
        restarted.warmHistory.cache.expire();
        await restarted.warmHistory.disk.refresh();
        const seventh = await enqueue(root, 7),
          seven = await until(() => gates.get(seventh));
        const expired = await run(seven.job, { sample: true });
        assert.equal(expired.path, "cold");
        assert(expired.bytes > 0);
        seven.gate.resolve();
        await rt.store.retire(tenant, root, { lane: 1, run: second, entry: anchor });
        const prunedTurn = await enqueue(root, 1),
          prunedJob = await until(() => gates.get(prunedTurn));
        const clipped = await run(prunedJob.job, { sample: true });
        assert.equal(clipped.path, "cold");
        assert.equal(clipped.digest, firstPeer.digest);
        prunedJob.gate.resolve();
        process.stdout.write(
          "ssd-image-continuation " +
            JSON.stringify({
              count,
              referenceImages,
              coldObjectReads: cold.objectReads,
              coldObjectBytes: cold.objectBytes,
              diskObjectReads: ssd.objectReads,
              diskObjectBytes: ssd.objectBytes,
              coldPgBytes: cold.bytes,
              coldMs: cold.ms,
              diskPgBytes: ssd.bytes,
              diskReadBytes: ssd.diskReadBytes,
              diskMs: ssd.ms,
              bootstrapBytes: initial.diskWrite.payloadBytes,
              turnDeviceWriteBytes: turnWriteBytes,
              mainFileGrowth: diskAfter.mainBytes - diskBefore.mainBytes,
              deltaPayloadBytes: ssd.diskWrite.payloadBytes,
              deltaDeviceWriteBytes: ssd.diskWrite.deviceWriteBytes,
              restartPgBytes: afterRestart.bytes,
              compactedDiskBytes: compacted.diskReadBytes,
              forkDiskPgBytes: peerDisk.bytes,
            }) +
            "\n",
        );
        return;
      }
      const sideStart = performance.now(),
        unrelated = await enqueue(side, 1),
        other = await until(() => gates.get(unrelated));
      assert.equal(other.w.workerId, b.workerId);
      two.gate.resolve();
      await until(() => scheduler.snapshot().waiting === 1);
      const start = performance.now(),
        third = await enqueue(root, 3);
      const three = await until(() => gates.get(third));
      assert.equal(three.w.workerId, a.workerId);
      const cold = await run(three.job, { coldCopy: true }),
        warm = await run(three.job, { sample: true });
      assert.equal(warm.path, "warm");
      assert.equal(warm.bytes, 0);
      assert(cold.bytes >= totalBytes);
      assert.equal(warm.digest, cold.digest);
      assert.equal(warm.images, count);
      await run(other.job, { sample: true });
      other.gate.resolve();
      await until(() => scheduler.snapshot().waiting === 1);
      const delayed = performance.now(),
        fourth = await enqueue(root, 4),
        four = await until(() => gates.get(fourth));
      assert.equal(four.w.workerId, b.workerId);
      assert(four.at - delayed < 1500, "fallback exceeded its test window");
      const fallback = await run(four.job, { sample: true });
      assert.equal(fallback.path, "cold");
      assert(fallback.bytes >= totalBytes);
      assert(
        (
          await pool.query(
            "select count(*)::int n from turns where id=$1 and lease_id is not null",
            [fourth],
          )
        ).rows[0].n === 1,
      );
      // A missing advertisement also permits immediate FIFO acquisition.
      three.gate.resolve();
      await until(() => scheduler.snapshot().waiting === 1);
      b.warmHistory.cache.remove(tenant + "/" + root);
      const evictedAt = performance.now(),
        fifth = await enqueue(root, 5);
      const afterEvict = await until(() => gates.get(fifth));
      assert.equal(afterEvict.w.workerId, a.workerId);
      assert(afterEvict.at - evictedAt < 1200);
      const child = await rt.store.delegate(
        tenant,
        root,
        { lane: 1, entry: cutThree, through: cutThree },
        randomUUID(),
        "prefix-check",
        "X",
        "fixture",
        { run: fifth, writer: afterEvict.job.scope.writerId },
      );
      assert.equal((await run(afterEvict.job, { sample: true })).path, "cold");
      afterEvict.gate.resolve();
      const childGate = await until(() =>
        [...gates.values()].find((g) => g.job.logical_id === child),
      );
      assert.equal(childGate.w.workerId, a.workerId);
      assert.equal(
        (
          await pool.query(
            "select from pg_attribute where attrelid='turns'::regclass and attname='history_head' and not attisdropped",
          )
        ).rowCount,
        0,
      );
      const childCold = await run(childGate.job, { coldCopy: true }),
        childHot = await run(childGate.job, { sample: true });
      assert.equal(childHot.path, "fork-warm");
      assert.equal(childHot.bytes, 0);
      assert.equal(childCold.digest, childHot.digest);
      childGate.gate.resolve();
      const markerPeer = await rt.store.fork(tenant, root, {
        lane: 1,
        run: first,
        entry: cutThree,
      });
      const markerTurn = await enqueue(markerPeer, 1, "X"),
        markerGate = await until(() => gates.get(markerTurn));
      const markerCold = await run(markerGate.job, { coldCopy: true }),
        markerWarm = await run(markerGate.job, { sample: true });
      assert.equal(markerWarm.path, "fork-warm");
      assert.equal(markerWarm.bytes, 0);
      assert.equal(markerCold.digest, markerWarm.digest);
      markerGate.gate.resolve();
      // A warm Fork reads only its frozen path.
      const entry = Number(
        (
          await pool.query(
            "select max(entry_id) as id from messages m join settled_history_turns t on t.tenant_id=m.tenant_id and t.flow_id=m.flow_id and m.commit_seq<=t.native_seq where t.id=$1 and m.role='assistant'",
            [second],
          )
        ).rows[0].id,
      );
      const branch = await rt.store.fork(tenant, root, { lane: 1, run: second, entry });
      four.gate.resolve();
      three.gate.resolve();
      await until(() => scheduler.snapshot().waiting === 2);
      const branch1 = await enqueue(branch, 1),
        firstBranch = await until(() => gates.get(branch1));
      assert.equal(firstBranch.w.workerId, a.workerId);
      const branchCold = await run(firstBranch.job, { coldCopy: true });
      const inherited = await run(firstBranch.job, { sample: true });
      assert.equal(inherited.path, "fork-warm");
      assert.equal(inherited.bytes, 0);
      assert.equal(inherited.digest, branchCold.digest);
      assert.equal(inherited.images, count);
      firstBranch.gate.resolve();
      await until(() => scheduler.snapshot().waiting === 2);
      // The intermediate Fork carries its own frozen ancestors. Drop the
      // original Flow so only the intermediate snapshot can serve a nested Fork.
      for (const w of workers) w.warmHistory.cache.remove(tenant + "/" + root);
      const lastInParent = Number(
        (
          await pool.query(
            "select max(entry_id) id from messages m join settled_history_turns t on t.tenant_id=m.tenant_id and t.flow_id=m.flow_id and m.commit_seq<=t.native_seq where t.id=$1 and m.role='assistant'",
            [branch1],
          )
        ).rows[0].id,
      );
      const nested = await rt.store.fork(tenant, branch, {
        lane: 1,
        run: branch1,
        entry: lastInParent,
      });
      const nestedTurn = await enqueue(nested, 1),
        ng = await until(() => gates.get(nestedTurn));
      const nestedCold = await run(ng.job, { coldCopy: true }),
        nestedHot = await run(ng.job, { sample: true });
      assert.equal(nestedHot.digest, nestedCold.digest);
      assert.equal(nestedHot.path, "fork-warm");
      assert.equal(nestedHot.bytes, 0);
      ng.gate.resolve();
      await until(() => scheduler.snapshot().waiting === 2);
      const branch2 = await enqueue(branch, 2);
      const secondBranch = await until(() => gates.get(branch2));
      assert.equal(secondBranch.w.workerId, firstBranch.w.workerId);
      const forkCold = await run(secondBranch.job, { coldCopy: true }),
        forkWarm = await run(secondBranch.job, { sample: true, compact: true });
      assert.equal(forkWarm.digest, forkCold.digest);
      assert.equal(forkWarm.images, count);
      assert.equal(forkWarm.bytes, 0);
      secondBranch.gate.resolve();
      await until(() => scheduler.snapshot().waiting === 2);
      const branch3 = await enqueue(branch, 3),
        compacted = await until(() => gates.get(branch3));
      assert.equal(compacted.w, secondBranch.w);
      const compactCold = await run(compacted.job, { coldCopy: true }),
        compactWarm = await run(compacted.job, { sample: true });
      assert.equal(compactWarm.path, "warm");
      assert.equal(compactWarm.images, 0);
      assert.equal(compactCold.digest, compactWarm.digest);
      assert(compactCold.bytes < 65536, "cold open reread ancestors below the compaction head");
      compacted.gate.resolve();
      await rt.store.retire(tenant, root, { lane: 1, run: second, entry });
      const pruned = await enqueue(root, 1),
        newFlow = await until(() => gates.get(pruned));
      assert.notEqual(newFlow.job.flow_id, root);
      const clipped = await run(newFlow.job, { sample: true });
      assert.equal(clipped.digest, inherited.digest);
      newFlow.gate.resolve();
      await until(() => scheduler.snapshot().waiting === 2);
      // Even without a scheduler or hint, an ordinary claim can proceed immediately.
      await scheduler.close();
      scheduler = undefined;
      const missedAt = performance.now(),
        missed = await enqueue(root, 2);
      const recovered = await until(() => b.claimNext());
      assert.equal(recovered.id, missed);
      const missedMs = Math.round(performance.now() - missedAt);
      assert(missedMs < 1500);
      await recovered.release();
      process.stdout.write(
        "warm-image-continuation " +
          JSON.stringify({
            lostWakeFallbackMs: missedMs,
            forkWarmPgBytes: forkWarm.bytes,
            evictionFallbackMs: Math.round(afterEvict.at - evictedAt),
            compactColdBytes: compactCold.bytes,
            count,
            bodyMiB: +(cold.bytes / 1048576).toFixed(2),
            warmMs: warm.ms,
            coldMs: cold.ms,
            warmPgBytes: warm.bytes,
            coldPgBytes: cold.bytes,
            preferredClaimMs: Math.round(three.at - start),
            fallbackClaimMs: Math.round(four.at - delayed),
            unrelatedClaimMs: Math.round(other.at - sideStart),
          }) +
          "\n",
      );
    } finally {
      abort.abort();
      for (const e of gates.values()) e.gate.resolve();
      await Promise.allSettled(loops);
      for (const w of workers) await w.close();
      await scheduler?.close();
      await pool.query("drop schema if exists " + schema + " cascade");
      await rt.store.db.destroy();
      await admin.destroy();
      await rm(directory, { recursive: true, force: true });
    }
  },
  180000,
);
