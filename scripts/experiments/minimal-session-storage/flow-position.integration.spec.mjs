import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import pg from "pg";
import { it } from "vitest";
import { BACKGROUND_CONTEXT as ctx } from "@earendil-works/chord/context";
import { MemoryStorage, Harness, createRegistry } from "@earendil-works/pi-durable";
import { createModels } from "@earendil-works/pi-ai/models";
import { fauxProvider, fauxAssistantMessage } from "@earendil-works/pi-ai/providers/faux";
import { createDatabase } from "@pi-cloud/database";
import { visibleMessagePage } from "../../../packages/control-plane/src/visible-message-page.ts";
import { readSegmentContextEstimate } from "../../../packages/control-plane/src/projected-context.ts";
import { placedInputNavigation } from "../../../packages/control-plane/src/placed-input-navigation.ts";
import { segmentHistoryTransactions } from "../../../packages/control-plane/src/segment-history-transactions.ts";
import { SegmentHistoryReader } from "./segment-history-reader.mjs";
import { migrate } from "../../serving/independent-session/migrate.mjs";
import { testKafka } from "../../lib/test-kafka.mjs";
import { paths } from "../../serving/independent-session/config.mjs";

const endpoint = process.env.PI_CLOUD_FLOW_POSITION_TEST_URL;
it.skipIf(!endpoint)(
  "reopens shared interrupted text after source reclamation, and rejects stale or unrelated positions",
  async () => {
    const t = randomUUID(),
      s = randomUUID(),
      f = randomUUID(),
      child = randomUUID(),
      first = randomUUID(),
      source = "pma.segment.fixture." + randomUUID();
    const retainedAsset = randomUUID(),
      excludedAsset = randomUUID();
    const kafka = await testKafka();
    const config = {
      brokers: kafka.brokers,
      url: endpoint,
      ...paths(endpoint),
      topic: "pma.segment.position-test",
      partitions: 4,
    };
    const pool = new pg.Pool({ connectionString: config.write }),
      db = createDatabase({ connectionString: config.write });
    const reader = new SegmentHistoryReader(pool, true),
      mutations = segmentHistoryTransactions("pma_segments", true);
    const page = (id, flow, query = {}) => visibleMessagePage(db, t, id, flow, query, {});
    try {
      await migrate(config);
      await pool.query("insert into flows(tenant_id,flow_id) values($1,$2)", [t, f]);
      await pool.query(
        "insert into sessions(tenant_id,id,flow_id,family_id,agent_name) values($1,$2,$3,$2,'root')",
        [t, s, f],
      );
      assert.deepEqual((await page(s, f)).turns, []);
      const opening = {
        id: 6,
        kind: "pi.user",
        conversationId: 1,
        model: [{ role: "user", content: "Check the weather", timestamp: 1 }],
      };
      await pool.query(
        `insert into messages(tenant_id,flow_id,entry_id,commit_seq,ordinal,role,content,source_topic,source_partition,source_offset,source_generation)
      values($1,$2,6,1,0,'user',message_history_content($3,$4,$5),$6,0,100,1)`,
        [
          t,
          f,
          JSON.stringify(opening),
          first,
          { initial: true, source: "user", position: 1, acceptedAt: new Date(0).toISOString() },
          source,
        ],
      );
      const partial = "The weather is ",
        now = new Date().toISOString();
      await pool.query(
        `insert into messages(tenant_id,flow_id,role,content,source_topic,source_partition,source_offset,source_generation,display_through)
      values($1,$2,'pma.writer-seal',$3,$4,0,102,1,3),($1,$2,'pma.interrupted-text',$5,$4,0,102,1,2)`,
        [
          t,
          f,
          JSON.stringify({
            sessionId: s,
            fencingToken: 1,
            sealId: randomUUID(),
            outcome: "cancelled",
            nativeSequence: 2,
            occurredAt: now,
          }),
          source,
          JSON.stringify({ blocks: [{ messageId: "live:1:7:1:0", text: partial, through: 2 }] }),
        ],
      );
      const result = await page(s, f);
      const text = result.turns[0].transcript.items.find((i) => i.kind === "text");
      assert.equal(text.text, partial);
      const point = text.historyCursor;
      assert.equal((await page(s, f, { at: point })).history.after, point);
      const nav = await placedInputNavigation(db, "pma_segments", t, s, 20, f);
      assert.equal(nav.entries.length, 1);
      assert.equal(
        (await page(s, f, { at: nav.entries[0].position })).turns[0].prompt,
        "Check the weather",
      );
      await db
        .transaction()
        .execute((tx) =>
          mutations.fork(tx, t, s, child, { position: point }, randomUUID(), "fixture"),
        );
      await pool.query(
        `insert into messages(tenant_id,flow_id,entry_id,commit_seq,ordinal,role,content,source_topic,source_partition,source_offset,source_generation)
         values($1,$2,8,3,0,'assistant','{}',$3,0,103,2)`,
        [t, f, source],
      );
      await pool.query(
        "insert into flow_attachment_positions(tenant_id,flow_id,commit_seq,ordinal,attachment_id) values($1,$2,1,0,$3),($1,$2,3,0,$4)",
        [t, f, retainedAsset, excludedAsset],
      );
      const visible = async (asset) =>
        (
          await pool.query("select visible_message_attachment($1,$2,$3) as visible", [
            t,
            child,
            asset,
          ])
        ).rows[0].visible;
      assert(await visible(retainedAsset));
      assert.equal(await visible(excludedAsset), false);
      await assert.rejects(() => page(child, child, { at: point }));
      const copy = await page(child, child);
      assert.equal(copy.turns[0].transcript.items.filter((i) => i.text === partial).length, 1);
      const context = await readSegmentContextEstimate(db, t, child, {
        provider: "fixture",
        modelId: "fixture",
      });
      assert(context.estimatedTokens > 0);
      const grand = randomUUID(),
        newPoint = copy.turns[0].transcript.items.find((i) => i.text === partial).historyCursor;
      await db
        .transaction()
        .execute((tx) =>
          mutations.fork(tx, t, child, grand, { position: newPoint }, randomUUID(), "second"),
        );
      await db.transaction().execute((tx) => mutations.retire(tx, t, s));
      await pool.query("update fork_gc set not_before=now() where tenant_id=$1", [t]);
      while ((await pool.query("select collect_flow_batch($1) more", [t])).rows[0].more) {}
      for (const id of [child, grand]) {
        assert.equal(
          (await page(id, id)).turns[0].transcript.items.filter((i) => i.text === partial).length,
          1,
        );
        const context = await reader.contextPrefix(t, id);
        assert.equal(
          context.filter((r) => JSON.stringify(r.entry.model).includes(partial)).length,
          1,
        );
      }
      const memory = new MemoryStorage(),
        models = createModels(),
        fake = fauxProvider({ tokensPerSecond: 0 });
      await reader.hydrate(t, grand, memory);
      models.setProvider(fake.provider);
      let sampled;
      fake.setResponses([
        (request) => {
          sampled = request.messages;
          return fauxAssistantMessage("Done");
        },
      ]);
      const harness = await Harness.open(memory, { models, registry: createRegistry() }, ctx);
      try {
        const conversation = await harness.root(ctx),
          model = fake.getModel();
        await conversation.configure(
          { model: { provider: model.provider, modelId: model.id } },
          ctx,
        );
        await conversation.submit(
          { type: "input", content: "Continue", requestId: randomUUID() },
          ctx,
        );
        await conversation.waitForIdle(ctx);
        assert.equal(
          sampled?.filter(
            (m) => m.role === "assistant" && JSON.stringify(m.content).includes(partial),
          ).length,
          1,
        );
      } finally {
        await harness.close(ctx);
      }
      // Keep a proposal and its result on different pages, including many
      // distinct records from one native commit.
      const many = randomUUID(),
        input = randomUUID();
      await pool.query("insert into flows(tenant_id,flow_id) values($1,$2)", [t, many]);
      await pool.query(
        "insert into sessions(tenant_id,id,flow_id,family_id,agent_name) values($1,$2,$2,$2,'root')",
        [t, many],
      );
      await pool.query(
        `insert into messages(tenant_id,flow_id,entry_id,commit_seq,ordinal,role,content,source_topic,source_partition,source_offset,source_generation)
      values($1,$2,6,1,0,'user',message_history_content($3,$4,$5),$6,0,200,1)`,
        [
          t,
          many,
          JSON.stringify(opening),
          input,
          { initial: true, source: "user", position: 1, acceptedAt: now },
          source,
        ],
      );
      const frames = Array.from({ length: 70 }, (_, i) => {
        const msg = {
          role: "assistant",
          content:
            i === 0
              ? [{ type: "toolCall", name: "bash", id: "original", arguments: { command: "pwd" } }]
              : [{ type: "text", text: "progress " + i }],
          timestamp: 10,
          stopReason: "toolUse",
        };
        if (i === 69)
          Object.assign(msg, {
            role: "toolResult",
            toolName: "bash",
            toolCallId: "original",
            content: [{ type: "text", text: "/workspace" }],
          });
        return {
          id: i + 10,
          ordinal: i,
          role: msg.role,
          task: i === 69 ? 101 : null,
          proposal: i === 69 ? 10 : null,
          content: JSON.stringify({
            id: i + 10,
            conversationId: 1,
            kind: i === 69 ? "pi.tool-result" : "pi.assistant",
            ...(i === 69 ? { byTaskId: 101 } : {}),
            model: [msg],
          }),
        };
      });
      await pool.query(
        `insert into messages(tenant_id,flow_id,entry_id,commit_seq,ordinal,role,content,tool_task_id,assistant_entry_id,source_topic,source_partition,source_offset,display_through,source_generation)
      select $1,$2,r.id,2,r.ordinal,r.role,r.content,r.task,r.proposal,$4,0,201,201,1
      from jsonb_to_recordset($3::jsonb) r(id bigint,ordinal int,role text,content text,task bigint,proposal bigint)`,
        [t, many, JSON.stringify(frames), source],
      );
      const latest = await page(many, many),
        previous = await page(many, many, { before: latest.history.before });
      assert(latest.history.hasBefore && !previous.history.hasBefore);
      const newer = await page(many, many, { after: previous.history.after });
      assert.deepEqual(newer.history.after, latest.history.after);
      const items = [previous, latest].flatMap((p) => p.turns.flatMap((g) => g.transcript.items));
      assert.equal(new Set(items.map((i) => i.historyCursor)).size, items.length);
      const bash = items.find((i) => i.kind === "tool");
      assert.equal(bash.toolName, "bash");
      assert.deepEqual(bash.input, { command: "pwd" });
      assert(JSON.stringify(bash).includes("/workspace"));
    } finally {
      await Promise.all([reader.db.destroy(), db.destroy(), kafka.close()]);
    }
  },
  120000,
);
