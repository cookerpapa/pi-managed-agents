// Run with a matched v37 control image, an isolated PG URL and RF3 brokers.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import pg from "pg";
import { it } from "vitest";
import { Admin } from "@platformatic/kafka";
import { KafkaWorkerProducer } from "@pi-cloud/event-log";
import { ExecutionLogTopic } from "../../../packages/runtime-core/src/execution-log-topic.ts";
import { migrateHistoricalFixture as migrate } from "../../serving/independent-session/migrate.mjs";
import { KafkaDraftLog } from "./kafka-draft-log.mjs";
import { encodeWorkspaceFact, decodeWorkspaceFact } from "./workspace-operations.mjs";
const image = process.env.PI_CLOUD_TEST_V37_IMAGE,
  endpoint = process.env.PI_CLOUD_POSTGRES_INTEGRATION_URL,
  brokers = process.env.PI_CLOUD_KAFKA_INTEGRATION_BROKERS?.split(",");
it.skipIf(!image || !endpoint || !brokers)(
  "retires exactly the previous wire prefix without moving retained positions",
  async () => {
    const topic = "pma.segment.cut." + randomUUID(),
      name = "turn_cut_" + randomUUID().replaceAll("-", "");
    const isolated = new URL(endpoint);
    isolated.pathname = "/" + name;
    const pgAdmin = new pg.Client({ connectionString: endpoint });
    await pgAdmin.connect();
    const db = new pg.Client({ connectionString: isolated.href });
    const config = { url: isolated.href, topic, partitions: 2, brokers };
    const source = new ExecutionLogTopic(
      { ...config, replicas: 3, independentSessionLog: true, clientId: "turn-upgrade" },
      7 * 24 * 60 * 60 * 1000,
    );
    const inspect = new Admin({
      bootstrapBrokers: brokers,
      clientId: "turn-upgrade-bounds",
      autocreateTopics: false,
    });
    const producer = new KafkaWorkerProducer({
      ...config,
      clientId: "turn-upgrade-fixture",
      independentSessionLog: true,
    });
    let journal;
    const bounds = async (timestamp) => {
      const [t] = await inspect.listOffsets({
        topics: [
          {
            name: topic,
            partitions: [0, 1].map((partitionIndex) => ({ partitionIndex, timestamp })),
          },
        ],
      });
      return t.partitions
        .toSorted((a, b) => a.partitionIndex - b.partitionIndex)
        .map((p) => p.offset);
    };
    try {
      await pgAdmin.query("create database " + name);
      await db.connect();
      execFileSync("docker", [
        "run",
        "--rm",
        "--network",
        "host",
        "--entrypoint",
        "node",
        image,
        "--import",
        "tsx",
        "--input-type=module",
        "-e",
        'import {migrateHistoricalFixture as migrate} from "./scripts/serving/independent-session/migrate.mjs";await migrate(' +
          JSON.stringify(config) +
          ")",
      ]);
      assert.equal(
        (await db.query("select version from pma_segments.installation")).rows[0].version,
        37,
      );
      const sessionId = randomUUID(),
        turnId = randomUUID(),
        tenantId = randomUUID();
      const fact = {
        kind: "work_finished",
        factId: randomUUID(),
        scope: {
          tenantId,
          sessionId,
          piSessionId: sessionId,
          turnId,
          runId: turnId,
          writerId: randomUUID(),
          fencingToken: 1,
        },
        occurredAt: new Date().toISOString(),
        agentId: "root",
        baseSequence: 0,
        nativeSequence: 0,
        terminal: { type: "turn.completed", payload: { stopReason: "stop" } },
      };
      await source.start();
      await producer.start();
      const identity = await source.identity();
      for (const partition of [0, 1, 1])
        await producer.append(partition, {
          sessionId,
          factId: fact.factId,
          value: JSON.stringify(fact),
        });
      const high = await bounds(-1n);
      assert.deepEqual(high, [1n, 2n]);
      await db.query("insert into pma_segments.flows(tenant_id,flow_id) values($1,$2)", [
        tenantId,
        sessionId,
      ]);
      await db.query(
        "insert into pma_segments.messages(tenant_id,pi_session_id,role,content,sealed_writer_id,source_topic,source_partition,source_offset,display_through) values($1,$2,'pma.writer-seal',$3,$4,$5,0,0,1)",
        [
          tenantId,
          sessionId,
          JSON.stringify({
            sealId: fact.factId,
            sessionId,
            fencingToken: 1,
            outcome: "completed",
            nativeSequence: 0,
            terminal: fact.terminal,
          }),
          fact.scope.writerId,
          topic,
        ],
      );
      // Old GC may remove all high message rows, while the control observer still
      // records a position. A shorter or recreated source cannot be trimmed.
      await db.query("insert into pma_segments.control_seal_positions values($1,0,$2)", [
        topic,
        String(high[0]),
      ]);
      await assert.rejects(migrate(config), /broker ends before retained history/);
      assert.deepEqual(await bounds(-2n), [0n, 0n]);
      await db.query("delete from pma_segments.control_seal_positions where topic=$1", [topic]);
      // Kafka already applied DeleteRecords when this final PG write fails.
      // The old installation must remain retryable at exactly that broker floor.
      await db.query(`create function public.refuse_test_cut() returns trigger language plpgsql as $$
        begin raise exception 'injected loss before wire installation commit'; end $$;
        create trigger refuse_test_cut before update on pma_segments.installation for each row when(new.version=38)
        execute function public.refuse_test_cut()`);
      await assert.rejects(migrate(config), /injected loss before wire installation commit/);
      assert.deepEqual(await bounds(-2n), high);
      assert.equal(
        (await db.query("select version from pma_segments.installation")).rows[0].version,
        37,
      );
      await db.query(
        "drop trigger refuse_test_cut on pma_segments.installation; drop function public.refuse_test_cut()",
      );
      await migrate(config);
      await migrate(config);
      assert.deepEqual(await bounds(-2n), high);
      assert.deepEqual(await bounds(-1n), high);
      assert.equal(await source.identity(), identity);
      const {
        rows: [row],
      } = await db.query(
        "select version,to_regclass('public.run_skill_catalogs') is null as removed, m.source_offset from pma_segments.installation,pma_segments.messages m where sealed_writer_id=$1",
        [fact.scope.writerId],
      );
      assert.deepEqual(row, { version: 38, removed: true, source_offset: "0" });
      journal = await KafkaDraftLog.start(source, { ...config, replicas: 3 });
      for (const [partition, end] of high.entries()) {
        const log = await journal.open({
          partition,
          sourceLow: end,
          current: () => true,
          canWrite: () => false,
          commit: () => assert.fail("Read opened a producer transaction"),
          onError: () => {},
        });
        try {
          assert.equal(log.restoredThrough, end - 1n);
          assert.equal(log.restoredBlocks, 0);
        } finally {
          await log.close();
        }
      }
      const value = encodeWorkspaceFact(fact);
      assert.throws(() => decodeWorkspaceFact(Buffer.from(JSON.stringify(fact))));
      await producer.append(1, { sessionId, factId: fact.factId, value });
      assert.deepEqual(await bounds(-1n), [1n, 3n]);
    } finally {
      await Promise.allSettled([db.end(), source.close(), producer.close(), journal?.close()]);
      await inspect
        .deleteTopics({ topics: [topic, ...(journal ? [journal.name] : [])] })
        .catch(() => {});
      await inspect.close();
      await pgAdmin.query("drop database if exists " + name + " with (force)");
      await pgAdmin.end();
    }
  },
  120000,
);
