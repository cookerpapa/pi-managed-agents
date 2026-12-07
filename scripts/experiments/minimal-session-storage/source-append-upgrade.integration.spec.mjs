import { ControlPlaneStore } from "../../../packages/control-plane/src/control-plane-store.ts";
import { readSessionCompaction } from "../../../packages/control-plane/src/session-compaction-read.ts";
import { randomUUID } from "node:crypto";
import pg from "pg";
import { createDatabase } from "@pi-cloud/database";
import { createPrivateTenant } from "../../../packages/control-plane/src/tenant-administration.ts";
import { expect, it } from "vitest";
import { migrateHistoricalFixture as migrate } from "../../serving/independent-session/migrate.mjs";
import { paths } from "../../serving/independent-session/config.mjs";
import { ForkStorage } from "./fork-storage.mjs";
import { restoreReferenceAppend } from "./projection-window-profile.mjs";

const endpoint = process.env.PI_CLOUD_POSTGRES_INTEGRATION_URL;
it.skipIf(!endpoint)(
  "upgrades the live append function in place and preserves native replay and conflict results",
  async () => {
    const admin = new pg.Client({ connectionString: endpoint });
    const name = "append_upgrade_" + randomUUID().replaceAll("-", "");
    const url = new URL(endpoint);
    url.pathname = "/" + name;
    const topic = "pma.segment.append-upgrade";
    await admin.connect();
    try {
      await admin.query("create database " + name);
    } catch (error) {
      await admin.end();
      throw error;
    }
    const pool = new pg.Pool({ connectionString: paths(url.href).write }),
      store = new ForkStorage(pool);
    const db = createDatabase({ connectionString: url.href }),
      turn = randomUUID();
    try {
      const config = { url: url.href, topic, partitions: 1 };
      await migrate(config);
      const account = await createPrivateTenant(db, {
        slug: "append-upgrade",
        ownerDisplayName: "Fixture",
      });
      const { tenantId: tenant } = account,
        control = new ControlPlaneStore({ database: db, ...account });
      const project = await control.createProject({
        name: "Compact upgrade",
        source: { kind: "empty" },
      });
      const { sessionId: session } = await control.createSession(
        project.projectId,
        project.workspaceId,
        "Receipt",
        "elastic",
      );
      await store.register(tenant, [session]);
      await pool.query(
        "update sessions set desired_model='{}'::jsonb where tenant_id=$1 and id=$2",
        [tenant, session],
      );
      await pool.query(
        `insert into turns(id,tenant_id,session_id,mailbox_position,idempotency_key,initial_input,state)
      values($1,$2,$3,1,$4,'owned fixture','queued')`,
        [turn, tenant, session, randomUUID()],
      );
      const identity = async () =>
        (
          await pool.query(`select p.oid::text as id,p.xmin::text as version,l.lanname as language
      from pg_proc p join pg_language l on l.oid=p.prolang
      where p.oid='append_source_messages(uuid,uuid,uuid,bigint,text,text,int,bigint)'::regprocedure`)
        ).rows[0];
      await restoreReferenceAppend(pool);
      const old = await identity();
      const rows = [
        {
          id: 11,
          conversation: 1,
          role: "assistant",
          content: "original",
          ordinal: 0,
          display_through: 3,
        },
        {
          id: 12,
          conversation: 1,
          role: "assistant",
          content: "another",
          ordinal: 1,
          display_through: 4,
        },
      ];
      const append = async (items) =>
        (
          await pool.query("select * from append_source_messages($1,$2,$3,1,$4,$5,0,17)", [
            tenant,
            session,
            turn,
            JSON.stringify(items),
            topic,
          ])
        ).rows;
      expect(await append(rows)).toHaveLength(2);
      await migrate(config);
      const next = await identity();
      expect(next.id).toBe(old.id);
      expect(next.language).toBe("plpgsql");
      await migrate(config);
      expect(await identity()).toEqual(next);
      expect(await append(rows)).toHaveLength(2);
      expect(await append([{ ...rows[0], content: "conflict" }])).toHaveLength(0);
      const saved = await pool.query(
        "select entry_id,content,source_offset,display_through from messages where run_id=$1 order by ordinal",
        [turn],
      );
      expect(
        saved.rows.map((r) => [
          Number(r.entry_id),
          r.content,
          Number(r.source_offset),
          Number(r.display_through),
        ]),
      ).toEqual([
        [11, "original", 17, 3],
        [12, "another", 17, 4],
      ]);
      // A v20 installation retains the marker in the native body. Backfill it
      // before any Worker consults the sparse index on the matched schema.
      await pool.query(
        `update messages set content=jsonb_build_object('id',entry_id,'conversationId',1,
        'kind',case when entry_id=12 then 'pi.compaction' else 'pi.user' end)::text where run_id=$1`,
        [turn],
      );
      await pool.query(
        "update messages set content=jsonb_set(content::jsonb,'{head}','11')::text where entry_id=12 and run_id=$1",
        [turn],
      );
      await pool.query("update turns set state='completed',settled_at=now() where id=$1", [turn]);
      // This fixture rewinds the installation marker to a pre-v23 layout.
      await pool.query("create table native_inbox_payloads(items jsonb)");
      await pool.query(
        "alter table turns add column history_head jsonb,add column native_work_handoff jsonb",
      );
      await pool.query("update installation set version=20");
      await migrate(config);
      expect(
        (
          await pool.query(
            "select entry_id::int id,context_head::int head from messages where context_head is not null and run_id=$1",
            [turn],
          )
        ).rows,
      ).toEqual([{ id: 12, head: 11 }]);
      const command = randomUUID();
      await pool.query("alter table turns add column root_compacts jsonb");
      await pool.query(
        `insert into messages(tenant_id,pi_session_id,run_id,conversation_id,commit_seq,ordinal,compact_request_id,role,content,source_topic,source_partition,source_offset)
        values ($1,$2,$3,1,3,0,$4,'pma.compact-request',$5,$6,0,19)`,
        [
          tenant,
          session,
          turn,
          command,
          JSON.stringify({
            requestId: command,
            runId: turn,
            taskId: 20,
            requestedAt: new Date(0).toISOString(),
            fingerprint: "fixture",
          }),
          topic,
        ],
      );
      await pool.query("update turns set root_compacts=$2::jsonb where id=$1", [
        turn,
        JSON.stringify({
          seq: 6,
          tasks: {
            20: {
              kind: "pi.compaction",
              state: {
                status: "terminal",
                outcome: { status: "completed", result: { submissionId: 23 } },
              },
            },
          },
          submissions: { 23: { status: "done", entry: 24 } },
        }),
      ]);
      // This fixture rewinds the installation marker to a pre-v23 layout.
      await pool.query("create table native_inbox_payloads(items jsonb)");
      await pool.query(
        "alter table turns add column history_head jsonb,add column native_work_handoff jsonb",
      );
      await pool.query("update installation set version=21");
      await migrate(config);
      await migrate(config);
      const retired = await pool.query(
        "select from pg_attribute where attrelid='turns'::regclass and attname='root_compacts' and not attisdropped",
      );
      expect(retired.rowCount).toBe(0);
      const observed = await pool.query(
        "select role,source_offset,commit_seq,content from messages where compact_task_id=20 and run_id=$1 order by role",
        [turn],
      );
      expect(
        observed.rows.map((r) => [
          r.role,
          r.source_offset,
          r.commit_seq,
          JSON.parse(r.content).seq,
          JSON.parse(r.content).record.state?.outcome?.result?.submissionId ??
            JSON.parse(r.content).record.entry,
        ]),
      ).toEqual([
        ["pma.compact-submission", null, null, 6, 24],
        ["pma.compact-task", null, null, 6, 23],
      ]);
      expect(await readSessionCompaction(store.db, tenant, session, command)).toMatchObject({
        commandId: command,
        turnId: turn,
        runId: turn,
        state: "applied",
        nativeSequence: 6,
      });
    } finally {
      await db.destroy();
      await store.db.destroy();
      try {
        await admin.query("drop database " + name);
      } finally {
        await admin.end();
      }
    }
  },
  120000,
);
