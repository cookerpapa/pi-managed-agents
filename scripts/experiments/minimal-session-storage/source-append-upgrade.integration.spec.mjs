import { randomUUID } from "node:crypto";
import pg from "pg";
import { createDatabase } from "@pi-cloud/database";
import { createPrivateTenant } from "../../../packages/control-plane/src/tenant-administration.ts";
import { expect, it } from "vitest";
import { migrate } from "../../serving/independent-session/migrate.mjs";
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
      session = randomUUID(),
      turn = randomUUID();
    try {
      const config = { url: url.href, topic, partitions: 1 };
      await migrate(config);
      const { tenantId: tenant } = await createPrivateTenant(db, {
        slug: "append-upgrade",
        ownerDisplayName: "Fixture",
      });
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
