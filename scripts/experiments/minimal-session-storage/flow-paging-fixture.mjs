import { installSessionTables } from "./segment-schema.mjs";
// The public application reads control metadata and candidate history in the same snapshot.
import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { preview } from "vite";
import pg from "pg";
import { createDatabase, runMigrations } from "@pi-cloud/database";
import {
  createPrivateTenant,
  ControlPlaneStore,
} from "../../../packages/control-plane/src/index.ts";
import { openPageApi } from "./flow-page-api.mjs";
import { PiCloudApi } from "../../../packages/web-ui/src/api.ts";
import { withChromePage } from "../../lib/chrome-cdp.mjs";
import {
  ForkStorage,
  installForkTables,
  installForkAttachmentChecks,
  setForkLayout,
} from "./fork-storage.mjs";
import { installFlowHistory } from "./flow-history.mjs";
import { installBashIntentLog, setBashLogReader } from "./bash-intent-log.mjs";
import { normalRootProjection } from "./normal-root-projection.mjs";

export async function installPagingProjection(db) {
  await installSessionTables(db);
  await db.query(`   create function fixture_run(f uuid,n integer) returns uuid language sql immutable as $$
      select overlay(overlay(md5(f::text||n) placing '4' from 13 for 1) placing '8' from 17 for 1)::uuid
   $$;
`);
  const topic = "flow-pages",
    partitions = 32;
  const projector = normalRootProjection(
    db,
    topic,
    () => assert.fail(),
    () => assert.fail(),
    undefined,
    { partitions },
  );
  await projector.view.install();
  return projector;
}

export async function withPagingFixture(
  url,
  tenantId,
  work,
  { ioTiming = false, liveStream = false, bashLogStudy = false, segments = false } = {},
) {
  const meta = createDatabase({ connectionString: url, maxConnections: 5 });
  const db = new pg.Pool({
    application_name: "flow-projector",
    connectionString: url,
    options:
      "-c search_path=flow_study" +
      (ioTiming ? " -c track_io_timing=on -c track_wal_io_timing=on" : "") +
      (liveStream ? " -c track_functions=all" : ""),
    max: 12,
  });
  const readDsn = new URL(url);
  readDsn.searchParams.set("application_name", "flow-page");
  readDsn.searchParams.set(
    "options",
    "-c search_path=flow_web,flow_study,public" + (ioTiming ? " -c track_io_timing=on" : ""),
  );
  let app, web;
  try {
    await runMigrations(meta, "up");
    let first = true;
    const tenant = await createPrivateTenant(meta, {
      slug: "flow-page",
      ownerDisplayName: "Fixture",
      idGenerator: () => {
        if (first) {
          first = false;
          return tenantId;
        }
        return randomUUID();
      },
      initialModel: { provider: "openai-codex", modelId: "gpt-6-luna" },
    });
    const store = new ControlPlaneStore({ database: meta, ...tenant });
    const proj = await store.createProject({ name: "Flow paging", source: { kind: "empty" } });
    const windows = [];
    for (const title of ["Origin", "Left", "Right", "Empty", "Live"]) {
      windows.push(
        (await store.createSession(proj.projectId, proj.workspaceId, title, "elastic")).sessionId,
      );
    }
    const [root, left, right, empty, live] = windows;
    await db.query("create schema flow_study; create schema flow_web");
    const projector = await installPagingProjection(db);
    const topic = "flow-pages";
    await db.query("create view flow_web.sessions as select * from public.sessions");
    const directory = segments ? new ForkStorage(db) : null;
    if (directory) {
      await installForkTables(db);
      await setForkLayout(db, true, false);
      await installForkAttachmentChecks(db);
    } else await installFlowHistory(db, true, false, "base");
    if (bashLogStudy) {
      await installBashIntentLog(db);
      await setBashLogReader(db, false);
    }
    const f = segments ? root : randomUUID(),
      lf = segments ? left : randomUUID(),
      rf = segments ? right : randomUUID();
    if (directory) await directory.register(tenantId, [root]);
    else
      await db.query("insert into sessions(id,tenant_id,flow_id) values($1,$2,$3)", [
        root,
        tenantId,
        f,
      ]);
    async function seed(flow, length, base, label, entryOffset = 0) {
      await db.query(
        `insert into runs(id,tenant_id,session_id,${segments ? "" : "prev_run_id,"}mailbox_position,initial_input,model_ref,idempotency_key,state,history_head,output_display_seq)
    select fixture_run($1::uuid,n),$2::uuid,$1::uuid,${segments ? "" : "case when n=1 then $5::uuid else fixture_run($1::uuid,n-1) end,"}n,$4::text||':'||n,'fixture',fixture_run($1::uuid,n),'completed','{"floor":1,"nextId":2}',n
    from generate_series(1,$3::int)n`,
        [flow, tenantId, length, label, ...(segments ? [] : [base])],
      );
      await db.query(
        `insert into messages(tenant_id,pi_session_id,entry_id,conversation_id,run_id,role,content,commit_seq,ordinal)
    select $1::uuid,$2::uuid,n+$5::int,1,fixture_run($2::uuid,n),'assistant',
    json_build_object('id',n+$5::int,'kind','pi.assistant','model',json_build_array(json_build_object('role','assistant','content',json_build_array(json_build_object('type','text','text',$4::text||':'||n||' '||repeat('abcd',256))),'stopReason','stop','timestamp',1)))::text,n,0
    from generate_series(1,$3::int)n`,
        [tenantId, flow, length, label, entryOffset],
      );
    }
    async function at(flow, n) {
      return (await db.query("select fixture_run($1::uuid,$2::int) id", [flow, n])).rows[0].id;
    }
    async function fork(s, at, dest, flow) {
      if (directory) {
        const target = (
          await db.query("select entry_id from messages where run_id=$1 and role='assistant'", [at])
        ).rows[0].entry_id;
        assert(
          (
            await db.query("select fork_web_window($1,$2,$3,$4,$5,$6,$7) ok", [
              tenantId,
              s,
              at,
              target,
              dest,
              randomUUID(),
              "fixture",
            ])
          ).rows[0].ok,
        );
        return;
      }
      await db.query("select flow_fork($1,$2,$3,$4,$5)", [tenantId, s, at, dest, flow]);
    }
    await seed(f, 100000, null, "root");
    const b = await at(f, 99980);
    await fork(root, b, left, lf);
    await seed(lf, 12, b, "left", segments ? 100000 : 0);
    const c = await at(lf, 4);
    await fork(left, c, right, rf);
    await seed(rf, 4, c, "right", segments ? 100100 : 0);
    await fork(left, b, empty, randomUUID());
    if (directory) {
      await directory.retire(tenantId, root);
      await directory.collect(tenantId);
    } else {
      const job = (await db.query("select flow_detach($1,$2,$3,null) job", [tenantId, root, f]))
        .rows[0].job;
      assert.equal((await db.query("select flow_collect($1,256) n", [job])).rows[0].n, 20);
    }
    await meta
      .updateTable("sessions")
      .set({ pruned_at: new Date() })
      .where("id", "=", root)
      .execute();
    await db.query("analyze runs;analyze sessions;analyze messages");
    app = await openPageApi(
      url,
      readDsn.href,
      true,
      undefined,
      undefined,
      liveStream,
      segments ? "flow_study" : false,
    );
    const { origin } = app;
    const token = tenant.credential.token;
    const api = new PiCloudApi((path, opts) => fetch(new URL(path, origin), opts), token);
    async function page(id, query = {}) {
      return api.getConversation(id, query);
    }
    const latest = await page(right);
    assert.equal(latest.turns.at(-1)?.prompt, "right:4");
    assert.equal((await page(empty)).turns.at(-1)?.prompt, "root:99980");
    const expectedRight = Array.from({ length: 4 }, (_, n) => "right:" + (4 - n)).concat(
      Array.from({ length: 4 }, (_, n) => "left:" + (4 - n)),
      Array.from({ length: 240 }, (_, n) => "root:" + (99980 - n)),
    );
    let cursor,
      collected = [];
    for (let i = 0; i < 3; i++) {
      const p = i ? await page(right, { before: cursor }) : latest;
      assert(p.history.hasBefore);
      cursor = p.history.before;
      for (const turn of [...p.turns].reverse()) {
        if (turn.prompt) collected.push(turn.prompt);
        const marker = JSON.stringify(turn.transcript);
        if (turn.transcript?.items.length && turn.prompt)
          assert(marker.includes(turn.prompt + " "), "Missing associated body for " + turn.prompt);
      }
    }
    assert.deepEqual(collected, expectedRight.slice(0, collected.length));
    assert(collected.length >= 80);
    const status = async (id, params = {}) =>
      (
        await fetch(origin + "/v1/conversations/" + id + "?" + new URLSearchParams(params), {
          headers: { authorization: "Bearer " + token },
        })
      ).status;
    assert.equal(await status(left, { before: cursor }), 400);
    assert.equal(await status(root), 404);
    assert.equal(await status(right, { turnId: await at(lf, 12) }), 404);
    const forged = JSON.parse(Buffer.from(cursor, "base64url").toString());
    forged.storageId = randomUUID();
    assert.equal(
      await status(right, { before: Buffer.from(JSON.stringify(forged)).toString("base64url") }),
      404,
    );
    // Follow the frontend's forward cursor back toward the newest message.
    await app.profile(token, right, latest.history.before);
    const older = await page(right, { before: latest.history.before });
    const forward = await page(right, { after: older.history.after });
    assert.deepEqual(
      forward.turns.map((t) => t.turnId),
      latest.turns.map((t) => t.turnId),
    );
    const beforeCut = latest.history.after,
      nextBase = await at(f, 99970);
    if (directory)
      await directory.retire(tenantId, right, { run: nextBase, entry: 99970, lane: 1 });
    else await db.query("select flow_detach($1,$2,$3,$4)", [tenantId, right, rf, nextBase]);
    assert.equal(await status(right, { before: beforeCut }), 404);
    assert.equal((await page(right)).turns.at(-1).prompt, "root:99970");
    console.log(
      JSON.stringify({
        phase: "http-lineage",
        checkedHeaders: collected.length,
        sourceDeleted: true,
        cutAcrossFlows: true,
        forwardCursor: true,
      }),
    );
    web = await preview({
      configFile: false,
      root: "packages/web-ui",
      preview: {
        port: 0,
        host: "127.0.0.1",
        proxy: { "/v1": { target: origin, headers: { authorization: "Bearer " + token } } },
      },
      plugins: [
        {
          name: "flow-page-ui-config",
          configurePreviewServer(v) {
            v.middlewares.use((req, res, next) => {
              if (req.url !== "/ui-config.json") return next();
              const base = "http://127.0.0.1:" + v.httpServer.address().port;
              res.setHeader("content-type", "application/json");
              res.end(
                JSON.stringify({
                  productUrl: base,
                  adminUrl: base,
                  managementUrls: {
                    providerGateway: "",
                    grafana: "",
                    prometheus: "",
                    alertmanager: "",
                    jaeger: "",
                  },
                }),
              );
            });
          },
        },
      ],
    });
    await withChromePage({ profilePrefix: "pma-flow-pages-" }, async (chrome) => {
      const address = "http://127.0.0.1:" + web.httpServer.address().port + "/?session=" + left;
      let olderResponses = 0,
        errors = [];
      chrome.onNetworkEvent((method, msg) => {
        if (
          method === "Network.responseReceived" &&
          msg.response.url.includes("/v1/conversations/" + left + "?before=")
        ) {
          if (msg.response.status === 200) olderResponses++;
          else errors.push(msg.response.status);
        }
      });
      async function scroll() {
        await chrome.evaluate(
          "(()=>{const p=document.querySelector('.product-chat-scroll');p.dispatchEvent(new WheelEvent('wheel',{deltaY:-8000,bubbles:true}));p.scrollTop=0;p.dispatchEvent(new Event('scroll'));})()",
        );
      }
      await chrome.navigate(address);
      await chrome.waitFor("document.body.innerText.includes('left:12')", 30000);
      await scroll();
      await chrome.waitFor(
        "Number(document.querySelector('.product-chat-scroll')?.dataset.historyPages)>1",
      );
      assert(olderResponses > 0);
      await work({
        db,
        directory,
        projector,
        topic,
        windows: [left, right, empty],
        live,
        page,
        scroll,
        chrome,
        address,
        physicalRoot: f,
        createScrollWindow: async (title) =>
          (await store.createSession(proj.projectId, proj.workspaceId, title, "elastic")).sessionId,
        capture: (id, q) => app.capture(token, id, q),
        publishFrame: app.publishFrame,
        resetTail: app.resetTail,
        dependencyProbe: app.dependencyProbe,
        flushStats: app.flushStats,
        sqlCpu: (id, q) => app.sqlCpu(token, id, q),
        browserReads: () => olderResponses,
        errors,
      });
      assert.deepEqual(errors, []);
    });
  } finally {
    try {
      await web?.close();
      await app?.close();
    } finally {
      await Promise.all([meta.destroy(), db.end()]);
    }
  }
}
if (import.meta.main) {
  const url = process.env.PI_CLOUD_POSTGRES_INTEGRATION_URL;
  assert(url && new URL(url).hostname === "127.0.0.1");
  await withPagingFixture(url, randomUUID(), async () => {});
}

// These tests install just the selected history schema alongside a shared
// public control fixture. Apply the same public Fork metadata as the matched installer.
export async function installPositionTestMetadata(pool, web) {
  if (!/^[a-z0-9_]+$/.test(web)) throw Error("Invalid fixture namespace");
  const c = await pool.connect();
  try {
    await c.query("begin");
    await c.query("select pg_advisory_xact_lock(379052,1)");
    if (
      !(
        await c.query(
          "select from pg_attribute where attrelid='public.sessions'::regclass and attname='conversation_fork_position' and not attisdropped",
        )
      ).rowCount
    ) {
      const { installPublicPositionMetadata } =
        await import("../../serving/independent-session/migrate.mjs");
      await installPublicPositionMetadata(c);
    }
    await c.query("create or replace view " + web + ".sessions as select * from public.sessions");
    await c.query("commit");
  } catch (e) {
    await c.query("rollback");
    throw e;
  } finally {
    c.release();
  }
}
