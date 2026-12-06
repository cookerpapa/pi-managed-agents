import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";

export async function checkDirectoryRecoveryUpgrade({ c, identity, owner, migrate }) {
  const id = randomUUID();
  await c.query("insert into flows(tenant_id,flow_id) values($1,$2)", [identity.tenantId, id]);
  await c.query(
    `insert into sessions(tenant_id,id,flow_id,family_id,agent_name,desired_workspace,workspace_directory_missing)
    values($1,$2,$2,$2,'root','{"cwd":"/workspace/old"}',true)`,
    [identity.tenantId, id],
  );
  await c.query(
    "update public.supervisor_connections set state='expired',close_reason='heartbeat_timeout',closed_at=clock_timestamp() where worker_id=$1 and state='active'",
    [owner],
  );
  assert.equal(migrate("cwd-v62"), "0");
  const {
    rows: [row],
  } = await c.query(
    "select working_directory,workspace_directory_missing from public.sessions where id=$1",
    [id],
  );
  assert.deepEqual(row, { working_directory: null, workspace_directory_missing: true });
  assert.equal(
    (
      await c.query(`select from pg_attribute where attrelid='pma_segments.sessions'::regclass
    and attname='workspace_directory_missing' and not attisdropped`)
    ).rowCount,
    0,
  );
}

export async function checkDirectoryRecovery({
  api,
  identity,
  project,
  pool,
  peer,
  fake,
  startWorker,
  until,
  claimedInput,
  handoff,
  removeDirectory,
  browser,
}) {
  const missing = "/workspace/src",
    replacement = "/workspace/recovered";
  const root = await api.listWorkspaceRootDirectory(project.workspaceId);
  assert.deepEqual(
    root.entries.map((entry) => entry.path),
    ["src", "recovered"],
  );
  assert.equal(root.sessionId, undefined);
  assert.deepEqual((await api.listWorkspaceRootDirectory(project.workspaceId, "src")).entries, []);
  await assert.rejects(
    api.listWorkspaceRootDirectory(project.workspaceId, "../"),
    (err) => err.status === 400,
  );
  const title = "Directory recovery";
  if (browser) await browser.create(title);
  const created = browser
    ? await until("directory selection saved in Chrome", async () =>
        (await api.listConversations()).conversations.find((row) => row.title === title),
      )
    : await api.createSession(
        project.projectId,
        project.workspaceId,
        title,
        "elastic",
        "standard",
        missing,
      );
  assert.equal(created.workingDirectory, missing);
  const { sessionId } = created;
  const first = await startWorker(0);
  const work = await claimedInput(
    sessionId,
    fake.prompt("missing_directory", { kind: "guest", rounds: 1 }),
    randomUUID(),
  );
  const grant = await until("missing-directory Tool grant", () =>
    peer.grants.find((g) => g.operation.scope.turnId === work.turnId),
  );
  const modelRequests = fake.metrics().diagnostics.requests;
  removeDirectory?.();
  await peer.reply(
    grant,
    [{ type: "text", text: "The working directory is missing. The Tool did not run." }],
    {
      code: "workspace_directory_missing",
      execution: "not_started",
      directory: missing,
    },
  );
  if (handoff) {
    await until("directory seal withheld after native receipt", () => {
      try {
        return JSON.parse(handoff.held(first)).terminal === "turn.failed";
      } catch {
        return false;
      }
    });
    await handoff.kill(first);
    await startWorker(1);
  }
  const session = await until("directory failure settled by control", async () => {
    const item = (await api.getConversation(sessionId)).session;
    return item.workingDirectoryMissing && item;
  });
  assert.equal(session.state, "failed");
  assert.equal(session.workingDirectory, null);
  assert.equal(session.previousWorkingDirectory, missing);
  assert.equal(
    fake.metrics().diagnostics.requests,
    modelRequests,
    "directory failure must not ask the model again",
  );
  const { rows } = await pool.query(
    `select role,source_offset from pma_segments.messages where flow_id=$1 and
   (content::jsonb#>>'{model,0,details,code}'='workspace_directory_missing' or
    content::jsonb#>>'{terminal,payload,code}'='workspace_directory_missing') order by source_offset`,
    [sessionId],
  );
  assert.deepEqual(
    rows.map((r) => r.role),
    ["toolResult", "pma.writer-seal"],
  );
  await assert.rejects(
    api.acceptTurn(sessionId, "Continue", randomUUID()),
    (err) => err.status === 409,
  );
  const mail = randomUUID();
  await pool.query(
    `insert into pma_segments.user_or_agent_messages(tenant_id,session_id,id,sender_id,source,mode,request_key,body,fingerprint)
    values($1,$2,$3,$2,'agent','follow_up',$3::uuid::text,$4,'test')`,
    [identity.tenantId, sessionId, mail, fake.prompt("recovered_directory")],
  );
  assert.equal(
    (
      await pool.query("select from pma_segments.open_next_session_turn($1,$2)", [
        identity.tenantId,
        sessionId,
      ])
    ).rowCount,
    0,
  );
  if (browser) await browser.reselect(sessionId, missing);
  else
    await api.rebindConversationWorkspace(
      sessionId,
      project.workspaceId,
      randomUUID(),
      replacement,
    );
  const resumed = await until("waiting input completed after rebind", async () => {
    const {
      rows: [row],
    } = await pool.query(
      `select t.workspace_grant from pma_segments.turns t join pma_segments.user_or_agent_messages m on m.turn_id=t.id
      where m.id=$1 and t.state='completed'`,
      [mail],
    );
    return row;
  });
  assert.equal(resumed.workspace_grant.cwd, replacement);
  assert.equal((await api.getConversation(sessionId)).session.workingDirectory, replacement);
  console.log(
    JSON.stringify({
      directoryRecovery: true,
      handoff: !!handoff,
      orderedToolResult: true,
      noSecondModelRequest: true,
      pausedUntilRebind: true,
      browser: !!browser,
    }),
  );
}

export function directoryRecoveryBrowser(origin, token) {
  const browse = async (visit) => {
    const { openNavigationBrowser } = await import("./delegation-navigation-browser.mjs");
    return openNavigationBrowser(origin, token, async (page, base) => {
      try {
        await visit(page, base);
      } catch (error) {
        const view =
          await page.evaluate(`JSON.stringify([...document.querySelectorAll('.product-workspace-modal input,.product-workspace-modal select,.product-rebind-modal select')]
          .map(e=>({type:e.type,value:e.value,checked:e.checked,index:e.selectedIndex})))`);
        throw Error("Directory browser controls at failure " + view, { cause: error });
      }
    });
  };
  async function choose(page, name) {
    const row = `[...document.querySelectorAll('.product-directory-entry-directory')].find(x=>x.querySelector('strong')?.textContent===${JSON.stringify(name)})`;
    await page.waitFor(row);
    await page.evaluate(`${row}.click()`);
    await page.evaluate(
      "document.querySelector('.product-directory-picker footer .product-primary-button').click()",
    );
    await page.waitFor("!document.querySelector('.product-directory-picker')");
  }
  return {
    create: (title) =>
      browse(async (page, base) => {
        await page.navigate(base);
        await page.waitFor("document.querySelector('.product-new-chat')");
        await page.evaluate("document.querySelector('.product-new-chat').click()");
        await page.waitFor("document.querySelector('.product-execution-mode-choice input')");
        await page.evaluate(
          "document.querySelector('.product-execution-mode-choice input').click()",
        );
        await page.waitFor(
          "document.querySelector('.product-progressive-options input:not([type])')",
        );
        await page.evaluate(`(() => {
        const input = document.querySelector('.product-progressive-options input:not([type])');
        Object.getOwnPropertyDescriptor(HTMLInputElement.prototype,'value').set.call(input,${JSON.stringify(title)});
        input.dispatchEvent(new Event('input',{bubbles:true}));
      })()`);
        await page.waitFor(
          "document.querySelector('.product-workspace-modal option[value=__new__]')?.parentElement.options.length > 1",
        );
        if (
          !(await page.evaluate(
            "Boolean(document.querySelector('.product-working-directory-choice button'))",
          ))
        ) {
          await page.evaluate(
            "document.querySelector('.product-workspace-modal option[value=__new__]').parentElement.focus()",
          );
          for (const type of ["keyDown", "keyUp"])
            await page.send("Input.dispatchKeyEvent", {
              type,
              key: "Home",
              code: "Home",
              windowsVirtualKeyCode: 36,
            });
        }
        await page.waitFor("document.querySelector('.product-working-directory-choice button')");
        await page.evaluate(
          "document.querySelector('.product-working-directory-choice button').click()",
        );
        await choose(page, "src");
        await page.waitFor(
          "document.querySelector('.product-workspace-modal button[type=submit]:not(:disabled)')",
        );
        await page.evaluate("document.querySelector('.product-workspace-modal').requestSubmit()");
        await page.waitFor("!document.querySelector('.product-workspace-modal')");
      }),
    reselect: (sessionId, old) =>
      browse(async (page, base) => {
        await page.navigate(base + "/?session=" + sessionId);
        await page.waitFor(
          old
            ? `document.querySelector('.product-workspace-missing-banner')?.textContent.includes(${JSON.stringify(old)})`
            : `/cloud development machine has failed|云端开发机已故障/.test(document.querySelector('.product-workspace-missing-banner')?.textContent ?? '')`,
        );
        await page.evaluate(
          "document.querySelector('.product-workspace-missing-banner button').click()",
        );
        await page.waitFor(
          "document.querySelector('.product-rebind-modal button[type=submit]:disabled')",
        );
        if (!old) {
          await page.waitFor(
            "document.querySelector('.product-rebind-modal select:not(:disabled)')?.options.length > 1",
          );
          await page.evaluate("document.querySelector('.product-rebind-modal select').focus()");
          for (const type of ["keyDown", "keyUp"])
            await page.send("Input.dispatchKeyEvent", {
              type,
              key: "ArrowDown",
              code: "ArrowDown",
              windowsVirtualKeyCode: 40,
            });
        }
        await page.waitFor(
          "document.querySelector('.product-rebind-modal .product-working-directory-choice button:not(:disabled)')",
        );
        await page.evaluate(
          "document.querySelector('.product-rebind-modal .product-working-directory-choice button').click()",
        );
        await page.waitFor(
          "document.querySelector('.product-directory-entry-directory')?.textContent.includes('recovered')",
        );
        assert.equal(
          await page.evaluate(
            "Boolean([...document.querySelectorAll('.product-directory-entry-directory')].find(x=>x.querySelector('strong').textContent==='src'))",
          ),
          false,
        );
        await choose(page, "recovered");
        await page.evaluate("document.querySelector('.product-rebind-modal').requestSubmit()");
        await page.waitFor(
          "!document.querySelector('.product-rebind-modal') && !document.querySelector('.product-workspace-missing-banner')",
        );
      }),
  };
}
