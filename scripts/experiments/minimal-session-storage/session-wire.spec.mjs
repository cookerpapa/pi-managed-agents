import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { it } from "vitest";
import { encodeWorkspaceFact, decodeWorkspaceFact } from "./workspace-operations.mjs";
import { nativeBashTrace, nativeBashFact } from "./native-bash-trace.mjs";
import { SessionDirectories } from "../../serving/independent-session/directories.mjs";

it("writes the Turn once and preserves Pi contents and physical operation identity", async () => {
  const turnId = randomUUID(),
    sessionId = randomUUID(),
    op = randomUUID(),
    scope = {
      tenantId: randomUUID(),
      sessionId,
      piSessionId: sessionId,
      turnId,
      writerId: randomUUID(),
      fencingToken: 7,
    };
  const commits = await nativeBashTrace(scope, undefined, { requestId: randomUUID() });
  let origins = 0;
  for (const commit of commits) {
    const fact = nativeBashFact(
      scope,
      commit,
      [],
      op,
      "pi-cloud.tool-replies.v4." + scope.writerId,
    );
    const encoded = encodeWorkspaceFact(fact),
      wire = JSON.parse(encoded);
    assert.equal(wire.scope.turnId, turnId);
    assert(!Object.hasOwn(wire.scope, "runId") && !Object.hasOwn(wire.scope, "piSessionId"));
    assert(wire.origins.every(Number.isSafeInteger));
    origins += wire.origins.length;
    for (const item of [...wire.tools, ...wire.display]) assert(!Object.hasOwn(item, "view"));
    assert.deepEqual(wire.commit, JSON.parse(JSON.stringify(commit)));
    const replay = decodeWorkspaceFact(Buffer.from(encoded)).fact;
    assert.deepEqual(replay.scope, scope);
    assert(!Object.hasOwn(replay.scope, "runId"));
    assert.deepEqual(replay.origins, fact.origins);
    assert(replay.origins.every((o) => !Object.hasOwn(o, "runId")));
    assert.throws(() => decodeWorkspaceFact(Buffer.from(JSON.stringify({ ...wire, scope }))));
  }
  assert(origins > 0);
  const seal = {
    kind: "work_finished",
    scope,
    factId: randomUUID(),
    agentId: "root",
    occurredAt: new Date().toISOString(),
    baseSequence: 0,
    nativeSequence: 0,
    terminal: { type: "turn.completed", payload: { stopReason: "stop" } },
  };
  assert.deepEqual(decodeWorkspaceFact(Buffer.from(encodeWorkspaceFact(seal))).fact, seal);
  assert.throws(() => encodeWorkspaceFact({ ...seal, scope: { ...scope, runId: randomUUID() } }));
});

it("applies the calling Session mutation reply before the next load with management notifications delayed", async () => {
  const actor = randomUUID(),
    session = randomUUID(),
    tenant = randomUUID();
  let visible = [],
    reads = 0;
  const pool = {
    async query(statement) {
      if (statement.includes("created_by_user_id as actor")) return { rows: [{ actor }] };
      reads++;
      return { rows: [{ skills: visible, connections: [] }] };
    },
  };
  const worker = {
    watchDirectories() {
      return () => {};
    },
  };
  const dirs = new SessionDirectories(pool, worker),
    handle = await dirs.open({ tenant_id: tenant, logical_id: session });
  try {
    assert.deepEqual((await handle.load()).skills, []);
    visible = [{ name: "triage", versionId: randomUUID() }];
    handle.hint({ scope: "skill:" + actor, minGeneration: 1 });
    assert.deepEqual((await handle.load()).skills, []);
    handle.hint({ scope: "skill:" + session, minGeneration: 1 });
    assert.deepEqual((await handle.load()).skills, visible);
    visible = [];
    handle.hint({ scope: "skill:" + session, minGeneration: 2 });
    assert.deepEqual((await handle.load()).skills, []);
    await handle.load();
    assert.equal(reads, 3);
  } finally {
    handle.close();
  }
});
