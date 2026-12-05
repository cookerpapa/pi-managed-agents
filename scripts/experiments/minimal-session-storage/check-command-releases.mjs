import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import kafka from "@confluentinc/kafka-javascript";

export async function checkCommandReleases({
  api,
  pool,
  topic,
  brokers,
  partitions,
  session,
  fake,
  until,
  startWorker,
  kill,
  initial,
  project,
  headers,
  executor,
  host,
  activate,
}) {
  // Fixture queries verify the Turn's physical Flow between its adjacent terminal seals.
  const inTurn = `m.tenant_id=t.tenant_id and m.flow_id=t.flow_id
    and m.source_offset<=coalesce(t.output_seal_offset,9223372036854775807) and m.source_offset>coalesce((
    select max(p.output_seal_offset) from pma_segments.turns p where p.tenant_id=t.tenant_id and p.flow_id=t.flow_id
      and p.mailbox_position<t.mailbox_position),-1)`;
  const afterProposal = process.argv.includes("--branch-proposal-handoff");
  const reader = new kafka.KafkaConsumer(
    {
      "metadata.broker.list": brokers.join(","),
      "group.id": "command-check-" + randomUUID(),
      "enable.auto.commit": false,
    },
    {},
  );
  await new Promise((ok, fail) => reader.connect({}, (e) => (e ? fail(e) : ok())));
  try {
    reader.setDefaultConsumeTimeout(100);
    reader.assign(
      Array.from({ length: partitions }, (_, partition) => ({ topic, partition, offset: 0 })),
    );
    const first = await startWorker(0);
    const sent = await api.acceptTurn(
      session,
      fake.prompt("command_recovery", {
        kind: "children",
        children: 1,
        reportToParent: true,
        childContext: afterProposal ? "branch" : "fresh",
        firstByteMs: 3500,
      }),
      "turn:" + randomUUID(),
    );
    const turn = await until("V1 selected before A's first tool intent", async () => {
      const {
        rows: [row],
      } = await pool.query(
        `select t.id from pma_segments.messages m join pma_segments.turns t on ${inTurn}
        join pma_segments.user_or_agent_messages i on i.turn_id=t.id where i.id=$1 and m.role='pma.tool-catalog'
        and (m.content::jsonb->>'generation')::bigint=$2`,
        [sent.inputId, initial.generation],
      );
      if (afterProposal && row) {
        const proposed = await pool.query(
          `select entry_id from pma_segments.message_entries m join pma_segments.turns t on ${inTurn}
          where t.id=$1 and role='assistant' and content::jsonb#>>'{model,0,stopReason}'='toolUse'`,
          [row.id],
        );
        return proposed.rowCount > 0 && row.id;
      }
      return fake.metrics().inflight > 0 && row?.id;
    });
    if (afterProposal) {
      assert.equal(
        (
          await pool.query(
            `select from pma_segments.messages m join pma_segments.turns t on ${inTurn} where t.id=$1 and role='pma.delegation'`,
            [turn],
          )
        ).rowCount,
        0,
      );
      assert.equal(
        (
          await pool.query("select from pma_segments.sessions where parent_session_id=$1", [
            session,
          ])
        ).rowCount,
        0,
      );
    }
    kill(first);
    const next = await activate();
    assert(next.generation > initial.generation && next.releaseId !== initial.releaseId);
    await startWorker(1);
    const children = await until(
      "one registered child and one adopted or pending report",
      async () => {
        const { rows } = await pool.query(
          `select s.id from pma_segments.sessions s
        join pma_segments.user_or_agent_messages m on m.sender_id=s.id and m.source='agent' and m.session_id=$1 and m.body='report delivered'
        where s.parent_session_id=$1 and s.parent_call_flow_id=(select flow_id from pma_segments.turns where id=$2)`,
          [session, turn],
        );
        return rows.length > 0 && rows;
      },
      90000,
    );
    assert.equal(children.length, 1);
    await until(
      "parent and child received the original command replies",
      async () => {
        const { rows } = await pool.query(
          `select distinct m.content::json#>>'{model,0,toolName}' as tool
        from pma_segments.messages m join pma_segments.turns t on ${inTurn}
        join pma_segments.sessions s on s.tenant_id=t.tenant_id and s.flow_id=t.flow_id
        where m.role='toolResult' and (t.id=$1 or s.id=$2)
          and m.content::json#>>'{model,0,toolName}' in ('subagent','send_message')
          and (m.content::json#>>'{model,0,isError}')::boolean is not true`,
          [turn, children[0].id],
        );
        return rows.length === 2;
      },
      45000,
    );
    const {
      rows: [original],
    } = await pool.query(
      `select content::jsonb as intent from pma_segments.messages m join pma_segments.turns t on ${inTurn}
      where t.id=$1 and role='pma.delegation'`,
      [turn],
    );
    assert.equal(original.intent.arguments.name, "child-0");
    if (afterProposal) {
      assert.equal(original.intent.arguments.context, "branch");
      const { rows: ranges } = await pool.query(
        `select a.entry_id as request_entry,g.through_seq from pma_segments.sessions c
        join pma_segments.flow_segments g on g.tenant_id=c.tenant_id and g.destination_flow=c.flow_id
        join pma_segments.messages a on a.tenant_id=g.tenant_id and a.flow_id=g.source_flow and (a.source_topic,a.source_partition,a.source_offset,a.ordinal)=(g.cut_topic,g.cut_partition,g.cut_offset,g.through_ordinal)
        where c.id=$1`,
        [children[0].id],
      );
      assert.equal(ranges.length, 1);
      assert.equal(Number(ranges[0].request_entry), original.intent.requestEntry);
      assert(Number(ranges[0].through_seq) <= original.intent.contextThrough);
      assert(original.intent.requestEntry < original.intent.assistantEntry);
    }
    assert(
      original.intent.requestEntry > 0 &&
        original.intent.contextThrough <= original.intent.sequence,
    );
    const calls = [];
    const nativeRequests = [];
    await until("both versioned commands in Kafka", async () => {
      const records = await new Promise((ok, fail) =>
        reader.consume(64, (e, r) => (e ? fail(e) : ok(r))),
      );
      for (const r of records) {
        const f = JSON.parse(r.value);
        if (afterProposal && f.scope?.turnId === turn && f.scope.fencingToken === 1)
          for (const w of f.commit?.writes ?? [])
            if (
              w.type === "task" &&
              w.value.kind === "pi.generation" &&
              w.value.state.checkpoint?.phase === "request"
            )
              nativeRequests.push({ at: w.value.state.checkpoint.cutoff, seq: f.commit.seq });

        for (const t of f.tools ?? [])
          if (t.toolName === "subagent" || t.toolName === "send_message")
            calls.push({ tool: t.toolName, pin: t.implementation, epoch: f.scope.fencingToken });
      }
      return calls.length >= 2;
    });
    assert.deepEqual(
      calls.find((c) => c.tool === "subagent"),
      { tool: "subagent", pin: { ...initial, replay: "safe" }, epoch: 2 },
    );
    if (afterProposal) {
      assert.equal(nativeRequests.length, 1);
      assert.equal(original.intent.requestEntry, nativeRequests[0].at);
      const { rows: unexpected } = await pool.query(
        `select entry_id from pma_segments.message_entries m join pma_segments.turns t on ${inTurn} where t.id=$1 and entry_id<=$2 and
         (commit_seq<=$3) <> (commit_seq<=$4)`,
        [turn, nativeRequests[0].at, nativeRequests[0].seq, original.intent.contextThrough],
      );
      assert.equal(
        unexpected.length,
        0,
        "the frozen child prefix differs from the original model input",
      );
      console.log(
        JSON.stringify({
          event: "branch-proposal-handoff",
          originalRequestEntry: nativeRequests[0].at,
          inheritedThroughEntry: original.intent.requestEntry,
          proposalEntry: original.intent.assistantEntry,
          children: children.length,
        }),
      );
    }
    const mail = calls.find((c) => c.tool === "send_message");
    assert.deepEqual(mail.pin, { ...next, replay: "never" });
    const {
      rows: [counts],
    } = await pool.query(
      `select count(*)::int total from pma_segments.messages m join pma_segments.turns t on ${inTurn} where t.id=$1 and role='pma.tool-catalog'
      and (content::jsonb->>'generation')::bigint=$2`,
      [turn, initial.generation],
    );
    assert.equal(counts.total, 1);
    const { sessionId: isolated } = await api.createSession(
      project.projectId,
      project.workspaceId,
      "Retained command admission",
      "elastic",
    );
    const active = await api.acceptTurn(
      isolated,
      fake.prompt("mail_admission", { firstByteMs: 26000 }),
      "turn:" + randomUUID(),
    );
    const source = await until(
      "active caller for command admission",
      async () =>
        (
          await pool.query(
            `select t.tenant_id as tenant,t.id as "turnId",t.lease_id as writer,t.fencing_token::int as epoch,w.boot_id
        from pma_segments.turns t join pma_segments.user_or_agent_messages m on m.turn_id=t.id
        join session_leases l on l.lease_id=t.lease_id join workers w on w.id=l.worker_id
        where m.id=$1 and t.state='running'`,
            [active.inputId],
          )
        ).rows[0],
    );
    const { boot_id, ...scope } = source;
    const offer = {
      ...scope,
      session: isolated,
      lane: 1,
      task: 770,
      operation: randomUUID(),
      destination: "pi-cloud.tool-replies.v4." + boot_id,
      tool: "send_message",
      anchor: null,
      implementation: initial,
      input: {
        call: "versioned-mail",
        seq: 1,
        args: { to: "root", text: "once", priority: "normal" },
      },
    };
    async function accept(o) {
      const r = await fetch(executor + "/internal/v1/subagents/accept", {
        method: "POST",
        headers,
        body: JSON.stringify(o),
      });
      assert.equal(r.status, 202, await r.text());
      return (
        await pool.query(
          "select value from pma_segments.subagent_deliveries where operation_id=$1",
          [o.operation],
        )
      ).rows[0].value;
    }
    const receipt = await accept(offer);
    assert.deepEqual(await accept(offer), receipt);
    assert.equal(
      (
        await pool.query("select from pma_segments.user_or_agent_messages where id=$1", [
          offer.operation,
        ])
      ).rowCount,
      1,
    );
    async function disable(value) {
      const manifest = await (
        await fetch(host + "/internal/v1/tools/manifest", { headers })
      ).json();
      const r = await fetch(host + "/internal/v1/tools/availability", {
        method: "POST",
        headers,
        body: JSON.stringify({
          name: "send_message",
          disabled: value,
          expectedGeneration: manifest.selected.generation,
        }),
      });
      assert.equal(r.status, 200, await r.text());
    }
    await disable(true);
    assert.deepEqual(await accept(offer), receipt);
    const refused = { ...offer, operation: randomUUID(), task: 771 };
    assert.match((await accept(refused)).text, /tool_disabled/);
    assert.equal(
      (
        await pool.query("select from pma_segments.user_or_agent_messages where id=$1", [
          refused.operation,
        ])
      ).rowCount,
      0,
    );
    await disable(false);
    assert.match(
      (await accept({ ...offer, operation: randomUUID(), task: 772 })).text,
      /tool_disabled/,
    );
    // Expire only this fixture's superseded route. subagent was never disabled.
    await pool.query(
      "update tool_host_versions set expires_at=clock_timestamp()-interval '1 second' where generation=$1",
      [initial.generation],
    );
    assert.match(
      (await accept({ ...offer, tool: "subagent", operation: randomUUID(), task: 773 })).text,
      /tool_version_expired/,
    );
    console.log(
      JSON.stringify({
        event: "session.commands.cold_recovery",
        oldGeneration: initial.generation,
        newGeneration: next.generation,
        children: children.length,
        reports: 1,
        originalSelections: counts.total,
        redelivery: "same receipt",
        disabled: "refused",
        reenabledOldGeneration: "refused",
        expired: "refused",
      }),
    );
  } finally {
    await new Promise((ok) => reader.disconnect(ok));
  }
}
