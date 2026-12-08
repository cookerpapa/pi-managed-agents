import { readSessionWorkStatus } from "../../../packages/control-plane/src/session-work-status.ts";
import { ControlPlaneStoreError } from "../../../packages/control-plane/src/control-plane-store-error.ts";
import { publishStop } from "./stop-publication.mjs";
import { SegmentMailReader } from "./segment-mail-reader.mjs";
import { createHash, randomUUID } from "node:crypto";
import { sql } from "kysely";
import { SessionDefaults } from "./session-defaults.mjs";
import { assertUserInputBudget, parseUserUploads, parseScheduledOrigin } from "@pi-cloud/protocol";

const fingerprint = (value) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
export class InputConflict extends Error {}
const terminal = new Set(["placed", "withdrawn"]);

function pendingStop(tenant, flow) {
  return sql`exists(select from turns where tenant_id=${tenant}::uuid and flow_id=${flow}::uuid
    and stop_request is not null and state in ('running','queued','settling','cancel_requested'))`;
}

export class SegmentInputs extends SegmentMailReader {
  constructor(db, publishStopFact, readSourceEnd) {
    super(db);
    this.publishStopFact = publishStopFact;
    this.readSourceEnd = readSourceEnd;
    this.settings = new SessionDefaults(db);
  }
  async admit(input) {
    return this.db.transaction().execute((tx) => this.admitIn(tx, input));
  }
  async admitIn(
    tx,
    {
      tenant,
      session,
      id,
      sender,
      source,
      mode,
      text,
      uploads = [],
      requestKey = id,
      strict = false,
      scheduledOrigin,
    },
  ) {
    if (
      !["user", "agent", "schedule"].includes(source) ||
      !["input", "steer", "follow_up"].includes(mode) ||
      (mode === "input" && source !== "user")
    )
      throw new InputConflict("Invalid input kind");
    if (
      source === "schedule"
        ? !scheduledOrigin || parseScheduledOrigin(scheduledOrigin).scheduleId !== sender
        : scheduledOrigin !== undefined
    )
      throw new InputConflict("Invalid schedule sender");
    uploads = parseUserUploads(uploads);
    assertUserInputBudget(text, uploads);
    if (uploads.some((file) => file.sessionId !== session))
      throw new InputConflict("Attachment belongs to a different Session");
    if (!text.trim() && !uploads.length) throw new InputConflict("Empty input");
    await sql`set local synchronous_commit=on`.execute(tx);
    const target =
      source === "user"
        ? sql`select flow_id,pending_prune,desired_workspace from lock_user_mail_session(${tenant}::uuid,${session}::uuid)`
        : sql`select flow_id,pending_prune from sessions where tenant_id=${tenant}::uuid and id=${session}::uuid for no key update`;
    const {
      rows: [s],
    } = await target.execute(tx);
    if (!s) throw new InputConflict("Unknown Session");
    // The API accepts immutable, ordered ticket IDs. JSONB may reorder descriptor keys on retry.
    const hash = fingerprint([
      sender,
      source,
      mode,
      text,
      uploads.map((file) => file.id),
      strict,
      ...(scheduledOrigin
        ? [scheduledOrigin.scheduleId, scheduledOrigin.revision, scheduledOrigin.scheduledAt]
        : []),
    ]);
    // The Session lock is held. Read the prior receipt and Stop state in the same round trip.
    const {
      rows: [{ stopping, machine_faulted, ...old }],
    } = await sql`select m.*,
      ${source === "user" ? pendingStop(tenant, s.flow_id) : sql`false`} as stopping,
      ${
        source === "user" && s.desired_workspace?.executionMode === "development_environment"
          ? sql`workspace_machine_faulted(${tenant}::uuid,${JSON.stringify(s.desired_workspace)}::jsonb)`
          : sql`false`
      } as machine_faulted
      from (values(1)) one(n) left join user_or_agent_messages m on m.tenant_id=${tenant}::uuid
        and m.session_id=${session}::uuid and m.id=${id}::uuid`.execute(tx);
    if (old.id) {
      if (old.fingerprint !== hash) throw new InputConflict("Input identity changed");
      return { ...old, replayed: true };
    }
    if (stopping) throw new InputConflict("The Agent is stopping");
    if (machine_faulted)
      throw new InputConflict(
        "The development machine has failed. Choose another machine or Workspace to continue",
      );
    if (source === "user" && s.desired_workspace && s.desired_workspace.cwd == null)
      throw new InputConflict("Choose a working directory before continuing");
    if (s.pending_prune) {
      if (
        source === "user" ||
        !(
          await sql`select 1 from history_prune_requests where operation_id=${s.pending_prune}::uuid and tenant_id=${tenant}::uuid and session_id=${session}::uuid`.execute(
            tx,
          )
        ).rows.length
      )
        throw new InputConflict("Conversation history is being pruned");
    }
    // The Session lock serializes classification with another admission and with claim.
    // Keep the requested mode in the fingerprint; an idempotent retry returns the stored mode.
    const occupied = sql`exists(select from turns where tenant_id=${tenant}::uuid and flow_id=${s.flow_id}::uuid
      and (state not in ('completed','failed','timed_out','cancelled') or (output_seal_id is not null and output_sealed_at is null)))
      or exists(select from deliverable_session_mail where tenant_id=${tenant}::uuid and session_id=${session}::uuid
        and turn_id is null)`;
    if (strict || mode === "input") {
      const { rows } = await sql`select 1 where ${occupied}`.execute(tx);
      if (rows.length) throw new InputConflict("Session is busy");
    }
    const admittedMode =
      source === "user" && mode !== "input"
        ? sql`case when ${occupied} then ${mode}::text else 'input' end`
        : sql`${mode}::text`;
    if (
      source === "user" &&
      (
        await sql`select 1 from user_or_agent_messages where tenant_id=${tenant}::uuid and session_id=${session}::uuid and sender_id=${sender}::uuid and source='user' and state in ('pending','sending') offset 63 limit 1`.execute(
          tx,
        )
      ).rows.length
    )
      throw new InputConflict("Too many pending user messages");
    const {
      rows: [row],
    } =
      await sql`insert into user_or_agent_messages(tenant_id,session_id,id,sender_id,source,mode,body,uploads,fingerprint,turn_id,request_key,state,scheduled_origin)
      values(${tenant}::uuid,${session}::uuid,${id}::uuid,${sender}::uuid,${source},${admittedMode},${text},${JSON.stringify(uploads)}::jsonb,${hash},null,${requestKey},'pending',${scheduledOrigin ? JSON.stringify(scheduledOrigin) : null}::jsonb) returning *`.execute(
        tx,
      );
    const {
      rows: [opened],
    } = await sql`select * from open_next_session_turn(${tenant}::uuid,${session}::uuid)`.execute(
      tx,
    );
    return opened?.opening_input === row.id
      ? { ...row, turn_id: opened.opened_turn, starts_turn: true }
      : row;
  }
  workStatus({ tenant, session }) {
    return readSessionWorkStatus(this.db, tenant, session);
  }
  async stop({ tenant, session }, position, scheduleId) {
    if (!this.publishStopFact) throw Error("Stop publisher unavailable");
    const offset = BigInt(position.offset);
    if (offset < -1n || offset > 9223372036854775807n)
      throw new InputConflict("Invalid Session position");
    const observed = await this.workStatus({ tenant, session });
    if (position.historyFlow !== observed.historyFlow)
      throw new InputConflict("Session history changed");
    // A streamed fragment may be ahead of PG. Check the source log only in that
    // case, outside the Session lock. No token is materialized by this check.
    if (offset > BigInt(observed.position)) {
      if (!this.readSourceEnd) throw new InputConflict("Position is ahead of the Session log");
      let end;
      try {
        end = await this.readSourceEnd(session);
      } catch {
        throw new ControlPlaneStoreError(
          "input_delivery_unavailable",
          "Could not confirm the live log position. Retry with the same position.",
        );
      }
      if (offset >= end) throw new InputConflict("Position is ahead of the Session log");
    }
    const accepted = await this.db.transaction().execute(async (tx) => {
      await sql`set local synchronous_commit=on`.execute(tx);
      const {
        rows: [window],
      } =
        await sql`select flow_id from sessions where tenant_id=${tenant}::uuid and id=${session}::uuid for no key update`.execute(
          tx,
        );
      if (!window || window.flow_id !== position.historyFlow)
        throw new InputConflict("Session history changed");
      const {
        rows: [target],
      } =
        await sql`select t.id,t.state,t.started_at,t.stop_request,t.lease_id,t.fencing_token,t.scheduled_origin,
        w.floor,w.end_offset from turns t join session_stop_windows w on w.id=t.id
        where t.tenant_id=${tenant}::uuid and t.flow_id=${window.flow_id}::uuid and t.started_at is not null
          and w.floor<=${position.offset}::bigint and (w.end_offset is null or w.end_offset>${position.offset}::bigint)
        order by t.mailbox_position desc limit 1 for no key update of t`.execute(tx);
      if (!target || (scheduleId && target.scheduled_origin?.scheduleId !== scheduleId))
        throw new InputConflict("This Session position cannot be stopped");
      return this.admitStopIn(tx, tenant, session, window.flow_id, target);
    });
    const { request, replayed } = accepted;
    if (request.fact && !request.published) {
      try {
        await publishStop(this.db, request.fact, this.publishStopFact);
      } catch {
        throw new ControlPlaneStoreError(
          "input_delivery_unavailable",
          "Stop publication is unconfirmed. Retry with the same Session position.",
        );
      }
    }
    return { ...request.receipt, replayed };
  }

  async admitStopIn(tx, tenant, session, flow, target) {
    if (target.stop_request?.fact) return { request: target.stop_request, replayed: true };
    if (target.end_offset !== null || !["running", "queued", "settling"].includes(target.state))
      throw new InputConflict("This work has already finished");
    const turn = target.id;
    let writerId = target.lease_id,
      epoch = target.fencing_token;
    if (!writerId) {
      const {
        rows: [fault],
      } = await sql`select l.lease_id,b.source_generation as epoch
          from messages b join session_leases l on l.tenant_id=b.tenant_id
            and l.pi_session_id=${session} and l.fencing_token=b.source_generation
          where b.tenant_id=${tenant}::uuid and b.flow_id=${flow}::uuid and b.role='pma.writer-seal'
          and b.content::jsonb->>'sessionId'=${session} and b.content::jsonb->>'outcome'='worker_lost'
          and b.source_offset>${target.floor}::bigint
          order by b.source_offset desc limit 1`.execute(tx);
      if (!fault) throw new InputConflict("Missing fault boundary for stopped work");
      writerId = fault.lease_id;
      epoch = fault.epoch;
    }
    const {
      rows: [cut],
    } = await sql`select coalesce(max(position),0)::text as position
        from user_or_agent_messages where tenant_id=${tenant}::uuid and session_id=${session}::uuid`.execute(
      tx,
    );
    const id = randomUUID(),
      at = new Date().toISOString();
    const fact = {
      kind: "execution_seal",
      scope: {
        tenantId: tenant,
        sessionId: session,
        piSessionId: session,
        turnId: turn,
        writerId,
        fencingToken: Number(epoch),
      },
      recover: false,
      agentId: "root",
      baseSequence: 0,
      factId: id,
      occurredAt: at,
      terminal: { type: "turn.cancelled", payload: { reason: "user_request", forced: true } },
    };
    const request = {
      fact,
      mailThrough: cut.position,
      receipt: {
        controlRequestId: id,
        sessionId: session,
        state: "pending",
        acceptedAt: at,
        replayed: false,
      },
    };
    await sql`update turns set stop_request=${JSON.stringify(request)}::jsonb where id=${turn}::uuid`.execute(
      tx,
    );
    return { request, replayed: false };
  }

  async sendAgentIn(tx, o) {
    await sql`set local synchronous_commit=on`.execute(tx);
    const {
      rows: [source],
    } =
      await sql`select s.* from sessions s join turns r on r.tenant_id=s.tenant_id and r.flow_id=s.flow_id
        where s.tenant_id=${o.tenant}::uuid and s.id=${o.session}::uuid and r.id=${o.root}::uuid and r.state='running' and r.lease_id=${o.writer}::uuid
        and r.fencing_token=${o.epoch} and r.output_sealed_at is null`.execute(tx);
    if (!source) throw new InputConflict("Sender Turn closed");
    const hash = fingerprint(o);
    await sql`select pg_advisory_xact_lock(hashtextextended(${o.operation}, 74))`.execute(tx);
    const {
      rows: [prior],
    } =
      await sql`select operation_hash from subagent_deliveries where operation_id=${o.operation}::uuid`.execute(
        tx,
      );
    if (prior) {
      if (prior.operation_hash !== hash) throw new InputConflict("Message operation changed");
      return;
    }
    const { to, priority, text } = o.input.args;
    if (
      typeof to !== "string" ||
      !["urgent", "normal"].includes(priority) ||
      typeof text !== "string"
    )
      throw new InputConflict("Invalid agent message");
    try {
      assertUserInputBudget(text);
    } catch (error) {
      throw new InputConflict(error.message);
    }
    const {
      rows: [target],
    } =
      await sql`select id from sessions where tenant_id=${o.tenant}::uuid and family_id=${source.family_id}::uuid and
        (case when ${to}='parent' then id=${source.parent_session_id}::uuid when ${to} in ('main','root') then id=${source.family_id}::uuid
        else id::text=${to} or (parent_session_id=${o.session}::uuid and agent_name=${to}) end) limit 1`.execute(
        tx,
      );
    if (target)
      await this.admitIn(tx, {
        tenant: o.tenant,
        session: target.id,
        sender: o.session,
        source: "agent",
        mode: priority === "urgent" ? "steer" : "follow_up",
        id: o.operation,
        text,
      });
    const current =
      await sql`select id from turns where id=${o.root}::uuid and tenant_id=${o.tenant}::uuid and state='running' and output_sealed_at is null and lease_id=${o.writer}::uuid and fencing_token=${o.epoch} for share`.execute(
        tx,
      );
    if (!current.rows.length) throw new InputConflict("Sender Turn closed");
    const ack =
      await sql`insert into subagent_deliveries(operation_id,root_id,writer,caller_task,caller_lane,operation_hash,destination,call_id,tool,kind,value,due_at)
        values(${o.operation}::uuid,${o.root}::uuid,${o.writer}::uuid,${o.task},${o.lane},${hash},${o.destination},${o.input.call},'send_message','fixed',
        ${JSON.stringify(target ? { text: "已投递。" } : { text: "目标 Agent 不存在。", isError: true })}::jsonb,clock_timestamp())
        on conflict(operation_id) do update set operation_hash=excluded.operation_hash where subagent_deliveries.operation_hash=excluded.operation_hash returning operation_id`.execute(
        tx,
      );
    if (!ack.rows.length) throw new InputConflict("Message operation changed");
    await sql`select pg_notify('pma_named_children','')`.execute(tx);
  }
  async version(tx, tenant, session, sender) {
    return String(
      (
        await sql`select version from session_input_queue_versions where tenant_id=${tenant}::uuid and session_id=${session}::uuid and sender_id=${sender}::uuid`.execute(
          tx,
        )
      ).rows[0]?.version ?? 0,
    );
  }
  async queue(tenant, session, sender, tx = this.db, after = 0, limit = 64) {
    return (
      await sql`select m.id,m.mode,m.body,m.uploads,m.state,m.withdrawing,m.position,m.turn_id,m.accepted_at,m.starts_turn,case when r.state='running' then r.id end as active_turn,
     case when m.starts_turn and r.state='queued' then r.mailbox_position end as initial_position,
     (m.steer_seen_epoch=r.fencing_token and r.state='running' and r.output_seal_id is null and l.released_at is null and l.writer_failed_at is null and l.valid_until>statement_timestamp()) as owner_notified
     from user_or_agent_messages m join sessions s on s.tenant_id=m.tenant_id and s.id=m.session_id
     left join lateral (select t.* from turns t where t.tenant_id=m.tenant_id and t.flow_id=s.flow_id
       and ((m.turn_id is not null and t.id=m.turn_id) or (m.turn_id is null and t.state in ('running','cancel_requested')))
       order by t.mailbox_position limit 1) r on true
     left join session_leases l on l.lease_id=r.lease_id where m.tenant_id=${tenant}::uuid and m.session_id=${session}::uuid and m.sender_id=${sender}::uuid and m.source='user'
     and m.state in ('pending','sending') and m.position>${after} order by m.position limit ${limit}`.execute(
        tx,
      )
    ).rows;
  }
  async withdraw(tenant, session, sender, id) {
    return this.db.transaction().execute(async (tx) => {
      await sql`set local synchronous_commit=on`.execute(tx);
      // Take the same Session lock as idle admission and finalization.
      await sql`select id from sessions where tenant_id=${tenant}::uuid and id=${session}::uuid for no key update`.execute(
        tx,
      );
      const {
        rows: [m],
      } =
        await sql`select * from user_or_agent_messages where tenant_id=${tenant}::uuid and session_id=${session}::uuid and source='user' and sender_id=${sender}::uuid and id=${id}::uuid for update`.execute(
          tx,
        );
      if (!m) throw new InputConflict("Unknown user input");
      if (m.mode === "input" || m.starts_turn)
        throw new InputConflict("The opening message has already been accepted");
      if (terminal.has(m.state)) return m;
      const {
        rows: [changed],
      } =
        await sql`update user_or_agent_messages set return_requested=true,state=case when state='pending' then 'withdrawn' else state end,
        withdrawing=state<>'pending' where tenant_id=${tenant}::uuid and session_id=${session}::uuid and id=${id}::uuid returning *`.execute(
          tx,
        );
      return changed;
    });
  }
  async change({ tenant, session, sender, id, operation, action, other = null, version }) {
    if (!["up", "down", "steer"].includes(action)) throw new InputConflict("Invalid queue action");
    return this.db.transaction().execute(async (tx) => {
      await sql`set local synchronous_commit=on`.execute(tx);
      const {
        rows: [window],
      } =
        await sql`select flow_id from sessions where tenant_id=${tenant}::uuid and id=${session}::uuid for no key update`.execute(
          tx,
        );
      const {
        rows: [old],
      } =
        await sql`select c.* from session_input_changes c join user_or_agent_messages m on (m.tenant_id,m.session_id,m.id)=(c.tenant_id,c.session_id,c.message_id)
        where c.tenant_id=${tenant}::uuid and c.session_id=${session}::uuid and c.id=${operation}::uuid and m.sender_id=${sender}::uuid and m.source='user'`.execute(
          tx,
        );
      if (old) {
        if (old.message_id !== id || old.other_id !== other || old.action !== action)
          throw new InputConflict("Change identity reused");
        return "applied";
      }
      if (
        window &&
        (await sql`select ${pendingStop(tenant, window.flow_id)} as stopping`.execute(tx)).rows[0]
          .stopping
      )
        throw new InputConflict("The Agent is stopping");
      if (version !== undefined && (await this.version(tx, tenant, session, sender)) !== version)
        throw new InputConflict("Queue changed");
      const { rows } =
        await sql`select id,state,mode,starts_turn,turn_id,withdrawing,position from user_or_agent_messages where tenant_id=${tenant}::uuid and session_id=${session}::uuid and sender_id=${sender}::uuid and source='user' and state in ('pending','sending') order by position for update`.execute(
          tx,
        );
      const i = rows.findIndex((m) => m.id === id),
        neighbor = rows[i + (action === "up" ? -1 : 1)];
      if (
        i < 0 ||
        rows[i].mode === "input" ||
        rows[i].starts_turn ||
        rows[i].withdrawing ||
        (action === "steer"
          ? other !== null
          : !neighbor ||
            neighbor.id !== other ||
            neighbor.mode === "input" ||
            neighbor.starts_turn ||
            neighbor.withdrawing ||
            neighbor.turn_id !== rows[i].turn_id)
      )
        throw new InputConflict("Queue changed");
      if (rows[i].state !== "pending" || (other && neighbor.state !== "pending"))
        throw new InputConflict("Input is entering the conversation");
      await sql`insert into session_input_changes(tenant_id,session_id,id,message_id,other_id,action)
        values(${tenant}::uuid,${session}::uuid,${operation}::uuid,${id}::uuid,${other}::uuid,${action})`.execute(
        tx,
      );
      if (action === "steer") {
        await sql`update user_or_agent_messages set mode='steer' where tenant_id=${tenant}::uuid and session_id=${session}::uuid and id=${id}::uuid`.execute(
          tx,
        );
      } else {
        await sql`update user_or_agent_messages set position=case when id=${id}::uuid then ${neighbor.position}::bigint else ${rows[i].position}::bigint end
          where tenant_id=${tenant}::uuid and session_id=${session}::uuid and id in (${id}::uuid,${other}::uuid)`.execute(
          tx,
        );
      }
      return "applied";
    });
  }
  // Empty boundaries do one indexed read. A positive read is rechecked under
  // the same Session lock used by reordering, withdrawal and writer closure.
}
