import { SkillMarketService } from "../../../packages/control-plane/src/skill-market-service.ts";
import { ControlPlaneStoreError } from "../../../packages/control-plane/src/control-plane-store-error.ts";
import { executeSchedule } from "../../../packages/control-plane/src/session-schedule-tool.ts";
import { normalizeCompletedControlResult } from "../../../packages/control-plane/src/control-tool-registry.ts";
import { SubagentAdmissionRefused } from "../../../packages/control-plane/src/named-subagent-store.ts";
import { ToolCatalogAuthority } from "../../../packages/control-plane/src/tool-catalog-authority.ts";
import { sql } from "kysely";
import { SessionScheduleService } from "../../../packages/control-plane/src/session-schedule-service.ts";
import { sessionInputId } from "../../experiments/minimal-session-storage/segment-input-api.mjs";
import { readSchema, schema } from "./config.mjs";

export function segmentSchedules(database, inputs) {
  return new SessionScheduleService({
    database,
    mailbox: {
      table: schema + ".user_or_agent_messages",
      turnTable: schema + ".turns",
      stopWindowTable: schema + ".session_stop_windows",
      async deliver(tx, scope, text, origin, key, behavior) {
        const {
          rows: [settings],
        } = await sql`select current_setting('search_path') as path`.execute(tx);
        await sql`select set_config('search_path',${schema + ",public"},true)`.execute(tx);
        const inputId = sessionInputId(key, origin.scheduleId, scope.sessionId);
        await inputs.admitIn(tx, {
          tenant: scope.tenantId,
          session: scope.sessionId,
          id: inputId,
          sender: origin.scheduleId,
          source: "schedule",
          mode: behavior === "steer" ? "steer" : "follow_up",
          text,
          requestKey: key,
          scheduledOrigin: origin,
        });
        await sql`select set_config('search_path',${settings.path},true)`.execute(tx);
        return inputId;
      },
    },
  });
}

// Lock the operation before reading its receipt. The schedule and the reply
// use the same transaction, including for revision-checked update and delete.
export async function acceptSessionMutation(db, inputs, o, releaseId) {
  if (!("args" in o.input) || o.lane !== 1)
    throw new SubagentAdmissionRefused("Invalid Session command");
  await db.transaction().execute(async (tx) => {
    await sql`set local synchronous_commit=on`.execute(tx);
    const {
      rows: [{ hash }],
    } =
      await sql`select encode(sha256(convert_to((${JSON.stringify(o)}::jsonb)::text,'UTF8')),'hex') as hash,
      pg_advisory_xact_lock(hashtextextended(${o.operation},74))`.execute(tx);
    const prior =
      await sql`select operation_hash from subagent_deliveries where operation_id=${o.operation}::uuid`.execute(
        tx,
      );
    if (prior.rows.length) {
      if (prior.rows[0].operation_hash !== hash)
        throw new SubagentAdmissionRefused("Conflicting Session operation");
      return;
    }
    const evidence =
      o.tool === "skill"
        ? await sql`select 1 from messages m join turns t on t.tenant_id=m.tenant_id and t.flow_id=m.flow_id and t.id=${o.root}::uuid
      join sessions s on s.tenant_id=m.tenant_id and s.id=${o.session}::uuid
      where m.tenant_id=${o.tenant}::uuid and (s.flow_id=m.flow_id or exists(select from messages origin
        where origin.tenant_id=m.tenant_id and origin.flow_id=m.flow_id and origin.source_session_id=s.id
          and origin.source_writer_id=${o.writer}::uuid)) and m.role='pma.tool-intent'
      and m.conversation_id=${o.lane} and m.tool_task_id=${o.task} and m.commit_seq=${o.input.seq}
      and m.content::jsonb @> ${JSON.stringify({ toolName: o.tool, operationId: o.operation, nativeCallId: o.input.call })}::jsonb`.execute(
            tx,
          )
        : await sql`select 1 from messages m join sessions s on s.tenant_id=m.tenant_id and s.flow_id=m.flow_id
      join turns t on t.tenant_id=s.tenant_id and t.flow_id=s.flow_id and t.id=${o.root}::uuid
      where m.tenant_id=${o.tenant}::uuid and s.id=${o.session}::uuid and s.parent_session_id is null
      and m.source_offset<=coalesce(t.output_seal_offset,9223372036854775807)
      and m.source_offset>coalesce((select max(p.output_seal_offset) from turns p where p.tenant_id=t.tenant_id and p.flow_id=t.flow_id and p.mailbox_position<t.mailbox_position),-1)
      and m.role='pma.tool-intent' and m.conversation_id=${o.lane} and m.tool_task_id=${o.task} and m.commit_seq=${o.input.seq}
      and m.content::jsonb @> ${JSON.stringify({ toolName: o.tool, operationId: o.operation, nativeCallId: o.input.call })}::jsonb`.execute(
            tx,
          );
    if (!evidence.rows.length)
      throw new SubagentAdmissionRefused("No matching Session command intent");
    const decision = await new ToolCatalogAuthority(tx).admitOrdinary(
      o.implementation.generation,
      o.implementation.releaseId,
      o.tool,
    );
    let value;
    if (
      decision === "accepted" &&
      (o.tool === "skill" || releaseId === o.implementation.releaseId)
    ) {
      const {
        rows: [{ path }],
      } = await sql`select current_setting('search_path') as path`.execute(tx);
      await sql`select set_config('search_path',${readSchema + ",public"},true)`.execute(tx);
      if (o.tool === "skill") {
        const service = new SkillMarketService({ database: tx, turnContexts: tx });
        try {
          value = await service.applySessionSkill(o.tenant, o.session, o.input.args);
        } catch (error) {
          if (!(error instanceof TypeError || error instanceof ControlPlaneStoreError)) throw error;
          value = { text: error.message, isError: true };
        }
      } else {
        const result = normalizeCompletedControlResult(
          { toolName: "schedule", nativeCallId: o.input.call },
          await executeSchedule(
            segmentSchedules(tx, inputs),
            { tenantId: o.tenant, sessionId: o.session },
            o.operation,
            o.input.args,
          ),
        );
        value = { text: result.result.content[0].text, isError: result.isError === true };
      }
      await sql`select set_config('search_path',${path},true)`.execute(tx);
    } else {
      value = {
        isError: true,
        text:
          decision === "disabled"
            ? "tool_disabled: This command is disabled."
            : "tool_version_expired: The selected command implementation is unavailable.",
      };
    }
    await sql`insert into subagent_deliveries(operation_id,root_id,writer,caller_task,caller_lane,operation_hash,destination,call_id,tool,kind,value,due_at)
      values(${o.operation}::uuid,${o.root}::uuid,${o.writer}::uuid,${o.task},${o.lane},${hash},${o.destination},${o.input.call},${o.tool},'fixed',
      ${JSON.stringify(value)}::jsonb,clock_timestamp())`.execute(tx);
    await sql`select pg_notify('pma_named_children','')`.execute(tx);
  });
}
