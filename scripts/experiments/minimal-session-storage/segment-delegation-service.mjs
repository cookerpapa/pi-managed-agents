import { installDirectoryAdmin } from "../../../packages/control-plane/src/session-directory-admin.ts";
import { acceptSessionMutation } from "../../serving/independent-session/schedules.mjs";
import {
  commandManifestPath,
  sessionCommandManifest,
} from "../../../packages/control-plane/src/session-command-publication.ts";
import { ToolCatalogAuthority } from "../../../packages/control-plane/src/tool-catalog-authority.ts";
import { createHash } from "node:crypto";
import { sql } from "kysely";

import { historyScope, readDelegationIntent } from "./open-segment-native.mjs";
import { ChildNameConflict, ChildWorkspaceRequired } from "./fork-storage.mjs";
import Fastify from "fastify";
import { installNamedSubagentEndpoint } from "../../../packages/control-plane/src/named-subagent-endpoint.ts";
import { SubagentAdmissionRefused } from "../../../packages/control-plane/src/named-subagent-store.ts";
import { NamedSubagentExecutor } from "../../../packages/control-plane/src/named-subagent-executor.ts";

// Keep a previously accepted result on redelivery, including when the catalog
// has since been revoked. The guard and refusal commit together.
async function refuseOffer(db, o, call, message) {
  const hash = createHash("sha256").update(JSON.stringify(o)).digest("hex");
  const { rows } =
    await sql`insert into subagent_deliveries as d(operation_id,root_id,writer,caller_task,caller_lane,operation_hash,destination,call_id,tool,kind,value,due_at)
    select ${o.operation}::uuid,r.id,${o.writer}::uuid,${o.task},${o.lane},${hash},${o.destination},${call},${o.tool},'fixed',
      jsonb_build_object('isError',true,'text',${message}::text),clock_timestamp()
    from (select t.id from turns t join sessions s on s.tenant_id=t.tenant_id and s.flow_id=t.flow_id
      where t.id=${o.root}::uuid and t.tenant_id=${o.tenant}::uuid and s.id=${o.session}::uuid and t.state='running'
        and t.lease_id=${o.writer}::uuid and t.fencing_token=${o.epoch} and t.output_seal_id is null for share of t) r
    on conflict(operation_id) do update set operation_hash=d.operation_hash
      where (d.root_id,d.writer,d.caller_task,d.caller_lane,d.destination,d.call_id,d.tool)=
        (excluded.root_id,excluded.writer,excluded.caller_task,excluded.caller_lane,excluded.destination,excluded.call_id,excluded.tool)
      returning operation_id`.execute(db);
  if (!rows.length) throw new SubagentAdmissionRefused("Stale or conflicting delivery");
}

export async function serveSegmentDelegations(
  { store, inputs, topic },
  { connectionString, publish, token, host = "127.0.0.1", port = 0, executable },
) {
  const dispatcher = new NamedSubagentExecutor({
    db: store.db,
    connectionString,
    publish,
    independentSessions: true,
  });
  const api = Fastify({ logger: false, bodyLimit: 1024 * 1024 });
  const manifest = executable ? sessionCommandManifest(executable) : undefined;
  const authority = new ToolCatalogAuthority(store.db);
  if (manifest) installDirectoryAdmin(api, token, store.db);
  if (manifest) api.get(commandManifestPath, async () => manifest);
  installNamedSubagentEndpoint(
    api,
    token,
    () => true,
    async (o) => {
      if (o.tool === "schedule" || o.tool === "skill") {
        if (!manifest || !o.implementation)
          throw new SubagentAdmissionRefused("Missing Session command implementation");
        await acceptSessionMutation(store.db, inputs, o, manifest.releaseId);
        dispatcher.wake();
        return;
      }
      if (manifest) {
        const pin = o.implementation;
        if (!pin) throw new SubagentAdmissionRefused("Missing command implementation");
        const decision = await authority.admitOrdinary(pin.generation, pin.releaseId, o.tool);
        if (decision !== "accepted" || manifest.releaseId !== pin.releaseId) {
          const message =
            decision === "disabled"
              ? "tool_disabled: This command is disabled."
              : "tool_version_expired: The selected command implementation is unavailable.";
          const call = "call" in o.input ? o.input.call : undefined;
          if (!call) throw new SubagentAdmissionRefused(message);
          await refuseOffer(store.db, o, call, message);
          dispatcher.wake();
          return;
        }
      }
      if (o.tool === "send_message" && "args" in o.input) {
        await inputs.sendAgent(o);
        dispatcher.wake();
        return;
      }
      if (o.tool !== "subagent")
        throw new SubagentAdmissionRefused("Expected independent delegation");
      const {
        rows: [caller],
      } =
        await sql`select s.flow_id,r.model_snapshot from sessions s join turns r on r.tenant_id=s.tenant_id and r.flow_id=s.flow_id
        where s.tenant_id=${o.tenant}::uuid and s.id=${o.session}::uuid and r.id=${o.root}::uuid and r.lease_id=${o.writer}::uuid
        and r.fencing_token=${o.epoch} and r.state='running' and r.output_seal_id is null`.execute(
          store.db,
        );
      if (!caller) throw new SubagentAdmissionRefused("Caller writer closed");
      const s = {
        tenantId: o.tenant,
        sessionId: o.session,
        piSessionId: o.session,
        turnId: o.root,
        writerId: o.writer,
        fencingToken: o.epoch,
      };
      let intent;
      if ("recover" in o.input) {
        intent = await readDelegationIntent(
          store.pool,
          historyScope(s, caller.flow_id),
          topic,
          o.lane,
          o.task,
        );
        if (
          intent.operationId !== o.input.recover ||
          intent.sequence !== o.input.seq ||
          intent.contextAnchor !== o.anchor
        )
          throw new SubagentAdmissionRefused("Changed original delegation");
      } else
        intent = {
          toolName: o.tool,
          operationId: o.operation,
          taskId: o.task,
          conversationId: o.lane,
          nativeCallId: o.input.call,
          arguments: o.input.args,
          sequence: o.input.seq,
          contextAnchor: o.anchor,
          contextThrough: o.through,
          requestEntry: o.requestEntry,
          assistantEntry: o.assistantEntry,
          directoryDigest: o.directoryDigest,
        };
      try {
        await store.delegateFromIntent(
          o.tenant,
          o.session,
          { run: o.root, writer: o.writer },
          intent,
          caller.model_snapshot.modelId,
          { operationId: o.operation, topic: o.destination },
        );
      } catch (error) {
        if (error instanceof ChildWorkspaceRequired) {
          await refuseOffer(store.db, o, intent.nativeCallId, error.message);
          dispatcher.wake();
          return;
        }
        if (!(error instanceof ChildNameConflict)) throw error;
        // A deterministic name conflict is also a durable Tool Result. A stale
        // caller or a failed PG transaction leaves its original bounded wait.
        await refuseOffer(
          store.db,
          o,
          intent.nativeCallId,
          "名字已被占用。已有子 Agent 的 UUID 是 " +
            error.childId +
            "。请换一个名字或联系已有的子 Agent。",
        );
      }
      dispatcher.wake();
    },
    true,
  );
  api.get("/health/ready", async () => ({ ready: true }));
  const url = await api.listen({ host, port });
  dispatcher.start();
  return {
    url,
    async close() {
      await api.close();
      await dispatcher.close();
    },
  };
}
