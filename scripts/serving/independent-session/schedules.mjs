import { sql } from "kysely";
import { SessionScheduleService } from "../../../packages/control-plane/src/session-schedule-service.ts";
import { sessionInputId } from "../../experiments/minimal-session-storage/segment-input-api.mjs";
import { schema } from "./config.mjs";

export function segmentSchedules(database, inputs) {
  return new SessionScheduleService({
    database,
    mailbox: {
      table: schema + ".user_or_agent_messages",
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
