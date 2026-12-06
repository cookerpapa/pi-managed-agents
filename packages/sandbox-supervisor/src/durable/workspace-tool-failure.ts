import { CLOUD_TOOL_NAMES } from "@pi-cloud/protocol";
import type { Storage, EntryId, ConversationId } from "@earendil-works/pi-durable";
import { BACKGROUND_CONTEXT } from "@earendil-works/chord/context";
import { PiTurnError } from "../pi-turn-runtime.ts";

export function workspaceToolFailure(
  entry: unknown,
  lane: number,
  machineFaults = false,
): PiTurnError | undefined {
  const e = entry as
    | {
        kind?: string;
        conversationId?: number;
        model?: {
          role: string;
          toolName: string;
          isError?: boolean;
          details?: { code?: string; execution?: string; directory?: string; effect?: string };
        }[];
      }
    | undefined;
  if (e?.kind !== "pi.tool-result" || e.conversationId !== lane) return;
  const m = e.model?.[0],
    d = m?.details;
  if (m?.role !== "toolResult" || !m.isError || !CLOUD_TOOL_NAMES.some((n) => m.toolName === n))
    return;
  if (
    machineFaults &&
    d?.code === "development_machine_faulted" &&
    (d.effect === "not_started" || d.effect === "unknown")
  ) {
    const effect =
      d.effect === "unknown"
        ? " The last tool result is unknown."
        : " The last tool did not start.";
    return new PiTurnError(
      d.code,
      "The dedicated development machine has failed." +
        effect +
        " Choose another machine or Workspace to continue.",
      false,
    );
  }
  if (
    d?.code !== "workspace_directory_missing" ||
    d.execution !== "not_started" ||
    typeof d.directory !== "string"
  )
    return;
  return new PiTurnError(
    "workspace_directory_missing",
    `Working directory ${JSON.stringify(d.directory)} is unavailable. Choose a working directory or Workspace to continue.`,
    false,
  );
}

// Confirmed workspace failures prevent a successor model request.
// On handoff only the current submission's last tool round can be outstanding.
export async function recoverWorkspaceToolFailure(
  storage: Storage,
  lane: ConversationId,
  from: EntryId,
  machineFaults = false,
) {
  let cursor: import("@earendil-works/pi-durable").Cursor | undefined;
  do {
    const page = await storage.scanEntries(
      { conversationId: lane, minEntryId: from },
      32,
      cursor,
      BACKGROUND_CONTEXT,
    );
    for (const entry of page.items) {
      const error = workspaceToolFailure(entry, lane, machineFaults);
      if (error) return error;
      if (
        entry.kind === "pi.assistant" &&
        entry.model?.some((m) => m.role === "assistant" && m.stopReason === "toolUse")
      )
        return;
    }
    cursor = page.next;
  } while (cursor);
}
