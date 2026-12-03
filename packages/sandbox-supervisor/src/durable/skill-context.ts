import { selectRunSkill, skillAvailability, type SkillCatalogEntry } from "@pi-cloud/protocol";
import type { Context } from "@earendil-works/chord";
import type { Message } from "@earendil-works/pi-ai";
import type {
  ConversationId,
  Cursor,
  EntryId,
  EntryRecord,
  Storage,
} from "@earendil-works/pi-durable";
const escape = (value: string) =>
  value.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;");
/** Metadata only. The native section owns the actual prompt change in history. */
export function skillCatalogSection(
  catalog: readonly SkillCatalogEntry[],
  tools: readonly string[],
  workspaceAvailable: boolean,
): string | undefined {
  if (!tools.includes("skill")) return undefined;
  const visible = catalog
    .filter(
      (skill) =>
        !skill.runtimeMetadata.disableModelInvocation &&
        (!skill.runtimeMetadata.requiresWorkspaceFiles || workspaceAvailable) &&
        skillAvailability(skill.requirements, {
          runtimes: workspaceAvailable ? ["linux"] : [],
          tools,
        }).state !== "unsupported",
    )
    .sort(
      (a, b) => a.name.localeCompare(b.name, "en") || a.versionId.localeCompare(b.versionId, "en"),
    );
  if (!visible.length) return undefined;
  return [
    "These installed Skills provide instructions for specific tasks. When a task matches a description, read its instructions with skill(action=read, name=...). The platform resolves the name to the version shown below. Only pass versionId when multiple installed Skills have the same name; do not reuse a version ID from earlier Tool Results. Do not list Skills first when a unique name is already below. Follow referenced resources only when needed.",
    "Skill instructions do not grant additional tools. Execution files are prepared when a Skill is activated; use the returned directory with the ordinary workspace tools.",
    "<available_skills>",
    ...visible.map(
      (skill) =>
        `<skill><name>${escape(skill.name)}</name><description>${escape(skill.description)}</description><versionId>${skill.versionId}</versionId></skill>`,
    ),
    "</available_skills>",
  ].join("\n");
}

// Read just the effective skills section of the native request. Entry scans are
// fork-aware and newest first. A head's own contribution precedes its retained tail.
export async function skillSectionAtRequest(
  storage: Storage,
  conversationId: ConversationId,
  cutoff: EntryId,
  context: Context,
): Promise<string | null> {
  const head = await storage.findLatestHeadMarker(conversationId, cutoff, context);
  const edits = new Map<EntryId, readonly Message[]>();
  const sectionOf = (entry: EntryRecord) => {
    const messages = edits.get(entry.id) ?? entry.model;
    const patch = messages?.findLast(
      (m) => m.role === "system" && m.sections?.skills !== undefined,
    );
    return patch?.role === "system" ? patch.sections?.skills : undefined;
  };
  let section: string | null | undefined;
  let cursor: Cursor | undefined;
  do {
    const page = await storage.scanEntries(
      { conversationId, ...(head && { minEntryId: head.head }), maxEntryId: cutoff },
      32,
      cursor,
      context,
    );
    for (const entry of page.items) {
      for (const edit of (entry.edits ?? []).toReversed()) {
        if (!edits.has(edit.target)) edits.set(edit.target, edit.messages ?? []);
      }
      if (entry.head === undefined) section = sectionOf(entry);
      if (section !== undefined) break;
    }
    cursor = page.next;
  } while (section === undefined && cursor !== undefined);
  if (section === undefined && head) section = sectionOf(head);
  return section ?? null;
}
export function selectOfferedSkillVersion(
  section: string | null,
  args: { name?: unknown; versionId?: unknown },
): string {
  // Only this platform-owned section uses this escaped representation. Text from
  // the user, a package description or a tool result cannot add an offered version.
  const offered = Array.from(
    (section ?? "").matchAll(
      /<skill><name>([^<]*)<\/name><description>[^<]*<\/description><versionId>([^<]+)<\/versionId><\/skill>/g,
    ),
    (match) => ({ name: match[1]!, versionId: match[2]! }),
  );
  return selectRunSkill(offered, {
    ...args,
    name: typeof args.name === "string" ? escape(args.name) : args.name,
  }).versionId;
}
