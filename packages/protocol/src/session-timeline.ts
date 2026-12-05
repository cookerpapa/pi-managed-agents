import type {
  ConversationDetailResource,
  ConversationTurnResource,
  SessionTimeline,
} from "./control-plane-api.ts";

// Only the source entry (or the draft preceding its entry) owns an item. A
// page starting halfway through an answer can have a header without an opener.
export function packSessionTimeline(groups: readonly ConversationTurnResource[]): SessionTimeline {
  const sections: SessionTimeline["sections"] = [],
    records: SessionTimeline["records"] = [];
  for (const g of groups) {
    const {
      openingInputId,
      turnId: _execution,
      runId: _run,
      uploads,
      prompt,
      scheduledOrigin,
      transcript,
      ...header
    } = g;
    if (!openingInputId || !transcript) throw new Error("Missing adopted history section");
    const { items, ...metadata } = transcript;
    sections.push({ inputId: openingInputId, ...header, metadata });
    if (!g.continuesBefore)
      records.push({
        section: openingInputId,
        opening: true,
        item: {
          kind: "user",
          inputId: openingInputId,
          messageId: openingInputId,
          text: prompt,
          ...(g.historyCursor ? { historyCursor: g.historyCursor } : {}),
          ...(uploads ? { uploads } : {}),
          ...(scheduledOrigin ? { scheduledOrigin } : {}),
          ...(g.openingSource ? { source: g.openingSource } : {}),
          firstSequence: 0,
          lastSequence: 0,
        },
      });
    for (const item of items) records.push({ section: openingInputId, item });
  }
  return { sections, records };
}

export function displaySections(
  page: Pick<ConversationDetailResource, "turns" | "timeline">,
): ConversationTurnResource[] {
  if (!page.timeline) return page.turns;
  const groups = new Map<string, ConversationTurnResource>();
  for (const { inputId, metadata, ...header } of page.timeline.sections)
    groups.set(inputId, {
      ...header,
      openingInputId: inputId,
      prompt: "",
      transcript: { ...metadata, items: [] },
    });
  for (const { section, opening, item } of page.timeline.records) {
    const group = groups.get(section);
    if (!group) throw Error("Missing history section for message");
    if (opening && item.kind === "user") {
      group.prompt = item.text;
      if (item.uploads) group.uploads = item.uploads;
      if (item.scheduledOrigin) group.scheduledOrigin = item.scheduledOrigin;
    } else group.transcript!.items.push(item);
  }
  return [...groups.values()];
}
