// Use the serving Runner presenters over the memory Storage's staged live changes.
import { createPiCloudEventFactory } from "@pi-cloud/protocol";
import { DurableTextPresentation } from "../../../packages/sandbox-supervisor/src/durable/text-presentation.ts";
import { prepareToolPresentation } from "../../../packages/sandbox-supervisor/src/durable/tool-presentation.ts";
import { foldLive } from "./moving-checkpoint.mjs";

// A new partition owner can decode a text change with only this source record.
// Prefer a slice of its native write. Multi-operation corrections may also
// retain characters from the previous document: inline only the displayed slice.
function independentText(commit, description, documents) {
  const src = description.source;
  if (src.kind !== "document") return description;
  const at = (obj, path) => path.reduce((v, k) => v?.[k], obj);
  const text = at(documents[src.id].value, src.path).slice(src.start, src.end);
  function reference(ordinal, path, start) {
    const value = at(commit.writes[ordinal], path);
    if (typeof value !== "string" || value.slice(start, start + text.length) !== text) return;
    return {
      ...description,
      source: { kind: "write", ordinal, path, start, end: start + text.length },
    };
  }
  for (const [ordinal, w] of commit.writes.entries()) {
    if (
      w.type === "document.create"
        ? w.record.id !== src.id
        : w.type !== "document.change" || w.id !== src.id
    )
      continue;
    if (w.content.kind === "base") {
      const ref = reference(ordinal, ["content", "value", ...src.path], src.start);
      if (ref) return ref;
      continue;
    }
    for (const [i, op] of w.content.ops.entries()) {
      const prefix = ["content", "ops", i];
      if (op[0] === "r") {
        const ref = reference(ordinal, [...prefix, 1, ...src.path], src.start);
        if (ref) return ref;
      } else if (
        Array.isArray(op[1]) &&
        op[1].length <= src.path.length &&
        op[1].every((k, j) => k === src.path[j])
      ) {
        if (op[0] === "s") {
          const ref = reference(
            ordinal,
            [...prefix, 2, ...src.path.slice(op[1].length)],
            src.start,
          );
          if (ref) return ref;
        } else if (op[0] === "a" && op[1].length === src.path.length && op[2] === text) {
          return reference(ordinal, [...prefix, 2], 0);
        }
      }
    }
  }
  return { ...description, source: { kind: "fragment", text } };
}

export class FamilyPresentation {
  views = new Map();
  live = {};
  sequences = new Map();
  restore({ commit, display = [] }) {
    this.live = foldLive(this.live, commit.writes);
    for (const d of display)
      this.sequences.set(
        d.scope.sessionId,
        Math.max(
          this.sequences.get(d.scope.sessionId) ?? 0,
          d.coveredThrough ?? 0,
          ...d.events.map((e) => e.event.seq),
        ),
      );
  }
  bind(id, scope) {
    if (!this.views.has(id))
      this.views.set(id, { scope, text: new DurableTextPresentation({ conversationId: id }) });
  }
  prepare(commit) {
    const next = foldLive(this.live, commit.writes);
    const documents = Object.entries(next).flatMap(([id, after]) => {
      const before = this.live[id];
      return before === after
        ? []
        : [
            {
              record: {
                id: Number(id),
                kind: "pi.live",
                scope: { kind: "conversation", conversationId: after.conversation },
              },
              before,
              after,
            },
          ];
    });
    const display = [],
      confirm = [];
    for (const [id, { scope, text }] of this.views) {
      const factory = createPiCloudEventFactory(
        { sessionId: scope.sessionId, turnId: scope.turnId, agentId: "root" },
        { initialSequence: this.sequences.get(scope.sessionId) ?? 0 },
      );
      const toolEvents = prepareToolPresentation(commit, documents, factory, {
        conversationId: id,
        maximumOutputBytes: 51200,
      });
      const prepared = text.prepare(commit, documents, factory);
      const events = [
        ...toolEvents,
        ...prepared.events.map((e) => independentText(commit, e, next)),
      ];
      if (events.length || prepared.coveredThrough !== undefined)
        display.push({
          scope,
          events,
          ...(prepared.coveredThrough === undefined
            ? {}
            : { coveredThrough: prepared.coveredThrough }),
        });
      confirm.push(() => {
        prepared.confirmed();
        this.sequences.set(scope.sessionId, factory.currentSequence());
      });
    }
    return {
      display,
      confirmed: () => {
        this.live = next;
        for (const apply of confirm) apply();
      },
    };
  }
}
