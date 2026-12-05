import { useEffect, useMemo, useRef, useState, type RefObject } from "react";
import type {
  ConversationTreeBranchResource,
  ConversationTreeResource,
  NavigationChildren,
} from "@pi-cloud/protocol";
import { useI18n } from "./i18n.tsx";

const MARK_LIMIT = 20;

function compact(value: string, maximum = 76, emptyMessage = "（空消息）"): string {
  const text = value.replace(/\s+/gu, " ").trim();
  const characters = Array.from(text);
  return characters.length > maximum
    ? characters.slice(0, maximum).join("") + "…"
    : text || emptyMessage;
}

function positionElements(scroller: HTMLElement): ReadonlyMap<string, HTMLElement> {
  return new Map(
    Array.from(scroller.querySelectorAll<HTMLElement>("[data-history-position]"), (el) => [
      el.dataset.historyPosition!,
      el,
    ]),
  );
}

function entryElements(scroller: HTMLElement): ReadonlyMap<string, HTMLElement> {
  const elements = new Map<string, HTMLElement>();
  for (const element of scroller.querySelectorAll<HTMLElement>("[data-conversation-entry-id]")) {
    const entryId = element.dataset.conversationEntryId;
    if (entryId !== undefined) elements.set(entryId, element);
  }
  return elements;
}

export function selectConversationNavigationTarget<T>(
  entries: ReadonlyMap<string, T>,
  positions: ReadonlyMap<string, T>,
  target: { turnId?: string; entryId: string; position?: string },
): T | undefined {
  return target.position ? positions.get(target.position) : entries.get(target.entryId);
}

function branchChildren(tree: ConversationTreeResource) {
  const children = new Map<string, ConversationTreeBranchResource[]>();
  for (const branch of tree.branches) {
    if (branch.parentSessionId === null) continue;
    const parent = tree.branches.find(
      (candidate) => candidate.sessionId === branch.parentSessionId,
    );
    // A branch can fork at an assistant answer. Attach it under the last
    // visible input up to that answer in the same Turn.
    const sourceEntry = branch.forkedFromEntryId;
    const exact = parent?.entries.find((entry) => entry.entryId === sourceEntry);
    const anchor =
      exact?.role === "user"
        ? exact.entryId
        : parent?.entries
            .filter(
              (entry) =>
                entry.role === "user" &&
                entry.turnId === branch.forkedFromTurnId &&
                sourceEntry !== null &&
                Number(entry.entryId) <= Number(sourceEntry),
            )
            .at(-1)?.entryId;
    const key = `${branch.parentSessionId}:${anchor ?? "__root__"}`;
    const siblings = children.get(key) ?? [];
    siblings.push(branch);
    children.set(key, siblings);
  }
  return children;
}

type TreePage = (
  sessionId: string,
  cursor?: {
    beforeEntryId?: string;
    aroundTurnId?: string;
    aroundEntryId?: string;
    aroundPosition?: string;
    beforePosition?: string;
    afterPosition?: string;
    afterEntryId?: string;
    flowId?: string;
  },
) => void;

type LoadChildren = (
  sessionId: string,
  entryId: string,
  after: string,
) => Promise<NavigationChildren>;

function ChildLinks({
  group,
  session,
  entry,
  open,
  load,
}: {
  group: NavigationChildren;
  session: string;
  entry: string;
  open: (id: string) => void;
  load: LoadChildren;
}) {
  const { t } = useI18n();
  const [extra, setExtra] = useState<NavigationChildren | null>(null);
  const [busy, setBusy] = useState(false);
  const [failed, setFailed] = useState(false);
  const items = [...group.items, ...(extra?.items ?? [])];
  const next = extra ? extra.next : group.next;
  const more = async () => {
    if (!next || busy) return;
    setBusy(true);
    setFailed(false);
    try {
      const page = await load(session, entry, next);
      setExtra({
        items: [...(extra?.items ?? []), ...page.items],
        ...(page.next ? { next: page.next } : {}),
      });
    } catch {
      setFailed(true);
    } finally {
      setBusy(false);
    }
  };
  return (
    <div className="product-tree-child-links">
      {items.map((item) => (
        <button
          className="product-tree-entry"
          type="button"
          key={item.sessionId}
          onClick={() => open(item.sessionId)}
        >
          <span aria-hidden="true">↳</span>
          <span>{item.name}</span>
        </button>
      ))}
      {next && (
        <button
          className="product-tree-page"
          type="button"
          disabled={busy}
          onClick={() => void more()}
        >
          {failed ? t("tree.retryChildren") : t("tree.moreChildren")}
        </button>
      )}
    </div>
  );
}

type NavigatorProps = {
  tree: ConversationTreeResource | null;
  loading: boolean;
  scrollerRef: RefObject<HTMLElement | null>;
  loadChildren?: LoadChildren | undefined;
  managementActions?: ((sessionId: string) => import("react").ReactNode) | undefined;
  onDeleteChild?: ((sessionId: string, title: string) => void) | undefined;
  onNavigate: (
    sessionId: string,
    target?: { position: string } | { turnId: string; entryId: string },
  ) => void;
  onPage?: TreePage | undefined;
  onJump?: () => void;
};

function viewportPosition(scroller: HTMLElement) {
  const rows = scroller.querySelectorAll<HTMLElement>(
    "[data-history-row-key][data-opening-input-id],[data-history-row-key][data-conversation-turn-id]",
  );
  const anchors = rows.length
    ? rows
    : scroller.querySelectorAll<HTMLElement>("[data-conversation-entry-id]");
  const line = scroller.getBoundingClientRect().top + Math.min(100, scroller.clientHeight * 0.25);
  let current = anchors[0];
  for (const el of anchors) {
    if (el.getBoundingClientRect().top > line) break;
    current = el;
  }
  if (!current) return;
  return {
    position: current.dataset.historyPosition,
    turn: current.dataset.openingInputId ?? current.dataset.conversationTurnId,
    entry: current.dataset.navigationEntry ?? current.dataset.conversationEntryId,
    bottom:
      scroller.dataset.historyHasNewer !== "true" &&
      scroller.scrollHeight - scroller.scrollTop - scroller.clientHeight <= 2,
  };
}

export function ConversationTreeNavigator(props: NavigatorProps) {
  const { tree, scrollerRef, onNavigate, onJump, onDeleteChild, loadChildren } = props;
  const { t } = useI18n();
  const branch = tree?.branches.find((b) => b.sessionId === tree.currentSessionId);
  const entries = useMemo(() => branch?.entries.filter((entry) => entry.role === "user"), [branch]);
  const [active, setActive] = useState("");
  const [dismissed, setDismissed] = useState(false);
  const [offset, setOffset] = useState(() => Math.max(0, (entries?.length ?? 0) - MARK_LIMIT));
  const latest = useRef(props);
  latest.current = props;
  const lastRequested = useRef("");
  const rail = useRef<HTMLElement>(null);
  const key = branch?.sessionId + "/" + (branch?.flowId ?? "");
  useEffect(() => {
    lastRequested.current = "";
  }, [key]);
  useEffect(() => {
    const surface = rail.current?.closest(".product-shell") ?? scrollerRef.current;
    if (!surface || !branch || !entries?.length) return;
    let frame = 0;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let pending = "";
    const update = () => {
      frame = 0;
      const scroller = scrollerRef.current;
      if (!scroller) return;
      const pos = viewportPosition(scroller);
      if (!pos) return;
      const numeric = pos.entry && /^[0-9]+$/.test(pos.entry) ? BigInt(pos.entry) : undefined;
      let index = pos.bottom
        ? entries.length - 1
        : numeric === undefined
          ? entries.findIndex((e) => (e.openingInputId ?? e.turnId) === pos.turn)
          : entries.reduce(
              (last, entry, i) =>
                /^\d+$/.test(entry.entryId) && BigInt(entry.entryId) <= numeric ? i : last,
              -1,
            );
      if (pos.entry && numeric === undefined) {
        const exact = entries.findIndex((e) => e.entryId === pos.entry);
        if (exact >= 0) index = exact;
      }
      setActive(index >= 0 ? entries[index]!.entryId : "");
      setOffset(
        Math.max(0, Math.min(entries.length - MARK_LIMIT, index - Math.floor(MARK_LIMIT / 2))),
      );
      const outsideTurn = numeric === undefined && index < 0 && pos.turn;
      const nearEdge =
        (index < 3 && !!branch.earlierEntryId) ||
        (index >= entries.length - 3 && !!branch.hasLaterEntries);
      let cursor: Parameters<TreePage>[1];
      if (tree?.inputPath && (outsideTurn || nearEdge) && !pos.bottom) {
        if (pos.position && entries.some((e) => e.position))
          cursor = { aroundPosition: pos.position };
        else if (numeric !== undefined) cursor = { aroundEntryId: String(numeric) };
        else if (pos.turn) {
          const current = entries.find((e) => e.openingInputId === pos.turn);
          if (current?.position) cursor = { aroundPosition: current.position };
          else if (!entries.some((e) => e.position)) cursor = { aroundTurnId: pos.turn };
        }
      }
      const latestPage = pos.bottom && branch.hasLaterEntries;
      const requested = latestPage
        ? "latest"
        : (cursor?.aroundPosition ?? cursor?.aroundEntryId ?? cursor?.aroundTurnId ?? "");
      if (!requested || requested === lastRequested.current) {
        clearTimeout(timer);
        pending = "";
        return;
      }
      if (pending === requested) return;
      clearTimeout(timer);
      pending = requested;
      timer = setTimeout(() => {
        pending = "";
        lastRequested.current = requested;
        latest.current.onPage?.(
          branch.sessionId,
          cursor && { ...cursor, ...(branch.flowId ? { flowId: branch.flowId } : {}) },
        );
      }, 140);
    };
    const schedule = () => {
      if (!frame) frame = requestAnimationFrame(update);
    };
    const observer = new MutationObserver(schedule);
    observer.observe(surface, {
      childList: true,
      subtree: true,
      attributes: true,
      attributeFilter: [
        "data-history-row-key",
        "data-navigation-entry",
        "data-conversation-entry-id",
        "data-history-has-newer",
      ],
    });
    const resize = new ResizeObserver(schedule);
    resize.observe(surface);
    surface.addEventListener("scroll", schedule, { passive: true, capture: true });
    schedule();
    return () => {
      surface.removeEventListener("scroll", schedule, true);
      observer.disconnect();
      resize.disconnect();
      cancelAnimationFrame(frame);
      clearTimeout(timer);
    };
  }, [tree, branch, entries, scrollerRef]);

  if (!branch || !entries || !tree) return null;
  const family = branchChildren(tree);
  const loose = family.get(branch.sessionId + ":__root__") ?? [];
  if (!entries.length && !branch.parentSessionId && !loose.length) return null;
  const jump = (entry: (typeof entries)[number]) => {
    onJump?.();
    const scroller = scrollerRef.current;
    const el =
      scroller &&
      selectConversationNavigationTarget(
        entryElements(scroller),
        positionElements(scroller),
        entry,
      );
    if (!el || (!entry.position && el.dataset.conversationTurnId !== entry.turnId))
      onNavigate(
        branch.sessionId,
        entry.position
          ? { position: entry.position }
          : entry.turnId
            ? { turnId: entry.turnId, entryId: entry.entryId }
            : undefined,
      );
    else
      el.scrollIntoView({
        block: "start",
        behavior: window.matchMedia("(prefers-reduced-motion: reduce)").matches
          ? "instant"
          : "smooth",
      });
  };
  const branchActions = (
    <>
      {branch.parentSessionId && (
        <button
          type="button"
          className="product-tree-entry"
          data-nav-parent
          aria-label={t("tree.backToParent")}
          title={t("tree.backToParent")}
          onClick={() =>
            onNavigate(
              branch.parentSessionId!,
              branch.parentPosition
                ? { position: branch.parentPosition }
                : branch.forkedFromTurnId && branch.forkedFromEntryId
                  ? { turnId: branch.forkedFromTurnId, entryId: branch.forkedFromEntryId }
                  : undefined,
            )
          }
        >
          {t("tree.backToParent")}
        </button>
      )}
      {loose.map((child) => (
        <button
          className="product-tree-entry"
          type="button"
          title={child.title}
          aria-label={child.title}
          key={child.sessionId}
          onClick={() => onNavigate(child.sessionId)}
        >
          {child.title}
        </button>
      ))}
      {branch.parentSessionId && props.managementActions?.(branch.sessionId)}
      {branch.parentSessionId && onDeleteChild && (
        <button
          className="product-tree-entry"
          type="button"
          aria-label={t("chat.deleteConversation")}
          title={t("chat.deleteConversation")}
          onClick={() => onDeleteChild(branch.sessionId, branch.title)}
        >
          {t("chat.deleteConversation")}
        </button>
      )}
    </>
  );
  return (
    <nav
      ref={rail}
      className="message-nav-rail"
      aria-label={t("tree.title")}
      aria-busy={props.loading}
      onKeyDown={(e) => {
        if (e.key === "Escape") {
          e.stopPropagation();
          setDismissed(true);
        }
      }}
    >
      {!entries.length && (
        <div
          className="message-nav-stop"
          onMouseEnter={() => setDismissed(false)}
          onFocus={() => setDismissed(false)}
        >
          <button className="message-nav-action" type="button" aria-label={t("tree.title")}>
            ⋯
          </button>
          <div className="message-nav-preview" hidden={dismissed}>
            {branchActions}
          </div>
        </div>
      )}
      {entries.slice(offset, offset + MARK_LIMIT).map((entry, index) => {
        const preview = compact(entry.text, 60, t("tree.emptyMessage"));
        const children = family.get(branch.sessionId + ":" + entry.entryId) ?? [];
        return (
          <div
            className="message-nav-stop"
            key={(branch.flowId ?? branch.sessionId) + "/" + entry.entryId}
            onMouseEnter={() => setDismissed(false)}
            onFocus={() => setDismissed(false)}
          >
            <button
              type="button"
              className="message-nav-mark"
              data-entry-id={entry.entryId}
              aria-current={active === entry.entryId ? "location" : undefined}
              aria-label={preview}
              onClick={() => jump(entry)}
            >
              <span aria-hidden="true" />
            </button>
            <div className="message-nav-preview" hidden={dismissed}>
              <div>{preview}</div>
              {index === 0 && branchActions}
              {entry.children && loadChildren && (
                <ChildLinks
                  key={
                    entry.children.items.map((child) => child.sessionId).join("/") +
                    "/" +
                    (entry.children.next ?? "")
                  }
                  group={entry.children}
                  session={branch.sessionId}
                  entry={entry.entryId}
                  open={onNavigate}
                  load={loadChildren}
                />
              )}
              {children.map((child) => (
                <button
                  type="button"
                  className="product-tree-entry"
                  key={child.sessionId}
                  onClick={() => onNavigate(child.sessionId)}
                >
                  {child.title}
                </button>
              ))}
            </div>
          </div>
        );
      })}
    </nav>
  );
}
