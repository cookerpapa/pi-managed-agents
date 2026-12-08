import { encodeFlowPosition } from "@pi-cloud/runtime-core/flow-history-position";
import { childrenAtInputs, placedInputNavigation } from "./placed-input-navigation.ts";
import {
  flowRootMessageTurns,
  rootMessageNavigation,
  rootMessageTurns,
} from "@pi-cloud/runtime-core/root-message-history";
import { replacePrunedHistory } from "./conversation-history-retention.ts";
import { freezeForkHistory } from "@pi-cloud/runtime-core/frozen-history";
import { readNavigationEntries } from "@pi-cloud/pi-session-postgres/durable";
import { createHash, randomUUID } from "node:crypto";
import type { Database } from "@pi-cloud/database";
import { forkIdleConversation, importForkHistory } from "@pi-cloud/pi-session-postgres/durable";
import type {
  ConversationForkResource,
  ConversationPruneResource,
  ConversationTreeBranchResource,
  ConversationTreeEntryResource,
  ConversationTreeResource,
  ConversationTreeView,
  CreateConversationForkRequest,
  CreateConversationPruneRequest,
  DelegatedSessionSummaryResource,
} from "@pi-cloud/protocol";
import { sql, type Kysely, type Transaction } from "kysely";
import { ControlPlaneStoreError } from "./control-plane-store-error.ts";
import {
  loadDelegatedSessionSummaries,
  loadDelegatedSessionTreeSummaries,
} from "./delegated-session-projection.ts";

const MAX_TREE_BRANCHES = 100;
// Bound one navigation response, never the lifetime history accepted by Fork/prune.
const MAX_TREE_VIEW_ENTRIES = 10_000;
const MAX_TREE_DELEGATIONS = 500;

type SessionRow = {
  id: string;
  title: string;
  parentSessionId: string | null;
  forkTurnId: string | null;
  forkEntryId: string | null;
};

type PiEntryRow = {
  id: string;
  turnId: string | null;
  seq: string;
  parentId: string | null;
  type: string;
  timestampMs: string;
  payload: Record<string, unknown>;
};

type CompletedTurnRow = {
  sessionId: string;
  turnId: string;
  mailboxPosition: string;
};

type PiSessionBinding = {
  productSessionId: string;
  piSessionId: string;
  piConversationId: string | null;
  contextBaseEntryId: string | null;
  forkEntryId: string | null;
};

type MappedEntry = ConversationTreeEntryResource & { readonly index: number };

function safeInteger(value: string | number, description: string): number {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0) {
    throw new ControlPlaneStoreError("control_plane_misconfigured", `${description} is invalid`);
  }
  return parsed;
}

function messageFromPayload(payload: Record<string, unknown>): Record<string, unknown> | null {
  const message = Array.isArray(payload.model)
    ? payload.model.find(
        (item: { role?: string }) => item.role === "user" || item.role === "assistant",
      )
    : undefined;
  return typeof message === "object" && message !== null && !Array.isArray(message)
    ? (message as Record<string, unknown>)
    : null;
}

function messageText(message: Record<string, unknown>): string {
  if (typeof message.content === "string") return message.content;
  if (!Array.isArray(message.content)) return "";
  return message.content
    .flatMap((part) => {
      if (typeof part !== "object" || part === null || Array.isArray(part)) return [];
      const value = part as Record<string, unknown>;
      return value.type === "text" && typeof value.text === "string" ? [value.text] : [];
    })
    .join("\n");
}

function isFinalAssistant(message: Record<string, unknown>): boolean {
  if (message.role !== "assistant" || typeof message.stopReason !== "string") return false;
  return !["toolUse", "error", "aborted", "pending", "deferred"].includes(message.stopReason);
}

function sha256(value: unknown): string {
  return createHash("sha256").update(JSON.stringify(value)).digest("hex");
}

function isoFromMilliseconds(value: string): string {
  const date = new Date(safeInteger(value, "Pi entry timestamp"));
  if (Number.isNaN(date.valueOf())) {
    throw new ControlPlaneStoreError(
      "control_plane_misconfigured",
      "Pi entry timestamp is invalid",
    );
  }
  return date.toISOString();
}

function activeBranch(rows: readonly PiEntryRow[], leafId: string | null): PiEntryRow[] {
  if (leafId === null) return [];
  const byId = new Map(rows.map((row) => [row.id, row] as const));
  const reversed: PiEntryRow[] = [];
  const seen = new Set<string>();
  let cursor: string | null = leafId;
  while (cursor !== null) {
    if (seen.has(cursor)) {
      throw new ControlPlaneStoreError(
        "control_plane_misconfigured",
        "Pi Session tree contains a cycle",
      );
    }
    seen.add(cursor);
    const row = byId.get(cursor);
    if (row === undefined) {
      throw new ControlPlaneStoreError(
        "control_plane_misconfigured",
        "Pi Session tree has a missing parent",
      );
    }
    reversed.push(row);
    cursor = row.parentId;
  }
  return reversed.reverse();
}

function ownBranch(branch: readonly PiEntryRow[], forkEntryId: string | null): PiEntryRow[] {
  if (forkEntryId === null) return [...branch];
  const anchor = branch.findIndex((entry) => entry.id === forkEntryId);
  // The original source point is provenance; an independent branch may be pruned before it.
  return anchor < 0 ? [...branch] : branch.slice(anchor + 1);
}

function mappedConversationEntries(
  branch: readonly PiEntryRow[],
  turns: readonly CompletedTurnRow[],
  allMessages = false,
): MappedEntry[] {
  const completed = new Set(turns.map((turn) => turn.turnId));
  const users = new Map<string, MappedEntry>();
  const finals = new Map<string, MappedEntry>();
  const all: MappedEntry[] = [];
  for (const [index, entry] of branch.entries()) {
    if (entry.turnId === null || !completed.has(entry.turnId)) continue;
    const message = messageFromPayload(entry.payload);
    if (message === null) continue;
    const finalAssistant = isFinalAssistant(message);
    if (message.role !== "user" && !finalAssistant) continue;
    const mapped: MappedEntry = {
      entryId: entry.id,
      parentEntryId: entry.parentId,
      turnId: entry.turnId,
      role: finalAssistant ? "assistant" : "user",
      text: messageText(message),
      finalAssistant,
      createdAt: isoFromMilliseconds(entry.timestampMs),
      index,
    };
    all.push(mapped);
    if (finalAssistant) finals.set(entry.turnId, mapped);
    else if (!users.has(entry.turnId)) users.set(entry.turnId, mapped);
  }
  if (allMessages) return all;
  const result: MappedEntry[] = [];
  for (const final of [...finals.values()].sort((a, b) => a.index - b.index)) {
    const user = final.turnId ? users.get(final.turnId) : undefined;
    if (user !== undefined) result.push(user);
    result.push(final);
  }
  return result;
}

async function sessionBindings(
  database: Kysely<Database> | Transaction<Database>,
  tenantId: string,
  sessionIds: readonly string[],
): Promise<PiSessionBinding[]> {
  if (sessionIds.length === 0) return [];
  return database
    .selectFrom("sessions as session")
    .leftJoin("subagent_conversations as execution", (join) =>
      join
        .onRef("execution.tenant_id", "=", "session.tenant_id")
        .onRef("execution.child_session_id", "=", "session.id"),
    )
    .select([
      "session.id as productSessionId",
      "session.pi_session_id as piSessionId",
      "session.pi_conversation_id as piConversationId",
      "session.conversation_fork_entry_id as forkEntryId",
      "execution.pi_context_base_entry_id as contextBaseEntryId",
    ])
    .where("session.tenant_id", "=", tenantId)
    .where("session.id", "in", sessionIds)
    .execute();
}

/** Validate one requested point through the native path and indexed captions.
 * Shared bases already enforce publication membership; IDs are only path order. */
async function completedNavigationTarget(
  database: Kysely<Database> | Transaction<Database>,
  tenantId: string,
  binding: PiSessionBinding | undefined,
  request: { turnId: string; entryId: string },
) {
  if (!binding?.piConversationId) return undefined;
  const entryId = safeInteger(request.entryId, "Pi entry ID");
  const page = await readNavigationEntries(database, {
    tenantId,
    sessionId: binding.piSessionId,
    conversationId: safeInteger(binding.piConversationId, "Pi conversation ID"),
    from: entryId,
    through: entryId,
    limit: 1,
  });
  const target = page.entries[0];
  if (!target?.finalAssistant || target.id !== entryId || target.turnId !== request.turnId)
    return undefined;
  return (
    await sql<{ mailboxPosition: string; sequence: string; ordinal: number }>`
    select h.mailbox_position::text as "mailboxPosition",r.seq::text as sequence,r.ordinal
    from pi_history_turns h join pi_durable_records r
      on r.tenant_id=h.tenant_id and r.session_id=h.pi_session_id
        and r.id=${request.entryId}::bigint and r.kind='entry'
    where h.tenant_id=${tenantId}::uuid and h.session_id=${binding.productSessionId}::uuid
      and h.turn_id=${request.turnId}::uuid and h.state='completed' and not h.waiting_for_seal
  `.execute(database)
  ).rows[0];
}

function conversationLeaves(
  entries: ReadonlyMap<string, readonly PiEntryRow[]>,
): Map<string, string | null> {
  return new Map([...entries].map(([id, rows]) => [id, rows.at(-1)?.id ?? null]));
}

/** The matched message store installs history and pins inside the public Fork transaction. */
export type MessageHistoryMutations = {
  readonly placedInputNavigation?: boolean;
  readonly sessionReadSchema?: string;
  readonly singleSessionRow?: boolean;
  orderedPrune?(
    tenant: string,
    session: string,
    key: string,
    request: CreateConversationPruneRequest,
    digest: string,
  ): Promise<ConversationPruneResource>;
  readonly schema: string;
  fork(
    tx: Transaction<Database>,
    tenant: string,
    source: string,
    target: string,
    request: CreateConversationForkRequest,
    key: string,
    fingerprint: string,
  ): Promise<boolean>;
  prune(
    tx: Transaction<Database>,
    tenant: string,
    source: string,
    request: CreateConversationPruneRequest,
    key: string,
  ): Promise<{ turns: number; children: number }>;
  retire(tx: Transaction<Database>, tenant: string, source: string): Promise<string[]>;
};

export class ConversationTreeService {
  readonly #messageHistory: MessageHistoryMutations | undefined;
  readonly #database: Kysely<Database>;
  readonly #readDatabase: Kysely<Database>;
  readonly #rootMessageHistory: boolean;
  readonly #idGenerator: () => string;
  readonly #onForkTiming:
    ((stage: "native" | "presentation" | "images", milliseconds: number) => void) | undefined;

  constructor(options: {
    database: Kysely<Database>;
    readDatabase?: Kysely<Database>;
    rootMessageHistory?: boolean;
    messageHistoryMutations?: MessageHistoryMutations;
    idGenerator?: () => string;
    onForkTiming?: (stage: "native" | "presentation" | "images", milliseconds: number) => void;
  }) {
    this.#messageHistory = options.messageHistoryMutations;
    this.#database = options.database;
    this.#rootMessageHistory = options.rootMessageHistory ?? false;
    this.#readDatabase = options.readDatabase ?? options.database;
    this.#idGenerator = options.idGenerator ?? randomUUID;
    this.#onForkTiming = options.onForkTiming;
  }

  async #measureFork<T>(
    stage: "native" | "presentation" | "images",
    work: () => Promise<T>,
  ): Promise<T> {
    if (!this.#onForkTiming) return work();
    const started = performance.now();
    try {
      return await work();
    } finally {
      // Diagnostics cannot change a mutation's commit/rollback result.
      try {
        this.#onForkTiming(stage, performance.now() - started);
      } catch {}
    }
  }

  async tree(
    tenantId: string,
    currentSessionId: string,
    view: ConversationTreeView,
    navigation: {
      branchSessionId?: string;
      beforeEntryId?: string;
      aroundTurnId?: string;
      aroundEntryId?: string;
      aroundPosition?: string;
      beforePosition?: string;
      afterPosition?: string;
      afterEntryId?: string;
      flowId?: string;
    } = {},
  ): Promise<ConversationTreeResource> {
    return this.#readDatabase
      .transaction()
      .setIsolationLevel("repeatable read")
      .execute(async (database) => {
        const store = this.#messageHistory;
        if (
          [
            navigation.beforeEntryId,
            navigation.afterEntryId,
            navigation.aroundEntryId,
            navigation.aroundTurnId,
            navigation.aroundPosition,
            navigation.beforePosition,
            navigation.afterPosition,
          ].filter(Boolean).length > 1
        )
          throw new ControlPlaneStoreError("invalid_request", "Choose one navigation direction");
        if (!store?.placedInputNavigation) {
          if (
            navigation.aroundTurnId ||
            navigation.aroundEntryId ||
            navigation.afterEntryId ||
            navigation.flowId
          )
            throw new ControlPlaneStoreError("invalid_request", "Unsupported navigation cursor");
          return this.#readTree(database, tenantId, currentSessionId, view, navigation);
        }
        if (navigation.branchSessionId && navigation.branchSessionId !== currentSessionId)
          throw new ControlPlaneStoreError("not_found", "Navigation belongs to another Session");
        const {
          rows: [session],
        } = await sql<{
          flow_id: string;
          family_id: string;
          parent_session_id: string | null;
          parent_input_entry: string | null;
          parent_call_flow_id: string | null;
          context_mode: "branch" | "fresh" | null;
          title: string;
        }>`select s.flow_id,s.family_id,s.parent_session_id,s.parent_input_entry,s.parent_call_flow_id,
          s.context_mode,coalesce(nullif(p.title,''),s.agent_name) title from ${sql.id(store.schema, "sessions")} s
          join public.sessions p on p.tenant_id=s.tenant_id and p.id=s.id and p.pruned_at is null
          where s.tenant_id=${tenantId}::uuid and s.id=${currentSessionId}::uuid`.execute(database);
        if (!session) throw new ControlPlaneStoreError("not_found", "Conversation was not found");
        if (navigation.flowId && navigation.flowId !== session.flow_id)
          throw new ControlPlaneStoreError("conflict", "Navigation history changed");
        if (navigation.aroundTurnId)
          throw new ControlPlaneStoreError("invalid_request", "Use a visible message position");
        const around = navigation.aroundEntryId;
        const page = await placedInputNavigation(
          database,
          store.schema,
          tenantId,
          currentSessionId,
          20,
          session.flow_id,
          navigation.beforeEntryId,
          navigation.afterEntryId,
          around,
          navigation.aroundPosition,
          navigation.beforePosition,
          navigation.afterPosition,
        );
        const children = await childrenAtInputs(
          database,
          store.schema,
          tenantId,
          currentSessionId,
          page.entries.map((e) => e.entryId),
          3,
        );
        for (const entry of page.entries) {
          const group = children.get(entry.entryId);
          if (group) entry.children = group;
        }
        const openings = [...new Set(page.entries.map((e) => e.openingInputId))];
        const { rows: answers } = await sql<{
          group_id: string;
          flow_id: string;
          seq: string;
          ordinal: number;
          entry_id: string | null;
          role: string;
          source_topic: string;
          source_partition: number;
          source_offset: string;
        }>`select distinct on (o.input_id) o.input_id group_id,a.* from ${sql.id(store.schema, "web_history_ranges")}(${tenantId}::uuid,${currentSessionId}::uuid) f
          join ${sql.id(store.schema, "messages")} h on h.tenant_id=${tenantId}::uuid and h.flow_id=f.physical and (pma_segments.message_history_metadata(h.content)->'inputDisplay') ? 'initial'
            and (pma_segments.message_history_metadata(h.content)->>'inputId')=any(${openings}::text[])
          cross join lateral (select (pma_segments.message_history_metadata(h.content)->>'inputId') input_id) o
          cross join lateral(select b.source_offset,b.content::jsonb->>'outcome' outcome from ${sql.id(store.schema, "messages")} b
            where b.tenant_id=h.tenant_id and b.flow_id=h.flow_id and b.role='pma.writer-seal'
              and b.source_offset>=h.source_offset and b.content::jsonb->>'outcome'<>'worker_lost' order by b.source_offset limit 1) end_of_work
          cross join lateral (select m.flow_id,m.commit_seq seq,m.ordinal,m.entry_id,m.role,m.source_topic,m.source_partition,m.source_offset
            from ${sql.id(store.schema, "chat_history_records")} m where m.tenant_id=h.tenant_id and m.flow_id=f.physical
              and (m.commit_seq,m.ordinal)<=(f.cut_seq,f.cut_ordinal) and m.source_offset between h.source_offset and end_of_work.source_offset
              and (m.role='assistant' and m.entry_id between f.entry_lo and f.entry_hi and m.content::jsonb#>>'{model,0,stopReason}' in ('stop','length','aborted')
                 or m.role='pma.interrupted-text' and (f.cut_offset is null or m.source_offset<=f.cut_offset)
                    and (m.commit_seq<f.cut_seq or f.tail_coverage is null or m.display_through<=f.tail_coverage))
              order by m.source_offset desc,m.ordinal desc limit 1) a
          where end_of_work.outcome in ('completed','cancelled') order by o.input_id,a.source_offset desc`.execute(
          database,
        );
        const answerAnchors = answers.map((a) => ({
          openingInputId: a.group_id,
          ...(a.entry_id ? { entryId: a.entry_id } : {}),
          position: encodeFlowPosition({
            version: 4,
            session: currentSessionId,
            window: session.flow_id,
            source: a.flow_id,
            topic: a.source_topic,
            partition: a.source_partition,
            offset: a.source_offset,
            slot: a.ordinal,
          }),
        }));
        let parentPosition: string | undefined;
        if (session.parent_session_id && session.parent_input_entry) {
          const parent = session.parent_session_id;
          const {
            rows: [input],
          } = await sql<{
            window: string;
            src: string;
            topic: string;
            part: number;
            pos: string;
            ordinal: number;
          }>`select s.flow_id as window,m.flow_id as src,m.source_topic topic,m.source_partition part,m.source_offset::text pos,m.ordinal
            from ${sql.id(store.schema, "sessions")} s cross join lateral ${sql.id(store.schema, "web_history_ranges")}(s.tenant_id,s.id) f
            join ${sql.id(store.schema, "messages")} m on m.tenant_id=s.tenant_id and m.flow_id=f.physical
              and m.flow_id=${session.parent_call_flow_id}::uuid and m.entry_id=${session.parent_input_entry}::bigint and (pma_segments.message_history_metadata(m.content)->'inputDisplay') is not null
              and m.entry_id between f.entry_lo and f.entry_hi and (m.commit_seq,m.ordinal)<=(f.cut_seq,f.cut_ordinal)
            where s.tenant_id=${tenantId}::uuid and s.id=${parent}::uuid`.execute(database);
          if (input)
            parentPosition = encodeFlowPosition({
              version: 4,
              session: parent,
              window: input.window,
              source: input.src,
              topic: input.topic,
              partition: input.part,
              offset: input.pos,
              slot: input.ordinal,
            });
        }
        return {
          rootSessionId: session.family_id,
          currentSessionId,
          view,
          inputPath: true,
          delegatedSessions: [],
          branches: [
            {
              kind: session.parent_session_id ? "subagent" : "conversation",
              sessionId: currentSessionId,
              title: session.title,
              parentSessionId: session.parent_session_id,
              ...(session.context_mode ? { contextMode: session.context_mode } : {}),
              ...(parentPosition ? { parentPosition } : {}),
              forkedFromTurnId: null,
              forkedFromEntryId: session.parent_input_entry,
              current: true,
              flowId: session.flow_id,
              ...page,
              answerAnchors,
            },
          ],
        };
      });
  }

  async navigationChildren(tenant: string, session: string, entry: string, after: string) {
    if (!this.#messageHistory?.placedInputNavigation)
      throw new ControlPlaneStoreError("not_found", "Unknown navigation");
    const visible = await this.#readDatabase
      .withSchema("public")
      .selectFrom("sessions")
      .select("id")
      .where("tenant_id", "=", tenant)
      .where("id", "=", session)
      .where("pruned_at", "is", null)
      .executeTakeFirst();
    if (!visible) throw new ControlPlaneStoreError("not_found", "Conversation was not found");
    const pages = await childrenAtInputs(
      this.#readDatabase,
      this.#messageHistory.schema,
      tenant,
      session,
      [entry],
      32,
      after,
    );
    return pages.get(entry) ?? { items: [] };
  }

  async #readTree(
    database: Transaction<Database>,
    tenantId: string,
    currentSessionId: string,
    view: ConversationTreeView,
    navigation: {
      branchSessionId?: string;
      beforeEntryId?: string;
      aroundTurnId?: string;
      aroundEntryId?: string;
      aroundPosition?: string;
      beforePosition?: string;
      afterPosition?: string;
      afterEntryId?: string;
      flowId?: string;
    } = {},
  ): Promise<ConversationTreeResource> {
    const selected = await database
      .selectFrom("sessions")
      .select(["id", "session_kind as sessionKind"])
      .where("tenant_id", "=", tenantId)
      .where("id", "=", currentSessionId)
      .where("pruned_at", "is", null)
      .executeTakeFirst();
    if (selected === undefined) {
      throw new ControlPlaneStoreError("not_found", "Conversation was not found");
    }
    const selectedExecution =
      selected.sessionKind === "subagent"
        ? await database
            .selectFrom("subagent_executions")
            .select([
              "id as executionId",
              "parent_session_id as parentSessionId",
              "root_session_id as rootSessionId",
              "parent_execution_id as parentExecutionId",
              "depth",
              "created_at as createdAt",
              "context_mode as contextMode",
            ])
            .where("tenant_id", "=", tenantId)
            .where("child_session_id", "=", selected.id)
            .executeTakeFirst()
        : undefined;
    const humanSessionId =
      selected.sessionKind === "conversation" ? selected.id : selectedExecution?.rootSessionId;
    if (humanSessionId === undefined) {
      throw new ControlPlaneStoreError(
        "control_plane_misconfigured",
        "Delegated Session has no parent execution",
      );
    }
    const lineage =
      view === "focus"
        ? [
            await database
              .selectFrom("sessions")
              .select([
                "id",
                "title",
                "conversation_parent_session_id as parentSessionId",
                "conversation_fork_turn_id as forkTurnId",
                "conversation_fork_entry_id as forkEntryId",
              ])
              .where("tenant_id", "=", tenantId)
              .where("id", "=", humanSessionId)
              .where("pruned_at", "is", null)
              .executeTakeFirstOrThrow(),
          ]
        : await this.#lineage(database, tenantId, humanSessionId);
    const humanRootSessionId = lineage[0]!.id;
    const humanSessions =
      view === "focus"
        ? [lineage.at(-1)!]
        : await this.#family(database, tenantId, humanRootSessionId);
    const delegated = await this.#delegatedFamily(
      database,
      tenantId,
      view === "full" ? humanSessions.map((session) => session.id) : [selected.id],
    );
    // Focused human views need child relationship metadata for progress, but
    // must not open child histories just to display that metadata.
    const historyDelegates =
      view === "focus" && selected.sessionKind === "conversation" ? [] : delegated;
    const delegatedBySession = new Map(
      delegated.map((summary) => [summary.sessionId, summary] as const),
    );
    const selectedDelegated =
      selected.sessionKind === "subagent"
        ? (delegatedBySession.get(selected.id) ??
          (await this.#delegatedSummary(database, tenantId, selected.id)))
        : undefined;
    const selectedDelegatedAncestorSessionIds =
      selectedExecution === undefined
        ? []
        : await this.#delegatedAncestorSessionIds(
            database,
            tenantId,
            selectedExecution.executionId,
          );
    const sessionIds = [
      ...humanSessions.map((session) => session.id),
      ...historyDelegates.map((summary) => summary.sessionId),
      ...selectedDelegatedAncestorSessionIds,
      ...(selectedDelegated === undefined ? [] : [selectedDelegated.sessionId]),
    ];
    const uniqueSessionIds = [...new Set(sessionIds)];
    const bindings = await sessionBindings(database, tenantId, uniqueSessionIds);
    const bindingBySession = new Map(
      bindings.map((binding) => [binding.productSessionId, binding] as const),
    );
    const navigationSession = navigation.branchSessionId ?? currentSessionId;
    if (!uniqueSessionIds.includes(navigationSession))
      throw new ControlPlaneStoreError("not_found", "Navigation branch is outside this view");
    const entriesBySession = new Map<string, PiEntryRow[]>();
    const navigationPages = new Map<string, { earlierEntryId?: string; hasLaterEntries?: true }>();
    for (const binding of bindings) {
      if (binding.piConversationId === null) {
        entriesBySession.set(binding.productSessionId, []);
        continue;
      }
      const child = humanSessions.find((s) => s.parentSessionId === binding.productSessionId);
      const prefix = view === "focus" ? child?.forkEntryId : undefined;
      const wanted =
        binding.productSessionId === currentSessionId ||
        binding.productSessionId === navigationSession ||
        (view === "focus" && humanSessions.some((s) => s.id === binding.productSessionId));
      const before =
        binding.productSessionId === navigationSession ? navigation.beforeEntryId : undefined;
      const forced = [
        binding.contextBaseEntryId,
        binding.forkEntryId,
        ...humanSessions
          .filter((s) => s.parentSessionId === binding.productSessionId)
          .map((s) => s.forkEntryId),
      ]
        .filter((id): id is string => id !== null && id !== undefined)
        .map(Number);
      const segmentView =
        this.#messageHistory && humanSessions.some((s) => s.id === binding.productSessionId);
      const source = segmentView
        ? rootMessageNavigation
        : this.#rootMessageHistory &&
            Number(binding.piConversationId) === 1 &&
            humanSessions.some(
              (s) => s.id === binding.productSessionId && s.parentSessionId === null,
            )
          ? rootMessageNavigation
          : readNavigationEntries;
      const page = await source(database, {
        tenantId,
        sessionId: binding.piSessionId,
        conversationId: Number(binding.piConversationId),
        limit: wanted ? 80 : 8,
        ...(segmentView ? { windowId: binding.productSessionId } : {}),
        ...(view === "focus" ||
        binding.productSessionId === humanRootSessionId ||
        binding.productSessionId === selectedDelegated?.sessionId
          ? {}
          : {
              from: Math.max(
                Number(binding.contextBaseEntryId ?? 0),
                Number(binding.forkEntryId ?? 0),
              ),
            }),
        through: Math.min(
          prefix ? Number(prefix) : Number.MAX_SAFE_INTEGER,
          before ? Number(before) - 1 : Number.MAX_SAFE_INTEGER,
        ),
        includeIds: forced,
      });
      entriesBySession.set(
        binding.productSessionId,
        page.entries.map((e, index) => ({
          id: String(e.id),
          seq: String(e.seq),
          turnId: e.turnId,
          parentId: index ? String(page.entries[index - 1]!.id) : null,
          type: e.kind,
          timestampMs: String(Date.parse(e.createdAt)),
          payload: {
            model: [
              {
                role: e.role,
                content: e.text,
                ...(e.finalAssistant ? { stopReason: "stop" } : {}),
              },
            ],
          },
        })),
      );
      navigationPages.set(binding.productSessionId, {
        ...(page.hasMore && page.beforeId ? { earlierEntryId: page.beforeId } : {}),
        ...(before ? { hasLaterEntries: true as const } : {}),
      });
    }
    const visibleTurnIds = [
      ...new Set(
        [...entriesBySession.values()].flatMap((rows) =>
          rows.flatMap((r) => (r.turnId ? [r.turnId] : [])),
        ),
      ),
    ];
    const rootOnly =
      this.#rootMessageHistory &&
      !historyDelegates.length &&
      humanSessions.every((s) => s.parentSessionId === null) &&
      !selectedDelegated;
    const turnSource =
      this.#messageHistory && humanSessions.length
        ? sql`(${sql.join(
            humanSessions.map((s) => sql`select * from ${flowRootMessageTurns(tenantId, s.id)}`),
            sql` union all `,
          )}) scoped_turns`
        : rootOnly
          ? rootMessageTurns
          : sql`pi_history_turns`;
    const turnRows = visibleTurnIds.length
      ? (
          await sql<CompletedTurnRow>`select session_id as "sessionId",turn_id as "turnId",mailbox_position::text as "mailboxPosition"
      from ${turnSource} where tenant_id=${tenantId}::uuid and session_id=any(${uniqueSessionIds}::uuid[])
        and turn_id=any(${visibleTurnIds}::uuid[]) and state='completed' and not waiting_for_seal`.execute(
            database,
          )
        ).rows
      : [];
    const turnsBySession = new Map<string, CompletedTurnRow[]>();
    for (const row of turnRows) {
      const rows = turnsBySession.get(row.sessionId) ?? [];
      rows.push(row);
      turnsBySession.set(row.sessionId, rows);
    }
    const leaves = conversationLeaves(entriesBySession);
    let entryCount = 0;
    const humanBranches: ConversationTreeBranchResource[] = humanSessions.map((session) => {
      const allEntries = entriesBySession.get(session.id) ?? [];
      const branch = ownBranch(
        activeBranch(allEntries, leaves.get(session.id) ?? null),
        view === "focus" || session.id === humanRootSessionId ? null : session.forkEntryId,
      );
      let mapped = mappedConversationEntries(branch, turnsBySession.get(session.id) ?? [], true);
      entryCount += mapped.length;
      if (entryCount > MAX_TREE_VIEW_ENTRIES) {
        throw new ControlPlaneStoreError("invalid_request", "Conversation tree is too large");
      }
      return {
        kind: "conversation",
        sessionId: session.id,
        title: session.title,
        parentSessionId: session.parentSessionId,
        forkedFromTurnId: session.forkTurnId,
        forkedFromEntryId: session.forkEntryId,
        current: session.id === currentSessionId,
        ...navigationPages.get(session.id),
        entries: mapped.map(({ index: _index, ...entry }) => entry),
      };
    });
    const humanBranchBySession = new Map(
      humanBranches.map((branch) => [branch.sessionId, branch] as const),
    );

    const delegatedBranches: ConversationTreeBranchResource[] = [];
    for (const summary of historyDelegates) {
      const binding = bindingBySession.get(summary.sessionId);
      if (binding === undefined) {
        throw new ControlPlaneStoreError(
          "control_plane_misconfigured",
          "Delegated Session has no Pi lane binding",
        );
      }
      const ownEntries = ownBranch(
        activeBranch(
          entriesBySession.get(summary.sessionId) ?? [],
          leaves.get(summary.sessionId) ?? null,
        ),
        binding.contextBaseEntryId,
      );
      const mapped = mappedConversationEntries(
        ownEntries,
        turnsBySession.get(summary.sessionId) ?? [],
        true,
      );
      entryCount += mapped.length;
      if (entryCount > MAX_TREE_VIEW_ENTRIES) {
        throw new ControlPlaneStoreError("invalid_request", "Conversation tree is too large");
      }
      const parentBranch =
        humanBranchBySession.get(summary.parentSessionId) ??
        delegatedBranches.find((branch) => branch.sessionId === summary.parentSessionId);
      const anchor = parentBranch?.entries
        .filter((entry) => entry.turnId === summary.parentTurnId)
        .at(-1);
      delegatedBranches.push({
        kind: "subagent",
        sessionId: summary.sessionId,
        title: summary.title,
        parentSessionId: summary.parentSessionId,
        forkedFromTurnId: summary.parentTurnId,
        forkedFromEntryId: anchor?.entryId ?? null,
        current: summary.sessionId === currentSessionId,
        contextMode: summary.contextMode,
        sandboxMode: summary.sandboxMode,
        delegatedState: summary.state,
        ...navigationPages.get(summary.sessionId),
        entries: mapped.map(({ index: _index, ...entry }) => entry),
      });
    }

    if (view === "focus" && selectedDelegated !== undefined) {
      const active = activeBranch(
        entriesBySession.get(selectedDelegated.sessionId) ?? [],
        leaves.get(selectedDelegated.sessionId) ?? null,
      );
      const binding = bindingBySession.get(selectedDelegated.sessionId);
      if (binding === undefined) {
        throw new ControlPlaneStoreError(
          "control_plane_misconfigured",
          "Delegated Session has no Pi lane binding",
        );
      }
      const contextBaseIndex =
        binding.contextBaseEntryId === null
          ? -1
          : active.findIndex((entry) => entry.id === binding.contextBaseEntryId);
      if (binding.contextBaseEntryId !== null && contextBaseIndex < 0) {
        throw new ControlPlaneStoreError(
          "control_plane_misconfigured",
          "Delegated Session context boundary is missing from its Pi lane",
        );
      }
      const inheritedBranch = active.slice(0, contextBaseIndex + 1);
      const inheritedTurns = [
        ...lineage.map((session) => session.id),
        ...selectedDelegatedAncestorSessionIds.filter(
          (sessionId) => sessionId !== selectedDelegated.sessionId,
        ),
      ]
        .flatMap((sessionId) => turnsBySession.get(sessionId) ?? [])
        .filter((turn) => turn.turnId !== selectedDelegated.parentTurnId);
      const inherited = mappedConversationEntries(inheritedBranch, inheritedTurns, true);
      const pendingParentUser = inheritedBranch.find((entry) => {
        if (entry.turnId !== selectedDelegated.parentTurnId || entry.type !== "message")
          return false;
        return messageFromPayload(entry.payload)?.role === "user";
      });
      if (pendingParentUser !== undefined) {
        inherited.push({
          entryId: pendingParentUser.id,
          parentEntryId: pendingParentUser.parentId,
          turnId: selectedDelegated.parentTurnId,
          role: "user",
          text: messageText(messageFromPayload(pendingParentUser.payload)!),
          finalAssistant: false,
          createdAt: isoFromMilliseconds(pendingParentUser.timestampMs),
          index: active.indexOf(pendingParentUser),
        });
      }
      const own = mappedConversationEntries(
        active.slice(contextBaseIndex + 1),
        turnsBySession.get(selectedDelegated.sessionId) ?? [],
        true,
      );
      const mapped = [...inherited, ...own];
      if (mapped.length > MAX_TREE_VIEW_ENTRIES) {
        throw new ControlPlaneStoreError("invalid_request", "Conversation tree is too large");
      }
      const focusedRoot: ConversationTreeBranchResource = {
        kind: "subagent",
        sessionId: selectedDelegated.sessionId,
        title: selectedDelegated.title,
        parentSessionId: null,
        forkedFromTurnId: null,
        forkedFromEntryId: null,
        current: true,
        contextMode: selectedDelegated.contextMode,
        sandboxMode: selectedDelegated.sandboxMode,
        delegatedState: selectedDelegated.state,
        ...navigationPages.get(selectedDelegated.sessionId),
        entries: mapped.map(({ index: _index, ...entry }) => entry),
      };
      const focusedDescendants = delegatedBranches.map((branch) => {
        if (branch.parentSessionId !== selectedDelegated.sessionId) return branch;
        const anchor = focusedRoot.entries
          .filter((entry) => entry.turnId === branch.forkedFromTurnId)
          .at(-1);
        return { ...branch, forkedFromEntryId: anchor?.entryId ?? null };
      });
      return {
        rootSessionId: selectedDelegated.sessionId,
        currentSessionId,
        view,
        branches: [focusedRoot, ...focusedDescendants],
        delegatedSessions: [selectedDelegated, ...delegated],
      };
    }

    const branches = [...humanBranches, ...(view === "full" ? delegatedBranches : [])];
    if (branches.length > MAX_TREE_BRANCHES) {
      throw new ControlPlaneStoreError(
        "invalid_request",
        "Conversation tree has too many branches",
      );
    }
    return {
      rootSessionId: humanRootSessionId,
      currentSessionId,
      view,
      branches,
      delegatedSessions: delegated,
    };
  }

  async #delegatedSummary(
    database: Transaction<Database>,
    tenantId: string,
    childSessionId: string,
  ): Promise<DelegatedSessionSummaryResource> {
    const execution = await database
      .selectFrom("subagent_executions")
      .select("parent_session_id as parentSessionId")
      .where("tenant_id", "=", tenantId)
      .where("child_session_id", "=", childSessionId)
      .executeTakeFirst();
    if (execution === undefined) {
      throw new ControlPlaneStoreError(
        "control_plane_misconfigured",
        "Delegated Session has no parent execution",
      );
    }
    const loaded = await loadDelegatedSessionSummaries(database, {
      tenantId,
      parentSessionIds: [execution.parentSessionId],
      maximum: MAX_TREE_DELEGATIONS,
    });
    const summary = loaded.items.find((item) => item.sessionId === childSessionId);
    if (summary === undefined) {
      throw new ControlPlaneStoreError(
        "control_plane_misconfigured",
        "Delegated Session projection is missing",
      );
    }
    return summary;
  }

  async #delegatedFamily(
    database: Transaction<Database>,
    tenantId: string,
    initialParentSessionIds: readonly string[],
  ): Promise<DelegatedSessionSummaryResource[]> {
    const loaded = await loadDelegatedSessionTreeSummaries(database, {
      tenantId,
      rootParentSessionIds: initialParentSessionIds,
      rootMessageHistory: this.#rootMessageHistory,
      maximum: MAX_TREE_DELEGATIONS,
    });
    if (loaded.truncated) {
      throw new ControlPlaneStoreError(
        "invalid_request",
        "Conversation tree has too many delegates",
      );
    }
    return loaded.items;
  }

  async #delegatedAncestorSessionIds(
    database: Transaction<Database>,
    tenantId: string,
    executionId: string,
  ): Promise<string[]> {
    const ancestors = await sql<{ sessionId: string; depth: number }>`
      with recursive execution_ancestors as (
        select id, parent_execution_id, child_session_id, depth
          from subagent_executions
         where tenant_id = ${tenantId}::uuid
           and id = ${executionId}::uuid
        union all
        select parent.id, parent.parent_execution_id, parent.child_session_id, parent.depth
          from subagent_executions parent
          join execution_ancestors child on child.parent_execution_id = parent.id
         where parent.tenant_id = ${tenantId}::uuid
      )
      select child_session_id as "sessionId", depth
        from execution_ancestors
       order by depth asc
    `.execute(database);
    return ancestors.rows.map((row) => row.sessionId);
  }

  async prune(
    tenantId: string,
    sessionId: string,
    idempotencyKey: string,
    request: CreateConversationPruneRequest,
  ): Promise<ConversationPruneResource> {
    const position = "position" in request ? request.position : undefined;
    if (position && !this.#messageHistory?.placedInputNavigation)
      throw new ControlPlaneStoreError(
        "invalid_request",
        "Message positions require a Flow history",
      );
    const requestSha256 = sha256(request);
    if (this.#messageHistory?.orderedPrune)
      return this.#messageHistory.orderedPrune(
        tenantId,
        sessionId,
        idempotencyKey,
        request,
        requestSha256,
      );
    try {
      return await this.#database.transaction().execute(async (transaction) => {
        if (position)
          await sql`select pg_advisory_xact_lock(hashtextextended(${JSON.stringify([tenantId, sessionId, idempotencyKey])},23))`.execute(
            transaction,
          );
        const session = await transaction
          .selectFrom("sessions")
          .select(["id", "state", "session_kind as sessionKind", "pruned_at as prunedAt"])
          .where("tenant_id", "=", tenantId)
          .where("id", "=", sessionId)
          .forUpdate()
          .executeTakeFirst();
        const replay = await transaction
          .selectFrom("conversation_prune_operations")
          .selectAll()
          .where("tenant_id", "=", tenantId)
          .where("session_id", "=", sessionId)
          .where("idempotency_key", "=", idempotencyKey)
          .executeTakeFirst();
        if (replay !== undefined) {
          if (replay.request_sha256 !== requestSha256) {
            throw new ControlPlaneStoreError(
              "idempotency_conflict",
              "Idempotency key was already used for a different conversation prune",
            );
          }
          return {
            sessionId,
            ...(position
              ? { anchorPosition: position }
              : { anchorTurnId: replay.anchor_turn_id!, anchorEntryId: replay.anchor_entry_id! }),
            prunedTurnCount: replay.pruned_turn_count,
            prunedSessionCount: replay.pruned_session_count,
            replayed: true,
            createdAt: new Date(replay.created_at).toISOString(),
          };
        }

        if (
          session === undefined ||
          session.prunedAt !== null ||
          (session.sessionKind !== "conversation" && !this.#messageHistory?.placedInputNavigation)
        ) {
          throw new ControlPlaneStoreError("not_found", "Conversation was not found");
        }
        if (!(session.state === "cold" || session.state === "idle" || session.state === "failed")) {
          throw new ControlPlaneStoreError(
            "conflict",
            "Wait for the current conversation run to settle before deleting later messages",
          );
        }
        if (this.#messageHistory) {
          await sql`set local synchronous_commit=on`.execute(transaction);
          const count = await this.#messageHistory.prune(
            transaction,
            tenantId,
            sessionId,
            request,
            idempotencyKey,
          );
          const now = new Date();
          await transaction
            .updateTable("sessions")
            .set({
              state: "idle",
              updated_at: now,
              last_active_at: now,
              next_mailbox_position: "1",
            })
            .where("tenant_id", "=", tenantId)
            .where("id", "=", sessionId)
            .executeTakeFirstOrThrow();
          await transaction
            .insertInto("conversation_prune_operations")
            .values({
              tenant_id: tenantId,
              session_id: sessionId,
              idempotency_key: idempotencyKey,
              request_sha256: requestSha256,
              ...("position" in request
                ? { anchor_position: request.position }
                : { anchor_turn_id: request.turnId, anchor_entry_id: request.entryId }),
              pruned_turn_count: count.turns,
              pruned_session_count: count.children,
              created_at: now,
            })
            .executeTakeFirstOrThrow();
          return {
            sessionId,
            ...("position" in request
              ? { anchorPosition: request.position }
              : { anchorTurnId: request.turnId, anchorEntryId: request.entryId }),
            prunedTurnCount: count.turns,
            prunedSessionCount: count.children,
            replayed: false,
            createdAt: now.toISOString(),
          };
        }
        if ("position" in request)
          throw new ControlPlaneStoreError("invalid_request", "Unknown history layout");
        const unsettled = await transaction
          .selectFrom("runs")
          .select("id")
          .where("tenant_id", "=", tenantId)
          .where("session_id", "=", sessionId)
          .where("pruned_at", "is", null)
          .where("state", "in", ["queued", "running", "settling", "cancel_requested"])
          .limit(1)
          .executeTakeFirst();
        const pendingSeal = await transaction
          .selectFrom("runs as run")
          .select("run.id")
          .where("run.session_id", "=", sessionId)
          .where("run.output_seal_id", "is not", null)
          .where("run.output_sealed_at", "is", null)
          .limit(1)
          .executeTakeFirst();
        if (pendingSeal)
          throw new ControlPlaneStoreError(
            "conflict",
            "Wait for conversation output to settle before deleting later messages",
          );
        if (unsettled !== undefined) {
          throw new ControlPlaneStoreError(
            "conflict",
            "Wait for the current conversation run to settle before deleting later messages",
          );
        }

        const bindings = await sessionBindings(transaction, tenantId, [sessionId]);
        const pendingNative =
          await sql`select 1 from pi_durable_records where tenant_id=${tenantId}::uuid and session_id=${bindings[0]?.piSessionId ?? ""}
          and ((kind='task' and fields->>'status'<>'terminal') or (kind='submission' and fields->>'status' in ('queued','placed'))) limit 1`.execute(
            transaction,
          );
        if (pendingNative.rows.length)
          throw new ControlPlaneStoreError(
            "conflict",
            "Native work and pending inputs must settle before pruning",
          );
        const anchorRun = await completedNavigationTarget(
          transaction,
          tenantId,
          bindings[0],
          request,
        );
        if (!anchorRun)
          throw new ControlPlaneStoreError(
            "invalid_request",
            "Conversation prune target is not an owned completed final response",
          );

        const prunedTurns = await transaction
          .selectFrom("runs as run")
          .select("run.turn_id as id")
          .where("run.tenant_id", "=", tenantId)
          .where("run.session_id", "=", sessionId)
          .where("run.mailbox_position", ">", anchorRun.mailboxPosition)
          .where("run.pruned_at", "is", null)
          .execute();
        const prunedTurnIds = prunedTurns.map((turn) => turn.id);

        const affectedSubagentConditions = [
          sql`execution.parent_session_id=${sessionId}::uuid and execution.parent_turn_id=${request.turnId}::uuid and exists(
            select 1 from pi_durable_writes w where w.tenant_id=execution.tenant_id and w.session_id=${bindings[0]!.piSessionId}
              and w.seq=execution.source_sequence and w.record_id=execution.source_record_id and w.record_kind=execution.source_kind
              and (w.seq,w.ordinal)>(${anchorRun.sequence}::bigint,${anchorRun.ordinal}))`,
          ...(prunedTurnIds.length === 0
            ? []
            : [
                sql`execution.parent_turn_id in (${sql.join(
                  prunedTurnIds.map((id) => sql`${id}::uuid`),
                )})`,
              ]),
        ];
        const subagentRows =
          affectedSubagentConditions.length === 0
            ? []
            : (
                await sql<{ sessionId: string; executionState: string }>`
                  with recursive affected_executions as (
                    select execution.id, execution.child_session_id, execution.state
                      from subagent_executions execution
                     where execution.tenant_id = ${tenantId}::uuid
                       and (${sql.join(affectedSubagentConditions, sql` or `)})
                    union
                    select child.id, child.child_session_id, child.state
                      from subagent_executions child
                      join affected_executions parent on child.parent_execution_id = parent.id
                     where child.tenant_id = ${tenantId}::uuid
                  )
                  select child_session_id as "sessionId", state as "executionState"
                    from affected_executions
                `.execute(transaction)
              ).rows;
        if (
          subagentRows.some(
            (row) => row.executionState === "preparing" || row.executionState === "running",
          )
        ) {
          throw new ControlPlaneStoreError("conflict", "Delegated work is still active");
        }
        const subagentSessionIds = [...new Set(subagentRows.map((row) => row.sessionId))];
        const sessionsToPrune = subagentSessionIds;
        const now = new Date();
        if (prunedTurnIds.length > 0) {
          await transaction
            .updateTable("runs")
            .set({ pruned_at: now })
            .where("tenant_id", "=", tenantId)
            .where("turn_id", "in", prunedTurnIds)
            .execute();
        }
        if (sessionsToPrune.length > 0) {
          await transaction
            .updateTable("sessions")
            .set({
              pruned_at: now,
              updated_at: now,
              row_version: sql<string>`${sql.ref("row_version")} + 1`,
            })
            .where("tenant_id", "=", tenantId)
            .where("id", "in", sessionsToPrune)
            .where("pruned_at", "is", null)
            .execute();
        }

        await sql`delete from pi_history_views v using sessions s where s.tenant_id=v.tenant_id and s.id=v.session_id
          and s.tenant_id=${tenantId}::uuid and s.pruned_at is not null`.execute(transaction);
        const binding = bindings.find((candidate) => candidate.productSessionId === sessionId);
        if (!binding?.piConversationId)
          throw new ControlPlaneStoreError("conflict", "Conversation has no native branch");
        await freezeForkHistory(transaction, {
          tenantId,
          sourceSessionId: sessionId,
          targetSessionId: sessionId,
          throughTurnId: request.turnId,
          throughEntryId: request.entryId,
        });
        const conversationId = await forkIdleConversation(
          transaction,
          { tenantId, sessionId: binding.piSessionId },
          Number(binding.piConversationId),
          Number(request.entryId),
        );
        await transaction
          .updateTable("sessions")
          .set({ pi_conversation_id: String(conversationId) })
          .where("tenant_id", "=", tenantId)
          .where("id", "=", sessionId)
          .executeTakeFirstOrThrow();
        await transaction
          .updateTable("sessions")
          .set({ state: "idle", updated_at: now, last_active_at: now })
          .where("tenant_id", "=", tenantId)
          .where("id", "=", sessionId)
          .executeTakeFirstOrThrow();
        await replacePrunedHistory(transaction, tenantId, binding.piSessionId, [sessionId]);
        await transaction
          .insertInto("conversation_prune_operations")
          .values({
            tenant_id: tenantId,
            session_id: sessionId,
            idempotency_key: idempotencyKey,
            request_sha256: requestSha256,
            anchor_turn_id: request.turnId,
            anchor_entry_id: request.entryId,
            pruned_turn_count: prunedTurnIds.length,
            pruned_session_count: sessionsToPrune.length,
            created_at: now,
          })
          .executeTakeFirstOrThrow();
        return {
          sessionId,
          anchorTurnId: request.turnId,
          anchorEntryId: request.entryId,
          prunedTurnCount: prunedTurnIds.length,
          prunedSessionCount: sessionsToPrune.length,
          replayed: false,
          createdAt: now.toISOString(),
        };
      });
    } catch (error: unknown) {
      if (
        typeof error === "object" &&
        error !== null &&
        "code" in error &&
        error.code === "23505" &&
        "constraint" in error &&
        error.constraint === "conversation_prune_operations_pkey"
      ) {
        return this.prune(tenantId, sessionId, idempotencyKey, request);
      }
      throw error;
    }
  }

  async fork(
    tenantId: string,
    sourceSessionId: string,
    idempotencyKey: string,
    request: CreateConversationForkRequest,
    retry = 0,
  ): Promise<ConversationForkResource> {
    const position = "position" in request ? request.position : undefined;
    if (position && !this.#messageHistory?.placedInputNavigation)
      throw new ControlPlaneStoreError(
        "invalid_request",
        "Message positions require a Flow history",
      );
    if (this.#messageHistory?.placedInputNavigation && !position)
      throw new ControlPlaneStoreError(
        "invalid_request",
        "Fork requires a visible message position",
      );
    const requestSha256 = sha256(request);
    try {
      return await this.#database.transaction().execute(async (transaction) => {
        if (this.#messageHistory)
          await sql`select pg_advisory_xact_lock_shared(hashtextextended(${tenantId}::text,17))`.execute(
            transaction,
          );
        if (position)
          await sql`select pg_advisory_xact_lock(hashtextextended(${JSON.stringify([tenantId, sourceSessionId, idempotencyKey])},23))`.execute(
            transaction,
          );
        const readSchema = this.#messageHistory?.sessionReadSchema;
        // Pin the logical settings across the public receipt and the inherited directory.
        if (readSchema) {
          await sql`select id from ${sql.id(this.#messageHistory!.schema, "sessions")}
            where tenant_id=${tenantId}::uuid and id=${sourceSessionId}::uuid for share`.execute(
            transaction,
          );
        }
        const metadata = readSchema ? transaction.withSchema(readSchema) : transaction;
        const replay = await transaction
          .selectFrom("conversation_fork_operations as operation")
          .innerJoin(metadata.selectFrom("sessions").selectAll().as("child"), (join) =>
            join
              .onRef("child.tenant_id", "=", "operation.tenant_id")
              .onRef("child.id", "=", "operation.child_session_id"),
          )
          .innerJoin("workspaces as workspace", (join) =>
            join
              .onRef("workspace.tenant_id", "=", "child.tenant_id")
              .onRef("workspace.id", "=", "child.workspace_id"),
          )
          .select([
            "operation.request_sha256 as requestSha256",
            (readSchema
              ? sql<boolean>`exists(select 1 from public.session_workspace_targets g where g.tenant_id=child.tenant_id and g.id=child.id)`
              : sql<boolean>`true`
            ).as("workspaceGranted"),
            "child.id",
            "child.title",
            "workspace.deleted_at as workspaceDeletedAt",
            "child.project_id as projectId",
            "child.workspace_id as workspaceId",
            "child.execution_mode as executionMode",
            "child.development_environment_id as developmentEnvironmentId",
            "child.sandbox_profile_key as sandboxProfileKey",
            "child.working_directory as workingDirectory",
            "child.desired_model_profile_id as modelProfileId",
            "child.created_at as createdAt",
          ])
          .where("operation.tenant_id", "=", tenantId)
          .$if(!position, (q) =>
            q.select([
              "operation.source_turn_id as sourceTurnId",
              "operation.source_entry_id as sourceEntryId",
            ]),
          )
          .where("operation.source_session_id", "=", sourceSessionId)
          .where("operation.idempotency_key", "=", idempotencyKey)
          .executeTakeFirst();
        if (replay !== undefined) {
          if (replay.requestSha256 !== requestSha256) {
            throw new ControlPlaneStoreError(
              "idempotency_conflict",
              "Idempotency key was already used for a different fork",
            );
          }
          return {
            session: {
              sessionId: replay.id,
              title: replay.title,
              projectId: replay.projectId,
              workspaceId: replay.workspaceId,
              workspaceState: !replay.workspaceGranted
                ? "unassigned"
                : replay.workspaceDeletedAt === null
                  ? "attached"
                  : "missing",
              state: "cold",
              executionMode: replay.executionMode,
              ...(replay.developmentEnvironmentId === null
                ? {}
                : {
                    developmentEnvironmentId: replay.developmentEnvironmentId,
                  }),
              sandboxProfileKey: replay.sandboxProfileKey,
              workingDirectory: replay.workingDirectory,
              modelProfileId: replay.modelProfileId,
              createdAt: new Date(replay.createdAt).toISOString(),
            },
            parentSessionId: sourceSessionId,
            ...(position
              ? { forkedFromPosition: position }
              : {
                  forkedFromTurnId: replay.sourceTurnId!,
                  forkedFromEntryId: replay.sourceEntryId!,
                }),
            replayed: true,
          };
        }

        const source = await transaction
          .selectFrom(metadata.selectFrom("sessions").selectAll().as("sessions"))
          .select([
            "id",
            "title",
            "project_id",
            "workspace_id",
            "desired_model_profile_id",
            (readSchema
              ? sql<boolean>`exists(select 1 from public.session_workspace_targets g where g.tenant_id=sessions.tenant_id and g.id=sessions.id)`
              : sql<boolean>`true`
            ).as("workspaceGranted"),
            "desired_thinking_level",
            "desired_service_tier",
            "created_by_user_id",
            "state",
            "execution_mode",
            "development_environment_id",
            "sandbox_profile_key",
            "working_directory",
            "pruned_at",
          ])
          .select((eb) =>
            eb
              .selectFrom("workspaces")
              .select("deleted_at")
              .whereRef("workspaces.tenant_id", "=", "sessions.tenant_id")
              .whereRef("workspaces.id", "=", "sessions.workspace_id")
              .as("workspaceDeletedAt"),
          )
          .where("tenant_id", "=", tenantId)
          .where("id", "=", sourceSessionId)
          .$if(!readSchema, (q) => q.select("agent_revision_id").forKeyShare())
          .executeTakeFirst();
        if (source === undefined || source.pruned_at !== null) {
          throw new ControlPlaneStoreError("not_found", "Conversation was not found");
        }
        if (
          source.execution_mode === "development_environment" &&
          source.development_environment_id === null
        )
          throw new ControlPlaneStoreError(
            "control_plane_misconfigured",
            "Source development-machine binding has no environment identity",
          );
        const policy = await transaction
          .selectFrom("tenant_runtime_policies")
          .select("maximum_sessions")
          .where("tenant_id", "=", tenantId)
          .forUpdate()
          .executeTakeFirstOrThrow();
        if (policy.maximum_sessions !== null) {
          const sessionCount = await transaction
            .selectFrom("sessions")
            .select((expression) => expression.fn.countAll<string>().as("count"))
            .where("tenant_id", "=", tenantId)
            .executeTakeFirstOrThrow();
          if (safeInteger(sessionCount.count, "Tenant Session count") >= policy.maximum_sessions) {
            throw new ControlPlaneStoreError(
              "tenant_quota_exceeded",
              "Tenant session quota has been reached",
            );
          }
        }
        const childSessionId = this.#idGenerator();
        if (this.#messageHistory) await sql`set local synchronous_commit=on`.execute(transaction);
        const bindings = this.#messageHistory
          ? undefined
          : await sessionBindings(transaction, tenantId, [sourceSessionId]);
        const valid = bindings
          ? !("position" in request) &&
            (await completedNavigationTarget(transaction, tenantId, bindings[0], request))
          : await this.#messageHistory!.fork(
              transaction,
              tenantId,
              sourceSessionId,
              childSessionId,
              request,
              idempotencyKey,
              requestSha256,
            );
        if (!valid)
          throw new ControlPlaneStoreError(
            "invalid_request",
            "Fork target is not a completed final assistant response on the selected path",
          );
        const suffix = " · 分支";
        const title =
          request.title ??
          (source.title.endsWith(suffix)
            ? source.title
            : `${Array.from(source.title).slice(0, 251).join("")}${suffix}`);

        const child = this.#messageHistory?.singleSessionRow
          ? await transaction
              .updateTable("sessions")
              .set({ title })
              .where("tenant_id", "=", tenantId)
              .where("id", "=", childSessionId)
              .returning(["id", "title", "created_at"])
              .executeTakeFirstOrThrow()
          : await transaction
              .insertInto("sessions")
              .values({
                id: childSessionId,
                pi_session_id: childSessionId,
                title,
                tenant_id: tenantId,
                project_id: source.project_id,
                workspace_id: source.workspace_id,
                desired_model_profile_id: source.desired_model_profile_id,
                desired_thinking_level: source.desired_thinking_level,
                desired_service_tier: source.desired_service_tier,
                ...(source.agent_revision_id === undefined
                  ? {}
                  : { agent_revision_id: source.agent_revision_id }),
                created_by_user_id: source.created_by_user_id,
                state: "cold",
                execution_mode: source.execution_mode,
                development_environment_id: source.development_environment_id,
                sandbox_profile_key: source.sandbox_profile_key,
                working_directory: source.working_directory,
                ...("position" in request
                  ? {}
                  : {
                      conversation_parent_session_id: sourceSessionId,
                      conversation_fork_turn_id: request.turnId,
                      conversation_fork_entry_id: request.entryId,
                    }),
              })
              .returning(["id", "title", "created_at"])
              .executeTakeFirstOrThrow();
        await transaction
          .insertInto("pi_sessions")
          .values({
            tenant_id: tenantId,
            id: childSessionId,
          })
          .executeTakeFirstOrThrow();
        if (bindings && !("position" in request)) {
          const imported = await this.#measureFork("native", () =>
            importForkHistory(
              transaction,
              { tenantId, sessionId: childSessionId },
              {
                tenantId,
                sessionId: bindings[0]!.piSessionId,
                sourceProductSessionId: sourceSessionId,
                conversationId: Number(bindings[0]!.piConversationId),
                through: Number(request.entryId),
              },
            ),
          );
          const inheritedPosition = await this.#measureFork("presentation", () =>
            freezeForkHistory(transaction, {
              tenantId,
              sourceSessionId,
              targetSessionId: childSessionId,
              throughTurnId: request.turnId,
              throughEntryId: request.entryId,
            }),
          );
          await transaction
            .updateTable("sessions")
            .set({
              pi_conversation_id: String(imported.conversationId),
              next_mailbox_position: String(inheritedPosition + 1),
            })
            .where("tenant_id", "=", tenantId)
            .where("id", "=", childSessionId)
            .executeTakeFirstOrThrow();
        }
        await transaction
          .insertInto("conversation_fork_operations")
          .values({
            tenant_id: tenantId,
            source_session_id: sourceSessionId,
            idempotency_key: idempotencyKey,
            request_sha256: requestSha256,
            ...("position" in request
              ? { source_position: request.position }
              : { source_turn_id: request.turnId, source_entry_id: request.entryId }),
            child_session_id: childSessionId,
          })
          .executeTakeFirstOrThrow();
        return {
          session: {
            sessionId: child.id,
            title: child.title,
            projectId: source.project_id,
            workspaceId: source.workspace_id,
            workspaceState: !source.workspaceGranted
              ? "unassigned"
              : source.workspaceDeletedAt === null
                ? "attached"
                : "missing",
            state: "cold",
            executionMode: source.execution_mode,
            ...(source.development_environment_id === null
              ? {}
              : {
                  developmentEnvironmentId: source.development_environment_id,
                }),
            sandboxProfileKey: source.sandbox_profile_key,
            workingDirectory: source.working_directory,
            modelProfileId: source.desired_model_profile_id,
            createdAt: new Date(child.created_at).toISOString(),
          },
          parentSessionId: sourceSessionId,
          ...("position" in request
            ? { forkedFromPosition: request.position }
            : { forkedFromTurnId: request.turnId, forkedFromEntryId: request.entryId }),
          replayed: false,
        };
      });
    } catch (error: unknown) {
      if (error instanceof ControlPlaneStoreError) throw error;
      if (
        retry < 2 &&
        typeof error === "object" &&
        error !== null &&
        "code" in error &&
        (error.code === "40001" || error.code === "40P01")
      ) {
        return this.fork(tenantId, sourceSessionId, idempotencyKey, request, retry + 1);
      }
      if (
        typeof error === "object" &&
        error !== null &&
        "code" in error &&
        error.code === "23505" &&
        "constraint" in error &&
        error.constraint === "conversation_fork_operations_pkey"
      ) {
        return this.fork(tenantId, sourceSessionId, idempotencyKey, request);
      }
      throw error;
    }
  }

  async #lineage(
    database: Transaction<Database>,
    tenantId: string,
    sessionId: string,
  ): Promise<SessionRow[]> {
    const result: SessionRow[] = [];
    const seen = new Set<string>();
    let cursor: string | null = sessionId;
    while (cursor !== null) {
      if (seen.has(cursor) || result.length >= MAX_TREE_BRANCHES) {
        throw new ControlPlaneStoreError(
          "control_plane_misconfigured",
          "Conversation lineage is invalid or too deep",
        );
      }
      seen.add(cursor);
      const row = await database
        .selectFrom("sessions")
        .select([
          "id",
          "title",
          "conversation_parent_session_id as parentSessionId",
          "conversation_fork_turn_id as forkTurnId",
          "conversation_fork_entry_id as forkEntryId",
        ])
        .where("tenant_id", "=", tenantId)
        .where("id", "=", cursor)
        .where("session_kind", "=", "conversation")
        .where("pruned_at", "is", null)
        .executeTakeFirst();
      if (row === undefined) {
        if (result.length === 0)
          throw new ControlPlaneStoreError("not_found", "Conversation was not found");
        break;
      }
      result.push(row);
      cursor = row.parentSessionId;
    }
    return result.reverse();
  }

  async #family(
    database: Transaction<Database>,
    tenantId: string,
    rootSessionId: string,
  ): Promise<SessionRow[]> {
    const family = await sql<{
      id: string;
      title: string;
      parent_session_id: string | null;
      fork_turn_id: string | null;
      fork_entry_id: string | null;
      depth: number;
    }>`
      with recursive family as (
        select id,
               title,
               conversation_parent_session_id as parent_session_id,
               conversation_fork_turn_id as fork_turn_id,
               conversation_fork_entry_id as fork_entry_id,
               created_at,
               0 as depth
          from sessions
         where tenant_id = ${tenantId}::uuid
           and id = ${rootSessionId}::uuid
           and pruned_at is null
        union all
        select child.id,
               child.title,
               child.conversation_parent_session_id,
               child.conversation_fork_turn_id,
               child.conversation_fork_entry_id,
               child.created_at,
               family.depth + 1
          from sessions child
          join family on child.conversation_parent_session_id = family.id
         where child.tenant_id = ${tenantId}::uuid
           and child.pruned_at is null
           and family.depth < ${MAX_TREE_BRANCHES}
      )
      select id, title, parent_session_id, fork_turn_id, fork_entry_id, depth
        from family
       order by depth, created_at, id
       limit ${MAX_TREE_BRANCHES + 1}
    `.execute(database);
    if (family.rows.length > MAX_TREE_BRANCHES) {
      throw new ControlPlaneStoreError(
        "invalid_request",
        "Conversation tree has too many branches",
      );
    }
    return family.rows.map((row) => ({
      id: row.id,
      title: row.title,
      parentSessionId: row.parent_session_id,
      forkTurnId: row.fork_turn_id,
      forkEntryId: row.fork_entry_id,
    }));
  }
}
