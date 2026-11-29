// Baseline for the historical usage-contention experiment.
import { ensureModelInvocation } from "../../../packages/accounting/test/fixtures/model-invocations.ts";
import {
  receiptHash as hash,
  MeteringConflict,
} from "../../../packages/accounting/src/receipt-identity.ts";
import { valueModelReceipt } from "../../../packages/accounting/src/model-metering-service.ts";
import {
  modelMeteringEventId,
  parseModelMeteringBatch,
  type ModelValuation,
} from "@pi-cloud/protocol";
import { sql, type Kysely } from "kysely";
import type { Database } from "@pi-cloud/database";
import { emptyUsageTokens, addUsageTokens, type UsageTokens } from "@pi-cloud/protocol";
// Callers provide public Session IDs authorized for this tenant.
export async function readSessionModelUsage(
  database: Kysely<Database>,
  tenantId: string,
  sessionIds: string[],
) {
  // One row per actual execution. If its attempt and usage have both arrived,
  // prefer the usage. A request with only a start still contributes one gap.
  const { rows } = await sql<{
    session_id: string;
    provider: string | null;
    model: string | null;
    missing: string;
    input: string;
    output: string;
    cache_read: string;
    cache_write: string;
    total: string;
  }>`with attempts as (
    select distinct on(i.id,e.execution_id) i.id,i.session_id,e.payload->'usage' as u
    from model_invocations i left join model_metering_events e on e.invocation_id=i.id and e.kind in ('attempt','usage')
    where i.tenant_id=${tenantId}::uuid and i.session_id=any(${sessionIds}::uuid[])
    order by i.id,e.execution_id,(e.kind='usage') desc
  ), measured as (
    select id,session_id,case when u->>'quality'='complete' and (u->'tokens'->>'total')::numeric>0 then u end as receipt from attempts
  ), buckets as (
    select id,session_id,receipt->>'provider' as provider,receipt->>'model' as model,receipt->'tokens' as t from measured
  ) select session_id,provider,model,count(distinct id) filter(where t is null)::text as missing,
    sum((t->>'input')::numeric+(t->>'cacheRead')::numeric+(t->>'cacheWrite')::numeric)::text as input,
    sum((t->>'output')::numeric+(t->>'reasoning')::numeric)::text as output,
    sum((t->>'cacheRead')::numeric)::text as cache_read,sum((t->>'cacheWrite')::numeric)::text as cache_write,
    sum((t->>'total')::numeric)::text as total
    from buckets group by session_id,provider,model order by session_id,provider,model`.execute(
    database,
  );
  const totals = new Map(
    sessionIds.map((id) => [
      id,
      {
        tokens: emptyUsageTokens(),
        unconfirmedRequests: 0,
        models: [] as Array<{ provider: string; modelId: string; tokens: UsageTokens }>,
      },
    ]),
  );
  for (const r of rows) {
    const item = totals.get(r.session_id)!;
    if (r.provider === null || r.model === null) {
      item.unconfirmedRequests = Number(r.missing);
      continue;
    }
    const tokens: UsageTokens = {
      input: Number(r.input),
      output: Number(r.output),
      cacheRead: Number(r.cache_read),
      cacheWrite: Number(r.cache_write),
      total: Number(r.total),
    };
    addUsageTokens(item.tokens, tokens);
    item.models.push({ provider: r.provider, modelId: r.model, tokens });
  }
  return totals;
}

// Old synchronous receiver baseline used only by the historical contention comparison.
export class HistoricalModelReceiver {
  constructor(readonly database: Kysely<Database>) {}
  async ingest(value: unknown): Promise<{ accepted: number }> {
    const { events } = parseModelMeteringBatch(value);
    await this.database.transaction().execute(async (tx) => {
      const identities = new Map<string, string>();
      // Stable lock order also handles concurrent duplicate batches.
      for (const event of [...events].sort((a, b) =>
        modelMeteringEventId(a).localeCompare(modelMeteringEventId(b)),
      )) {
        const c = event.context;
        const contextHash = hash(c);
        if (identities.has(c.invocationId) && identities.get(c.invocationId) !== contextHash)
          throw new MeteringConflict("Model invocation identity changed");
        if (!identities.has(c.invocationId)) {
          await ensureModelInvocation(tx, c);
          identities.set(c.invocationId, contextHash);
        }
        let valuation: ModelValuation | null = null;
        if (event.kind === "usage") {
          valuation = await valueModelReceipt(tx, event);
        }
        const id = modelMeteringEventId(event),
          payloadHash = hash(event);
        const inserted = await tx
          .insertInto("model_metering_events")
          .values({
            id,
            invocation_id: c.invocationId,
            kind: event.kind,
            execution_id: "executionId" in event ? event.executionId : null,
            occurred_at: event.occurredAt,
            payload: event,
            payload_hash: payloadHash,
            valuation,
          })
          .onConflict((oc) => oc.column("id").doNothing())
          .returning("id")
          .executeTakeFirst();
        if (!inserted) {
          const previous = await tx
            .selectFrom("model_metering_events")
            .select("payload_hash")
            .where("id", "=", id)
            .executeTakeFirstOrThrow();
          if (previous.payload_hash !== payloadHash)
            throw new MeteringConflict("Model receipt identity changed");
        }
      }
    });
    return { accepted: events.length };
  }
}
