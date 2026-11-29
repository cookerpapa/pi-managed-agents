import { sql } from "kysely";
import { parseModelMeteringBatch } from "@pi-cloud/protocol";
import { ModelMeteringService } from "../../src/model-metering-service.ts";

// Drive both independent stages explicitly in tests that assert the final prices.
export class ModelReceiptFixture extends ModelMeteringService {
  async ingest(input: unknown) {
    const { events } = parseModelMeteringBatch(input);
    const {
      rows: [result],
    } = await sql<{
      accepted: number;
    }>`select public.pi_record_model_usage(${JSON.stringify(events)}::jsonb) as accepted`.execute(
      this.database,
    );
    await this.valuePending();
    return result!;
  }
}
