CREATE SCHEMA IF NOT EXISTS pma_metering;
CREATE TABLE IF NOT EXISTS pma_metering.model_usage (
    id text PRIMARY KEY,
    event jsonb NOT NULL,
    price jsonb,
    pico_usd numeric(32,0),
    disputed boolean NOT NULL,
    CHECK ((price IS NULL) = (pico_usd IS NULL) AND pico_usd >= 0)
);

CREATE INDEX IF NOT EXISTS usage_by_tenant_time ON pma_metering.model_usage
    ((event->>'tenant_id'), ((event->>'observed_at_ms')::bigint));
