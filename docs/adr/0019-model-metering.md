# 19. Estimate the cost of observed model attempts

Accepted 2026-12-26. [Gateway collection](0007-model-gateway.md) can miss events and cannot establish which replies a Session accepted. Limit this consumer to internal cost estimates. Conversation totals change after forks and edits, so never use them to reconstruct upstream spend.

Use the existing pinned [Confluent JavaScript client](https://github.com/confluentinc/confluent-kafka-javascript) and Kafka group offsets. Disable [automatic offset storage and commits](https://github.com/confluentinc/librdkafka/blob/master/INTRODUCTION.md#auto-offset-commit). Commit a bounded PostgreSQL batch synchronously before acknowledging each partition's next offset. An interrupted acknowledgement can replay a committed batch. The [replay experiment](../performance/runtime-study.md#asynchronous-metering-and-pricing) verified this approach with one table. It needs no Session log changes, extra broker or PG cursor.

Keep the first observation per upstream execution and one interruption per request. Identical redelivery preserves the original estimate. Conflicting facts mark that identity disputed and exclude it from totals. Interruptions supply no counters. Missing usage and missing prices stay visible. Use the gateway observation time and retain the selected rates with each estimate. A later rate change must not rewrite earlier estimates.

Run independently from the Projector. A metering outage can delay reporting or lose data beyond topic retention. Keep the keys throughout the replay horizon. Session deletion and history collection never remove them. Operators query within one tenant. The service has no role in inference, authorization, quotas or charging customers.
