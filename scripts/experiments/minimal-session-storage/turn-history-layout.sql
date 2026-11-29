-- Matched migration: sessions without a published start have no Kafka start position.
-- A deployment with unexpected dependencies must roll back rather than cascade through them.
alter table turns drop column output_first_topic, drop column output_first_partition, drop column output_first_offset;
