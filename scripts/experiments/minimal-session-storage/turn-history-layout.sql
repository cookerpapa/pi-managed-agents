-- Matched migration: sessions without a published start have no Kafka start position.
-- A deployment with unexpected dependencies must roll back rather than cascade through them.
alter table turns drop column output_first_topic, drop column output_first_partition, drop column output_first_offset;
create view runs as select t.*,
  t.model_snapshot->>'modelId' as model_ref,t.model_snapshot->>'modelId' as model_id,t.model_snapshot->>'provider' as provider,
  (t.model_snapshot->>'profileId')::uuid as model_profile_id,t.model_snapshot->>'thinkingLevel' as thinking_level,
  t.model_snapshot->>'serviceTier' as service_tier,nullif(t.model_snapshot->'runtime','null'::jsonb) as model_runtime_snapshot,
  (t.model_snapshot->>'credentialBindingId')::uuid as credential_binding_id,(t.model_snapshot->>'credentialBindingVersion')::bigint as credential_binding_version,
  (t.workspace_grant->>'workspaceId')::uuid as workspace_id,t.workspace_grant->>'cwd' as working_directory,
  (t.workspace_grant->>'computeSessionId')::uuid as compute_session_id,t.workspace_grant->>'executionMode' as execution_mode
from turns t;
