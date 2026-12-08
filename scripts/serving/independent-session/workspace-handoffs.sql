create table session_workspace_handoffs (
  source_id text not null,
  partition int not null,
  tenant_id uuid not null,
  session_id uuid not null,
  source_offset bigint not null,
  ordinal int not null,
  operation_id uuid not null,
  deadline_at bigint not null,
  attempts int not null check(attempts between 1 and 3),
  guest_key text,
  failure jsonb,
  primary key(source_id,partition,tenant_id,session_id)
);
