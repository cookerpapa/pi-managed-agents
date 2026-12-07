create table session_observer_partitions (
  source_id text not null,
  partition integer not null check (partition >= 0),
  owner_id uuid not null,
  term bigint not null check (term > 0),
  valid_until timestamptz not null,
  primary key (source_id, partition)
);

create table session_observer_replicas (
  source_id text not null,
  replica_id uuid not null,
  valid_until timestamptz not null,
  primary key (source_id, replica_id)
);

create table session_observation_positions (
  source_id text not null,
  partition integer not null check (partition >= 0),
  tenant_id uuid not null,
  session_id uuid not null,
  source_offset bigint not null check (source_offset >= 0),
  ordinal integer not null check (ordinal >= 0),
  primary key (source_id, partition, tenant_id, session_id)
);
