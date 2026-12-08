-- Task layout from @earendil-works/pi-durable 1.0.0, SQLite schema version 1.
create table tasks (
  id bigint primary key,
  conversation_id bigint not null,
  kind text not null,
  status text not null check (status in ('pending', 'running', 'waiting', 'completing', 'terminal')),
  abort_requested integer not null check (abort_requested in (0, 1)),
  background integer not null check (background in (0, 1)),
  record text not null check (record is json)
);

create index tasks_by_status on tasks(status, id);
create index tasks_by_conversation on tasks(conversation_id, id);
create index tasks_by_kind on tasks(kind, id);
create index tasks_by_abort_requested on tasks(abort_requested, id);
create index tasks_by_background on tasks(background, id);
