import { sql, type Kysely } from "kysely";

/** A plan can deliver to a running Turn, or be accepted before any Turn exists. */
export async function up(db: Kysely<unknown>) {
  await sql`alter table session_schedules
    add column behavior text not null default 'non_overlapping' check(behavior in ('steer','non_overlapping')),
    add column last_input_id uuid`.execute(db);
}

export async function down(db: Kysely<unknown>) {
  await sql`alter table session_schedules drop column last_input_id, drop column behavior`.execute(
    db,
  );
}
