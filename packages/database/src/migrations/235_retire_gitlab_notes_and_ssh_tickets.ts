import { sql, type Kysely } from "kysely";

/** Remove abandoned work and short-lived login tickets at the matched cutover.
 * The source-control installation credentials and repository records have independent owners. */
export async function up(db: Kysely<unknown>): Promise<void> {
  await sql`
    drop trigger gitlab_issue_state_changed on source_control_issue_jobs;
    drop trigger gitlab_issue_claim_changed on source_control_issue_claims;
    drop function invalidate_gitlab_issue_state();
    drop function invalidate_gitlab_issue_claim();
    drop function invalidate_gitlab_issue_note(uuid,uuid);
    drop table gitlab_issue_note_sync, ssh_access_tickets;
  `.execute(db);
}
