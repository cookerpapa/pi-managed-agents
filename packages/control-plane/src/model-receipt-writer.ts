import { readFile } from "node:fs/promises";
import { sql, type Kysely } from "kysely";
import type { Database } from "@pi-cloud/database";

// Run only from the trusted bootstrap job. The gateway receives the LOGIN role,
// without table privileges or the bootstrap account's credentials.
export async function provisionReceiptWriter(database: Kysely<Database>, password: string) {
  if (!/^[A-Za-z0-9_-]{64}$/.test(password)) throw Error("Invalid model receipt credential");
  await database.transaction().execute(async (tx) => {
    await sql`select pg_advisory_xact_lock(23500234)`.execute(tx);
    await sql`select set_config('pma.receipt_secret',${password},true)`.execute(tx);
    await sql`do $role$ declare owner_mark text := 'Pi Managed Agents model receipts: ' || current_database(); begin
      if not exists(select 1 from pg_roles where rolname='pma_model_receipts') then
        create role pma_model_receipts login;
        execute format('comment on role pma_model_receipts is %L', owner_mark);
      elsif exists(select from pg_roles r where rolname='pma_model_receipts'
        and (shobj_description(r.oid,'pg_authid') is distinct from owner_mark
          or r.rolsuper or r.rolcreatedb or r.rolcreaterole or r.rolreplication or r.rolbypassrls
          or exists(select from pg_auth_members where member=r.oid))) then
        raise exception 'Model receipt login is already managed outside this installation';
      end if;
      execute format('alter role pma_model_receipts password %L', current_setting('pma.receipt_secret'));
    end $role$`.execute(tx);
    await sql`grant execute on function public.pi_record_model_usage(jsonb) to pma_model_receipts`.execute(
      tx,
    );
  });
}

export async function configureReceiptWriter(
  database: Kysely<Database>,
  file = process.env.PI_CLOUD_MODEL_RECEIPT_PASSWORD_FILE,
) {
  if (file) await provisionReceiptWriter(database, (await readFile(file, "utf8")).trim());
}
