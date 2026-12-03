import { randomUUID } from "node:crypto";
import { sql } from "kysely";
import { Migrator } from "kysely/migration";
import { expect, it } from "vitest";
import { createDatabase } from "../src/index.ts";
import { migrationProvider } from "../src/migrations/index.ts";
import { createPrivateTenant } from "../../control-plane/src/tenant-administration.ts";

it.skipIf(!process.env.PI_CLOUD_POSTGRES_INTEGRATION_URL)(
  "retires device storage only after registered Android compute is decommissioned",
  async () => {
    const url = new URL(process.env.PI_CLOUD_POSTGRES_INTEGRATION_URL!);
    const admin = createDatabase({ connectionString: url.href, maxConnections: 1 });
    const name = "managed_only_" + randomUUID().replaceAll("-", "");
    await sql`create database ${sql.id(name)}`.execute(admin);
    url.pathname = "/" + name;
    const db = createDatabase({ connectionString: url.href, maxConnections: 1 });
    try {
      const migrator = new Migrator({
        db,
        provider: migrationProvider,
        allowUnorderedMigrations: true,
      });
      expect((await migrator.migrateTo("237_session_turn_attribution")).error).toBeUndefined();
      const tenant = await createPrivateTenant(db, {
        slug: "retire-device-test",
        ownerDisplayName: "Owner",
      });
      const id = randomUUID();
      await sql`insert into public.execution_targets(id,tenant_id,kind,name,endpoint,capabilities)
      values(${id}::uuid,${tenant.tenantId}::uuid,'android','old phone','http://fixture','[]'),
      (gen_random_uuid(),${tenant.tenantId}::uuid,'linux','old connector','http://fixture','[]')`.execute(
        db,
      );
      expect(String((await migrator.migrateToLatest()).error)).toContain(
        "Retire Android registrations",
      );
      expect((await sql`select from public.execution_targets`.execute(db)).rows).toHaveLength(2);
      await sql`delete from public.execution_targets where id=${id}::uuid`.execute(db);
      expect((await migrator.migrateToLatest()).error).toBeUndefined();
      expect(
        (
          await sql`select to_regclass('public.execution_targets') as targets,to_regclass('public.execution_target_bindings') as bindings`.execute(
            db,
          )
        ).rows[0],
      ).toEqual({ targets: null, bindings: null });
      expect(
        (await sql`select from public.users where id=${tenant.ownerUserId}::uuid`.execute(db)).rows,
      ).toHaveLength(1);
      expect(
        (
          await sql`select from public.model_profiles where tenant_id=${tenant.tenantId}::uuid`.execute(
            db,
          )
        ).rows.length,
      ).toBeGreaterThan(0);
    } finally {
      await db.destroy();
      await sql`drop database ${sql.id(name)} with (force)`.execute(admin);
      await admin.destroy();
    }
  },
  60000,
);
