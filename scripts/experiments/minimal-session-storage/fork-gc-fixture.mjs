// Move only this fixture tenant's queue past its grace period; use the real
// bounded collector for all reference checks and deletes.
export async function collectAfterGrace(store, tenant) {
  await store.pool.query("update fork_gc set not_before=statement_timestamp() where tenant_id=$1", [
    tenant,
  ]);
  await store.collect(tenant);
}
