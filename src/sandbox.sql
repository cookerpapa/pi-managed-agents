ALTER TABLE pma_platform.workspaces ADD storage_pool_id uuid, ADD storage_receipt uuid,
   ADD CHECK(storage_receipt IS NULL OR storage_pool_id IS NOT NULL);

CREATE INDEX workspaces_pending_cleanup ON pma_platform.workspaces(storage_pool_id,workspace_id)
    WHERE deleted_at IS NOT NULL AND storage_pool_id IS NOT NULL;

CREATE TABLE pma_platform.workspace_allocations (
    allocation_id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    workspace_id text NOT NULL UNIQUE REFERENCES pma_platform.workspaces(workspace_id),
    phase text NOT NULL CHECK(phase IN ('reserved','starting','ready','retiring','upload')),
    backend_id text NOT NULL,
    instance_id text,
    recheck_id uuid,
    CHECK(phase<>'ready' OR instance_id IS NOT NULL)
);
CREATE INDEX allocations_reconcile ON pma_platform.workspace_allocations(phase,allocation_id)
    WHERE recheck_id IS NOT NULL OR phase IN ('reserved','starting','retiring','upload');
-- Instance events are scoped to a management endpoint.
CREATE UNIQUE INDEX allocations_instance ON pma_platform.workspace_allocations(backend_id,instance_id)
    WHERE instance_id IS NOT NULL;

CREATE TABLE pma_platform.sandbox_turn_uses (
    turn_id uuid PRIMARY KEY,
    allocation_id uuid NOT NULL REFERENCES pma_platform.workspace_allocations(allocation_id) ON DELETE CASCADE,
    release_at timestamptz
);
CREATE INDEX uses_by_allocation ON pma_platform.sandbox_turn_uses(allocation_id);
CREATE INDEX uses_due ON pma_platform.sandbox_turn_uses(release_at,allocation_id) WHERE release_at IS NOT NULL;

CREATE FUNCTION pma_platform.finish_sandbox_use() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE pma_platform.sandbox_turn_uses SET release_at=NEW.finished_at+interval '30 minutes'
    WHERE turn_id=NEW.id AND release_at IS NULL;
    RETURN NULL;
END $$;
CREATE TRIGGER finish_sandbox_use AFTER UPDATE OF state ON pma_platform.turns
FOR EACH ROW WHEN (NEW.state='completed' AND OLD.state IS DISTINCT FROM NEW.state)
EXECUTE FUNCTION pma_platform.finish_sandbox_use();

CREATE FUNCTION pma_platform.hint_allocation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('pma_allocation',CASE WHEN TG_OP='DELETE' THEN OLD.allocation_id ELSE NEW.allocation_id END::text);
    RETURN NULL;
END $$;
CREATE TRIGGER hint_allocations AFTER INSERT OR DELETE OR UPDATE OF phase,recheck_id ON pma_platform.workspace_allocations
FOR EACH ROW EXECUTE FUNCTION pma_platform.hint_allocation();

-- A never-issued reservation can be dropped. Other writers require positive closure.
CREATE FUNCTION pma_platform.retire_workspace() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('pma_allocation',NEW.workspace_id);
    DELETE FROM pma_platform.workspace_allocations WHERE workspace_id=NEW.workspace_id AND phase='reserved';
    UPDATE pma_platform.workspace_allocations SET phase='retiring' WHERE workspace_id=NEW.workspace_id AND phase IN ('starting','ready');
    RETURN NULL;
END $$;
CREATE TRIGGER close_allocations AFTER UPDATE OF deleted_at ON pma_platform.workspaces
FOR EACH ROW WHEN (OLD.deleted_at IS NULL AND NEW.deleted_at IS NOT NULL)
EXECUTE FUNCTION pma_platform.retire_workspace();
