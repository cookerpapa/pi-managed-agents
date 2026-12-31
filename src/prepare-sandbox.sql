-- Preparation may reserve compute. It receives no command and may be repeated.
CREATE OR REPLACE FUNCTION pma_platform.prepare_sandbox(s uuid, generation bigint, owner uuid, backend text, storage uuid)
RETURNS TABLE(route text,target uuid,instance text) LANGUAGE plpgsql AS $$
DECLARE claim pma_platform.turns%ROWTYPE;
BEGIN
    PERFORM set_config('synchronous_commit','on',true), set_config('lock_timeout','150ms',true);
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=s AND epoch=generation
        AND NOT epoch_reserved AND retired_at IS NULL FOR UPDATE;
    IF NOT FOUND THEN RETURN QUERY SELECT 'fenced',NULL::uuid,NULL::text; RETURN; END IF;
    SELECT * INTO claim FROM pma_platform.turns WHERE session_id=s AND state='running'
        AND lease_id=owner AND lease_until>clock_timestamp();
    IF NOT FOUND THEN RETURN QUERY SELECT 'fenced',NULL::uuid,NULL::text; RETURN; END IF;
    IF NOT EXISTS (
        SELECT FROM pma_platform.sessions a WHERE a.session_id=s AND a.tenant_id IS NOT NULL
            AND pma_platform.available(a) AND pma_platform.workspace_choice(a)=claim.workspace_snapshot
    ) THEN RETURN QUERY SELECT 'stopped',NULL::uuid,NULL::text; RETURN; END IF;
    RETURN QUERY SELECT * FROM pma_platform.bind_workspace(claim.workspace_snapshot->>'workspaceId',claim.id,backend,storage);
    IF clock_timestamp()>=claim.lease_until THEN
        RAISE EXCEPTION 'Lease expired during preparation' USING ERRCODE='PMA92';
    END IF;
END $$;
