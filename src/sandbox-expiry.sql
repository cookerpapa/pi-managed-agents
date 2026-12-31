CREATE OR REPLACE FUNCTION pma_platform.expire_sandbox_uses(batch integer DEFAULT 128)
RETURNS TABLE(target uuid, action text) LANGUAGE plpgsql AS $$
DECLARE a record;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    IF batch IS NULL OR batch<1 OR batch>1024 THEN RAISE EXCEPTION 'invalid batch size'; END IF;
    FOR a IN
        -- Bound the ordered index scan even when every candidate is locked. Only
        -- successfully locked uses count against the mutation budget.
        WITH due AS (
            SELECT u.turn_id,u.allocation_id,x.phase
            FROM (
                SELECT turn_id,allocation_id,release_at FROM pma_platform.sandbox_turn_uses
                WHERE release_at<=statement_timestamp() ORDER BY release_at,allocation_id LIMIT 4096
            ) u
            JOIN pma_platform.workspace_allocations x USING (allocation_id)
            ORDER BY u.release_at,u.allocation_id LIMIT batch FOR UPDATE OF x SKIP LOCKED
        )
        SELECT allocation_id,phase,array_agg(turn_id) AS ids FROM due
        GROUP BY allocation_id,phase ORDER BY allocation_id
    LOOP
        -- Keep the final deadlines visible to the retirement trigger until the state changes.
        IF EXISTS(SELECT FROM pma_platform.sandbox_turn_uses WHERE allocation_id=a.allocation_id
            AND (turn_id<>ALL(a.ids) OR release_at IS NULL OR release_at>statement_timestamp())) THEN
            action:='kept';
        ELSIF a.phase='reserved' THEN
            DELETE FROM pma_platform.workspace_allocations WHERE allocation_id=a.allocation_id;
            action:='cancelled';
        ELSE
            UPDATE pma_platform.workspace_allocations SET phase='retiring' WHERE allocation_id=a.allocation_id;
            action:='retiring';
        END IF;
        DELETE FROM pma_platform.sandbox_turn_uses WHERE turn_id=ANY(a.ids)
            AND allocation_id=a.allocation_id AND release_at<=statement_timestamp();
        target:=a.allocation_id;
        RETURN NEXT;
    END LOOP;
END $$;
