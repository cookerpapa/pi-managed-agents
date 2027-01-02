-- Plans can outlive an empty table. Use each complete index key and stop at
-- the first candidate, even before ANALYZE or in a single very long Turn.
CREATE OR REPLACE FUNCTION pma_platform.find_tool_operation(s uuid, t bigint, op uuid)
RETURNS pma_platform.tool_operations LANGUAGE plpgsql STABLE SET enable_seqscan = off AS $$
DECLARE
    candidate pma_platform.tool_operations%ROWTYPE;
BEGIN
    SELECT * INTO candidate FROM pma_platform.tool_operations
        WHERE session_id=s AND task_id>=t ORDER BY task_id LIMIT 1;
    IF candidate.task_id=t THEN RETURN candidate; END IF;

    SELECT * INTO candidate FROM pma_platform.tool_operations
        WHERE session_id=s AND operation_id>=op ORDER BY operation_id LIMIT 1;
    IF candidate.operation_id=op THEN RETURN candidate; END IF;
    RETURN NULL;
END $$;
