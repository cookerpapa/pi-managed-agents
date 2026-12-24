export const childPageSize = 32;

// The caller supplies an authorized parent p. Keep the name scan ordered even
// with retired siblings whose names are reserved but whose Sessions are gone.
export const childPage = `
    SELECT a.name, a.child_session_id, child.auto_wake_paused
    FROM pma_platform.agent_links a
    CROSS JOIN LATERAL (
        SELECT c.auto_wake_paused FROM pma_platform.sessions c
        WHERE c.session_id=a.child_session_id AND (c.tenant_id,c.assigned_user_id)
            IS NOT DISTINCT FROM (p.tenant_id,p.assigned_user_id)
        LIMIT 1
    ) child
    WHERE a.parent_session_id=p.session_id AND a.name>p.after_name
    ORDER BY a.name LIMIT p.page_size+1`;
