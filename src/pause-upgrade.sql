LOCK TABLE pma_platform.session_fencing, pma_platform.sessions, pma_platform.turns IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM pma_platform.turns WHERE lease_id IS NOT NULL)
        OR EXISTS (SELECT FROM pma_platform.session_fencing WHERE epoch_reserved)
        OR EXISTS (SELECT FROM pma_platform.history_edits WHERE finished_at IS NULL) THEN
        RAISE EXCEPTION 'Drain writers, pending fences and edits before upgrading Session pauses';
    END IF;
END $$;

ALTER TABLE pma_platform.sessions ADD COLUMN pause_id uuid;

-- Only the latest Turn can still represent a Stop. A later completed Turn
-- (including a mailbox resume) makes all earlier Stop targets obsolete.
WITH latest AS (
    SELECT DISTINCT ON (a.session_id) a.session_id, t.id, t.stop_requested
    FROM pma_platform.sessions a LEFT JOIN pma_platform.turns t USING(session_id)
    WHERE a.auto_wake_paused
    ORDER BY a.session_id,t.finished_at DESC NULLS FIRST,t.created_at DESC,t.id DESC
)
UPDATE pma_platform.sessions a SET pause_id=CASE
    WHEN l.stop_requested AND NOT EXISTS (SELECT FROM pma_platform.turns WHERE continued_from=l.id)
        THEN l.id ELSE gen_random_uuid() END
FROM latest l WHERE a.session_id=l.session_id;

ALTER TABLE pma_platform.sessions DROP COLUMN auto_wake_paused;
