-- Reclaim the last idle Turn for native cleanup under a new lease. Preserve
-- the original Stop target and never reopen an older Stop or manual compaction.
WITH stranded AS (
    SELECT DISTINCT r.session_id,a.pause_id FROM pma_platform.queued_summaries r
    JOIN pma_platform.sessions a USING(session_id)
    JOIN pma_platform.session_fencing f USING(session_id)
    WHERE NOT f.epoch_reserved AND f.retired_at IS NULL AND NOT pma_platform.edit_pending(r.session_id)
      AND NOT EXISTS (SELECT FROM pma_platform.turns
          WHERE session_id=r.session_id AND state IN ('queued','running','sleeping'))
      AND NOT EXISTS (SELECT FROM pi_durable.tasks WHERE session_id=r.session_id AND status<>'terminal')
), latest AS (
    SELECT DISTINCT ON (t.session_id) t.id,t.stop_requested,t.manual_compaction,s.pause_id
    FROM pma_platform.turns t JOIN stranded s USING(session_id)
    WHERE t.state='completed'
    ORDER BY t.session_id,t.finished_at DESC,t.created_at DESC,t.id DESC
)
UPDATE pma_platform.turns t SET state='queued',finished_at=NULL
FROM latest l WHERE t.id=l.id AND (l.id=l.pause_id OR (NOT l.stop_requested AND NOT l.manual_compaction));
