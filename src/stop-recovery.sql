-- One-time upgrade. Old terminal callbacks could close a Stop before its owner withdrew a
-- queued automatic summary. Reclaim the original Turn for native cleanup only.
WITH stranded AS (
    SELECT DISTINCT r.session_id FROM pi_durable.submissions r
    JOIN pma_platform.sessions a USING(session_id)
    JOIN pma_platform.session_fencing f USING(session_id)
    JOIN pi_durable.tasks t ON t.session_id=r.session_id AND t.id=CASE
        WHEN r.request_id ~ '^"compaction:[1-9][0-9]{0,15}"$' THEN substring(r.request_id FROM '[0-9]+')::bigint END
    WHERE a.auto_wake_paused AND NOT f.epoch_reserved AND f.retired_at IS NULL
      AND r.status='queued' AND r.conversation_id=1 AND pma_platform.native_metadata(r.record)->>'type'='write'
      AND t.conversation_id=1 AND t.kind='"pi.compaction"' AND t.status='terminal'
      AND pma_platform.native_metadata(t.record)#>>'{input,reason}'='threshold'
      AND pma_platform.native_metadata(t.record)#>>'{state,outcome,status}'='completed'
      AND pma_platform.native_metadata(t.record)#>>'{state,outcome,result,submissionId}'=r.id::text
      AND NOT pma_platform.edit_pending(r.session_id)
      AND NOT EXISTS (SELECT FROM pma_platform.turns
          WHERE session_id=r.session_id AND state IN ('queued','running','sleeping'))
)
UPDATE pma_platform.turns SET state='queued',finished_at=NULL
WHERE id IN (SELECT (SELECT id FROM pma_platform.turns WHERE session_id=s.session_id
    AND state='completed' AND stop_requested ORDER BY finished_at DESC LIMIT 1) FROM stranded s);
