CREATE UNIQUE INDEX IF NOT EXISTS platform_turns_continuation ON pma_platform.turns (continued_from)
    WHERE continued_from IS NOT NULL;
CREATE INDEX IF NOT EXISTS platform_turns_stopped ON pma_platform.turns (session_id, finished_at DESC)
    WHERE stop_requested AND state='completed';

CREATE OR REPLACE FUNCTION pma_platform.interrupted_turn(s uuid, target uuid)
RETURNS boolean LANGUAGE sql STABLE AS $$
    SELECT EXISTS (
        SELECT FROM pma_platform.turns t JOIN pi_durable.submissions r
          ON r.session_id=t.session_id AND r.id=t.interrupted_submission_id
        WHERE t.session_id=s AND t.id=target AND t.stop_requested AND t.state='completed'
          AND r.status='unanswered' AND strpos(r.record,'"reason":"aborted"')>0
    )
$$;

CREATE OR REPLACE FUNCTION pma_platform.continuation_offer(s uuid)
RETURNS TABLE(stopped_turn uuid, action text) LANGUAGE sql STABLE AS $$
    SELECT a.pause_id, CASE
        WHEN EXISTS (SELECT FROM pma_platform.user_or_agent_messages
            WHERE session_id=s AND state IN ('pending','sending')) THEN 'mail'
        WHEN pma_platform.interrupted_turn(s,a.pause_id) THEN 'continue'
    END
    FROM pma_platform.sessions a
    WHERE a.session_id=s AND a.pause_id IS NOT NULL AND pma_platform.available(a)
      AND NOT pma_platform.edit_pending(s)
      AND NOT EXISTS (SELECT FROM pma_platform.turns
          WHERE session_id=s AND state IN ('queued','running','sleeping'))
$$;

CREATE OR REPLACE FUNCTION pma_platform.continue_after_stop(s uuid, target uuid)
RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    offer record;
BEGIN
    PERFORM set_config('synchronous_commit','on',true);
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id=s FOR UPDATE;
    IF EXISTS (SELECT FROM pma_platform.turns WHERE session_id=s AND continued_from=target) THEN
        RETURN 'already_requested';
    END IF;
    SELECT * INTO offer FROM pma_platform.continuation_offer(s);
    IF NOT FOUND OR offer.stopped_turn IS DISTINCT FROM target THEN RETURN 'stale'; END IF;
    IF offer.action IS NULL THEN RETURN 'nothing_to_continue'; END IF;
    UPDATE pma_platform.sessions SET pause_id=NULL WHERE session_id=s AND pause_id=target;
    IF NOT FOUND THEN RETURN 'stale'; END IF;
    INSERT INTO pma_platform.turns(session_id, id, workspace_snapshot, continued_from)
        SELECT s, gen_random_uuid(), pma_platform.workspace_choice(sessions), target
        FROM pma_platform.sessions WHERE session_id=s;
    RETURN 'queued';
END
$$;
