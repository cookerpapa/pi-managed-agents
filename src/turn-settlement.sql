CREATE OR REPLACE FUNCTION pma_platform.clear_settled_operations(target_session uuid)
RETURNS void LANGUAGE sql AS $$
    DELETE FROM pma_platform.tool_operations o
    WHERE o.session_id=target_session AND o.state<>'pending' AND EXISTS (
        SELECT FROM pi_durable.tasks t WHERE t.session_id=target_session AND t.id=o.task_id
          AND t.kind='"pi.tool"' AND t.status='terminal'
    );
$$;

-- The Worker also verifies the Inbox item before calling Pi's submission abort.
CREATE OR REPLACE VIEW pma_platform.queued_summaries AS
    SELECT r.session_id FROM pi_durable.submissions r
    JOIN pi_durable.tasks t ON t.session_id=r.session_id AND t.id=CASE
        WHEN r.request_id ~ '^"compaction:[1-9][0-9]{0,15}"$' THEN substring(r.request_id FROM '[0-9]+')::bigint END
    WHERE r.status='queued' AND r.conversation_id=1 AND pma_platform.native_metadata(r.record)->>'type'='write'
      AND t.conversation_id=1 AND t.kind='"pi.compaction"' AND t.status='terminal' AND t.background
      AND pma_platform.native_metadata(t.record)->'owner' IS NULL
      AND pma_platform.native_metadata(t.record)#>>'{input,reason}'='threshold'
      AND pma_platform.native_metadata(t.record)#>>'{state,outcome,status}'='completed'
      AND pma_platform.native_metadata(t.record)#>>'{state,outcome,result,submissionId}'=r.id::text;

CREATE OR REPLACE FUNCTION pma_platform.settle_session_turn(target_session uuid, empty_only boolean)
RETURNS boolean
LANGUAGE plpgsql
AS $$
DECLARE
    settled boolean;
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id = target_session FOR UPDATE;

    IF EXISTS (SELECT 1 FROM pi_durable.tasks
               WHERE session_id = target_session AND status IN ('pending','running','waiting','sleeping','completing'))
        OR EXISTS (SELECT 1 FROM pma_platform.user_or_agent_messages
                   WHERE session_id = target_session AND (state = 'sending' OR (empty_only AND state = 'pending'))) THEN
        RETURN false;
    END IF;

    -- Only an otherwise idle candidate needs the outstanding summary check.
    IF EXISTS (SELECT FROM pma_platform.queued_summaries WHERE session_id=target_session) THEN
        RETURN false;
    END IF;

    UPDATE pma_platform.turns
    SET state = 'completed', finished_at = clock_timestamp(), lease_id = NULL, lease_until = NULL
    WHERE session_id = target_session AND NOT stop_requested AND (state = 'running' OR (empty_only AND state = 'queued'
        AND continued_from IS NULL AND NOT manual_compaction));
    settled := FOUND;
    IF settled THEN
        PERFORM pma_platform.clear_settled_operations(target_session);
    END IF;
    IF pma_platform.open_next_turn(target_session) IS NOT NULL OR settled THEN
        PERFORM pg_notify('pma_turn_ready', 'session:' || target_session::text);
    END IF;
    RETURN settled;
END
$$;

-- Keep every outstanding receipt in the result. An unmatched row vetoes settlement.
CREATE OR REPLACE FUNCTION pma_platform.stop_receipts(uuid, boolean)
RETURNS TABLE(id bigint, record text, message uuid, source text, sender_id text)
LANGUAGE sql STABLE AS $$
    SELECT s.id,s.record,m.id AS message,m.source,m.sender_id FROM pi_durable.submissions s
    LEFT JOIN pma_platform.user_or_agent_messages m ON m.session_id=s.session_id
        AND s.conversation_id=1 AND s.status='queued' AND s.request_id=to_json('platform-mail:'||m.id::text)::text
        AND m.source IN ('schedule','agent','system') AND m.mode='steer'
        AND pma_platform.native_metadata(s.record)->>'type'='input'
        AND EXISTS (SELECT FROM pma_platform.sessions WHERE session_id=s.session_id AND pause_id IS NOT NULL)
        AND (m.state='pending' OR ($2 AND m.state='sending'))
    WHERE s.session_id=$1 AND s.status IN ('queued','placed')
$$;

-- The owner has drained Pi and checked these exact queued IDs against the projected Inbox
-- and the mailbox in this transaction. Recheck the set under the Session lock.
CREATE OR REPLACE FUNCTION pma_platform.settle_stopped_turn(
    s uuid, target uuid, generation bigint, owner uuid, kept bigint[]
) RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing
        WHERE session_id=s AND epoch=generation AND NOT epoch_reserved AND retired_at IS NULL FOR UPDATE;
    IF NOT FOUND OR EXISTS (SELECT FROM pi_durable.tasks WHERE session_id=s AND status<>'terminal')
        OR array_position(kept,NULL) IS NOT NULL
        OR kept IS DISTINCT FROM ARRAY(SELECT CASE WHEN message IS NOT NULL THEN id END
            FROM pma_platform.stop_receipts(s,true) ORDER BY id) THEN
        RETURN false;
    END IF;
    UPDATE pma_platform.turns SET state='completed',finished_at=clock_timestamp(),lease_id=NULL,lease_until=NULL
        WHERE session_id=s AND id=target AND state='running' AND stop_requested
          AND lease_id=owner AND lease_until>clock_timestamp();
    IF NOT FOUND THEN RETURN false; END IF;
    UPDATE pma_platform.user_or_agent_messages
        SET state=CASE WHEN source='user' THEN 'withdrawn' ELSE 'pending' END
        WHERE session_id=s AND state='sending';
    PERFORM pma_platform.clear_settled_operations(s);
    PERFORM pg_notify('pma_turn_ready','session:' || s::text);
    RETURN true;
END
$$;

CREATE OR REPLACE FUNCTION pma_platform.record_interruption()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE pma_platform.turns
    SET interrupted_submission_id=greatest(interrupted_submission_id,NEW.id)
    WHERE session_id=NEW.session_id AND state='running' AND stop_requested;
    RETURN NULL;
END
$$;
DROP TRIGGER IF EXISTS record_interruption ON pi_durable.submissions;
-- Pi serializes these flags canonically. Decoding the entire receipt can fail on a NUL in model error detail.
CREATE TRIGGER record_interruption AFTER INSERT OR UPDATE OF status ON pi_durable.submissions
FOR EACH ROW WHEN (NEW.conversation_id=1 AND NEW.status='unanswered'
    AND strpos(NEW.record,'"reason":"aborted"')>0 AND
    (strpos(NEW.record,'"type":"continue"')>0 OR
     (strpos(NEW.record,'"type":"input"')>0 AND strpos(NEW.record,'"entry":')>0)))
EXECUTE FUNCTION pma_platform.record_interruption();

CREATE OR REPLACE FUNCTION pma_platform.observe_mail_submission()
RETURNS trigger
LANGUAGE plpgsql
AS $$
DECLARE
    message_id uuid;
    origin text;
    entry_id bigint;
BEGIN
    PERFORM 1 FROM pma_platform.session_fencing WHERE session_id = NEW.session_id FOR UPDATE;
    IF NEW.request_id LIKE '"platform-mail:%' THEN
        entry_id := pma_platform.mail_entry_id(NEW.record);
        UPDATE pma_platform.user_or_agent_messages
        SET state = CASE WHEN NEW.status='unanswered' AND entry_id IS NULL
                    AND strpos(NEW.record,'"reason":"aborted"')>0 AND source='user'
                    THEN 'withdrawn' ELSE 'handed_off' END
        WHERE id = split_part(NEW.request_id::jsonb #>> '{}', ':', 2)::uuid
          AND session_id = NEW.session_id AND state IN ('pending','sending')
        RETURNING id,source INTO message_id,origin;
        IF FOUND AND origin='user' AND entry_id IS NOT NULL THEN
            PERFORM pg_notify('pma_mail_read',json_build_object(
                'sessionId',NEW.session_id,'messageId',message_id,'entryId',entry_id)::text);
        END IF;
    END IF;
    IF NEW.status IN ('done','unanswered')
       AND EXISTS (SELECT FROM pma_platform.turns WHERE session_id=NEW.session_id AND state='running' AND NOT stop_requested) THEN
        PERFORM pma_platform.settle_session_turn(NEW.session_id, false);
    END IF;
    RETURN NULL;
END
$$;

DROP TRIGGER IF EXISTS settle_on_terminal_input ON pi_durable.submissions;
DROP TRIGGER IF EXISTS observe_mail_submission ON pi_durable.submissions;
CREATE CONSTRAINT TRIGGER observe_mail_submission
AFTER INSERT OR UPDATE OF status ON pi_durable.submissions
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW
WHEN (NEW.conversation_id=1 AND NEW.status <> 'queued' AND (
    NEW.request_id ~ '^"platform-(mail|continue):[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"$'
    OR (NEW.status='unanswered' AND NEW.request_id ~ '^"compaction:[1-9][0-9]{0,15}"$'
        AND strpos(NEW.record,'"type":"write"')>0 AND strpos(NEW.record,'"reason":"aborted"')>0)
))
EXECUTE FUNCTION pma_platform.observe_mail_submission();

CREATE OR REPLACE FUNCTION pma_platform.settle_on_terminal_task()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF EXISTS (SELECT FROM pma_platform.turns WHERE session_id=NEW.session_id AND state='running' AND NOT stop_requested) THEN
        PERFORM pma_platform.settle_session_turn(NEW.session_id, false);
    END IF;
    RETURN NULL;
END
$$;

DROP TRIGGER IF EXISTS settle_on_terminal_generation ON pi_durable.tasks;
DROP FUNCTION IF EXISTS pma_platform.settle_on_terminal_generation();
DROP TRIGGER IF EXISTS settle_on_terminal_task ON pi_durable.tasks;
-- The final receipt drives settlement while an adopted platform input is outstanding.
-- Later after-run work and background Tasks still get their own terminal check.
CREATE OR REPLACE FUNCTION pma_platform.awaiting_run_receipt(s uuid) RETURNS boolean
LANGUAGE sql VOLATILE AS $$
    SELECT EXISTS (
        SELECT FROM pma_platform.user_or_agent_messages WHERE session_id=s AND state='sending'
    ) OR EXISTS (
        SELECT FROM pi_durable.submissions WHERE session_id=s AND conversation_id=1 AND status='placed'
          AND request_id ~ '^"platform-(mail|continue):[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"$'
    )
$$;
CREATE CONSTRAINT TRIGGER settle_on_terminal_task
AFTER INSERT OR UPDATE OF status ON pi_durable.tasks
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW
WHEN (NEW.status = 'terminal' AND NEW.kind <> '"pi.tool"' AND
      (NEW.kind <> '"pi.generation"' OR NEW.conversation_id<>1 OR NOT pma_platform.awaiting_run_receipt(NEW.session_id)))
EXECUTE FUNCTION pma_platform.settle_on_terminal_task();

DROP FUNCTION IF EXISTS pma_platform.settle_on_terminal_input();
DROP FUNCTION IF EXISTS pma_platform.settle_idle_turn(uuid, bigint);
DROP FUNCTION IF EXISTS pma_platform.settle_idle_turn(uuid, bigint, boolean);
