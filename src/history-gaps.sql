-- Every internal gap is finite, even if the final retained span has no upper bound.
CREATE OR REPLACE FUNCTION pma_platform.history_gaps_empty(s uuid, kept int8multirange)
RETURNS boolean LANGUAGE sql STABLE STRICT AS $$
    SELECT NOT EXISTS (
        SELECT FROM unnest(int8multirange(range_merge(kept)) - kept) AS gaps(gap)
        CROSS JOIN LATERAL (
            SELECT FROM pi_durable.entries e
            WHERE e.session_id=s AND e.conversation_id=1 AND e.id>=lower(gap) AND e.id<upper(gap)
            ORDER BY e.id LIMIT 1
        ) hit
    )
$$;

CREATE OR REPLACE FUNCTION pma_platform.merge_empty_gaps(s uuid) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    UPDATE pma_platform.history_links h SET spans=int8multirange(range_merge(spans))
    WHERE h.session_id=s AND h.source_session_id=s AND spans<>int8multirange(range_merge(spans))
      AND pma_platform.history_gaps_empty(s,h.spans)
      AND NOT EXISTS (SELECT FROM pma_platform.history_links other WHERE other.session_id=s
          AND other.source_session_id<>s AND other.spans && int8multirange(range_merge(h.spans)));
END $$;

CREATE OR REPLACE FUNCTION pma_platform.guard_history_link() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' AND OLD.session_id=OLD.source_session_id AND NEW.session_id=OLD.session_id
       AND NEW.source_session_id=OLD.source_session_id AND NEW.spans=int8multirange(range_merge(OLD.spans))
       AND pma_platform.history_gaps_empty(OLD.session_id,OLD.spans)
    THEN RETURN NEW; END IF;
    IF EXISTS (SELECT FROM pma_platform.sessions WHERE session_id=OLD.session_id)
       AND NOT pma_platform.edit_pending(OLD.session_id) THEN
        RAISE EXCEPTION 'Existing Session still uses this history' USING ERRCODE='23503';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
