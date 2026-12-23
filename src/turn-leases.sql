CREATE FUNCTION pma_platform.grant_turn_lease()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.lease_id := gen_random_uuid();
    NEW.lease_until := clock_timestamp() + current_setting('pma.lease_ms')::bigint * interval '1 millisecond';
    RETURN NEW;
END
$$;

CREATE TRIGGER grant_turn_lease
BEFORE UPDATE OF state ON pma_platform.turns FOR EACH ROW
WHEN (OLD.state = 'queued' AND NEW.state = 'running')
EXECUTE FUNCTION pma_platform.grant_turn_lease();

CREATE FUNCTION pma_platform.turn_writer_is_live(target_session uuid, owner_lease uuid)
RETURNS boolean LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    current_epoch bigint;
    reserved boolean;
BEGIN
    SELECT epoch, epoch_reserved INTO current_epoch, reserved
    FROM pma_platform.session_fencing WHERE session_id=target_session FOR UPDATE;
    IF NOT FOUND OR reserved THEN
        RETURN false;
    END IF;
    IF owner_lease IS NULL THEN
        RETURN current_epoch=0;
    END IF;
    RETURN EXISTS (SELECT 1 FROM pma_platform.turns WHERE session_id=target_session
        AND lease_id=owner_lease AND lease_until>clock_timestamp());
END
$$;
