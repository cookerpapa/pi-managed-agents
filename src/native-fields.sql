-- Only read canonical SDK identifiers and tags through this projection. PostgreSQL
-- decodes escapes even in unrelated strings, which may contain NUL or lone surrogates.
CREATE OR REPLACE FUNCTION pma_platform.native_metadata(body text) RETURNS json
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT replace(body, '\u', '\u005Cu')::json
$$;

CREATE OR REPLACE FUNCTION pma_platform.mail_entry_id(receipt text) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT (pma_platform.native_metadata(receipt)->>'entry')::bigint
$$;
