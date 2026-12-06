CREATE TABLE confirmed_reply_patterns (
    author_pubkey text NOT NULL CHECK (author_pubkey ~ '^[0-9a-f]{64}$'),
    content_sha256 text NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    PRIMARY KEY (author_pubkey, content_sha256)
);

-- Only the operator publishes review decisions. The application reads them.
DO $$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'nostrmash_runtime') THEN
        REVOKE ALL ON confirmed_reply_patterns FROM nostrmash_runtime;
        GRANT SELECT ON confirmed_reply_patterns TO nostrmash_runtime;
    END IF;
END
$$;

-- Enrich only the reply displayed by the reader. The stored signed event
-- stays intact, and an event-supplied field cannot assert moderation status.
CREATE FUNCTION reply_display_json(payload jsonb, author text, body text)
RETURNS jsonb LANGUAGE sql STABLE PARALLEL SAFE
RETURN CASE WHEN EXISTS (
    SELECT FROM confirmed_reply_patterns p
    WHERE p.author_pubkey = author
      AND p.content_sha256 = encode(sha256(convert_to(lower(trim(body)), 'UTF8')), 'hex')
) THEN payload || '{"moderator_confirmed_spam":true}'::jsonb
  ELSE payload - 'moderator_confirmed_spam' END;
