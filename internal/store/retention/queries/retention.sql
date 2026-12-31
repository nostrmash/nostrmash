-- Static retention sweeps for the retention bounded context. Every statement
-- is a bounded DELETE/UPDATE that returns the number of affected rows
-- (:execrows). The hand-written wrappers in internal/store/retention own
-- validation, metrics, and transaction shape; these are pure SQL plumbing.

-- name: PurgeExpiredEngagementEvents :execrows
WITH candidates AS (
    SELECT e.id
    FROM events e
    WHERE e.kind IN (6, 7, 1018, 1059, 1311, 9321, 9735)
      AND e.created_at < @created_before_unix::bigint
      AND NOT EXISTS (
        SELECT 1
        FROM jobs j
        WHERE j.idempotency_key = 'derive_event_bundle:' || e.id
          AND (
            j.status IN ('pending', 'running')
            OR (j.status = 'dead' AND j.updated_at > @dead_grace_before)
          )
      )
    ORDER BY e.created_at ASC, e.id ASC
    LIMIT @row_limit
)
DELETE FROM events e
USING candidates c
WHERE e.id = c.id;

-- name: SelectExpiredGiftWrapCandidates :many
-- Kind 1059 gift wraps age out on first_seen_at, not the author-claimed
-- created_at, and on a shorter horizon than other engagement. The scan
-- uses idx_events_kind_first_seen. The jobs predicate matches
-- SelectExpiredEngagementEventCandidates.
SELECT e.id
FROM events e
WHERE e.kind = 1059
  AND e.first_seen_at < @seen_before
  AND NOT EXISTS (
    SELECT 1
    FROM jobs j
    WHERE j.idempotency_key = 'derive_event_bundle:' || e.id
      AND (
        j.status IN ('pending', 'running')
        OR (j.status = 'dead' AND j.updated_at > @dead_grace_before)
      )
  )
ORDER BY e.first_seen_at ASC, e.id ASC
LIMIT @row_limit;

-- name: SelectExpiredEngagementEventCandidates :many
-- Read-only counterpart to PurgeExpiredEngagementEvents' candidates CTE,
-- used by the Go wrapper to reverse incremental author-stat deltas for each
-- candidate before deleting it (see internal/store/retention/events_retention.go).
SELECT e.id
FROM events e
WHERE e.kind IN (6, 7, 1018, 1059, 1311, 9321, 9735)
  AND e.created_at < @created_before_unix::bigint
  AND NOT EXISTS (
    SELECT 1
    FROM jobs j
    WHERE j.idempotency_key = 'derive_event_bundle:' || e.id
      AND (
        j.status IN ('pending', 'running')
        OR (j.status = 'dead' AND j.updated_at > @dead_grace_before)
      )
  )
ORDER BY e.created_at ASC, e.id ASC
LIMIT @row_limit;

-- name: PurgeSupersededReplaceableEvents :one
-- Candidates are stamped into replaceable_event_purge when a newer version
-- displaces the current winner, and when a losing version is derived. Cost follows the queued
-- backlog, not the size of events. The queue has no foreign key, so this
-- statement removes both the event and its queue row. gone drops ids whose
-- event was deleted by something else. A queued id that is the current
-- replaceable_state winner is removed from the queue and is not deleted.
WITH unqueue_winners AS (
    DELETE FROM replaceable_event_purge p
    WHERE p.crawl_retire_wal_bytes IS NULL AND EXISTS (
        SELECT 1 FROM replaceable_state rs
        WHERE rs.event_id = p.event_id
    )
    RETURNING p.event_id
),
gone AS (
    SELECT p.event_id
    FROM replaceable_event_purge p
    WHERE p.crawl_retire_wal_bytes IS NULL AND NOT EXISTS (
        SELECT 1 FROM events e WHERE e.id = p.event_id
    )
    LIMIT @row_limit
),
removed_gone AS (
    DELETE FROM replaceable_event_purge p
    USING gone g
    WHERE p.event_id = g.event_id AND p.crawl_retire_wal_bytes IS NULL
),
candidates AS (
    SELECT p.event_id
    FROM replaceable_event_purge p
    JOIN events e ON e.id = p.event_id
    WHERE e.kind = ANY(@kinds::int[])
      AND p.crawl_retire_wal_bytes IS NULL
      AND e.first_seen_at < @superseded_before
      AND NOT EXISTS (
        SELECT 1 FROM replaceable_state rs
        WHERE rs.event_id = p.event_id
      )
      AND NOT EXISTS (
        SELECT 1 FROM unqueue_winners uw
        WHERE uw.event_id = p.event_id
      )
      AND NOT EXISTS (
        SELECT 1
        FROM jobs j
        WHERE j.idempotency_key = 'derive_event_bundle:' || e.id
          AND (
            j.status IN ('pending', 'running')
            OR (j.status = 'dead' AND j.updated_at > @dead_grace_before)
          )
      )
      AND NOT EXISTS (
        SELECT 1
        FROM replaceable_state rs
        WHERE rs.pubkey = e.pubkey
          AND rs.kind = e.kind
          AND rs.d_tag = CASE
                WHEN e.kind >= 30000 AND e.kind < 40000 THEN COALESCE((
                    SELECT et.value
                    FROM event_tags et
                    WHERE et.event_id = e.id
                      AND et.tag_name = 'd'
                      AND et.value_index = 0
                    ORDER BY et.tag_index ASC
                    LIMIT 1
                ), '')
                ELSE ''
              END
          AND rs.created_at = e.created_at
          AND rs.event_id > e.id
      )
      AND NOT EXISTS (
        SELECT 1
        FROM relay_intel_repairs repair
        WHERE repair.winner_event_id = e.id
          AND repair.status IN ('pending', 'queued', 'running')
          AND (
            EXISTS (
                SELECT 1
                FROM replaceable_state rs
                WHERE rs.pubkey = repair.pubkey
                  AND rs.kind = repair.kind
                  AND rs.d_tag = repair.d_tag
                  AND rs.event_id IN (repair.winner_event_id, repair.loser_event_id)
            )
            OR NOT EXISTS (
                SELECT 1
                FROM replaceable_state rs
                WHERE rs.pubkey = repair.pubkey
                  AND rs.kind = repair.kind
                  AND rs.d_tag = repair.d_tag
            )
          )
      )
    ORDER BY p.created_at ASC, p.event_id ASC
    LIMIT @row_limit
),
deleted_events AS (
    DELETE FROM events e
    USING candidates c
    WHERE e.id = c.event_id
    RETURNING e.id, e.pubkey, e.created_at
),
-- For these replaceable kinds the hourly delta is one authored event.
-- Only an existing ledger claim proves that the credit was applied.
retired_claims AS (
    DELETE FROM applied_stat_deltas AS a
    USING deleted_events AS d
    WHERE a.event_id = d.id AND a.projection = 'author_hourly_activity'
    RETURNING a.event_id
),
retired_hourly AS (
    SELECT r.event_id, d.pubkey, d.created_at
    FROM retired_claims r JOIN deleted_events d ON d.id = r.event_id
),
dequeued AS (
    DELETE FROM replaceable_event_purge p
    USING candidates c
    WHERE p.event_id = c.event_id
    RETURNING p.event_id
)
-- Use the rows actually deleted. The next statement sees the retained
-- sources after the entire batch has been removed.
SELECT (SELECT count(*) FROM dequeued)::bigint AS dequeued_count,
       ARRAY(SELECT r.pubkey FROM retired_hourly r ORDER BY r.event_id)::text[] AS credited_authors,
       ARRAY(SELECT r.created_at FROM retired_hourly r ORDER BY r.event_id)::bigint[] AS credited_timestamps,
       ARRAY(
          SELECT DISTINCT d.pubkey
          FROM deleted_events d
          JOIN profile_public_stats s ON s.pubkey=d.pubkey
          -- A concurrent repair can set time_joined to the current source
          -- minimum after this statement takes its snapshot. Include that
          -- victim as well, even when the visible projection is stale.
          -- This subquery sees the pre-delete rows. The caller locks the
          -- selected profiles and reads the new minimum in a later statement.
          WHERE s.time_joined = d.created_at OR d.created_at = (
              SELECT src.created_at
              FROM events src
              WHERE src.pubkey = d.pubkey AND NOT src.compact_reply AND src.kind <> 1059
              ORDER BY src.created_at
              LIMIT 1
          )
          ORDER BY d.pubkey
       )::text[] AS affected_authors;

-- name: PurgeProcessedDeletionEvents :execrows
WITH candidates AS (
    SELECT e.id
    FROM events e
    WHERE e.kind = 5
      AND e.created_at < @created_before_unix::bigint
      AND NOT EXISTS (
        SELECT 1
        FROM jobs j
        WHERE j.idempotency_key = 'derive_event_bundle:' || e.id
          AND (
            j.status IN ('pending', 'running')
            OR (j.status = 'dead' AND j.updated_at > @dead_grace_before)
          )
      )
    ORDER BY e.created_at ASC, e.id ASC
    LIMIT @row_limit
)
DELETE FROM events e
USING candidates c
WHERE e.id = c.id;

-- name: PurgeOrphanDeletionLedger :one
-- Purges one keyset window of deletion_events tombstones whose target event
-- is not stored. Every consumer of the ledger (the DM parity read filters and
-- the DM-unread derivation) anti-joins it against stored events, so a
-- tombstone whose target is absent does nothing today; its only residual
-- value is suppressing a deleted event that arrives *later* via fallback or
-- backfill, which the created_at horizon (cutoff) bounds. Tombstones whose
-- target IS stored are keepers and survive regardless of age.
--
-- Cost is bounded by the scan window (rule: retention-query-cost): the scan
-- is one idx_deletion_events_created_at range read of at most row_limit rows,
-- plus one events-PK probe per scanned row. The composite (created_at,
-- event_id) keyset cursor is exact — the caller resumes strictly after the
-- last scanned row, so keepers are never rescanned within a run and rows
-- sharing a created_at second are never skipped. Each run restarts the
-- cursor from (0, '').
WITH scan AS (
    SELECT d.event_id, d.target_event_id, d.created_at
    FROM deletion_events d
    WHERE (d.created_at, d.event_id) > (@cursor_unix::bigint, @cursor_event_id::text)
      AND d.created_at < @created_before_unix::bigint
    ORDER BY d.created_at ASC, d.event_id ASC
    LIMIT @row_limit
), victims AS (
    DELETE FROM deletion_events d
    USING scan s
    WHERE d.event_id = s.event_id
      AND NOT EXISTS (
        SELECT 1
        FROM events e
        WHERE e.id = s.target_event_id
      )
    RETURNING d.event_id
)
SELECT
    (SELECT count(*) FROM scan)::bigint AS scanned,
    (SELECT count(*) FROM victims)::bigint AS deleted,
    (SELECT COALESCE(max(created_at), 0) FROM scan)::bigint AS last_created_at,
    (SELECT COALESCE(
        (SELECT s.event_id FROM scan s ORDER BY s.created_at DESC, s.event_id DESC LIMIT 1),
        ''
    ))::text AS last_event_id;

-- name: PurgeUntrustedAuthorEvents :execrows
-- Deletes a bounded batch from the candidate index maintained by
-- syncUntrustedPurgeCandidates. Do not point this back at events: the
-- events anti-join scales with table size (see migration 000089). The Go
-- wrapper is the supported caller — it reverses incremental stats and
-- drops the candidate rows in the same transaction.
WITH candidates AS (
    SELECT c.event_id AS id
    FROM untrusted_purge_candidates c
    WHERE c.created_at < @created_before_unix::bigint
      AND c.first_seen_at < @first_seen_before
      AND EXISTS (SELECT 1 FROM trust_graph_snapshot)
      AND NOT EXISTS (
        SELECT 1 FROM trust_graph_snapshot s
        WHERE s.pubkey = c.pubkey
      )
      -- Kind-1 replies accepted via target-exists ingest are kept so conversation
      -- totals are not rolled back by untrusted-author retention. Root notes from
      -- untrusted authors remain purgeable.
      AND NOT (
        c.kind = 1
        AND EXISTS (
          SELECT 1 FROM thread_edges te WHERE te.child_event_id = c.event_id
        )
      )
      AND NOT EXISTS (
        SELECT 1
        FROM jobs j
        WHERE j.idempotency_key = 'derive_event_bundle:' || c.event_id
          AND (
            j.status IN ('pending', 'running')
            OR (j.status = 'dead' AND j.updated_at > @dead_grace_before)
          )
      )
    ORDER BY c.created_at ASC, c.event_id ASC
    LIMIT @row_limit
)
DELETE FROM events e
USING candidates c
WHERE e.id = c.id;

-- name: SelectUntrustedAuthorEventCandidates :many
-- Read-only counterpart to PurgeUntrustedAuthorEvents' candidates CTE, used
-- by the Go wrapper to reverse incremental author-stat deltas for each
-- candidate before deleting it (see
-- internal/store/retention/events_retention_untrusted.go). Reads the
-- candidate index, not events.
SELECT c.event_id
FROM untrusted_purge_candidates c
WHERE c.created_at < @created_before_unix::bigint
  AND (c.kind <> 3 OR NOT EXISTS (
      SELECT 1 FROM replaceable_event_purge p
      WHERE p.event_id = c.event_id AND p.crawl_retire_wal_bytes IS NOT NULL
  ))
  AND c.first_seen_at < @first_seen_before
  AND NOT EXISTS (
    SELECT 1 FROM lifecycle_reference_reservations r WHERE r.event_id = c.event_id
  )
  AND EXISTS (SELECT 1 FROM trust_graph_snapshot)
  AND NOT EXISTS (
    SELECT 1 FROM trust_graph_snapshot s
    WHERE s.pubkey = c.pubkey
  )
  AND NOT (
    c.kind = 1
    AND EXISTS (
      SELECT 1 FROM thread_edges te WHERE te.child_event_id = c.event_id
    )
  )
  AND NOT EXISTS (
    SELECT 1
    FROM jobs j
    WHERE j.idempotency_key = 'derive_event_bundle:' || c.event_id
      AND (
        j.status IN ('pending', 'running')
        OR (j.status = 'dead' AND j.updated_at > @dead_grace_before)
      )
  )
ORDER BY c.created_at ASC, c.event_id ASC
LIMIT @row_limit;

-- name: DeleteEventsByID :execrows
-- Deletes an explicit, already-decided set of event ids. Used after
-- SelectExpiredEngagementEventCandidates / SelectUntrustedAuthorEventCandidates
-- so the same candidate set that had its incremental stats reversed is the
-- exact set deleted (no re-evaluating the candidate predicate a second time
-- against a possibly-changed table state).
DELETE FROM events e
WHERE e.id = ANY(@ids::text[])
  AND (e.kind <> 3 OR NOT EXISTS (
      SELECT 1 FROM replaceable_event_purge p
      WHERE p.event_id = e.id AND p.crawl_retire_wal_bytes IS NOT NULL
  ));

-- name: PurgeUntrustedAuthorEventURLs :execrows
WITH candidates AS (
    SELECT u.event_id, u.url
    FROM event_urls u
    WHERE EXISTS (SELECT 1 FROM trust_graph_snapshot)
      AND NOT EXISTS (
        SELECT 1 FROM trust_graph_snapshot s
        WHERE s.pubkey = u.author_pubkey
      )
    ORDER BY u.created_at ASC, u.event_id ASC, u.url ASC
    LIMIT @row_limit
)
DELETE FROM event_urls u
USING candidates c
WHERE u.event_id = c.event_id
  AND u.url = c.url;

-- name: PurgeUntrustedAuthorEventHashtags :execrows
WITH candidates AS (
    SELECT h.event_id, h.hashtag
    FROM event_hashtags h
    WHERE EXISTS (SELECT 1 FROM trust_graph_snapshot)
      AND NOT EXISTS (
        SELECT 1 FROM trust_graph_snapshot s
        WHERE s.pubkey = h.author_pubkey
      )
    ORDER BY h.created_at ASC, h.event_id ASC, h.hashtag ASC
    LIMIT @row_limit
)
DELETE FROM event_hashtags h
USING candidates c
WHERE h.event_id = c.event_id
  AND h.hashtag = c.hashtag;

-- name: PurgeStaleEventRelays :execrows
-- Deletes duplicate provenance older than seen_before. The earliest-seen
-- row per event (is_first_seen, maintained by triggers in migration 000070)
-- stays protected, including changes while waiting for the row lock.
-- The candidate scan uses idx_event_relays_purge_nonfirst_seen_at.
WITH candidates AS (
    SELECT er.event_id, er.relay_url
    FROM event_relays er
    WHERE er.seen_at < @seen_before
      AND NOT er.is_first_seen
    ORDER BY er.seen_at ASC, er.event_id ASC, er.relay_url ASC
    LIMIT @row_limit
)
DELETE FROM event_relays er
USING candidates c
WHERE er.event_id = c.event_id
  AND er.relay_url = c.relay_url
  AND NOT er.is_first_seen
  AND er.seen_at < @seen_before;

-- name: PruneAuthorRecentEventsByAge :one
WITH candidates AS MATERIALIZED (
    SELECT author_pubkey, event_id
    FROM author_recent_events
    WHERE created_at < @created_before_unix::bigint
    LIMIT @delete_batch_limit::int
),
deleted AS (
    DELETE FROM author_recent_events a
    USING candidates c
    WHERE a.author_pubkey = c.author_pubkey
      AND a.event_id = c.event_id
    RETURNING 1
)
SELECT (SELECT count(*) FROM deleted) AS deleted,
       ((SELECT count(*) FROM candidates) = @delete_batch_limit::int)::boolean AS more;

-- name: PruneAuthorRecentEventsByCap :one
-- Traverse touched authors in primary-key order. A full victim or offender
-- batch leaves the cursor on this page even if another delete won some rows.
WITH touched AS MATERIALIZED (
    SELECT DISTINCT a.author_pubkey
    FROM author_recent_events a
    WHERE a.author_pubkey > @after_author::text
      AND a.projected_at >= @touched_since
    ORDER BY a.author_pubkey
    LIMIT @author_scan_limit::int
),
offenders AS MATERIALIZED (
    SELECT t.author_pubkey
    FROM touched t
    WHERE EXISTS (
        SELECT 1
        FROM author_recent_events a
        WHERE a.author_pubkey = t.author_pubkey
        OFFSET @per_author_cap::bigint LIMIT 1
    )
    ORDER BY t.author_pubkey
    LIMIT @author_batch_limit::int
),
victims AS MATERIALIZED (
    SELECT r.author_pubkey, r.event_id
    FROM offenders o
    CROSS JOIN LATERAL (
        SELECT a.author_pubkey, a.event_id, a.projected_at
        FROM author_recent_events a
        WHERE a.author_pubkey = o.author_pubkey
        ORDER BY a.created_at DESC, a.event_id DESC
        OFFSET @per_author_cap::bigint
    ) r
    -- Delete the cold excess first. If the last touch is itself a victim,
    -- a partial batch must not lose the author with cold excess still left.
    ORDER BY r.projected_at, r.author_pubkey, r.event_id
    LIMIT @delete_batch_limit::int
),
deleted AS (
    DELETE FROM author_recent_events a
    USING victims v
    WHERE a.author_pubkey = v.author_pubkey
      AND a.event_id = v.event_id
    RETURNING 1
)
SELECT (SELECT count(*) FROM deleted) AS deleted,
       ((SELECT count(*) FROM victims) = @delete_batch_limit::int OR
        (SELECT count(*) FROM offenders) = @author_batch_limit::int)::boolean AS repeat_page,
       CASE WHEN (SELECT count(*) FROM touched) = @author_scan_limit::int
            THEN coalesce((SELECT max(author_pubkey) FROM touched), '') ELSE '' END::text AS next_author;

-- name: TrimSearchDocumentsPage :one
-- One keyset page of idx_search_documents_note_trim (migration 000162),
-- which holds only notes whose body is longer than 280 characters. The
-- literal 280 must stay: a bind parameter cannot be matched against the
-- index predicate, and without the index this walks every note. A row
-- trimmed to 280 leaves the index; a larger trim length leaves rows in it
-- that the cursor steps over.
WITH page AS MATERIALIZED (
    SELECT sd.entity_id, sd.freshness
    FROM search_documents sd
    WHERE sd.entity_type = 'note'
      AND length(sd.body) > 280
      AND sd.freshness < @freshness_before
      AND (sd.freshness, sd.entity_id) > (
          coalesce(nullif(@last_freshness::text, '')::timestamptz, '-infinity'::timestamptz),
          @last_id::text)
    ORDER BY sd.freshness, sd.entity_id
    LIMIT @row_limit
), trimmed AS (
    UPDATE search_documents d
    SET body = left(d.body, @max_body_chars),
        updated_at = now()
    FROM page p
    WHERE d.entity_type = 'note' AND d.entity_id = p.entity_id
      AND length(d.body) > @max_body_chars
    RETURNING 1
), last AS (
    SELECT entity_id, freshness FROM page ORDER BY freshness DESC, entity_id DESC LIMIT 1
)
SELECT coalesce((SELECT entity_id FROM last), '')::text AS last_id,
       coalesce((SELECT freshness::text FROM last), '')::text AS last_freshness,
       (SELECT count(*) FROM page)::bigint AS scanned,
       (SELECT count(*) FROM trimmed)::bigint AS trimmed;

-- name: ScanOrphanedSearchDocuments :one
WITH page AS MATERIALIZED (
    SELECT sd.entity_id, sd.updated_at
    FROM search_documents sd
    WHERE sd.entity_type = 'note' AND sd.entity_id > @last_id::text
    ORDER BY sd.entity_id
    LIMIT @row_limit
), removed AS (
    DELETE FROM search_documents d USING page p
    WHERE d.entity_type = 'note' AND d.entity_id = p.entity_id AND d.updated_at = p.updated_at
      AND (SELECT 1 FROM events e WHERE e.id = p.entity_id LIMIT 1) IS NULL
    RETURNING 1
)
SELECT coalesce((SELECT entity_id FROM page ORDER BY entity_id DESC LIMIT 1), '')::text AS last_id,
       (SELECT count(*) FROM page)::bigint AS scanned,
       (SELECT count(*) FROM removed)::bigint AS deleted;

-- name: PurgeStaleTrustedNoteDiscoveryCandidates :one
WITH eligible AS MATERIALIZED (
    SELECT cand.event_id
    FROM trusted_note_discovery_candidates cand
    WHERE (cand.min_hops IS NOT NULL AND cand.projected_at < @trusted_before)
       OR (cand.min_hops IS NULL AND cand.projected_at < @untrusted_before)
    LIMIT @row_limit
), removed AS (
    DELETE FROM trusted_note_discovery_candidates t
    USING eligible e CROSS JOIN LATERAL (
        SELECT cand.event_id
        FROM trusted_note_discovery_candidates cand
        WHERE cand.event_id = e.event_id
          AND ((cand.min_hops IS NOT NULL AND cand.projected_at < @trusted_before)
            OR (cand.min_hops IS NULL AND cand.projected_at < @untrusted_before))
        LIMIT 1
        FOR UPDATE OF cand SKIP LOCKED
    ) c
    WHERE t.event_id = c.event_id
    RETURNING 1
)
SELECT (SELECT count(*) FROM eligible)::bigint AS attempted,
       (SELECT count(*) FROM removed)::bigint AS deleted;

-- name: PurgeStaleTrustedProfileDiscoveryCandidates :one
WITH eligible AS MATERIALIZED (
    SELECT cand.pubkey
    FROM trusted_profile_discovery_candidates cand
    WHERE (cand.min_hops IS NOT NULL AND cand.projected_at < @trusted_before)
       OR (cand.min_hops IS NULL AND cand.projected_at < @untrusted_before)
    LIMIT @row_limit
), removed AS (
    DELETE FROM trusted_profile_discovery_candidates t
    USING eligible e CROSS JOIN LATERAL (
        SELECT cand.pubkey
        FROM trusted_profile_discovery_candidates cand
        WHERE cand.pubkey = e.pubkey
          AND ((cand.min_hops IS NOT NULL AND cand.projected_at < @trusted_before)
            OR (cand.min_hops IS NULL AND cand.projected_at < @untrusted_before))
        LIMIT 1
        FOR UPDATE OF cand SKIP LOCKED
    ) c
    WHERE t.pubkey = c.pubkey
    RETURNING 1
)
SELECT (SELECT count(*) FROM eligible)::bigint AS attempted,
       (SELECT count(*) FROM removed)::bigint AS deleted;

-- name: ScanOrphanedAppliedStatDeltas :one
-- Limit inspection before the age and membership tests, even when every
-- source is still live. The primary key also breaks ties between projections.
WITH page AS MATERIALIZED (
    SELECT event_id, projection, applied_at
    FROM applied_stat_deltas
    WHERE (event_id, projection) > (@last_id::text, @last_subkey::text)
    ORDER BY event_id, projection
    LIMIT @row_limit
), removed AS (
    DELETE FROM applied_stat_deltas d USING page p
    WHERE d.event_id = p.event_id AND d.projection = p.projection AND d.applied_at = p.applied_at
      AND d.applied_at < @applied_before
      AND (SELECT 1 FROM events e WHERE e.id = p.event_id LIMIT 1) IS NULL
    RETURNING 1
), last_key AS (
    SELECT event_id, projection FROM page ORDER BY event_id DESC, projection DESC LIMIT 1
)
SELECT coalesce((SELECT event_id FROM last_key), '')::text AS last_id,
       coalesce((SELECT projection FROM last_key), '')::text AS last_subkey,
       (SELECT count(*) FROM page)::bigint AS scanned,
       (SELECT count(*) FROM removed)::bigint AS deleted;

-- name: PurgeIdleAccountStates :execrows
WITH candidates AS (
    SELECT a.pubkey
    FROM account_states a
    WHERE a.state IN ('unknown', 'observed')
      AND a.manual_override IS NULL
      AND a.last_observed_at < CASE
        WHEN EXISTS (
            SELECT 1 FROM trust_graph_snapshot s WHERE s.pubkey = a.pubkey
        ) THEN @trusted_before::timestamptz
        ELSE @untrusted_before::timestamptz
      END
    LIMIT @row_limit
)
DELETE FROM account_states a
USING candidates c
WHERE a.pubkey = c.pubkey;

-- name: PruneExpiredFollowerGainEvents :execrows
-- Deletes follower_gain_events rows older than the retention horizon.
-- Nothing reads gains past the widest (30d) discovery window, so any row
-- whose insert time has aged past that plus a grace buffer is garbage.
-- Pruning keys off created_at (the insert time, served by
-- idx_follower_gain_events_created_at) rather than the event-supplied
-- gained_at, which a hostile contact list could post-date to dodge an
-- age-based prune forever. Cost is bounded by the batch: one index range
-- read of at most row_limit rows.
WITH candidates AS (
    SELECT g.followed_pubkey, g.follower_pubkey
    FROM follower_gain_events g
    WHERE g.created_at < @created_before
    LIMIT @row_limit
)
DELETE FROM follower_gain_events f
USING candidates c
WHERE f.followed_pubkey = c.followed_pubkey
  AND f.follower_pubkey = c.follower_pubkey;

-- name: PruneFilteredEventTagsDisallowedNames :execrows
-- Drop event_tags rows whose tag_name is outside the ingest allowlist
-- (internal/eventtags.ShouldPersist). ingest already refuses to write
-- these, so idx_event_tags_disallowed_tag_name only ever holds legacy
-- rows written before that filter existed; once drained the index stays
-- empty and this query costs an index probe, not a table scan.
--
-- The literal list below must exactly match both
-- internal/eventtags.AllowedTagNames and the partial index predicate in
-- migrations/000071_event_tags_disallowed_name_index.sql — see
-- TestAllowedTagNamesMatchesDisallowedNameQuery. A parameterized array
-- (@allowed_tag_names) can't be used here: Postgres can only prove a
-- partial index satisfies a NOT IN predicate when the literal list is
-- identical at plan time, not behind a bind parameter.
WITH candidates AS (
    SELECT et.event_id, et.tag_index, et.value_index
    FROM event_tags et
    WHERE et.tag_name NOT IN (
        'a', 'd', 'e', 'ends', 'g', 'group', 'image', 'imeta', 'm', 'p', 'r',
        'series', 'starts', 'status', 'summary', 't', 'thumb', 'title', 'u', 'url', 'video', 'word'
    )
    LIMIT @row_limit
)
DELETE FROM event_tags et
USING candidates c
WHERE et.event_id = c.event_id
  AND et.tag_index = c.tag_index
  AND et.value_index = c.value_index;

-- name: PruneFilteredEventTagsKindScoped :execrows
-- Drop event_tags rows the ingest allowlist excludes by (kind, tag_name):
-- kind-3 contact-list p-tags and kind-10002 relay-list r-tags (see
-- internal/eventtags.ShouldPersist). events.raw_json remains the source
-- of truth; this only shrinks the derived join index.
--
-- Cost is bounded by how many kind-3/kind-10002 events exist, not by
-- event_tags size — but that is still millions of rows with no cheap
-- covering index (events carries raw_json, so both a seq scan and an
-- index+heap-fetch scan of the driving side are expensive; see the
-- investigation in the PR that introduced this comment). Keep this on an
-- infrequent run cadence (WORKER_RETENTION_EVENT_TAGS_RUN_INTERVAL); it is
-- NOT cheap on an empty tick the way the disallowed-names query above is.
WITH candidates AS (
    SELECT et.event_id, et.tag_index, et.value_index
    FROM event_tags et
    INNER JOIN events e ON e.id = et.event_id
    WHERE (et.tag_name = 'p' AND e.kind = 3)
       OR (et.tag_name = 'r' AND e.kind = 10002)
    LIMIT @row_limit
)
DELETE FROM event_tags et
USING candidates c
WHERE et.event_id = c.event_id
  AND et.tag_index = c.tag_index
  AND et.value_index = c.value_index;
