CREATE TABLE analytics_relay_coverage (
    relay_url text NOT NULL,
    filter_group text NOT NULL,
    started_at timestamptz NOT NULL,
    observed_through timestamptz NOT NULL CHECK (observed_through > started_at),
    PRIMARY KEY (relay_url, filter_group, started_at)
);

-- Intersect ranges across the declared live relay set. Never infer coverage
-- from the latest relay cursor or from a relay missing from this evidence.
CREATE FUNCTION analytics_verified_windows(scope text[], floor_at bigint)
RETURNS int8multirange LANGUAGE sql STABLE AS $$
    WITH RECURSIVE sources AS (
        SELECT ord, coalesce(range_agg(int8range(
            greatest(floor_at, ceil(extract(epoch FROM c.started_at))::bigint),
            floor(extract(epoch FROM c.observed_through))::bigint, '[)'
        )) FILTER (WHERE c.relay_url IS NOT NULL), '{}'::int8multirange) AS windows
        FROM unnest(scope) WITH ORDINALITY AS required(relay,ord)
        LEFT JOIN analytics_relay_coverage c
            ON c.relay_url=required.relay AND c.filter_group='default_v1'
            AND c.observed_through > to_timestamp(floor_at)
            AND floor(extract(epoch FROM c.observed_through))::bigint >
                greatest(floor_at, ceil(extract(epoch FROM c.started_at))::bigint)
        GROUP BY ord
    ), intersection (ord, windows) AS (
        SELECT ord, windows FROM sources WHERE ord=1
        UNION ALL
        SELECT s.ord, i.windows * s.windows
        FROM intersection i JOIN sources s ON s.ord=i.ord+1
    ), verified AS (
        SELECT coalesce((SELECT windows FROM intersection ORDER BY ord DESC LIMIT 1), '{}'::int8multirange) AS windows
    ), unresolved AS (
        -- Use signed event time, including events indexed after the reporting cutoff.
        SELECT coalesce(range_agg(int8range(e.created_at, e.created_at+1, '[)')), '{}'::int8multirange) AS windows
        FROM verified CROSS JOIN jobs j JOIN events e ON e.id=j.payload->>'event_id'
        WHERE NOT isempty(verified.windows) AND j.status IN ('pending','running','dead') AND e.created_at >= floor_at
          AND e.kind IN (1,5,6,7,16,1111,9735)
          AND j.job_type IN ('derive_event_bundle','derive_event_relationships','project_reply_counts',
              'project_reaction_events','project_repost_events','project_zap_receipts',
              'update_thread_projection','repair_unresolved_references','rebuild_projection_scope')
    )
    SELECT verified.windows - unresolved.windows FROM verified CROSS JOIN unresolved
$$;
