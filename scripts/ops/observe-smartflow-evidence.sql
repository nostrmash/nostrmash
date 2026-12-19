\set ON_ERROR_STOP on
-- Run with the scoped producer audit login in SmartFlowSocial. This snapshot
-- identifies typed and signed references. It does not assert owner completeness.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '4s';
SET LOCAL lock_timeout = '125ms';
SET LOCAL max_parallel_workers_per_gather = 0;
SELECT CASE WHEN current_setting('temp_file_limit')='0' THEN '0'
    ELSE set_config('temp_file_limit','0',true) END AS spill_limit \gset

COPY (WITH obligations AS NOT MATERIALIZED (
    SELECT c.id, c."sourceNoteId" FROM "Contest" c
    WHERE coalesce(c."plannedPayoutSats",0)>0 OR c."finalizationFeeStatus" IS NOT NULL
        OR EXISTS (SELECT FROM "ContestWinner" w WHERE w."contestId"=c.id AND (w."rewardSats">0 OR w."payoutStatus" IS NOT NULL))
        OR EXISTS (SELECT FROM "ContestFinalizationPayment" p WHERE p."contestId"=c.id)
        OR EXISTS (SELECT FROM "PayoutRun" r WHERE r."contestId"=c.id)
        OR EXISTS (SELECT FROM "Payment" p WHERE p."contestPayoutForId"=c.id)
), posts_with_obligation AS NOT MATERIALIZED (
    SELECT p.* FROM "Post" p
    WHERE NOT (p."currentState"='CANCELLED' AND p."publishedAt" IS NULL AND p."nostrEventId" IS NULL
        AND (p."signedEvent" IS NULL OR p."signedEvent"='null'::jsonb))
), giveaway_obligations AS NOT MATERIALIZED (
    SELECT g.id,g."userId",g."scopeType",g."scopeReference",g."winnerSnapshot" FROM "Giveaway" g
    WHERE g."lockedAt" IS NOT NULL AND (coalesce(g."plannedPayoutSats",0)>0
        OR g."finalizationFeeStatus" IS NOT NULL
        OR EXISTS (SELECT FROM "GiveawayFinalizationPayment" p WHERE p."giveawayId"=g.id)
        OR EXISTS (SELECT FROM "PayoutRun" r WHERE r."giveawayId"=g.id))
),
direct(owner, source, event_id) AS (
    SELECT 'user_references','post.reply',"replyToEventId" FROM posts_with_obligation
    UNION ALL SELECT 'user_references','post.parent',"expectedParentEventId" FROM posts_with_obligation
    UNION ALL SELECT 'user_references','engagement',"eventId" FROM "EngagementItemState"
    UNION ALL SELECT 'creator','post.publication',"nostrEventId" FROM "Post"
    UNION ALL SELECT 'creator','article.publication',"nostrEventId" FROM "LongFormPost"
    UNION ALL SELECT 'creator','tracked.author',"nostrEventId" FROM "TrackedAuthorEvent"
    UNION ALL SELECT 'creator','performance.observation',"nostrEventId" FROM "PostPerformanceObservation"
    UNION ALL SELECT 'creator','performance.latest',"nostrEventId" FROM "PostPerformanceLatest"
    UNION ALL SELECT 'creator','content.checkpoint',"eventId" FROM "AnalyticsContentCheckpoint"
    UNION ALL SELECT 'creator','work.activity',"eventId" FROM "AnalyticsWorkActivity"
    UNION ALL SELECT 'creator','queue.publication',"eventId" FROM "AnalyticsQueuePublication"
    UNION ALL SELECT 'creator','history.correction',"eventId" FROM "AnalyticsHistoryCorrection"
    UNION ALL SELECT 'creator','opportunity',"sourceEventId" FROM "AnalyticsOpportunityObservation"
    UNION ALL SELECT 'creator','followup',"sourceEventId" FROM "AnalyticsFollowUp"
    UNION ALL SELECT 'user_references','contest.source',"sourceNoteId" FROM "Contest"
    UNION ALL SELECT 'user_references','contest.entry',"entryEventId" FROM "ContestEntry"
    UNION ALL SELECT 'user_references','contest.launch',"publishedSourceEventId" FROM "ContestLaunchOrchestration"
    UNION ALL SELECT 'financial','contract.source',"sourceNoteId" FROM obligations
    UNION ALL SELECT 'financial','contract.entry',e."entryEventId" FROM obligations c JOIN "ContestEntry" e ON e."contestId"=c.id
    UNION ALL SELECT 'financial','giveaway.source',CASE WHEN p."nostrEventId"~'^[0-9a-f]{64}$' THEN p."nostrEventId"
        WHEN p."signedEvent"->>'id'~'^[0-9a-f]{64}$' AND p."signedEvent"->>'sig'~'^[0-9a-f]{128}$' THEN p."signedEvent"->>'id'
        WHEN g."scopeReference"->>'postId'~'^[0-9a-f]{64}$' THEN g."scopeReference"->>'postId' ELSE '' END
        FROM giveaway_obligations g LEFT JOIN "Post" p ON p.id=g."scopeReference"->>'postId' AND p."userId"=g."userId"
        WHERE g."scopeType"='SINGLE_POST'
    UNION ALL SELECT 'financial','giveaway.qualifying_note',coalesce(a->>'eventId','') FROM giveaway_obligations g
        CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(g."winnerSnapshot")='array'
            AND pg_column_size(g."winnerSnapshot")<=262144 THEN g."winnerSnapshot" ELSE '[]'::jsonb END) w
        CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(w->'qualifyingActions')='array'
            THEN w->'qualifyingActions' ELSE '[]'::jsonb END) a
        WHERE a->>'kind'='1'
),
signed_posts(source, payload, published_id, requires_id) AS NOT MATERIALIZED (
    SELECT 'post.signed',"signedEvent","nostrEventId",true FROM "Post"
        WHERE "signedEvent" IS NOT NULL AND "signedEvent"<>'null'::jsonb
    UNION ALL SELECT 'post.event',"nostrEvent",CASE WHEN "nostrEventId" ~ '^[0-9a-f]{64}$' THEN "nostrEventId"
        WHEN "signedEvent"->>'id' ~ '^[0-9a-f]{64}$' AND "signedEvent"->>'sig' ~ '^[0-9a-f]{128}$'
            THEN "signedEvent"->>'id' END,"currentState"='PUBLISHED' FROM posts_with_obligation
        WHERE "nostrEvent" IS NOT NULL AND "nostrEvent"<>'null'::jsonb
    UNION ALL SELECT 'article.signed',"signedEvent","nostrEventId",true FROM "LongFormPost"
        WHERE "signedEvent" IS NOT NULL AND "signedEvent"<>'null'::jsonb
), checked_posts AS NOT MATERIALIZED (
    SELECT source,payload,published_id,requires_id,CASE WHEN jsonb_typeof(payload->'tags')='array'
        THEN jsonb_array_length(payload->'tags')<=1024 AND pg_column_size(payload->'tags')<=262144
        ELSE false END AS bounded_tags FROM signed_posts
),
references_found AS (
    SELECT owner,source,event_id FROM direct WHERE event_id IS NOT NULL
    UNION ALL
    SELECT 'user_references',p.source||'.tag',tag->>1 FROM checked_posts p
    CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN p.bounded_tags
        THEN p.payload->'tags' ELSE '[]'::jsonb END) tag
    WHERE tag->>0 IN ('e','E','q')
    UNION ALL
    SELECT 'creator',p.source||'.id',CASE WHEN p.payload->>'id' ~ '^[0-9a-f]{64}$' THEN p.payload->>'id'
        WHEN p.published_id ~ '^[0-9a-f]{64}$' THEN p.published_id ELSE NULL END
    FROM signed_posts p WHERE p.requires_id OR p.payload->>'id' IS NOT NULL
)
SELECT 'snapshot' AS record, null::text AS owner, 'typed_and_signed_sources_only' AS source,
    transaction_timestamp()::text AS value
UNION ALL SELECT 'unclassified',null,'draft_metadata',count(*)::text FROM "Post"
    WHERE "draftMeta" IS NOT NULL AND (
        jsonb_typeof("draftMeta") IS DISTINCT FROM 'object'
        OR EXISTS (SELECT FROM jsonb_object_keys(CASE WHEN jsonb_typeof("draftMeta")='object'
            THEN "draftMeta" ELSE '{}'::jsonb END) AS k(key) WHERE key NOT IN ('attachmentMeta','contentWithTokens'))
        OR ("draftMeta" ? 'attachmentMeta' AND jsonb_typeof("draftMeta"->'attachmentMeta') IS DISTINCT FROM 'array')
        OR ("draftMeta" ? 'contentWithTokens' AND ("currentState" <> 'PUBLISHED'
            OR jsonb_typeof("draftMeta"->'contentWithTokens') IS DISTINCT FROM 'string'))
    )
UNION ALL SELECT 'unclassified',null,'contest_drafts',count(*)::text FROM "ContestCreationDraft"
UNION ALL SELECT 'unclassified',null,'unbounded_signed_tags',count(*)::text FROM checked_posts WHERE NOT bounded_tags
UNION ALL (SELECT 'reference',owner,source,event_id FROM references_found LIMIT 120001)
) TO STDOUT WITH (FORMAT CSV, HEADER true);
ROLLBACK;
