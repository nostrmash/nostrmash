\set ON_ERROR_STOP on
-- Run with the scoped producer audit login in SmartFlowSocial. This snapshot
-- identifies typed and signed references. It does not assert owner completeness.
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '4s';
SET LOCAL lock_timeout = '125ms';
SET LOCAL max_parallel_workers_per_gather = 0;
SELECT CASE WHEN current_setting('temp_file_limit')='0' THEN '0'
    ELSE set_config('temp_file_limit','0',true) END AS spill_limit \gset

WITH obligations AS MATERIALIZED (
    SELECT c.id, c."sourceNoteId" FROM "Contest" c
    WHERE coalesce(c."plannedPayoutSats",0)>0 OR c."finalizationFeeStatus" IS NOT NULL
        OR EXISTS (SELECT FROM "ContestWinner" w WHERE w."contestId"=c.id AND (w."rewardSats">0 OR w."payoutStatus" IS NOT NULL))
        OR EXISTS (SELECT FROM "ContestFinalizationPayment" p WHERE p."contestId"=c.id)
),
direct(owner, source, event_id) AS (
    SELECT 'user_references','post.reply',"replyToEventId" FROM "Post"
    UNION ALL SELECT 'user_references','post.parent',"expectedParentEventId" FROM "Post"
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
),
signed_posts(source, payload) AS (
    SELECT 'post.signed',"signedEvent" FROM "Post" WHERE "signedEvent" IS NOT NULL
    UNION ALL SELECT 'post.event',"nostrEvent" FROM "Post" WHERE "nostrEvent" IS NOT NULL
    UNION ALL SELECT 'article.signed',"signedEvent" FROM "LongFormPost" WHERE "signedEvent" IS NOT NULL
),
references_found AS MATERIALIZED (
    SELECT owner,source,event_id FROM direct WHERE event_id IS NOT NULL
    UNION ALL
    SELECT 'user_references',p.source||'.tag',tag->>1 FROM signed_posts p
    CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(p.payload->'tags')='array'
        THEN p.payload->'tags' ELSE '[]'::jsonb END) tag
    WHERE tag->>0 IN ('e','E','q')
    UNION ALL
    SELECT 'creator',p.source||'.id',p.payload->>'id' FROM signed_posts p
),
distinct_ids AS (
    SELECT DISTINCT owner,event_id FROM references_found WHERE event_id ~ '^[0-9a-f]{64}$'
),
by_owner AS (
    SELECT owner,count(*) AS total FROM distinct_ids GROUP BY owner
),
by_source AS (
    SELECT owner,source,count(*) AS found,count(*) FILTER (WHERE event_id IS NULL OR event_id !~ '^[0-9a-f]{64}$') AS unresolved
    FROM references_found GROUP BY owner,source
)
SELECT jsonb_build_object('coverage','typed_and_signed_sources_only','snapshot_at',transaction_timestamp(),
    'producers',coalesce((SELECT jsonb_agg(jsonb_build_object('owner',o.owner,'event_count',o.total,
        'event_ids',CASE WHEN o.total<=120000 THEN (SELECT jsonb_agg(d.event_id ORDER BY d.event_id COLLATE "C") FROM distinct_ids d WHERE d.owner=o.owner) END))
        FROM by_owner o),'[]'::jsonb),
    'sources',coalesce((SELECT jsonb_agg(to_jsonb(s) ORDER BY s.owner,s.source) FROM by_source s),'[]'::jsonb),
    'unclassified_draft_metadata',(SELECT count(*) FROM "Post" WHERE "draftMeta" IS NOT NULL),
    'unclassified_contest_drafts',(SELECT count(*) FROM "ContestCreationDraft"));
ROLLBACK;
