(SELECT (p.phase='disabled' AND p.invalidated) OR (
    p.generation>0 AND NOT p.invalidated
    AND p.snapshot_at<=statement_timestamp()
    AND p.expires_at>statement_timestamp()
    AND p.expires_at<=p.snapshot_at+interval '2 hours'
    AND authority.active_generation=1
    AND authority.active_digest='97325861bdbecc47f3e318842946f0305ee3d84237e4f67d77e924adbd3c7a62'
    AND (SELECT count(*) FROM (SELECT pubkey FROM qualified_audience_dirty_targets ORDER BY pubkey LIMIT 16385) d)<=16384
    AND (p.phase='preparing' OR
        (p.moderation_revision=m.revision AND p.electorate_at>=p.snapshot_at))
    AND (p.phase IN ('preparing','building') OR
        EXISTS (SELECT FROM qualified_audience_count_seal c WHERE c.generation=p.generation))
    AND ((p.phase='ready' AND p.published_at BETWEEN p.electorate_at AND statement_timestamp())
         OR (p.phase='draining' AND p.published_at IS NULL)
         OR (p.phase IN ('preparing','building') AND publisher.live))
    AND ((p.policy='local-qualified-genuine-v1' AND publisher.live
          AND p.expires_at<=statement_timestamp()+interval '180 seconds')
         OR p.policy=(
            SELECT 'local-qualified-genuine-v1/1/'||authority.active_digest||'/'||
                   encode(sha256(convert_to(string_agg(pubkey,',' ORDER BY pubkey COLLATE "C"),'UTF8')),'hex')
            FROM (SELECT pubkey FROM trust_seeds WHERE is_active LIMIT 1025) seeds
            HAVING count(*) BETWEEN 1 AND 1024 AND bool_and(pubkey COLLATE "C" ~ '^[0-9a-f]{64}$')
         ))
    )
 FROM qualified_audience_publication p
 JOIN lifecycle_policy_state authority USING(singleton)
 JOIN qualified_audience_moderation m USING(singleton)
 CROSS JOIN (SELECT EXISTS (
    SELECT FROM pg_locks l JOIN pg_stat_activity a USING(pid)
    WHERE l.locktype='advisory' AND l.classid=15704 AND l.objid=1 AND l.objsubid=2
      AND l.mode='ExclusiveLock' AND l.granted AND l.database=a.datid
      AND a.datname=current_database() AND a.usename='nostrmash_runtime'
      AND a.application_name='nostrmash-qualification-shadow'
      AND a.backend_start>statement_timestamp()-interval '185 seconds'
 ) live) publisher
 WHERE p.singleton)
