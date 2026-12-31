-- Pipe directly to the trusted readiness command. Never log the input rows.
BEGIN READ ONLY;
SET LOCAL statement_timeout='2s';
SET LOCAL lock_timeout='125ms';
WITH seeds AS MATERIALIZED (
 SELECT s.pubkey,CASE WHEN p.name ILIKE '%memebay%' OR p.display_name ILIKE '%meme bay%' THEN 'MemeBay_candidate'
 WHEN p.name ILIKE '%smartflowsocial%' OR p.display_name ILIKE '%smartflowsocial%' THEN 'SFS_candidate' ELSE 'other' END AS label
 FROM trust_seeds s LEFT JOIN profiles_latest p USING(pubkey) WHERE s.is_active ORDER BY s.pubkey LIMIT 51
)
SELECT json_build_object('label',s.label,'pubkey',s.pubkey,'head',e.raw_json, 'cohort',count(*) over(), 'contacts',c.contacts_json,'id',e.id,'created',e.created_at,
 'aligned',r.event_id=e.id AND r.created_at=e.created_at AND c.created_at=e.created_at AND NOT relay_intel_deleted(s.pubkey,3,'',e.id,e.created_at)
 AND NOT EXISTS (SELECT FROM events v WHERE v.pubkey=s.pubkey AND v.kind=3
   AND (v.created_at>e.created_at OR (v.created_at=e.created_at AND v.id<e.id))
   AND NOT relay_intel_deleted(s.pubkey,3,'',v.id,v.created_at))
 AND (SELECT count(*) FROM follower_edges f WHERE f.follower_pubkey=s.pubkey)=jsonb_array_length(c.contacts_json)
 AND NOT EXISTS(SELECT FROM jsonb_array_elements_text(c.contacts_json) x(target)
   WHERE NOT EXISTS(SELECT FROM follower_edges f WHERE f.follower_pubkey=s.pubkey
     AND f.followed_pubkey=x.target AND f.source_event_id=e.id AND f.contact_list_created_at=e.created_at)))
FROM seeds s LEFT JOIN contact_lists_latest c ON c.pubkey=s.pubkey
LEFT JOIN replaceable_state r ON r.pubkey=s.pubkey AND r.kind=3 AND r.d_tag=''
LEFT JOIN events e ON e.id=c.event_id AND e.pubkey=s.pubkey AND e.kind=3
ORDER BY s.label,s.pubkey;
COMMIT;
