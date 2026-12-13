package nostr

// NewestAcceptedContactListSQL joins the newest undeleted accepted kind-3 event
// for source.pubkey. The inner limit follows the author/kind index order. Within
// that bounded window, NIP-01 resolves equal timestamps to the lowest event ID.
// If the window ends inside the winning timestamp or before any live event,
// callers must treat the result as unverified. No event payload is read here.
const NewestAcceptedContactListSQL = `
	LEFT JOIN LATERAL (
		WITH recent AS MATERIALIZED (
			SELECT id, created_at
			FROM events
			WHERE pubkey = source.pubkey AND kind = 3
			ORDER BY created_at DESC, id DESC
			LIMIT 65
		)
		SELECT candidate.id, candidate.created_at,
		       boundary.count = 65 AND (candidate.created_at IS NULL OR candidate.created_at = boundary.oldest) AS verification_over_budget,
		       boundary.count > 0 AS has_history
		FROM (SELECT count(*) AS count, min(created_at) AS oldest FROM recent) boundary
		LEFT JOIN LATERAL (
			SELECT id, created_at FROM recent
			WHERE NOT relay_intel_deleted(source.pubkey, 3, '', id, created_at)
			ORDER BY created_at DESC, id ASC
			LIMIT 1
		) candidate ON true
	) winner ON true
`
