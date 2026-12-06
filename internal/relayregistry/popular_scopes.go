package relayregistry

import (
	"context"
	"errors"
	"fmt"
)

type PopularScope string

const (
	PopularPublic       PopularScope = "public"
	PopularPublicInbox  PopularScope = "public_inbox"
	PopularPublicOutbox PopularScope = "public_outbox"
	PopularDMInbox      PopularScope = "dm_inbox"
)

func (scope PopularScope) Valid() bool {
	switch scope {
	case PopularPublic, PopularPublicInbox, PopularPublicOutbox, PopularDMInbox:
		return true
	}
	return false
}

var ErrPopularSnapshotUnavailable = errors.New("scoped popular relay snapshot is unavailable")

type PopularRelay struct {
	RelayRecord
	InRegistry bool
}

// ListScopedPopularRelays streams compact, current endpoint aggregates in
// rank order. Eligibility is checked before counting the total, while memory
// use is bounded by the requested page size.
func (s *Store) ListScopedPopularRelays(ctx context.Context, scope PopularScope, minUsers, limit int) ([]PopularRelay, int, error) {
	rows, err := s.pool.Query(ctx, scopedPopularRelaysSQL, scope, minUsers)
	if err != nil {
		return nil, 0, fmt.Errorf("list scoped popular relays: %w", err)
	}
	defer rows.Close()

	relays := make([]PopularRelay, 0, limit)
	available := false
	total := 0
	for rows.Next() {
		available = true
		var url *string
		var relay PopularRelay
		if err := rows.Scan(&url, &relay.DistinctUserRefCount, &relay.InRegistry, &relay.AdmissionState, &relay.CapabilitySummary); err != nil {
			return nil, 0, fmt.Errorf("scan scoped popular relay: %w", err)
		}
		if url == nil || !CatalogRelayEligible(*url) {
			continue
		}
		total++
		if len(relays) < limit {
			relay.NormalizedURL = *url
			relays = append(relays, relay)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("read scoped popular relays: %w", err)
	}
	if !available {
		return nil, 0, ErrPopularSnapshotUnavailable
	}
	return relays, total, nil
}

const scopedPopularRelaysSQL = `
	WITH counts AS (
	    SELECT url_key, endpoint_url, public_distinct_users AS account_count
	    FROM relay_endpoint_adoption
	    WHERE $1 = 'public' AND public_distinct_users >= $2 AND endpoint_type = 'nostr_relay'
	    UNION ALL
	    SELECT url_key, endpoint_url, distinct_users
	    FROM relay_role_stats
	    WHERE $1 <> 'public' AND role = $1 AND distinct_users >= $2 AND endpoint_type = 'nostr_relay'
	), eligible AS (
	    SELECT c.endpoint_url, c.account_count, r.url_key IS NOT NULL AS in_registry,
	           r.admission_state, r.capability_summary_json
	    FROM counts c
	    LEFT JOIN relay_registry r ON r.url_key = c.url_key
	    WHERE c.endpoint_url LIKE 'wss://%' AND r.manual_policy IS DISTINCT FROM 'blocked'
	)
	SELECT e.endpoint_url, COALESCE(e.account_count, 0), COALESCE(e.in_registry, false),
	       COALESCE(e.admission_state, ''), e.capability_summary_json
	FROM relay_intel_snapshot s
	LEFT JOIN eligible e ON true
	WHERE s.id AND s.popular_relays_computed_at = s.computed_at
	ORDER BY e.account_count DESC, e.endpoint_url ASC
`
