package relayintel

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	probeTargetsPerRole = 50
	probeTargetRefresh  = time.Minute
	// Four normal Manager turns, shorter than the default five-minute Registry cycle.
	registryDialFailureDeferral = 2 * time.Minute
)

type probeTargetPool struct {
	keys         []string
	roles        []string
	refreshAfter time.Time
}

type activeProbeCandidate struct {
	url        string
	key        string
	capability string
	deferDial  bool
}

// refreshProbeTargets ranks adoption before applying cooldowns, leases, or
// budgets. A busy top-ranked relay cannot open a slot for a lower-ranked relay.
func (p *probeState) refreshProbeTargets(ctx context.Context, pool *pgxpool.Pool, roles []string) error {
	if time.Now().Before(p.targets.refreshAfter) {
		return nil
	}
	rows, err := pool.Query(ctx, `
		SELECT candidate.endpoint_url, candidate.url_key, selected.role
		FROM unnest($1::text[]) AS selected(role)
		CROSS JOIN LATERAL (
		    SELECT s.endpoint_url, s.url_key
		    FROM relay_role_stats s
		    LEFT JOIN relay_registry r ON r.url_key = s.url_key
		    WHERE s.role = selected.role AND s.endpoint_type = 'nostr_relay'
		      AND s.distinct_users > 0
		      AND COALESCE(r.manual_policy, 'none') NOT IN ('blocked', 'drained')
		      AND COALESCE(r.admission_state, 'candidate') NOT IN ('blocked', 'draining')
		    ORDER BY s.distinct_users DESC, s.trust_weighted DESC, s.url_key ASC
		    LIMIT $2
		) candidate
	`, roles, probeTargetsPerRole)
	if err != nil {
		return wrapDB(err)
	}
	defer rows.Close()
	var targets probeTargetPool
	for rows.Next() {
		var relayURL, key, role string
		if err := rows.Scan(&relayURL, &key, &role); err != nil {
			return err
		}
		if p.validProbeEndpoint(relayURL) {
			targets.keys = append(targets.keys, key)
			targets.roles = append(targets.roles, role)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	targets.refreshAfter = time.Now().Add(probeTargetRefresh)
	p.targets = targets
	return nil
}

func (p *probeState) dueProbeCandidates(ctx context.Context, pool *pgxpool.Pool, roles []string) ([]activeProbeCandidate, error) {
	if len(p.targets.keys) == 0 {
		return nil, nil
	}
	rows, err := pool.Query(ctx, `
		WITH targets AS (
		    SELECT url_key, role, CASE role
		        WHEN 'search' THEN 'search'
		        WHEN 'dm_inbox' THEN 'giftwrap_private'
		        ELSE 'write_accept'
		    END AS capability
		    FROM unnest($1::text[], $2::text[]) AS selected(url_key, role)
		)
		SELECT s.endpoint_url, t.url_key, t.capability,
		       COALESCE(NOT recent.connect_ok AND recent.error_code = 'connect_failed', false)
		FROM targets t
		JOIN relay_role_stats s ON s.url_key = t.url_key AND s.role = t.role
		LEFT JOIN relay_registry r ON r.url_key = t.url_key
		LEFT JOIN relay_capability_observations o ON o.url_key = t.url_key AND o.capability = t.capability
		LEFT JOIN LATERAL (
		    SELECT connect_ok, error_code
		    FROM relay_probe_observations
		    WHERE url_key = t.url_key AND probed_at > now() - make_interval(secs => $6::int)
		    ORDER BY probed_at DESC, id DESC
		    LIMIT 1
		) recent ON true
		WHERE COALESCE(r.manual_policy, 'none') NOT IN ('blocked', 'drained')
		  AND COALESCE(r.admission_state, 'candidate') NOT IN ('blocked', 'draining')
		  AND NOT EXISTS (
		    SELECT 1 FROM relay_probe_attempts
		    WHERE started_at > now() - interval '1 hour'
		    OFFSET $5 LIMIT 1
		  )
		  AND NOT EXISTS (
		    SELECT 1 FROM relay_probe_leases l
		    WHERE l.url_key = t.url_key AND l.capability = t.capability AND l.expires_at > now()
		  )
		  AND NOT EXISTS (
		    SELECT 1 FROM relay_probe_attempts a
		    WHERE a.url_key = t.url_key AND a.capability = t.capability
		      AND a.started_at > now() - make_interval(secs => $4::int)
		  )
		ORDER BY array_position($3::text[], t.role), o.observed_at ASC NULLS FIRST,
		         s.distinct_users DESC, s.trust_weighted DESC, t.url_key ASC
	`, p.targets.keys, p.targets.roles, roles, int(p.minInterval.Seconds()), p.globalLimit-1, int(registryDialFailureDeferral.Seconds()))
	if err != nil {
		return nil, wrapDB(err)
	}
	defer rows.Close()
	var picks []activeProbeCandidate
	for rows.Next() {
		var item activeProbeCandidate
		if err := rows.Scan(&item.url, &item.key, &item.capability, &item.deferDial); err != nil {
			return nil, err
		}
		picks = append(picks, item)
	}
	return picks, rows.Err()
}

func (p *probeState) validProbeEndpoint(endpoint string) bool {
	_, _, _, ok := normalizeNostr(endpoint)
	return ok && HostDialable(probeHost(endpoint), p.allowPrivate) == nil
}
