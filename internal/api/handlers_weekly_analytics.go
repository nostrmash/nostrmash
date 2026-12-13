package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/nostr"
)

const weeklyEvidenceLimit = 1000

type weeklyReply struct {
	ID            string `json:"id"`
	At            int64  `json:"at"`
	Actor         string `json:"actor"`
	Parent        string `json:"parent"`
	Root          string `json:"root"`
	Excerpt       string `json:"excerpt"`
	ParentExcerpt string `json:"parent_excerpt"`
}

type weeklyZap struct {
	ID           string `json:"id"`
	At           int64  `json:"at"`
	Sats         int64  `json:"sats"`
	Target       string `json:"target"`
	TargetID     string `json:"target_id"`
	PublicSender string `json:"public_sender,omitempty"`
}

type weeklyEvidence[T any] struct {
	Status string `json:"status"`
	Count  *int   `json:"count"`
	Items  []T    `json:"items"`
}

type weeklyCoverage struct {
	RetainedFrom  int64    `json:"retained_from"`
	Conversations string   `json:"conversations_reason"`
	Support       string   `json:"support_reason"`
	ScopeRelays   []string `json:"scope_relays,omitempty"`
}

type weeklyAnalytics struct {
	Measurement       analyticsMeasurement        `json:"measurement"`
	MeasuredAt        time.Time                   `json:"measured_at"`
	Coverage          weeklyCoverage              `json:"coverage"`
	Pubkey            string                      `json:"pubkey"`
	Start             int64                       `json:"start"`
	End               int64                       `json:"end"`
	Revision          string                      `json:"revision"`
	CoverageStart     int64                       `json:"coverage_start"`
	Conversations     weeklyEvidence[weeklyReply] `json:"conversations"`
	PublicAttribution bool                        `json:"support_public_attribution"`
	Support           weeklyEvidence[weeklyZap]   `json:"support"`
}

func (h Handlers) GetWeeklyAnalytics(w http.ResponseWriter, r *http.Request) {
	if h.pool == nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "weekly analytics is unavailable")
		return
	}
	pubkey := r.PathValue("pubkey")
	key, err := hex.DecodeString(pubkey)
	query := r.URL.Query()
	start, startErr := strconv.ParseInt(query.Get("start"), 10, 64)
	end, endErr := strconv.ParseInt(query.Get("end"), 10, 64)
	now := time.Now().UTC()
	if err != nil || len(key) != 32 || hex.EncodeToString(key) != pubkey || startErr != nil || endErr != nil ||
		start < now.Add(-32*24*time.Hour).Unix() || end > now.Unix() || end-start < 6*86400 || end-start > 8*86400 {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected a hex pubkey and a completed seven-day local interval in Unix seconds")
		return
	}
	retention := 32 * 24 * time.Hour
	if raw := os.Getenv("WORKER_RETENTION_ENGAGEMENT_MAX_AGE"); raw != "" {
		configured, err := time.ParseDuration(raw)
		if err != nil || configured <= 0 {
			writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "weekly analytics retention is unavailable")
			return
		}
		retention = min(retention, configured)
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	retainedSince := now.Add(-retention).Unix()
	retentionFloor := retainedSince
	coverage, err := time.Parse(time.RFC3339, os.Getenv("ANALYTICS_WEEKLY_COVERAGE_START"))
	covered := err == nil && start >= coverage.Unix()
	if covered && coverage.Unix() > retainedSince {
		retainedSince = coverage.Unix()
	}
	var matchedScope []string
	if !covered && start >= retentionFloor && end <= now.Add(-20*time.Minute).Unix() {
		windows, scope := h.analyticsVerifiedWindows(ctx, retentionFloor)
		var verified bool
		if len(scope) > 0 && h.pool.QueryRow(ctx, `SELECT $1::int8multirange @> int8range($2,$3,'[)')`, windows, start, end).Scan(&verified) == nil && verified {
			covered = true
			matchedScope = scope
		}
	}
	result, err := h.readWeeklyAnalytics(ctx, pubkey, start, end, retainedSince, covered, matchedScope)
	if err != nil {
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "weekly analytics could not be read")
		return
	}
	result.MeasuredAt = now.Truncate(time.Second)
	result.Coverage.RetainedFrom = retentionFloor
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, result)
}

func (h Handlers) readWeeklyAnalytics(ctx context.Context, pubkey string, start, end, coverage int64, covered bool, scopes ...[]string) (weeklyAnalytics, error) {
	out := weeklyAnalytics{Pubkey: pubkey, Start: start, End: end, CoverageStart: coverage, PublicAttribution: true,
		Conversations: weeklyEvidence[weeklyReply]{Status: "pending", Items: []weeklyReply{}},
		Support:       weeklyEvidence[weeklyZap]{Status: "pending", Items: []weeklyZap{}},
	}
	out.Measurement = metricMeasurement(weeklyEvidenceProjectionVersion)
	out.Coverage = weeklyCoverage{
		RetainedFrom: coverage, Conversations: "outside_retention", Support: "outside_retention",
	}
	if len(scopes) == 1 {
		out.Coverage.ScopeRelays = scopes[0]
	}
	if start >= coverage {
		tx, err := h.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
		if err != nil {
			return out, err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		// Ingestion commits its derive job with the event. An unresolved job in
		// this slice may still change the published projection.
		var repliesPending, zapsPending bool
		err = tx.QueryRow(ctx, `
			SELECT
			  EXISTS (SELECT 1 FROM jobs WHERE status IN ('pending','running','dead')
			    AND created_at >= to_timestamp($1) AND created_at < to_timestamp($2)
			    AND job_type IN ('derive_event_bundle','derive_event_relationships','project_reply_counts','update_thread_projection','repair_unresolved_references','rebuild_projection_scope')),
			  EXISTS (SELECT 1 FROM jobs WHERE status IN ('pending','running','dead')
			    AND created_at >= to_timestamp($1) AND created_at < to_timestamp($2)
			    AND job_type IN ('derive_event_bundle','project_zap_receipts','rebuild_projection_scope'))
		`, start, end).Scan(&repliesPending, &zapsPending)
		if err != nil {
			return out, err
		}
		rows, err := tx.Query(ctx, weeklyRepliesSQL, pubkey, start, end, weeklyEvidenceLimit+1)
		if err != nil {
			return out, err
		}
		replies, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (v weeklyReply, err error) {
			err = row.Scan(&v.ID, &v.At, &v.Actor, &v.Parent, &v.Root, &v.Excerpt, &v.ParentExcerpt)
			return
		})
		if err != nil {
			return out, err
		}
		out.Conversations = cappedWeeklyEvidence(replies, covered && !repliesPending)

		rows, err = tx.Query(ctx, weeklyZapsSQL, pubkey, start, end, weeklyEvidenceLimit+1)
		if err != nil {
			return out, err
		}
		zaps, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (v weeklyZap, err error) {
			var request string
			err = row.Scan(&v.ID, &v.At, &v.Sats, &v.Target, &v.TargetID, &request)
			if err == nil && request != "" {
				v.PublicSender = publicZapSender(request, pubkey)
			}
			return
		})
		if err != nil {
			return out, err
		}
		out.Support = cappedWeeklyEvidence(zaps, covered && !zapsPending)
		out.Coverage.Conversations = weeklyCoverageReason(out.Conversations.Status, covered, repliesPending)
		out.Coverage.Support = weeklyCoverageReason(out.Support.Status, covered, zapsPending)
		if err := tx.Commit(ctx); err != nil {
			return out, err
		}
	}
	// The rolling retention floor is operational metadata. It must not churn
	// an otherwise identical evidence revision on every check.
	input := []any{weeklyEvidenceProjectionVersion, pubkey, start, end, out.Conversations, out.Support, out.Coverage.Conversations, out.Coverage.Support}
	if len(out.Coverage.ScopeRelays) > 0 {
		input = append(input, out.Coverage.ScopeRelays)
	}
	revision, err := json.Marshal(input)
	if err != nil {
		return out, err
	}
	digest := sha256.Sum256(revision)
	out.Revision = hex.EncodeToString(digest[:])
	return out, nil
}

// Settlement is distinct from a signed public zap request. Only use the
// request signer for attribution, and preserve the sender's anonymity flag.
func publicZapSender(request, recipient string) string {
	valid := nostr.ParseAndValidate([]byte(request), nostr.Options{MaxRawJSONBytes: 16 * 1024})
	if valid.Err != nil || valid.Event == nil || valid.Event.Kind != 9734 {
		return ""
	}
	matches := false
	for _, tag := range valid.Event.Tags {
		if len(tag) == 0 {
			continue
		}
		switch tag[0] {
		case "anon":
			return ""
		case "p":
			if len(tag) > 1 && tag[1] == recipient {
				matches = true
			}
		}
	}
	if matches {
		return valid.Event.Pubkey
	}
	return ""
}

func weeklyCoverageReason(status string, eligibleForCoverage, pending bool) string {
	switch {
	case status == "limited":
		return "evidence_limit"
	case status == "covered":
		return "indexed_scope_confirmed"
	case !eligibleForCoverage:
		return "coverage_unconfirmed"
	case pending:
		return "projection_pending"
	default:
		return "coverage_unconfirmed"
	}
}

func cappedWeeklyEvidence[T any](items []T, covered bool) weeklyEvidence[T] {
	if len(items) > weeklyEvidenceLimit {
		return weeklyEvidence[T]{Status: "limited", Items: []T{}}
	}
	if items == nil {
		items = []T{}
	}
	count := len(items)
	if covered {
		return weeklyEvidence[T]{Status: "covered", Count: &count, Items: items}
	}
	if count > 0 {
		return weeklyEvidence[T]{Status: "observed", Count: &count, Items: items}
	}
	return weeklyEvidence[T]{Status: "pending", Items: []T{}}
}

// Keep reply, edge, and parent lookups keyed to the author's weekly contributions.
// OFFSET 0 keeps the indexed lookups lateral when PostgreSQL plans the joins.
const weeklyRepliesSQL = `
	SELECT reply.id, c.source_created_at, reply.pubkey, parent.id,
	       COALESCE(NULLIF(reply.root_event_id,''), parent.id),
	       left(reply.content,180), left(parent.content,180)
	FROM reply_count_contributions c
	JOIN LATERAL (
		SELECT event.id, event.pubkey, event.content, edge.root_event_id
		FROM events event
		JOIN thread_edges edge ON edge.child_event_id=event.id
		WHERE event.id=c.source_event_id AND edge.parent_event_id=c.target_event_id AND NOT event.compact_reply
		OFFSET 0
	) reply ON true
	JOIN LATERAL (
		SELECT id, content FROM events
		WHERE id=c.target_event_id AND pubkey=$1 AND kind IN (1,30023)
		OFFSET 0
	) parent ON true
	WHERE c.target_pubkey=$1 AND c.source_created_at >= $2 AND c.source_created_at < $3
	  AND c.source_pubkey <> $1
	ORDER BY c.source_created_at DESC, reply.id DESC
	LIMIT $4
`

const weeklyZapsSQL = `
	SELECT z.zap_receipt_id, z.created_at, z.amount_sats,
	       CASE
	         WHEN target.pubkey=$1 OR split_part(z.target_address,':',2)=$1 THEN 'work'
	         WHEN z.event_id IS NULL AND z.target_address='' AND
	           NOT EXISTS (SELECT 1 FROM event_tags t WHERE t.event_id=receipt.id AND t.tag_name IN ('e','a')) THEN 'profile'
	         ELSE 'unknown'
	       END,
	       CASE WHEN target.pubkey=$1 THEN target.id ELSE '' END,
	       COALESCE((SELECT t.value FROM event_tags t WHERE t.event_id=receipt.id
	         AND t.tag_name='description' AND t.value_index=0 LIMIT 1),'')
	FROM zap_receipts z
	JOIN events receipt ON receipt.id=z.zap_receipt_id AND receipt.kind=9735
	LEFT JOIN events target ON target.id=z.event_id
	WHERE z.receiver_pubkey=$1 AND z.created_at >= $2 AND z.created_at < $3 AND z.amount_sats > 0
	ORDER BY z.created_at DESC, z.zap_receipt_id DESC
	LIMIT $4
`
