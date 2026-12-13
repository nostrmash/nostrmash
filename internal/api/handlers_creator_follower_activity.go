package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"
	_ "time/tzdata" // Production images may omit the system timezone database.
)

func (h Handlers) GetCreatorFollowerActivity(w http.ResponseWriter, r *http.Request) {
	pubkey, zone := r.PathValue("pubkey"), r.URL.Query().Get("timezone")
	location, err := time.LoadLocation(zone)
	if !creatorKey(pubkey) || zone == "" || zone == "Local" || err != nil {
		writeError(r.Context(), w, http.StatusBadRequest, "invalid_request", "expected a hex pubkey and IANA timezone")
		return
	}
	now := time.Now().UTC().Truncate(time.Second)
	retained, _, err := creatorMeasurementWindow(now)
	if h.pool == nil || err != nil {
		writeError(r.Context(), w, http.StatusServiceUnavailable, "feature_unavailable", "follower activity is unavailable")
		return
	}
	local := now.In(location)
	today := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, location)
	end := today.AddDate(0, 0, -((int(today.Weekday()) + 6) % 7))
	bounds := make([]int64, 29)
	for i := range bounds {
		bounds[i] = end.AddDate(0, 0, i-28).Unix()
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	verified, _ := h.analyticsVerifiedWindows(ctx, retained)
	var followers int64
	var buckets json.RawMessage
	err = h.pool.QueryRow(ctx, creatorFollowerActivitySQL,
		pubkey, bounds, zone, retained, verified, now.Add(-20*time.Minute).Unix(),
	).Scan(&followers, &buckets)
	if err != nil {
		slog.WarnContext(ctx, "creator follower activity read failed", "error", err)
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "follower activity could not be read")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{
		"pubkey": pubkey, "timezone": zone, "measured_at": now,
		"start": bounds[0], "end": bounds[28], "followers": followers,
		"limited": followers > 10000, "buckets": buckets,
	})
}

// Count public activity once per follower and local window. Eight adjacent
// three-hour windows keep the grid useful at Nostr's current coverage.
// Retained and verified days are evaluated before publishing a zero.
const creatorFollowerActivitySQL = `
WITH followers AS MATERIALIZED (
  SELECT follower_pubkey FROM follower_edges WHERE followed_pubkey=$1 AND follower_pubkey<>$1 LIMIT 10001
), size AS (
  SELECT count(*) AS total FROM followers
), activity AS (
  SELECT DISTINCT f.follower_pubkey,local.at::date AS day,(extract(hour FROM local.at)::int/3)*3 AS hour
  FROM followers f
  CROSS JOIN (VALUES (1),(6),(7),(16),(30023)) AS public_kind(kind)
  CROSS JOIN LATERAL (
    SELECT to_timestamp(e.created_at) AT TIME ZONE $3::text AS at
    FROM events e
    WHERE e.pubkey=f.follower_pubkey AND e.kind=public_kind.kind AND NOT e.compact_reply
      AND e.created_at>=greatest(($2::bigint[])[1],$4::bigint) AND e.created_at<($2::bigint[])[29]
    OFFSET 0
  ) local
  WHERE (SELECT total FROM size) BETWEEN 5 AND 10000
), daily AS (
  SELECT day,hour,count(*) AS active FROM activity GROUP BY day,hour
), dates AS (
  SELECT (to_timestamp(at) AT TIME ZONE $3::text)::date AS day, at AS start_at,
    lead(at) OVER (ORDER BY position) AS end_at
  FROM unnest($2::bigint[]) WITH ORDINALITY AS b(at,position)
), measured AS (
  SELECT d.day,g.hour,coalesce(a.active,0) AS active,s.total,
    d.start_at >= $4 AND d.end_at<=$6 AND $5::int8multirange @> int8range(d.start_at,d.end_at,'[)') AS covered
  FROM dates d CROSS JOIN size s CROSS JOIN generate_series(0,21,3) AS g(hour)
  LEFT JOIN daily a ON a.day=d.day AND a.hour=g.hour
  WHERE d.end_at IS NOT NULL AND s.total BETWEEN 5 AND 10000
), summarized AS (
  SELECT extract(isodow FROM day)::int AS weekday,hour,
    count(*) FILTER (WHERE covered)::int AS occurrences,
    count(*) FILTER (WHERE active>0)::int AS observed,
    bool_or(active BETWEEN 1 AND 4 OR total-active BETWEEN 1 AND 4) AS suppressed,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY active) FILTER (WHERE covered) AS confirmed,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY active) FILTER (WHERE active>0) AS provisional
  FROM measured GROUP BY weekday,hour
)
SELECT total,(SELECT coalesce(jsonb_agg(jsonb_build_object(
  'weekday',weekday,'hour',hour,'occurrences',occurrences,'observed',observed,'suppressed',suppressed,
  'active',CASE WHEN NOT suppressed THEN CASE WHEN occurrences>=3 THEN confirmed ELSE provisional END END,
  'status',CASE WHEN suppressed THEN 'suppressed' WHEN occurrences>=3 THEN 'covered'
    WHEN provisional>0 THEN 'observed' ELSE 'pending' END
) ORDER BY weekday,hour),'[]'::jsonb) FROM summarized) FROM size
`
