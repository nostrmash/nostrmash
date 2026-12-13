package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"time"
	_ "time/tzdata" // Production images may omit the system timezone database.
)

const followerPostingSampleSize = 256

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
	coverageCtx, cancelCoverage := context.WithTimeout(ctx, 650*time.Millisecond)
	verified, _ := h.analyticsVerifiedWindows(coverageCtx, retained)
	cancelCoverage()
	aligned := wholeHourTimezone(location, bounds[0], bounds[28])
	settled := now.Add(-20 * time.Minute).Unix()

	allowFallback := r.URL.Query().Get("activity_scope") == "auto"
	usePostingSample := false
	if allowFallback {
		err = h.pool.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM follower_edges WHERE followed_pubkey=$1 AND follower_pubkey<>$1
				ORDER BY follower_pubkey OFFSET $2 LIMIT 1)
		`, pubkey, followerPostingSampleSize).Scan(&usePostingSample)
		if err != nil {
			writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "follower scope could not be read")
			return
		}
	}
	followers, buckets, scope, err := h.measureFollowerActivity(
		ctx, pubkey, bounds, zone, retained, verified, settled, aligned, allowFallback, usePostingSample,
	)
	if err != nil {
		slog.WarnContext(ctx, "creator follower activity read failed", "error", err)
		writeError(ctx, w, http.StatusServiceUnavailable, "feature_unavailable", "follower activity could not be read")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{
		"pubkey": pubkey, "timezone": zone, "measured_at": now,
		"start": bounds[0], "end": bounds[28], "followers": followers,
		"limited": followers > 10000, "buckets": buckets, "activity_scope": scope,
		"sample_size": followerActivitySample(scope, followers),
	})
}

func (h Handlers) measureFollowerActivity(ctx context.Context, pubkey string, bounds []int64, zone string,
	retained int64, verified string, settled int64, aligned, allowFallback, usePostingSample bool,
) (int64, json.RawMessage, string, error) {
	if usePostingSample {
		followers, buckets, err := h.readFollowerActivity(ctx, pubkey, bounds, zone, retained, verified, settled, aligned, false)
		return followers, buckets, "posting_sample", err
	}
	activityCtx := ctx
	cancelActivity := func() {}
	if allowFallback {
		activityCtx, cancelActivity = context.WithTimeout(ctx, 1500*time.Millisecond)
	}
	followers, buckets, err := h.readFollowerActivity(activityCtx, pubkey, bounds, zone, retained, verified, settled, aligned, true)
	cancelActivity()
	mode := "public_activity"
	if allowFallback && err != nil && ctx.Err() == nil {
		mode = "posting"
		followers, buckets, err = h.readFollowerActivity(ctx, pubkey, bounds, zone, retained, verified, settled, aligned, false)
		if followers > followerPostingSampleSize {
			mode = "posting_sample"
		}
	}
	return followers, buckets, mode, err
}

func followerActivitySample(scope string, followers int64) *int64 {
	if scope != "posting_sample" {
		return nil
	}
	size := min(followers, followerPostingSampleSize)
	return &size
}

func (h Handlers) readFollowerActivity(ctx context.Context, pubkey string, bounds []int64, zone string,
	retained int64, verified string, settled int64, aligned, includeInteractions bool,
) (followers int64, buckets json.RawMessage, err error) {
	err = h.pool.QueryRow(ctx, creatorFollowerActivitySQL,
		pubkey, bounds, zone, retained, verified, settled, aligned, includeInteractions, followerPostingSampleSize,
	).Scan(&followers, &buckets)
	return
}

// A materialized UTC hour maps to a single local three-hour bucket only
// when timezone offsets and transitions align to UTC hours.
func wholeHourTimezone(location *time.Location, start, end int64) bool {
	if start%3600 != 0 || end%3600 != 0 {
		return false
	}
	for at := start; at <= end; at += 1800 {
		_, offset := time.Unix(at, 0).In(location).Zone()
		if offset%3600 != 0 {
			return false
		}
	}
	return true
}

// Count public activity once per follower and local window. Eight adjacent
// three-hour windows keep the grid useful at Nostr's current coverage.
// Retained and verified days are evaluated before publishing a zero.
const creatorFollowerActivitySQL = `
WITH cohort AS MATERIALIZED (
  SELECT follower_pubkey FROM follower_edges WHERE followed_pubkey=$1 AND follower_pubkey<>$1
  ORDER BY follower_pubkey LIMIT 10001
), followers AS MATERIALIZED (
  SELECT follower_pubkey FROM cohort ORDER BY follower_pubkey LIMIT CASE WHEN $8::boolean THEN 10001 ELSE $9::int END
), size AS (
  SELECT count(*) AS total,CASE WHEN $8::boolean THEN count(*) ELSE least(count(*),$9::int) END AS measured
  FROM cohort
), interval AS (
  SELECT greatest(($2::bigint[])[1],$4::bigint) AS first_at,($2::bigint[])[29] AS last_at
), public_activity AS (
  SELECT f.follower_pubkey,raw.at
  FROM interval i
  CROSS JOIN (SELECT * FROM followers WHERE EXISTS (SELECT 1 FROM size WHERE measured BETWEEN 5 AND 10000)) f
  CROSS JOIN LATERAL (
    SELECT extract(epoch FROM (h.activity_date::timestamp AT TIME ZONE 'UTC'))::bigint
      + h.hour_of_day::bigint*3600 AS at
    FROM author_hourly_activity h
    WHERE $7::boolean AND h.pubkey=f.follower_pubkey AND h.post_count>0
      AND h.activity_date >= (to_timestamp(i.first_at) AT TIME ZONE 'UTC')::date
      AND h.activity_date <= (to_timestamp(i.last_at) AT TIME ZONE 'UTC')::date
    UNION ALL
    SELECT r.created_at FROM reaction_events r
    WHERE $8::boolean AND r.reactor_pubkey=f.follower_pubkey AND r.created_at>=i.first_at AND r.created_at<i.last_at
    UNION ALL
    SELECT r.created_at FROM repost_events r
    WHERE $8::boolean AND r.reposter_pubkey=f.follower_pubkey AND r.created_at>=i.first_at AND r.created_at<i.last_at
    UNION ALL
    SELECT e.created_at FROM events e
    WHERE $8::boolean AND e.pubkey=f.follower_pubkey AND e.kind IN (16,30023) AND NOT e.compact_reply
      AND e.created_at>=i.first_at AND e.created_at<i.last_at
    UNION ALL
    SELECT e.created_at FROM events e
    WHERE NOT $7::boolean AND e.pubkey=f.follower_pubkey AND e.kind=1 AND NOT e.compact_reply
      AND e.created_at>=i.first_at AND e.created_at<i.last_at
  ) raw
  WHERE raw.at>=i.first_at AND raw.at<i.last_at
), activity AS (
  SELECT DISTINCT p.follower_pubkey,local.at::date AS day,(extract(hour FROM local.at)::int/3)*3 AS hour
  FROM public_activity p
  CROSS JOIN LATERAL (SELECT to_timestamp(p.at) AT TIME ZONE $3::text AS at) local
), daily AS (
  SELECT day,hour,count(*) AS active FROM activity GROUP BY day,hour
), dates AS (
  SELECT (to_timestamp(at) AT TIME ZONE $3::text)::date AS day, at AS start_at,
    lead(at) OVER (ORDER BY position) AS end_at
  FROM unnest($2::bigint[]) WITH ORDINALITY AS b(at,position)
), measured AS (
  SELECT d.day,g.hour,coalesce(a.active,0) AS active,s.measured AS total,
    d.start_at >= $4 AND d.end_at<=$6 AND $5::int8multirange @> int8range(d.start_at,d.end_at,'[)') AS covered
  FROM dates d CROSS JOIN size s CROSS JOIN generate_series(0,21,3) AS g(hour)
  LEFT JOIN daily a ON a.day=d.day AND a.hour=g.hour
  WHERE d.end_at IS NOT NULL AND s.measured BETWEEN 5 AND 10000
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
