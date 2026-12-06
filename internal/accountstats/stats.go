// Package accountstats maintains the public account summary and its durable snapshot.
package accountstats

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"golang.org/x/sync/errgroup"
)

type querier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Compute supports standalone APIs that have no snapshot worker.
func Compute(ctx context.Context, pool *pgxpool.Pool) (map[string]any, error) {
	return compute(ctx, pool, 4)
}

// accountAgeEpochFloor is 2020-01-01 UTC. A stored created_at older than
// this is not an account age: Nostr did not exist yet.
const accountAgeEpochFloor int64 = 1577836800

func compute(ctx context.Context, db querier, parallelism int) (map[string]any, error) {
	var (
		newAuthors               []map[string]any
		dau, wau, active30       int64
		profiles, postedProfiles int64
		losses, gains            int64
		ageCounts                map[int]int64
		aged                     int64
	)
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(parallelism)
	g.Go(func() error {
		rows, err := dailyCounts(ctx, db, `
			SELECT (first_seen_at AT TIME ZONE 'utc')::date, count(*)::bigint
			FROM author_first_seen
			WHERE first_seen_at >= now() - interval '30 days'
			GROUP BY 1 ORDER BY 1
		`)
		if err != nil {
			return err
		}
		newAuthors = rows
		return nil
	})
	// One row per posting pubkey retains authors without a kind-0 profile.
	// Its latest posting date determines membership in all three windows.
	g.Go(func() error {
		return db.QueryRow(ctx, `
			WITH posters AS (
				SELECT pubkey, max(activity_date) AS last_post
				FROM author_activity_daily
				WHERE activity_date >= (now() AT TIME ZONE 'utc')::date - 30
				  AND post_count > 0
				GROUP BY pubkey
			)
			SELECT
				count(*) FILTER (WHERE last_post >= (now() AT TIME ZONE 'utc')::date - 1),
				count(*) FILTER (WHERE last_post >= (now() AT TIME ZONE 'utc')::date - 7),
				count(posters.pubkey), count(f.pubkey),
				count(*) FILTER (WHERE posters.pubkey IS NOT NULL AND f.pubkey IS NOT NULL)
			FROM profile_fields f
			FULL JOIN posters ON posters.pubkey = f.pubkey
		`).Scan(&dau, &wau, &active30, &profiles, &postedProfiles)
	})
	g.Go(func() error {
		return db.QueryRow(ctx, `
			SELECT
				(SELECT count(*) FROM follower_loss_events WHERE lost_at >= EXTRACT(EPOCH FROM now())::bigint - 86400 * 7),
				(SELECT count(*) FROM follower_gain_events WHERE gained_at >= EXTRACT(EPOCH FROM now())::bigint - 86400 * 7)
		`).Scan(&losses, &gains)
	})
	// Age is the oldest stored event for a kind-0 profile, not the moment
	// the index first saw the pubkey. Future dates and pre-Nostr dates are
	// counted separately so they do not land in the newest or oldest bucket.
	g.Go(func() error {
		rows, err := db.Query(ctx, `
			SELECT width_bucket(
			         ((EXTRACT(EPOCH FROM now()) - s.time_joined) / 86400.0)::float8,
			         ARRAY[1, 7, 30, 90, 365]::float8[]
			       ),
			       count(*)::bigint
			FROM profile_fields f
			JOIN profile_public_stats s ON s.pubkey = f.pubkey
			WHERE s.time_joined IS NOT NULL
			  AND s.time_joined >= $1
			  AND s.time_joined <= EXTRACT(EPOCH FROM now())::bigint
			GROUP BY 1
		`, accountAgeEpochFloor)
		if err != nil {
			return err
		}
		defer rows.Close()
		counts := map[int]int64{}
		var known int64
		for rows.Next() {
			var bucket int
			var count int64
			if err := rows.Scan(&bucket, &count); err != nil {
				return err
			}
			if bucket < 0 || bucket > 5 {
				continue
			}
			counts[bucket] = count
			known += count
		}
		if err := rows.Err(); err != nil {
			return err
		}
		ageCounts = counts
		aged = known
		return nil
	})
	if err := g.Wait(); err != nil {
		return nil, err
	}
	unfollow := int64(0)
	if losses+gains > 0 {
		unfollow = losses * 10000 / (losses + gains)
	}
	return map[string]any{
		"new_authors":         newAuthors,
		"active_authors_1d":   dau,
		"active_authors_7d":   wau,
		"active_authors_30d":  active30,
		"profiles":            profiles,
		"profiles_posted_30d": postedProfiles,
		"dormant_30d":         profiles - postedProfiles,
		"unfollow_rate_bps":   unfollow,
		"account_age":         accountAgeBuckets(ageCounts),
		"account_age_unknown": profiles - aged,
	}, nil
}

// accountAgeBuckets returns one row per width_bucket index. Thresholds are
// 1, 7, 30, 90, and 365 days: 0 is under a day, 5 is a year or more.
func accountAgeBuckets(counts map[int]int64) []map[string]any {
	out := make([]map[string]any, 0, 6)
	for bucket := 0; bucket < 6; bucket++ {
		out = append(out, map[string]any{"bucket": bucket, "authors": counts[bucket]})
	}
	return out
}

func dailyCounts(ctx context.Context, db querier, sql string) ([]map[string]any, error) {
	rows, err := db.Query(ctx, sql)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]map[string]any, 0)
	for rows.Next() {
		var day time.Time
		var count int64
		if err := rows.Scan(&day, &count); err != nil {
			return nil, err
		}
		out = append(out, map[string]any{"day": day.Format("2006-01-02"), "count": count})
	}
	return out, rows.Err()
}
