package accountstats

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const RefreshInterval = 5 * time.Minute
const snapshotLabel = "account_stats_30d"

func Snapshot(ctx context.Context, pool *pgxpool.Pool, maxAge time.Duration) ([]byte, time.Duration, error) {
	var payload []byte
	var ageSeconds float64
	err := pool.QueryRow(ctx, `
		SELECT payload, greatest(0, extract(epoch FROM now() - computed_at))::float8
		FROM relay_window_snapshots
		WHERE snapshot_label = $1 AND computed_at > now() - $2::interval
	`, snapshotLabel, maxAge).Scan(&payload, &ageSeconds)
	return payload, time.Duration(ageSeconds * float64(time.Second)), err
}

// LastComputedUnix returns zero until the first complete snapshot is published.
func LastComputedUnix(ctx context.Context, pool *pgxpool.Pool) (float64, error) {
	var timestamp float64
	err := pool.QueryRow(ctx, `
		SELECT coalesce(extract(epoch FROM max(computed_at)), 0)::float8
		FROM relay_window_snapshots WHERE snapshot_label = $1
	`, snapshotLabel).Scan(&timestamp)
	return timestamp, err
}

// Refresh replaces the last complete snapshot atomically. Use a single database
// connection and run the component scans in sequence to limit foreground I/O contention.
func Refresh(ctx context.Context, pool *pgxpool.Pool) error {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	return pgx.BeginTxFunc(ctx, pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		var locked bool
		if err := tx.QueryRow(ctx, "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))", snapshotLabel).Scan(&locked); err != nil || !locked {
			return err
		}
		var fresh bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM relay_window_snapshots
				WHERE snapshot_label = $1 AND computed_at > now() - $2::interval)
		`, snapshotLabel, RefreshInterval).Scan(&fresh); err != nil || fresh {
			return err
		}
		if _, err := tx.Exec(ctx, "SET LOCAL statement_timeout = '60s'"); err != nil {
			return err
		}
		data, err := compute(ctx, tx, 1)
		if err != nil {
			return err
		}
		payload, err := json.Marshal(data)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO relay_window_snapshots(snapshot_label, payload, computed_at)
			VALUES ($1, $2::jsonb, now())
			ON CONFLICT (snapshot_label) DO UPDATE SET payload=EXCLUDED.payload, computed_at=EXCLUDED.computed_at
		`, snapshotLabel, payload)
		return err
	})
}
