// Package maintenance coordinates infrequent worker operations across restarts.
package maintenance

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// WithLock uses a separate session so the callback can use even a size-one
// worker pool. Closing the session releases the advisory lock on every exit.
func WithLock(ctx context.Context, pool *pgxpool.Pool, name string, work func(*pgx.Conn) error) (bool, error) {
	conn, err := pgx.ConnectConfig(ctx, pool.Config().ConnConfig)
	if err != nil {
		return false, err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = conn.Close(closeCtx)
	}()
	var locked bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext(current_schema()),hashtext($1))`, name).Scan(&locked); err != nil || !locked {
		return false, err
	}
	return true, work(conn)
}

type ErrorLogger interface{ Error(string, ...any) }

// RunScheduled persists the first deadline. Only a completed drain advances it.
// An interrupted worker releases the lock and leaves overdue work runnable.
func RunScheduled(ctx context.Context, pool *pgxpool.Pool, log ErrorLogger, name string, interval time.Duration, work func(context.Context) error) {
	for ctx.Err() == nil {
		delay, err := runDue(ctx, pool, name, interval, work)
		if err != nil && ctx.Err() == nil {
			log.Error("maintenance_schedule_failed", "target", name, "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func runDue(ctx context.Context, pool *pgxpool.Pool, name string, interval time.Duration, work func(context.Context) error) (time.Duration, error) {
	retry := min(interval, time.Minute)
	delay := retry
	_, err := WithLock(ctx, pool, name, func(conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, `INSERT INTO worker_maintenance_schedule(target,next_due_at)
        VALUES ($1,clock_timestamp()+$2::interval) ON CONFLICT DO NOTHING`, name, interval)
		if err != nil {
			return err
		}
		var remaining float64
		if err := conn.QueryRow(ctx, `SELECT extract(epoch from (next_due_at-clock_timestamp()))::float8 FROM worker_maintenance_schedule WHERE target=$1`, name).Scan(&remaining); err != nil {
			return err
		}
		if remaining > 0 {
			delay = time.Duration(remaining * float64(time.Second))
			return nil
		}
		if err := work(ctx); err != nil {
			return err
		}
		_, err = conn.Exec(ctx, `UPDATE worker_maintenance_schedule SET next_due_at=clock_timestamp()+$2::interval WHERE target=$1`, name, interval)
		if err == nil {
			delay = interval
		}
		return err
	})
	if err != nil {
		return retry, fmt.Errorf("%s: %w", name, err)
	}
	return delay, nil
}
