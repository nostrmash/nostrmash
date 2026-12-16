package dbmigrate_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/statdelta"
)

// Compare reused application-shaped claim transactions on the aged ledger.
// Each writer reverses and reapplies a distinct set of claims while readers
// retry competing claims. The transaction keeps the ledger state atomic.
func probeClaimTransactions(t *testing.T, ctx context.Context, name string, pool *pgxpool.Pool, table string, layout claimProbeLayout, keys []string) {
	t.Helper()
	const writerCount, retryCount, operations = 2, 2, 96
	tableName := pgx.Identifier{table}.Sanitize()
	eventColumn, projectionColumn := "event_key", "projection_code"
	var projection any = mustProbeProjectionCode(t)
	if layout == claimProbeLegacy {
		eventColumn, projectionColumn = "event_id", "projection"
		projection = "profile_public_stats"
	}
	claim := fmt.Sprintf("INSERT INTO %s (%s,%s,applied_at) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING", tableName, eventColumn, projectionColumn)
	unclaim := fmt.Sprintf("DELETE FROM %s WHERE %s=$1 AND %s=$2", tableName, eventColumn, projectionColumn)
	read := fmt.Sprintf("SELECT applied_at FROM %s WHERE %s=$1 AND %s=$2", tableName, eventColumn, projectionColumn)
	// Preserve the original timestamp so all trials use the same aged rows
	// and an independent projection remains comparable across variants.
	stamps := make([]time.Time, operations*writerCount)
	for i, key := range keys[:len(stamps)] {
		if err := pool.QueryRow(ctx, read, claimLifecycleKey(layout, key), projection).Scan(&stamps[i]); err != nil {
			t.Fatal(err)
		}
	}
	connCfg := pool.Config()
	connCfg.MaxConns = writerCount + retryCount
	parallel, err := pgxpool.NewWithConfig(ctx, connCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer parallel.Close()
	conns := make([]*pgxpool.Conn, writerCount+retryCount)
	for i := range conns {
		conn, err := parallel.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		conns[i] = conn
		defer conn.Release()
		for _, sql := range []string{read, claim, unclaim} {
			if _, err := conn.Conn().Prepare(ctx, "", sql); err != nil {
				t.Fatal(err)
			}
		}
	}
	var wg sync.WaitGroup
	results := make(chan error, len(conns))
	ready := make(chan struct{})
	times := make([][]time.Duration, len(conns))
	for lane, conn := range conns {
		wg.Go(func() {
			<-ready
			for i := range operations {
				index := i*writerCount + lane%writerCount
				args := []any{claimLifecycleKey(layout, keys[index]), projection, stamps[index]}
				at := time.Now()
				var err error
				if lane < writerCount {
					err = reverseAndRetryClaim(ctx, conn, claim, unclaim, args)
				} else {
					err = retryExistingClaim(ctx, conn, claim, args)
				}
				if err != nil {
					results <- err
					return
				}
				times[lane] = append(times[lane], time.Since(at))
			}
		})
	}
	start := time.Now()
	close(ready)
	wg.Wait()
	elapsed := time.Since(start)
	close(results)
	for err := range results {
		t.Fatal(err)
	}
	for i, key := range keys[:len(stamps)] {
		var got time.Time
		if err := pool.QueryRow(ctx, read, claimLifecycleKey(layout, key), projection).Scan(&got); err != nil || !got.Equal(stamps[i]) {
			t.Fatalf("%s changed an aged claim timestamp: %v, %v", name, got, err)
		}
	}
	reversals := append(times[0], times[1]...)
	retries := append(times[2], times[3]...)
	slices.Sort(reversals)
	slices.Sort(retries)
	t.Logf("%s mixed_claim_tx_per_second=%.0f reversal_with_retries_p50=%v p95=%v p99=%v duplicate_p50=%v p95=%v p99=%v",
		name, float64(len(reversals)+len(retries))/elapsed.Seconds(),
		reversals[len(reversals)*50/100-1], reversals[len(reversals)*95/100-1], reversals[len(reversals)*99/100-1],
		retries[len(retries)*50/100-1], retries[len(retries)*95/100-1], retries[len(retries)*99/100-1])
}

func mustProbeProjectionCode(t *testing.T) int16 {
	t.Helper()
	code, ok := statdelta.ProjectionCode("profile_public_stats")
	if !ok {
		t.Fatal("profile public stats projection is absent")
	}
	return code
}

func claimLifecycleKey(layout claimProbeLayout, key string) any {
	if layout == claimProbeBinary {
		return statdelta.EncodeEventKey(key)
	}
	return key
}

func reverseAndRetryClaim(ctx context.Context, conn *pgxpool.Conn, claim, unclaim string, args []any) error {
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		for _, operation := range []struct {
			sql  string
			args []any
			want int64
		}{
			{unclaim, args[:2], 1},
			{unclaim, args[:2], 0},
			{claim, args, 1},
			{claim, args, 0},
		} {
			tag, err := tx.Exec(ctx, operation.sql, operation.args...)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != operation.want {
				return fmt.Errorf("claim operation affected %d rows, wanted %d", tag.RowsAffected(), operation.want)
			}
		}
		return nil
	})
}

func retryExistingClaim(ctx context.Context, conn *pgxpool.Conn, claim string, args []any) error {
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, claim, args...)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 0 {
			return fmt.Errorf("retry unexpectedly applied a claim")
		}
		return nil
	})
}
