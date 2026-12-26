package derivation

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestThreadSummaryConcurrentRootRefresh(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "thread summary lock order"), "thread_cycle")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b", "reply-a", "reply-b"} {
		if _, err := pool.Exec(ctx, `INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
			VALUES ($1,$1,$2,1,'','','{}')`, id, time.Now().Unix()); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `INSERT INTO thread_edges
		(child_event_id,child_created_at,parent_event_id,root_event_id,parent_missing,root_missing,derivation_version)
		SELECT id,created_at,'b','a',false,false,1 FROM events WHERE id='reply-a'
		UNION ALL SELECT id,created_at,'a','b',false,false,1 FROM events WHERE id='reply-b'`); err != nil {
		t.Fatal(err)
	}

	h := NewHandlers(pool)
	first, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = first.Rollback(ctx) }()
	second, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = second.Rollback(ctx) }()
	if err := h.refreshThreadSummaryTx(ctx, first, "a", 1); err != nil {
		t.Fatal(err)
	}
	if err := h.refreshThreadSummaryTx(ctx, second, "b", 1); err != nil {
		t.Fatal(err)
	}
	// Deliberately invert the two actual handler statements to reproduce the
	// reciprocal transaction lock wait. Each abort or commit releases its row.
	done := make(chan error, 2)
	run := func(tx pgx.Tx, root string) {
		defer func() { _ = tx.Rollback(ctx) }()
		err := h.refreshThreadSummaryTx(ctx, tx, root, 1)
		if err == nil {
			err = tx.Commit(ctx)
		}
		done <- err
	}
	go run(first, "b")
	go run(second, "a")
	deadlocks := 0
	for i := 0; i < 2; i++ {
		err := <-done
		if err == nil {
			continue
		}
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "40P01" || !strings.Contains(err.Error(), "upsert thread summary") {
			t.Fatalf("unexpected inverted lock error: %v", err)
		}
		t.Logf("%v [%s]", err, pgErr.Detail)
		deadlocks++
	}
	if deadlocks != 1 {
		t.Fatalf("inverted root locks produced %d deadlocks, want 1", deadlocks)
	}

	// Repeat with the production multi-root entry point. Synchronize after
	// different first roots to expose inversions without timing guesses.
	for i := 0; i < 24; i++ {
		barrier := &firstSummaryWrite{
			ready:   [2]chan struct{}{make(chan struct{}), make(chan struct{})},
			written: [2]chan struct{}{make(chan struct{}), make(chan struct{})},
		}
		for n, source := range []string{"reply-a", "reply-b"} {
			go func(n int, source string) {
				done <- pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
					roots, err := h.collectThreadSummaryRootsTx(ctx, tx, source, 1)
					if err != nil {
						return err
					}
					wrapped := &threadSummaryTx{Tx: tx, slot: n, barrier: barrier}
					return h.refreshThreadSummariesTx(ctx, wrapped, roots, 1)
				})
			}(n, source)
		}
		var err error
		for j := 0; j < 2; j++ {
			err = errors.Join(err, <-done)
		}
		if err != nil {
			t.Fatalf("multi-root refresh attempt %d: %v", i+1, err)
		}
		if barrier.roots != [2]string{"a", "a"} {
			t.Fatalf("first summary write order = %q, want both a", barrier.roots)
		}
	}
	var summaries int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM thread_summaries WHERE reply_count=1 AND participant_count=2`).Scan(&summaries); err != nil || summaries != 2 {
		t.Fatalf("projected summaries=%d, err=%v; want 2", summaries, err)
	}
}

type firstSummaryWrite struct {
	roots   [2]string
	ready   [2]chan struct{}
	written [2]chan struct{}
}

type threadSummaryTx struct {
	pgx.Tx
	slot    int
	barrier *firstSummaryWrite
	started bool
}

func (tx *threadSummaryTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if tx.started || !strings.Contains(sql, "INSERT INTO thread_summaries") {
		return tx.Tx.Exec(ctx, sql, args...)
	}
	tx.started = true
	// Closing each slot publishes the key or acknowledges the write.
	b := tx.barrier
	peer := 1 - tx.slot
	b.roots[tx.slot] = args[0].(string)
	close(b.ready[tx.slot])
	select {
	case <-b.ready[peer]:
	case <-ctx.Done():
		return pgconn.CommandTag{}, ctx.Err()
	}
	tag, err := tx.Tx.Exec(ctx, sql, args...)
	if b.roots[0] != b.roots[1] {
		close(b.written[tx.slot])
		select {
		case <-b.written[peer]:
		case <-ctx.Done():
			return pgconn.CommandTag{}, ctx.Err()
		}
	}
	return tag, err
}
