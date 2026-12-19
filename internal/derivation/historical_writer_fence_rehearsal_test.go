package derivation_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

var historicalPublishedTables = []string{
	"client_author_daily", "client_daily", "content_flags_daily", "kind_activity_daily", "kind_author_daily",
}

// TestHistoricalWriterFence distinguishes draining a legacy writer from
// stopping it. A pooled legacy session may still exist after the cut and may
// serve reads, but its stale writer statements must fail at the database.
func TestHistoricalWriterFence(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "history-writer-fence-fixture")
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	legacyRole := pgx.Identifier{schema + "_old"}.Sanitize()
	newRole := pgx.Identifier{schema + "_writer"}.Sanitize()
	schemaIdent := pgx.Identifier{schema}.Sanitize()
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	// Disposable NOLOGIN roles model separate principals without credentials.
	for _, role := range []string{legacyRole, newRole} {
		exec("CREATE ROLE " + role + " NOLOGIN")
		t.Cleanup(func() {
			// These roles and schemas are unique to this test. Role cleanup
			// must precede the normal schema cleanup installed by the fixture.
			c, cancel := context.WithTimeout(context.Background(), 4*time.Second)
			defer cancel()
			if _, err := pool.Exec(c, "DROP OWNED BY "+role+"; DROP ROLE "+role); err != nil {
				t.Error(err)
			}
		})
		exec("GRANT USAGE ON SCHEMA " + schemaIdent + " TO " + role)
	}
	pubTables := strings.Join(historicalPublishedTables, ", ")
	exec("GRANT SELECT, INSERT, UPDATE, DELETE ON " + pubTables + " TO " + legacyRole)
	exec("GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA " + schemaIdent + " TO " + newRole)
	first := time.Now().UTC().AddDate(0, 0, -2).Format(time.DateOnly)
	exec(`INSERT INTO historical_effect_scope(epoch,first_day,filter_version,derivation_version,closed_through)
		VALUES('fence-fixture',$1::date,'fixture',1,$1::date-1)`, first)

	legacy, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Release()
	if _, err := legacy.Exec(ctx, "SET ROLE "+legacyRole); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = legacy.Exec(ctx, "RESET ROLE") }()
	const stale = `INSERT INTO kind_activity_daily(day,kind,event_count,unique_authors)
		VALUES($1::date,0,1,1)`
	open, err := legacy.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = open.Rollback(ctx) }()
	if _, err := open.Exec(ctx, stale, time.Now().UTC().AddDate(0, 0, -3).Format(time.DateOnly)); err != nil {
		t.Fatal(err)
	}
	if err := cutHistoricalFixture(ctx, pool, pubTables, legacyRole, first); !historicalSQLState(err, "55P03") {
		t.Fatalf("cut did not defer to a live writer: %v", err)
	}
	var active bool
	if err := pool.QueryRow(ctx, "SELECT historical_owns_totals()").Scan(&active); err != nil || active {
		t.Fatalf("busy cut changed historical authority=%t: %v", active, err)
	}
	if err := open.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cutHistoricalFixture(ctx, pool, pubTables, legacyRole, first); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.Exec(ctx, stale, first); !historicalSQLState(err, "42501") {
		t.Fatalf("stale session wrote after authority cut: %v", err)
	}
	var legacyRows int
	if err := legacy.QueryRow(ctx, "SELECT count(*) FROM kind_activity_daily").Scan(&legacyRows); err != nil || legacyRows != 1 {
		t.Fatalf("legacy read compatibility lost: %d %v", legacyRows, err)
	}
	id, author := strings.Repeat("a", 64), strings.Repeat("b", 64)
	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SET LOCAL ROLE "+newRole); err != nil {
			return err
		}
		var firstOpen bool
		if err := tx.QueryRow(ctx, "SELECT historical_open_day($1::date)", first).Scan(&firstOpen); err != nil || !firstOpen {
			return fmt.Errorf("open cut date=%t: %v", firstOpen, err)
		}
		var admitted string
		if err := tx.QueryRow(ctx, "SELECT historical_admit($1,$2::date,0,$3,'stored')", id, first, author).Scan(&admitted); err != nil || admitted != "accepted" {
			return fmt.Errorf("post-cut admission=%s: %v", admitted, err)
		}
		for i := 0; i < 2; i++ {
			var appliedKind, appliedAttributes bool
			if err := tx.QueryRow(ctx, "SELECT historical_apply_kind($1,$2::date,'stored')", id, first).Scan(&appliedKind); err != nil {
				return err
			}
			if err := tx.QueryRow(ctx, "SELECT historical_apply_attributes($1,$2::date,1,'fixture','',false,false)", id, first).Scan(&appliedAttributes); err != nil {
				return err
			}
			if appliedKind != (i == 0) || appliedAttributes != (i == 0) {
				return fmt.Errorf("post-cut application pass %d: kind=%t attributes=%t", i, appliedKind, appliedAttributes)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := legacy.QueryRow(ctx, `SELECT count(*) FROM kind_activity_daily WHERE day=$1::date AND event_count=1`, first).Scan(&legacyRows); err != nil || legacyRows != 1 {
		t.Fatalf("legacy reader no longer sees exact covered totals: %d %v", legacyRows, err)
	}
}

func cutHistoricalFixture(ctx context.Context, pool *pgxpool.Pool, tables, legacyRole, first string) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "LOCK TABLE "+tables+" IN SHARE ROW EXCLUSIVE MODE NOWAIT"); err != nil {
			return err
		}
		for _, table := range historicalPublishedTables {
			var occupied bool
			if err := tx.QueryRow(ctx, "SELECT EXISTS(SELECT FROM "+table+" WHERE day>=$1::date)", first).Scan(&occupied); err != nil || occupied {
				return fmt.Errorf("new authority period overlaps legacy rows in %s: %t %v", table, occupied, err)
			}
		}
		if _, err := tx.Exec(ctx, "REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON "+tables+" FROM "+legacyRole); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, "UPDATE historical_effect_scope SET authority_from=$1::date WHERE first_day=$1::date AND authority_from IS NULL", first)
		if err == nil && tag.RowsAffected() != 1 {
			return errors.New("fixture has no pending writer generation")
		}
		return err
	})
}

func historicalSQLState(err error, code string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == code
}
