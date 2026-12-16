package trust

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestQualificationShadowPostgresEnforcesTempFileLimit(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "shadow_temp_limit"), "shadow_temp_limit")
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	var superuser bool
	if err := conn.QueryRow(ctx, "SELECT rolsuper FROM pg_roles WHERE rolname=current_user").Scan(&superuser); err != nil {
		t.Fatal(err)
	}
	if !superuser {
		t.Skip("test PostgreSQL role cannot set temp_file_limit")
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "SET LOCAL temp_file_limit='64kB'"); err != nil {
		t.Fatal(err)
	}
	if err := configureQualificationShadowTransaction(ctx, tx); err != nil {
		t.Fatal(err)
	}
	var limit, parallel string
	if err := tx.QueryRow(ctx, "SELECT current_setting('temp_file_limit'),current_setting('max_parallel_workers_per_gather')").Scan(&limit, &parallel); err != nil ||
		limit != "64kB" || parallel != "0" {
		t.Fatalf("effective limit=%s parallel=%s err=%v", limit, parallel, err)
	}
	_, err = tx.Exec(ctx, `
		SELECT repeat(md5(n::text),16) FROM generate_series(1,100000) AS n
		ORDER BY 1
	`)
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.Code != "53400" {
		t.Fatalf("large sort did not hit the temp-file limit: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	unprivileged, err := conn.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = unprivileged.Rollback(ctx) }()
	if _, err := unprivileged.Exec(ctx, "SET LOCAL temp_file_limit = -1; SET LOCAL ROLE pg_read_all_data"); err != nil {
		t.Fatal(err)
	}
	err = configureQualificationShadowTransaction(ctx, unprivileged)
	if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
		t.Fatalf("unprivileged unlimited session did not fail closed: %v", err)
	}
}
