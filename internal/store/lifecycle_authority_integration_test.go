package store_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestDurableLifecycleProposalAndServingBoundary(t *testing.T) {
	ctx := t.Context()
	dsn := dbtest.DatabaseURL(t, "durable lifecycle authority")
	pool := dbtest.SetupSchemaPool(t, ctx, dsn, "lifecycle_authority")
	if err := store.EnsureSchemaReady(ctx, pool, "lifecycle-authority-test", true); err != nil {
		t.Fatal(err)
	}
	initial, err := store.ReadLifecycleAuthority(ctx, pool)
	if err != nil || initial.AppliedPolicy != "legacy" || initial.ActiveGeneration != 0 || initial.Proposed != nil {
		t.Fatalf("initial active policy: %+v %v", initial, err)
	}
	policy := func(version, generation int, preset string) lifecycle.Effective {
		t.Helper()
		manifest := fmt.Sprintf(`{"version":%d,"generation":%d,"preset":%q,"capacity":{
			"postgres_bytes":12000000000,"search_bytes":5000000000,"free_reserve_bytes":1000000000}}`, version, generation, preset)
		p, err := config.ResolveLifecyclePolicy([]byte(manifest))
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	first := policy(1, 1, "balanced")
	staged, err := store.ProposeLifecyclePolicy(ctx, pool, first, store.LifecycleProposalRef{})
	if err != nil || staged.Proposed == nil || staged.Proposed.Digest != first.Digest || staged.ActiveGeneration != 0 {
		t.Fatalf("initial proposal: %+v %v", staged, err)
	}
	from := staged.Proposed.LifecycleProposalRef
	archive, compact := policy(2, 2, "archive"), policy(2, 3, "compact")
	races := make(chan error, 2)
	for _, next := range []lifecycle.Effective{archive, compact} {
		go func() {
			_, err := store.ProposeLifecyclePolicy(ctx, pool, next, from)
			races <- err
		}()
	}
	wins := 0
	for range 2 {
		err := <-races
		if err == nil {
			wins++
		} else if !errors.Is(err, store.ErrLifecycleProposalChanged) {
			t.Fatal(err)
		}
	}
	if wins != 1 {
		t.Fatalf("competing proposal wins: %d", wins)
	}

	// Use a second pool to model another process starting after the cut.
	reopened, err := pgxpool.NewWithConfig(ctx, pool.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if err := store.EnsureSchemaReady(ctx, reopened, "lifecycle-authority-restart", false); err != nil {
		t.Fatal(err)
	}
	state, err := store.ReadLifecycleAuthority(ctx, reopened)
	if err != nil || state.Proposed == nil || state.Proposed.Generation <= 1 || state.AppliedPolicy != "legacy" ||
		state.Proposed.Policy.Version != lifecycle.StateConfigVersion || state.Proposed.Policy.State == nil {
		t.Fatalf("restart changed authority: %+v %v", state, err)
	}
	if retry, err := store.ProposeLifecyclePolicy(ctx, reopened, state.Proposed.Policy, from); err != nil || retry.Proposed.PreparedAt != state.Proposed.PreparedAt {
		t.Fatalf("idempotent retry: %+v %v", retry, err)
	}

	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	role := pgx.Identifier{schema + "_reader"}.Sanitize()
	if _, err := pool.Exec(ctx, "CREATE ROLE "+role+" NOLOGIN"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanup, "DROP OWNED BY "+role+"; DROP ROLE "+role); err != nil {
			t.Error(err)
		}
	})
	if _, err := pool.Exec(ctx, "GRANT USAGE ON SCHEMA "+pgx.Identifier{schema}.Sanitize()+" TO "+role+
		"; GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON lifecycle_policy_state, lifecycle_policy_generations TO "+role); err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{
		"UPDATE lifecycle_policy_state SET proposed_generation=NULL",
		"DELETE FROM lifecycle_policy_generations WHERE generation=1",
		"TRUNCATE lifecycle_policy_state",
	} {
		err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "SET LOCAL ROLE "+role); err != nil {
				return err
			}
			var applied int
			if err := tx.QueryRow(ctx, "SELECT active_generation FROM lifecycle_policy_state").Scan(&applied); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, statement)
			return err
		})
		var denied *pgconn.PgError
		if !errors.As(err, &denied) || denied.Code != "42501" {
			t.Fatalf("serving-role write was not fenced, %q: %v", statement, err)
		}
	}
	if _, err := pool.Exec(ctx, "UPDATE lifecycle_policy_state SET active_generation=1"); err == nil {
		t.Fatal("an unqualified generation became active")
	}
	_, err = pool.Exec(ctx, `UPDATE lifecycle_policy_generations SET effective_policy=jsonb_set(effective_policy,'{version}','3')
		WHERE generation=(SELECT proposed_generation FROM lifecycle_policy_state)`)
	var invalidVersion *pgconn.PgError
	if !errors.As(err, &invalidVersion) || invalidVersion.ConstraintName != "lifecycle_manifest_supported_version" {
		t.Fatalf("authority accepted an unsupported manifest format: %v", err)
	}
	// Alter only a staged document, and leave the actual legacy policy readable.
	if _, err := pool.Exec(ctx, `UPDATE lifecycle_policy_generations SET effective_policy=jsonb_set(effective_policy,'{preset}','"invalid"')
		WHERE generation=(SELECT proposed_generation FROM lifecycle_policy_state)`); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReadLifecycleAuthority(ctx, pool); err == nil {
		t.Fatal("operator inspection accepted a corrupted proposal")
	}
	if err := store.EnsureSchemaReady(ctx, pool, "corrupt-proposal", false); err != nil {
		t.Fatalf("corrupt proposal affected the valid active policy: %v", err)
	}
	if _, err := pool.Exec(ctx, "DELETE FROM lifecycle_policy_state"); err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureSchemaReady(ctx, pool, "missing-authority", false); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("serving startup did not reject missing policy authority: %v", err)
	}
}
