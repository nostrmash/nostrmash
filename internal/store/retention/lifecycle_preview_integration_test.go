package retention_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/store/retention"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestLifecycleAuditUsesDatabaseEnforcedTempLimit(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "lifecycle audit permissions"), "lifecycle_auditor")
	derivationbootstrap.MustMigrate(t, ctx, pool, "lifecycle-auditor-fixture")
	name := "nm_lifecycle_audit_" + rand.Text()
	role := pgx.Identifier{name}.Sanitize()
	password := rand.Text()
	if _, err := pool.Exec(ctx, "CREATE ROLE "+role+" LOGIN PASSWORD '"+password+"'"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), "DROP OWNED BY "+role+"; DROP ROLE "+role)
		if err != nil {
			t.Error(err)
		}
	})
	var schema string
	if err := pool.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "GRANT USAGE ON SCHEMA "+pgx.Identifier{schema}.Sanitize()+" TO "+role+`;
		GRANT SELECT ON events, replaceable_state, thread_edges, unresolved_thread_references, event_references,
		comment_edges, event_tags, creator_age_replay_targets, creator_age_archived_contributions, report_targets,
		deletion_events, event_labels, zap_receipts, jobs, pending_meilisearch_syncs, applied_stat_deltas,
		creator_event_milestones, creator_post_age_series, reply_count_contributions, profile_public_stats,
		lifecycle_reference_reservations TO `+role); err != nil {
		t.Fatal(err)
	}
	// The independently staged historical migration can be installed before
	// the lifecycle package. Its read-only protection probe needs one grant.
	var historicalEffects bool
	if err := pool.QueryRow(ctx, "SELECT to_regclass('historical_effects') IS NOT NULL").Scan(&historicalEffects); err != nil {
		t.Fatal(err)
	}
	if historicalEffects {
		if _, err := pool.Exec(ctx, "GRANT SELECT ON historical_effects TO "+role); err != nil {
			t.Fatal(err)
		}
	}
	connect := func() *pgxpool.Pool {
		t.Helper()
		cfg := pool.Config()
		cfg.ConnConfig.User, cfg.ConnConfig.Password = name, password
		auditor, err := pgxpool.NewWithConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(auditor.Close)
		return auditor
	}
	req := retention.LifecyclePreviewRequest{Generation: 1, AsOf: time.Now().UTC(), Days: 90, Limit: 16}
	permissionDenied := func(err error) bool {
		var pgErr *pgconn.PgError
		return errors.As(err, &pgErr) && pgErr.Code == "42501"
	}
	withoutLimit := connect()
	if _, err := retention.New(withoutLimit).PreviewLifecycle(ctx, req); !permissionDenied(err) {
		t.Fatalf("unbounded audit must refuse the read: %v", err)
	}
	database := pgx.Identifier{pool.Config().ConnConfig.Database}.Sanitize()
	if _, err := pool.Exec(ctx, "ALTER ROLE "+role+" IN DATABASE "+database+" SET temp_file_limit=0"); err != nil {
		t.Fatal(err)
	}
	auditor := connect()
	if report, err := retention.New(auditor).PreviewLifecycle(ctx, req); err != nil || report.Coverage != "partial" {
		t.Fatalf("database-bounded audit failed: %+v %v", report, err)
	}
	if _, err := auditor.Exec(ctx, "SET temp_file_limit=-1"); !permissionDenied(err) {
		t.Fatalf("auditor acquired permission to raise temporary allocation: %v", err)
	}
	if _, err := auditor.Exec(ctx, "DELETE FROM events WHERE false"); !permissionDenied(err) {
		t.Fatalf("auditor acquired canonical deletion authority: %v", err)
	}
}

func TestPreviewLifecycleMatureCoverageAndPinnedAncestors(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "lifecycle preview"), "lifecycle_preview")
	derivationbootstrap.MustMigrate(t, ctx, pool, "lifecycle-preview-fixture")
	cut := time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)
	key := func(n int) string { return fmt.Sprintf("%064x", n) }
	author := key(100)
	for i, age := range []int{135, 135, 135, 135, 135, 110, 110, 45, 2, 130, 110, 45, 45, 45} {
		signed := cut.AddDate(0, 0, -age)
		seen := signed
		raw := `{"tags":[]}`
		if i == 8 {
			// A recently observed old relay event is not old by both clocks.
			signed = cut.AddDate(0, 0, -150)
		}
		if i == 9 {
			// A skewed authored time cannot lose the minimum signed clock.
			signed = cut.AddDate(0, 0, -20)
		}
		switch i {
		case 10:
			raw = `{"tags":[["-"]]}`
		case 11:
			raw = `{"tags":[["custom","unclassified"]]}`
		case 12:
			raw = `{}` // Unavailable signed tags cannot prove an empty set.
		}
		if _, err := pool.Exec(ctx, `INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json,first_seen_at)
		    VALUES ($1,$2,$3,1,'','fixture',$5::jsonb,$4)`, key(i+1), author, signed.Unix(), seen, raw); err != nil {
			t.Fatal(err)
		}
	}
	// A recent enrolled reply depends on a middle event which in turn
	// depends on an old root. Both ancestors are held by point checks.
	for _, edge := range [][2]int{{9, 2}, {2, 1}} {
		if _, err := pool.Exec(ctx, `INSERT INTO thread_edges(child_event_id,child_created_at,parent_event_id,derivation_version)
		    VALUES ($1,1,$2,1)`, key(edge[0]), key(edge[1])); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, `INSERT INTO creator_age_replay_targets(event_id,replay_until) VALUES ($1,$2)`, key(3), cut.Unix()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO applied_stat_deltas(event_id,projection) VALUES($1,'fixture')`, key(5)); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM pending_meilisearch_syncs`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO pending_meilisearch_syncs(event_id,kind) VALUES($1,1) ON CONFLICT DO NOTHING`, key(6)); err != nil {
		t.Fatal(err)
	}
	// A live authority reference remains a protection even when the source
	// kind is unexpected. Never price its cascade as eligible expiry.
	if _, err := pool.Exec(ctx, `INSERT INTO replaceable_state(pubkey,kind,event_id,created_at,derivation_version)
		VALUES($1,1,$2,1,1)`, author, key(14)); err != nil {
		t.Fatal(err)
	}
	st := retention.New(pool)
	for _, tc := range []struct{ days, scanned, old, clear int }{
		{30, 13, 12, 2}, {90, 9, 8, 1}, {120, 6, 5, 0},
	} {
		report, err := st.PreviewLifecycle(ctx, retention.LifecyclePreviewRequest{
			Generation: 8, AsOf: cut, Days: tc.days, Limit: 32, ProtectedIDs: []string{key(4)},
		})
		if err != nil {
			t.Fatal(err)
		}
		if report.Scanned != tc.scanned || report.OldBothClocks != tc.old || report.LocalMarkerFree != tc.clear ||
			report.Coverage != "partial" || report.Protected["conversation"] != 2 ||
			report.Protected["creator"] != 1 || report.Protected["explicit"] != 1 ||
			report.Protected["historical"] != 1 || report.Protected["clock"] != 1 ||
			report.ProtectedBytes["explicit"] <= 0 || report.ProtectedBytes["conversation"] <= 0 {
			t.Fatalf("horizon %d: unexpected report %+v", tc.days, report)
		}
		if tc.days == 30 && (report.Protected["signed_tags"] != 3 || report.ProtectedBytes["signed_tags"] <= 0 ||
			report.Protected["current_winner"] != 1) {
			t.Fatalf("tag or authority hold missed: %+v", report)
		}
		if tc.days <= 90 && report.Protected["enforcement"] != 1 {
			t.Fatalf("horizon %d: signed protected-event marker was missed", tc.days)
		}
		encoded, err := json.Marshal(report)
		if err != nil {
			t.Fatal(err)
		}
		var fields map[string]any
		if err := json.Unmarshal(encoded, &fields); err != nil {
			t.Fatal(err)
		}
		if _, ok := fields["Next"]; ok {
			t.Fatal("private cursor leaked")
		}
	}
	req := retention.LifecyclePreviewRequest{Generation: 8, AsOf: cut, Days: 90, Limit: 2}
	first, err := st.PreviewLifecycle(ctx, req)
	if err != nil || !first.PageFull || first.Next.ID != key(2) {
		t.Fatalf("first page %+v %v", first, err)
	}
	req.After = first.Next
	second, err := st.PreviewLifecycle(ctx, req)
	if err != nil || second.Next.ID != key(4) {
		t.Fatalf("next page %+v %v", second, err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM events").Scan(&count); err != nil || count != 14 {
		t.Fatalf("preview changed canonical count: %d %v", count, err)
	}
}
