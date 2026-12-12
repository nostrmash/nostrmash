package api

import (
	"testing"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestVerifiedAnalyticsWindowsRequireEveryRelayAndSettledProjection(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "verified Analytics windows"), "verified_analytics_windows")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		t.Fatal(err)
	}
	t.Setenv("INGESTOR_RELAY_URLS", "wss://source-b.example,wss://source-a.example,wss://ignored.example,wss://source-a.example")
	t.Setenv("INGESTOR_RELAY_DISABLED", "wss://ignored.example/")
	h := Handlers{pool: pool}
	if got, scope := h.analyticsVerifiedWindows(ctx, 1000); got != noVerifiedWindows || len(scope) != 2 {
		t.Fatalf("no evidence: %q, scope %v", got, scope)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO analytics_relay_coverage VALUES
		  ('wss://source-a.example','default_v1',to_timestamp(990.2),to_timestamp(1200.4)),
		  ('wss://source-b.example','default_v1',to_timestamp(995.3),to_timestamp(1050.5)),
		  ('wss://source-b.example','default_v1',to_timestamp(1059.3),to_timestamp(1200.7)),
		  ('wss://source-b.example','other',to_timestamp(990),to_timestamp(1200));
	`); err != nil {
		t.Fatal(err)
	}
	if got, _ := h.analyticsVerifiedWindows(ctx, 1000); got != "{[1000,1050),[1060,1200)}" {
		t.Fatalf("should preserve retention cutoff and reconnect gap: %q", got)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO events (id,pubkey,created_at,kind,sig,content,raw_json) VALUES ('late','author',1010,7,'sig','','{}');
		INSERT INTO jobs (job_type,idempotency_key,status,payload,created_at) VALUES
		  ('derive_event_bundle','derive_event_bundle:late','pending','{"event_id":"late"}',to_timestamp(2000));
	`); err != nil {
		t.Fatal(err)
	}
	if got, _ := h.analyticsVerifiedWindows(ctx, 1000); got != "{[1000,1010),[1011,1050),[1060,1200)}" {
		t.Fatalf("a pending late reaction must prevent confirmation of its signed second: %q", got)
	}
}
