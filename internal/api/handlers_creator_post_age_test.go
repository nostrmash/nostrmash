package api

import (
	"os"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorPostAgeSeriesBoundariesCoverageAndRetention(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "creator age"), "creator_age")
	migration, err := os.ReadFile("../../migrations/000164_creator_post_age_series.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		creatorAgeFixture,
		string(migration),
		`
		INSERT INTO note_discovery_stats VALUES ('older',false,true,false);
		INSERT INTO reaction_events VALUES ('post',999),('post',173799),('post',173800),('post',2592999),('post',2593000);
		INSERT INTO jobs VALUES ('pending', to_timestamp(7300), 'derive_event_bundle');
		`,
	} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	h := Handlers{pool: pool}
	now := time.Unix(1000+31*86400, 0).UTC()
	warm, err := h.creatorPostAge(ctx, "author", "", now, 700, 700, 1)
	if err != nil || warm.Captured != 2 || warm.Series != nil {
		t.Fatalf("warm capture should store the two original notes: %+v %v", warm, err)
	}

	result, err := h.creatorPostAge(ctx, "author", "post", now, 700, 700, 1)
	if err != nil || result.Series == nil || result.Captured != 0 || len(result.Peers) != 1 || result.Peers[0].EventID != "older" {
		t.Fatalf("unexpected selected/peer result: %+v %v", result, err)
	}
	curve := result.Series
	if curve.Format != "image" || len(curve.Points) != 76 || curve.CapturedAt == nil || !curve.CapturedAt.Equal(now) {
		t.Fatalf("incorrect series shape or capture time: %+v", curve)
	}
	points := curve.Points
	if p := points[0]; p.Hour != 1 || !p.Covered || p.Replies != 1 || p.Reactions != 1 || p.Reposts != 1 || p.Zaps != 1 || p.Sats != 20 {
		t.Fatalf("incorrect first hour: %+v", p)
	}
	if p := points[1]; p.Hour != 2 || p.Covered || p.Replies != 2 {
		t.Fatalf("exact-hour reply and pending coverage: %+v", p)
	}
	if points[23].Reactions != 1 || points[24].Reactions != 2 {
		t.Fatalf("first-day outer boundary counts: %+v %+v", points[23], points[24])
	}
	if points[47].Hour != 48 || points[47].Reactions != 3 || points[48].Hour != 72 || points[48].Reactions != 4 {
		t.Fatalf("hour 48 boundary leaked or day 3 dropped it: %+v %+v", points[47], points[48])
	}
	if last := points[75]; last.Hour != 720 || last.Reactions != 5 {
		t.Fatalf("day 30 bounds: %+v", last)
	}

	foreign, err := h.creatorPostAge(ctx, "someone", "post", now, 700, 700, 1)
	if err != nil || foreign.Series != nil || foreign.Captured != 0 {
		t.Fatalf("foreign author produced a curve: %+v %v", foreign, err)
	}
	if _, err := pool.Exec(ctx, `
		DELETE FROM reply_count_contributions WHERE source_event_id='inside';
		DELETE FROM jobs;
	`); err != nil {
		t.Fatal(err)
	}
	corrected, err := h.creatorPostAge(ctx, "author", "post", now.Add(5*time.Hour), 700, 700, 1)
	if err != nil || corrected.Series == nil || corrected.Series.Points[0].Replies != 0 || !corrected.Series.Points[1].Covered {
		t.Fatalf("late correction was not applied: %+v %v", corrected, err)
	}
	if _, err := pool.Exec(ctx, `DELETE FROM reaction_events; DELETE FROM zap_receipts;`); err != nil {
		t.Fatal(err)
	}
	archived, err := h.creatorPostAge(ctx, "author", "post", now.Add(8*time.Hour), 2000, 700, 1)
	if err != nil || archived.Captured != 0 || archived.Series == nil ||
		archived.Series.Points[75].Reactions != 5 || archived.Series.Points[0].Sats != 20 {
		t.Fatalf("raw expiration changed the archive: %+v %v", archived, err)
	}
}

func TestCreatorPostAgeSeriesWaitsForCompletedCheckpoints(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "creator age"), "creator_age_new")
	migration, err := os.ReadFile("../../migrations/000164_creator_post_age_series.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{creatorAgeFixture, string(migration)} {
		if _, err := pool.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	h := Handlers{pool: pool}
	start := time.Unix(1000, 0).UTC()
	waiting, err := h.creatorPostAge(ctx, "author", "post", start.Add(79*time.Minute), 700, 0, 1)
	if err != nil || waiting.Series == nil || waiting.Series.CapturedAt != nil || len(waiting.Series.Points) != 0 {
		t.Fatalf("published an immature hour: %+v %v", waiting, err)
	}
	mature, err := h.creatorPostAge(ctx, "author", "post", start.Add(80*time.Minute), 700, 0, 1)
	if err != nil || mature.Series == nil || len(mature.Series.Points) != 1 || mature.Series.Points[0].Covered {
		t.Fatalf("unconfirmed measurements should remain provisional: %+v %v", mature, err)
	}
	next, err := h.creatorPostAge(ctx, "author", "post", start.Add(140*time.Minute), 700, 0, 1)
	if err != nil || next.Series == nil || next.Captured != 1 || len(next.Series.Points) != 2 {
		t.Fatalf("next complete hour was delayed by the refresh interval: %+v %v", next, err)
	}
}
