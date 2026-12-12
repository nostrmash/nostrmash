package api

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorCohortRanksCompletePopulationAndPreservesPaging(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "creator cohorts"), "creator_cohort")
	_, err := pool.Exec(ctx, `
		CREATE TABLE events (id text PRIMARY KEY, pubkey text, kind integer, created_at bigint, compact_reply boolean NOT NULL DEFAULT false);
		CREATE TABLE thread_edges(child_event_id text);
		CREATE TABLE note_discovery_stats(event_id text PRIMARY KEY, has_video boolean, has_image boolean, has_link boolean);
		INSERT INTO events VALUES ('focal','creator',1,10000000,false),('reply','creator',1,9999995,false),
		    ('other','someone',1,9999995,false),('image','creator',1,9999995,false),('old','creator',1,1000,false);
		INSERT INTO thread_edges VALUES ('reply');
		INSERT INTO note_discovery_stats VALUES ('image', false, true, false);
		INSERT INTO events SELECT lpad(to_hex(n),64,'0'), 'creator', 1, 9999990-n,false FROM generate_series(1,14) n;
	`)
	if err != nil {
		t.Fatal(err)
	}
	migration, err := os.ReadFile("../../migrations/000163_creator_milestones.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(migration)); err != nil {
		t.Fatal(err)
	}
	_, err = pool.Exec(ctx, `
		INSERT INTO creator_event_milestones
		    SELECT lpad(to_hex(n),64,'0'), 24, n<=12, to_timestamp(10010000), n, n*2, 0, 0, 0
		    FROM generate_series(1,13) n;
		INSERT INTO creator_event_milestones VALUES
		    ('focal',24,true,to_timestamp(10010000),20,40,0,0,0),
		    ('image',24,true,to_timestamp(10010000),80,160,0,0,0),
		    ('other',24,true,to_timestamp(10010000),90,180,0,0,0),
		    ('reply',24,true,to_timestamp(10010000),999,999,0,0,0),
		    ('old',24,true,to_timestamp(10010000),999,999,0,0,0);
	`)
	if err != nil {
		t.Fatal(err)
	}

	h := Handlers{pool: pool}
	query := cohortQuery{Pubkey: "creator", Event: "focal", Hours: 24, Metric: "replies", Format: "same"}
	now := time.Unix(10015000, 0).UTC()
	first, err := h.creatorCohort(ctx, cohortCursor{Scope: query, AsOf: now.Unix()}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if first.Eligible != 12 || first.Excluded != 2 || first.SubjectValue == nil || *first.SubjectValue != 20 ||
		first.Median == nil || *first.Median != 6.5 || *first.Lower != 3.75 || *first.Upper != 9.25 ||
		len(first.Items) != 5 || first.Items[0].Value != 12 || first.Items[4].Value != 8 {
		t.Fatalf("unexpected first cohort page: %+v", first)
	}
	cursor, ok := readCohortCursor(first.NextCursor, query, now)
	if !ok {
		t.Fatal("returned cursor failed to parse")
	}
	second, err := h.creatorCohort(ctx, cursor, 5)
	if err != nil || len(second.Items) != 5 || second.Items[0].Value != 7 || second.Eligible != 12 {
		t.Fatalf("unexpected next page: %+v %v", second, err)
	}

	query.Format = "all"
	if _, ok := readCohortCursor(first.NextCursor, query, now); ok {
		t.Fatal("cursor was accepted for a different cohort")
	}
	mixed, err := h.creatorCohort(ctx, cohortCursor{Scope: query, AsOf: now.Unix()}, 5)
	if err != nil || mixed.Eligible != 13 || mixed.Items[0].Value != 80 {
		t.Fatalf("unexpected cross-format cohort: %+v %v", mixed, err)
	}
	query.Pubkey = strings.Repeat("a", 64)
	if _, err := h.creatorCohort(ctx, cohortCursor{Scope: query, AsOf: now.Unix()}, 5); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("foreign subject did not return not found: %v", err)
	}
}
