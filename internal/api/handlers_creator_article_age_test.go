package api

import (
	"os"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorPostAgeAndMilestonesKeepArticleRevisionsDistinct(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "article age"), "article_age")
	if _, err := pool.Exec(ctx, creatorAgeFixture); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"000163_creator_milestones.sql", "000164_creator_post_age_series.sql"} {
		migration, err := os.ReadFile("../../migrations/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, string(migration)); err != nil {
			t.Fatal(err)
		}
	}
	_, err := pool.Exec(ctx, `
		INSERT INTO events VALUES ('older-edition','author',30023,980,false),('edition','author',30023,1100,false);
		INSERT INTO reaction_events VALUES ('older-edition',1120),('older-edition',1200),('edition',1110);
		INSERT INTO zap_receipts VALUES ('older-edition',1130,7),('edition',1150,30),(NULL,1170,500);
	`)
	if err != nil {
		t.Fatal(err)
	}
	h := Handlers{pool: pool}
	now := time.Unix(700000, 0).UTC()
	warm, err := h.creatorPostAge(ctx, "author", "", now, 700, 700, 30023)
	if err != nil || warm.Captured != 2 {
		t.Fatalf("article warm capture failed: %+v %v", warm, err)
	}
	curve, err := h.creatorPostAge(ctx, "author", "edition", now, 700, 700, 30023)
	if err != nil || curve.Series == nil || curve.Series.Format != "article" || len(curve.Series.Points) == 0 || len(curve.Peers) != 0 ||
		curve.Series.Points[0].Reactions != 1 || curve.Series.Points[0].Sats != 30 {
		t.Fatalf("revision curve included unrelated engagement: %+v %v", curve, err)
	}
	milestones, err := h.creatorMilestones(ctx, "author", "edition", now, 700, 700, 30023)
	if err != nil || len(milestones) < 3 || milestones[0].EventID != "edition" ||
		milestones[0].Hours != 1 || milestones[0].Reactions != 1 || milestones[0].Sats != 30 {
		t.Fatalf("revision milestones failed: %+v %v", milestones, err)
	}
	notes, err := h.creatorPostAge(ctx, "author", "edition", now, 700, 700, 1)
	if err != nil || notes.Series != nil {
		t.Fatalf("article leaked into the default note scope: %+v %v", notes, err)
	}
}
