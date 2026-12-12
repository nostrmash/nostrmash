package api

import (
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCreatorPostAgeAndMilestonesKeepArticleRevisionsDistinct(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "article age"), "article_age")
	setupCreatorAgeFixture(t, pool)
	_, err := pool.Exec(ctx, `
		INSERT INTO events VALUES ('older-edition','author',30023,980,false),('edition','author',30023,1100,false);
		INSERT INTO events VALUES ('older-zap','service',9735,1130,false),('edit-zap','service',9735,1150,false),
		    ('profile-zap','service',9735,1170,false);
		INSERT INTO reaction_events (target_event_id,created_at) VALUES ('older-edition',1120),('older-edition',1200),('edition',1110);
		INSERT INTO zap_receipts VALUES ('older-edition',1130,7,'older-zap'),('edition',1150,30,'edit-zap'),
		    (NULL,1170,500,'profile-zap');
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
