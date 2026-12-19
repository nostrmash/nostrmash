package trust

import (
	"slices"
	"testing"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func TestCompactRankingBinaryShadowMatchesLegacy(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "binary compact ranking"), "compact_graph_shadow")
	if err := dbmigrate.Migrate(ctx, pool, "compact-graph-shadow"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO binary_graph_control(mirror_enabled) VALUES(true);
		INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
		SELECT repeat(e,64),repeat(s,32),1,3,'','','{}'::jsonb
		FROM (VALUES ('a','20'),('b','09'),('c','00')) AS x(e,s);
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT repeat(t,32),repeat(f,32),repeat(e,64),1,1
		FROM (VALUES ('09','20','a'),('00','20','a'),('20','09','b'),('ff','00','c')) AS edges(t,f,e)
	`); err != nil {
		t.Fatal(err)
	}
	old, err := loadCompactGraphFromPostgres(ctx, pool)
	if err != nil {
		t.Fatal(err)
	}
	shadow, err := loadCompactGraph(ctx, pool, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, uniform := range []bool{false, true} {
		teleport := map[string]float64{old.pubkeys[0]: .6, old.pubkeys[1]: .4}
		want, err := rankCompactGraph(ctx, old, teleport, uniform, .85, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, err := rankCompactGraph(ctx, shadow, teleport, uniform, .85, nil)
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("binary PageRank: got %+v want %+v (%v)", got, want, err)
		}
	}
}
