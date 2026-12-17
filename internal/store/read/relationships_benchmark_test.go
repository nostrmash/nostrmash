package read

import (
	"fmt"
	"testing"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

func BenchmarkFollowEvidencePostgres(b *testing.B) {
	ctx := b.Context()
	pool := dbtest.SetupSchemaPool(b, ctx, dbtest.DatabaseURL(b, "relationship benchmark"), "followevidencebench")
	if err := dbmigrate.Migrate(ctx, pool, "test"); err != nil {
		b.Fatal(err)
	}
	// 10,000 independent authors, retained histories of different lengths,
	// roughly 160,000 edges and one source with 3,000 targets. This fixture
	// models request width and degree skew without claiming full scale.
	statements := []string{
		`INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json)
		 SELECT lpad(to_hex(i*10+v),64,'0'),lpad(to_hex(i),64,'0'),3,v,
		        'benchmark','',jsonb_build_object('tags', CASE WHEN i=10000 THEN (
		             SELECT jsonb_agg(jsonb_build_array('p',lpad(to_hex(j),64,'0')))
		             FROM generate_series(6001,7000) j
		        ) ELSE (
		             SELECT jsonb_agg(jsonb_build_array('p',lpad(to_hex(200000+j),64,'0')))
		             FROM generate_series(1,case when i = 1 then 3000 else i % 30 + 1 end) j
		        ) || CASE WHEN i BETWEEN 6001 AND 6500 THEN jsonb_build_array(jsonb_build_array('p',lpad(to_hex(10000),64,'0')))
		                  ELSE '[]'::jsonb END END)
		 FROM generate_series(1,10000) i, LATERAL generate_series(1,i % 4 + 1) v`,
		`INSERT INTO replaceable_state(pubkey,kind,d_tag,event_id,created_at,derivation_version)
		 SELECT DISTINCT ON(pubkey) pubkey,kind,'',id,created_at,1 FROM events ORDER BY pubkey,created_at DESC`,
		`INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version)
		 SELECT r.pubkey,r.event_id,r.created_at,(SELECT jsonb_agg(tag->1) FROM jsonb_array_elements(e.raw_json->'tags') tag),1
		 FROM replaceable_state r JOIN events e ON e.id = r.event_id`,
		`INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		 SELECT target,pubkey,event_id,created_at,1 FROM contact_lists_latest c CROSS JOIN LATERAL jsonb_array_elements_text(c.contacts_json) target`,
		`ANALYZE events, replaceable_state, contact_lists_latest, follower_edges`,
	}
	for i, stmt := range statements {
		if _, err := pool.Exec(ctx, stmt); err != nil {
			b.Fatalf("prepare fixture step %d: %v", i, err)
		}
	}
	store := New(pool)
	for _, degree := range []string{"same_hub", "distinct_sources"} {
		b.Run(degree, func(b *testing.B) {
			pairs := make([]readmodel.FollowPair, readmodel.MaxFollowEvidencePairs)
			for i := range pairs {
				follower, target := 1, 200000+3000-i
				if degree == "distinct_sources" {
					follower, target = 42+i, 200001
					if i%2 == 0 {
						target += 100
					}
				}
				pairs[i] = readmodel.FollowPair{FollowerPubkey: fmt.Sprintf("%064x", follower), FollowedPubkey: fmt.Sprintf("%064x", target)}
			}
			for b.Loop() {
				evidence, err := store.ReadFollowEvidence(ctx, pairs)
				if err != nil || len(evidence) != len(pairs) {
					b.Fatalf("read returned %d results: %v", len(evidence), err)
				}
				for i, item := range evidence {
					want := "present"
					if degree == "distinct_sources" && i%2 == 0 {
						want = "absent"
					}
					if item.Status != want {
						b.Fatalf("pair %d: status %s reason %s, expected %s", i, item.Status, item.Reason, want)
					}
				}
			}
		})
	}
	b.Run("mutual_at_candidate_cap", func(b *testing.B) {
		pubkey := fmt.Sprintf("%064x", 10000)
		for b.Loop() {
			result, err := store.ReadMutualFollowSnapshot(ctx, pubkey)
			if err != nil || len(result.Pubkeys) != 500 || result.IncompleteReason != "" {
				b.Fatalf("mutual snapshot returned %d results with reason %q: %v", len(result.Pubkeys), result.IncompleteReason, err)
			}
		}
	})
}
