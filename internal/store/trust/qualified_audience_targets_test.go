package trust_test

import (
	"strings"
	"testing"
)

// Use the actual public build and compare both directions with the policy
// predicate still used by the dirty trigger. No prior counts or repair passes.
func TestPublicQualificationTargetAlphabet(t *testing.T) {
	ctx, pool, s := setupTrustStore(t)
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	seed, other, excluded := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	exec("INSERT INTO trust_seeds(pubkey) VALUES ($1)", seed)
	exec("INSERT INTO trust_graph_snapshot(pubkey,min_hops,is_seed,genuine_min_hops) VALUES ($1,0,true,0),($2,1,false,1)", seed, other)
	exec("INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json) VALUES ('contact',$1,100,3,'sig','','{}'::jsonb)", seed)
	exec(`
  INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
  SELECT DISTINCT k,$1,'contact',100,1 FROM (
    SELECT overlay(repeat('0',64) placing chr(code) from pos for 1) k
    FROM generate_series(1,127) code CROSS JOIN generate_series(1,64) pos
    UNION ALL SELECT unnest(ARRAY['',repeat('1',63),repeat('1',65),repeat('1',64)||chr(10),
      repeat('å',32),repeat('2',62)||'ö',repeat('3',63)||'Ф',repeat('４',64),
      repeat('4',60)||'🌱',repeat('f',64),$1::text,$2::text])
  ) all_targets
 `, seed, other)
	exec(`
  INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
  VALUES (repeat('f',64),$1,'contact',100,1),(repeat('d',64),$2,'contact',100,1)
 `, other, excluded)
	p, err := s.AdvancePublicQualification(ctx, "")
	// All zeroes, 15 non-zero digits at each position, all f and other.
	const targets = 1 + 15*64 + 2
	if err != nil || p.Phase != "ready" || p.Voters != 2 || p.Targets != targets || p.Reconciled != 0 {
		t.Fatalf("unexpected build %+v error %v", p, err)
	}
	var delta int
	err = pool.QueryRow(ctx, `
  WITH expected AS (
   SELECT followed_pubkey,count(*) FROM follower_edges
   WHERE follower_pubkey IN ($1,$2) AND follower_pubkey<>followed_pubkey
      AND followed_pubkey COLLATE "C" ~ '^[0-9a-f]{64}$'
   GROUP BY followed_pubkey
  )
  SELECT count(*) FROM (
   (TABLE expected EXCEPT ALL TABLE qualified_audience_counts)
   UNION ALL (TABLE qualified_audience_counts EXCEPT ALL TABLE expected)
  ) diff
 `, seed, other).Scan(&delta)
	if err != nil || delta != 0 {
		t.Fatalf("target differences %d error %v", delta, err)
	}
}
