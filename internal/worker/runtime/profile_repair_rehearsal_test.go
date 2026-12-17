//go:build integration_rehearsal

package runtime

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/api"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/trust"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestProfileRepairFullDrain(t *testing.T) {
	const targets = 24615
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "profile repair rehearsal"), "profile_repair")
	derivationbootstrap.MustMigrate(t, ctx, pool, "profile-repair-rehearsal")
	incremental := true
	opts := derivation.HandlersOptions{IncrementalProfilePublicStats: &incremental}
	cfg := config.WorkerProfileStatsSweeperConfig{Enabled: true, Concurrency: 1, Interval: 5 * time.Second, BatchSize: 10}

	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`
		INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json)
		SELECT 'repair-list-'||i,'repair-follower-'||i,3,1,'','','{}'
		FROM generate_series(0,111) i;
		INSERT INTO trust_pubkeys_latest(pubkey,min_hops)
		SELECT 'repair-follower-'||i,1 FROM generate_series(0,110) i;
		INSERT INTO pending_profile_stats_recomputes(pubkey,marked_at)
		VALUES ('repair-empty-unforced',now()-interval '1 hour');
	`)
	// The production cohort measured on 17 December had trusted degree
	// p50/p95/p99/max 1/12/34/109 and 5,210 additional nontrusted edges.
	exec(`
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT 'repair-target-'||i,'repair-follower-'||signer,'repair-list-'||signer,1,1
		FROM (
			SELECT i,(i+edge)%110 AS signer
			FROM generate_series(1,$1::integer) i
			CROSS JOIN LATERAL generate_series(0,CASE
				WHEN i%1000 < 680 THEN 0
				WHEN i%1000 < 920 THEN 3
				WHEN i%1000 < 960 THEN 11
				WHEN i%1000 < 980 THEN 19
				WHEN i%1000 < 998 THEN 33
				ELSE 108 END) edge
			UNION ALL
			SELECT i,111 FROM generate_series(1,$1::integer) i WHERE i%100<23
		) workload
	`, targets)
	size := func() (int64, int64, int64, int64) {
		t.Helper()
		var wal, headers, derived, queue int64
		err := pool.QueryRow(ctx, `
			SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint,
			       pg_total_relation_size('profile_public_stats'),
			       pg_total_relation_size('profile_discovery_stats') + pg_total_relation_size('profile_graph_stats'),
			       pg_total_relation_size('pending_profile_stats_recomputes')
		`).Scan(&wal, &headers, &derived, &queue)
		if err != nil {
			t.Fatal(err)
		}
		return wal, headers, derived, queue
	}
	// Use steady, unaffected foreground targets so both workload phases
	// execute the same query and JSON encoding paths. Track route tails
	// independently. This is an in-process request, without network jitter.
	exec(`
		INSERT INTO events(id,pubkey,kind,created_at,sig,content,raw_json)
		VALUES (repeat('e',64),repeat('f',64),1,1,'','','{"kind":1}'),
		       (repeat('d',64),repeat('f',64),0,1,'','','{"kind":0}');
		INSERT INTO profiles_latest(pubkey,metadata_event_id,metadata_created_at,profile_json,derivation_version)
		VALUES (repeat('f',64),repeat('d',64),1,'{"name":"repair-foreground"}',1);
	`)
	foreground, err := api.NewHandlers(store.NewPostgresStore(pool), 10)
	if err != nil {
		t.Fatal(err)
	}
	server := http.NewServeMux()
	server.HandleFunc("GET /events/{id}", foreground.GetEventByID)
	server.HandleFunc("GET /profiles/{pubkey}", foreground.GetProfileByPubkey)
	paths := []string{
		"/events/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
		"/profiles/ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
	}
	type routeSamples [2][]int64
	timedReads := func(readCtx context.Context) routeSamples {
		var samples routeSamples
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		route := 0
		for {
			select {
			case <-readCtx.Done():
				return samples
			case <-ticker.C:
				req := httptest.NewRequestWithContext(readCtx, "GET", paths[route], nil)
				resp := httptest.NewRecorder()
				start := time.Now()
				server.ServeHTTP(resp, req)
				elapsed := time.Since(start).Microseconds()
				if resp.Code != http.StatusOK {
					if readCtx.Err() == nil {
						t.Errorf("foreground route %s status=%d body=%s", paths[route][:8], resp.Code, resp.Body)
					}
				} else {
					samples[route] = append(samples[route], elapsed)
				}
				route = 1 - route
			}
		}
	}
	latency := func(label string, samples []int64) (int64, int64) {
		t.Helper()
		if len(samples) < 500 {
			t.Fatalf("too few latency samples for %s: %d", label, len(samples))
		}
		slices.Sort(samples)
		p95, p99 := samples[(len(samples)-1)*95/100], samples[(len(samples)-1)*99/100]
		t.Logf("%s samples=%d p95_us=%d p99_us=%d", label, len(samples), p95, p99)
		return p95, p99
	}
	control := func() routeSamples {
		controlCtx, cancel := context.WithTimeout(ctx, 40*time.Second)
		defer cancel()
		return timedReads(controlCtx)
	}
	controlBefore := control()

	walBefore, headersBefore, derivedBefore, queueBefore := size()
	started := time.Now()
	policy := trust.TrustedFollowerPolicy{MaxHops: 3}
	recount := func() {
		t.Helper()
		if err := trust.RecountTrustedFollowerCounts(ctx, pool, policy); err != nil {
			t.Fatal(err)
		}
	}
	recount()
	h := derivation.NewHandlersWithOptions(pool, opts)
	if deleted, err := h.PurgeProjectionlessPending(ctx, 5000); err != nil || deleted != 1 {
		t.Fatalf("ordinary grooming deleted=%d err=%v", deleted, err)
	}

	// Model an interrupted worker's still-leased token without waiting out
	// the five-minute production lease. The actual restart reclaims it.
	exec(`UPDATE pending_profile_stats_recomputes SET claimed_at=now(), claim_token=gen_random_uuid()
		WHERE pubkey='repair-target-24615'`)
	var initialMark time.Time
	if err := pool.QueryRow(ctx, `SELECT marked_at FROM pending_profile_stats_recomputes
		WHERE pubkey='repair-target-24615'`).Scan(&initialMark); err != nil {
		t.Fatal(err)
	}

	readCtx, stopReads := context.WithCancel(ctx)
	defer stopReads()
	samples := make(chan routeSamples, 1)
	go func() { samples <- timedReads(readCtx) }()

	startWorker := func(handlers *derivation.Handlers) func() {
		workerCtx, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			RunProfileStatsSweeperLoop(workerCtx, slog.Default(), handlers, cfg, 0)
		}()
		return func() {
			stop()
			<-done
		}
	}
	stop := startWorker(h)
	defer func() { stop() }()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var interrupted, changed bool
	for {
		select {
		case <-ctx.Done():
			t.Fatal("repair cohort did not drain:", ctx.Err())
		case <-ticker.C:
		}
		var depth int
		var age float64
		if err := pool.QueryRow(ctx, `SELECT count(*), coalesce(extract(epoch from now()-min(marked_at)),0)
			FROM pending_profile_stats_recomputes`).Scan(&depth, &age); err != nil {
			t.Fatal(err)
		}
		t.Logf("queue elapsed_ms=%d depth=%d oldest_s=%.3f", time.Since(started).Milliseconds(), depth, age)
		if !changed && depth < targets-100 {
			exec(`INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
				VALUES ('repair-target-24615','repair-follower-110','repair-list-110',1,1)`)
			recount()
			var mark time.Time
			if err := pool.QueryRow(ctx, `SELECT marked_at FROM pending_profile_stats_recomputes
				WHERE pubkey='repair-target-24615' AND claim_token IS NOT NULL`).Scan(&mark); err != nil || !mark.After(initialMark) {
				t.Fatalf("claimed repair was not re-marked: %v %v", mark, err)
			}
			changed = true
		}
		if !interrupted && changed && depth < targets-250 {
			stop()
			exec(`UPDATE pending_profile_stats_recomputes SET claimed_at=now()-interval '6 minutes'
				WHERE pubkey='repair-target-24615' AND claim_token IS NOT NULL`)
			stop = startWorker(derivation.NewHandlersWithOptions(pool, opts))
			interrupted = true
			t.Log("worker interrupted and restarted")
		}
		if depth == 0 {
			break
		}
	}
	if !interrupted {
		t.Fatal("restart path did not run")
	}
	drain := time.Since(started)
	stop()
	stopReads()
	underRepair := <-samples
	recount()
	recount()
	var pending, expected, actual, mismatch int
	if err := pool.QueryRow(ctx, `
		WITH graph AS (
			SELECT followed_pubkey AS pubkey,count(*) AS followers,
			       count(*) FILTER(WHERE t.min_hops<=3) AS trusted
			FROM follower_edges f LEFT JOIN trust_pubkeys_latest t ON t.pubkey=f.follower_pubkey
			GROUP BY followed_pubkey
		)
		SELECT (SELECT count(*) FROM pending_profile_stats_recomputes),
		       count(g.pubkey),count(p.pubkey),
		       count(*) FILTER(WHERE g.followers IS DISTINCT FROM p.follower_count
		                       OR g.trusted IS DISTINCT FROM p.trusted_follower_count)
		FROM graph g FULL JOIN profile_public_stats p USING(pubkey)
	`).Scan(&pending, &expected, &actual, &mismatch); err != nil || expected != targets || actual != targets || pending != 0 || mismatch != 0 {
		t.Fatalf("expected=%d actual=%d pending=%d mismatch=%d err=%v", expected, actual, pending, mismatch, err)
	}
	walAfter, headersAfter, derivedAfter, queueAfter := size()
	t.Logf("repair drained=%d drain_ms=%d wal_bytes=%d header_bytes=%d discovery_graph_bytes=%d queue_allocation_delta=%d",
		targets, drain.Milliseconds(), walAfter-walBefore, headersAfter-headersBefore, derivedAfter-derivedBefore, queueAfter-queueBefore)
	controlAfter := control()
	for i, name := range []string{"event_read", "profile_read"} {
		beforeP95, beforeP99 := latency(name+"_control_before", controlBefore[i])
		afterP95, afterP99 := latency(name+"_control_after", controlAfter[i])
		controlP95, controlP99 := (beforeP95+afterP95)/2, (beforeP99+afterP99)/2
		repairP95, repairP99 := latency(name+"_under_repair", underRepair[i])
		if repairP95*100 > controlP95*105 || repairP99*100 > controlP99*110 {
			t.Errorf("%s exceeds established foreground latency gates: control p95/p99 %d/%d vs repair %d/%d us",
				name, controlP95, controlP99, repairP95, repairP99)
		}
	}
}
