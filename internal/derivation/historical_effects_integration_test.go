package derivation_test

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/btcsuite/btcd/btcec/v2"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestHistoricalEffectShadowAcrossLanes(t *testing.T) {
	t.Run("shadow", func(t *testing.T) { testHistoricalEffectAcrossLanes(t, false) })
	t.Run("disposable authority", func(t *testing.T) { testHistoricalEffectAcrossLanes(t, true) })
}

func testHistoricalEffectAcrossLanes(t *testing.T, authoritative bool) {
	t.Helper()
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "historical-effect-test")
	s := store.NewPostgresStore(pool)
	h := derivation.NewHandlers(pool)
	now := time.Now().UTC()
	day := now.Truncate(24*time.Hour).AddDate(0, 0, -2)
	d := day.Format(time.DateOnly)
	key, _ := btcec.PrivKeyFromBytes([]byte{22})
	ev := signedHistoryEvent(t, key, 0, day.Add(time.Hour), now, `{"name":"shared"}`)
	if _, err := pool.Exec(ctx, `
		INSERT INTO historical_effect_scope(epoch,first_day,filter_version,derivation_version,closed_through,authority_from)
		VALUES('shadow-test',$1::date,'fixture',1,$1::date-1,CASE WHEN $2 THEN $1::date END)
	`, d, authoritative); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "SELECT historical_open_day($1::date)", d); err != nil {
		t.Fatal(err)
	}

	// Run both admission lanes against the same signed ID. Ingestion uses
	// the normal event insert, provenance and durable bundle in one tx.
	errs := make(chan error, 2)
	var group sync.WaitGroup
	group.Add(2)
	go func() {
		defer group.Done()
		_, err := s.RecordKindCensus(ctx, ev.ID, ev.Pubkey, ev.Kind, ev.CreatedAt)
		errs <- err
	}()
	go func() {
		defer group.Done()
		errs <- s.InsertCanonicalEvent(ctx, ev, nil, "wss://relay.fixture", now)
	}()
	group.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	var pending, union int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE attribute_applied_at IS NULL AND stored_at IS NOT NULL),
		       count(*) FILTER (WHERE kind_applied_at IS NOT NULL AND census_at IS NOT NULL)
		FROM historical_effects`).Scan(&pending, &union); err != nil || pending != 1 || union != 1 {
		t.Fatalf("stored obligation=%d census union=%d err=%v", pending, union, err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO event_tags(event_id,tag_name,tag_index,value_index,value)
		VALUES($1,'client',0,0,'history-fixture') ON CONFLICT DO NOTHING
	`, ev.ID); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err := h.ProjectEventAttributes(ctx, ev.ID); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(ctx, "DELETE FROM events WHERE id=$1", ev.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.InsertCanonicalEvent(ctx, ev, nil, "wss://relay.fixture", now); err != nil {
		t.Fatal(err)
	}
	if err := h.ProjectEventAttributes(ctx, ev.ID); err != nil {
		t.Fatal(err)
	}
	assertHistoryShadowCounts(t, pool.QueryRow(ctx, `
		SELECT (SELECT sum(events) FROM historical_kind_totals),
		       (SELECT sum(author_days) FROM historical_kind_totals),
		       (SELECT sum(events) FROM historical_attribute_totals)
	`).Scan)
	var oldVersion int
	if err := pool.QueryRow(ctx, "SELECT attribute_version FROM historical_effects WHERE event_key=historical_exact_key($1)", ev.ID).Scan(&oldVersion); err != nil {
		t.Fatal(err)
	}
	for _, want := range []bool{true, false} {
		var applied bool
		err := pool.QueryRow(ctx, "SELECT historical_correct_attributes($1,$2::date,$3,$4,'corrected','',false,false)",
			ev.ID, d, oldVersion, oldVersion+1).Scan(&applied)
		if err != nil || applied != want {
			t.Fatalf("correction applied=%v, want %v err=%v", applied, want, err)
		}
	}
	var oldClients, newClients int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FILTER(WHERE client<>'corrected'),count(*) FILTER(WHERE client='corrected')
		FROM historical_client_members`).Scan(&oldClients, &newClients); err != nil || oldClients != 0 || newClients != 1 {
		t.Fatalf("attribute membership after correction: old=%d new=%d err=%v", oldClients, newClients, err)
	}
	if authoritative {
		assertHistoryShadowCounts(t, pool.QueryRow(ctx, `
			SELECT (SELECT sum(event_count) FROM kind_activity_daily),
			       (SELECT sum(unique_authors) FROM kind_activity_daily),
			       (SELECT sum(event_count) FROM client_daily WHERE client='corrected')
		`).Scan)
		earlier := day.AddDate(0, 0, -40)
		event := signedHistoryEvent(t, key, 0, earlier, now, `{"name":"old replay"}`)
		inserted, err := s.RecordKindCensus(ctx, event.ID, event.Pubkey, event.Kind, event.CreatedAt)
		if err != nil || inserted {
			t.Fatalf("earlier census effect admitted=%v, err=%v", inserted, err)
		}
		if err := insertEvents(t, ctx, s, event); err != nil {
			t.Fatal(err)
		}
		if err := h.ProjectEventAttributes(ctx, event.ID); err != nil {
			t.Fatal(err)
		}
		var canonical, historical bool
		err = pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM event_attributes WHERE event_id=$1),
		    EXISTS(SELECT FROM kind_activity_daily WHERE day=$2::date)`, event.ID, earlier.Format(time.DateOnly)).Scan(&canonical, &historical)
		if err != nil || !canonical || historical {
			t.Fatalf("old replay current projection=%v historical effect=%v err=%v", canonical, historical, err)
		}
		// A partial restore with authoritative days and a missing scope
		// must never silently resume the legacy incrementers.
		if _, err := pool.Exec(ctx, "DELETE FROM historical_effect_scope"); err != nil {
			t.Fatal(err)
		}
		newEvent := signedHistoryEvent(t, key, 0, day.Add(2*time.Hour), now, `{"name":"incomplete restore"}`)
		if inserted, err := s.RecordKindCensus(ctx, newEvent.ID, newEvent.Pubkey, newEvent.Kind, newEvent.CreatedAt); err != nil || inserted {
			t.Fatalf("partial restore admitted an effect: inserted=%v err=%v", inserted, err)
		}
		if err := insertEvents(t, ctx, s, newEvent); err != nil {
			t.Fatal(err)
		}
		if err := h.ProjectEventAttributes(ctx, newEvent.ID); err != nil {
			t.Fatal(err)
		}
		assertHistoryShadowCounts(t, pool.QueryRow(ctx, `
			SELECT (SELECT sum(event_count) FROM kind_activity_daily),
			       (SELECT sum(unique_authors) FROM kind_activity_daily),
			       (SELECT sum(event_count) FROM client_daily)
		`).Scan)
	}
}

func assertHistoryShadowCounts(t *testing.T, scan func(...any) error) {
	t.Helper()
	var events, authorDays, attributes int
	if err := scan(&events, &authorDays, &attributes); err != nil || events != 1 || authorDays != 1 || attributes != 1 {
		t.Fatalf("shadow events=%d author-days=%d attribute events=%d err=%v", events, authorDays, attributes, err)
	}
}

func TestHistoricalSealDrainsThenRejectsReplayAfterEvidenceExpiry(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "historical-closure-test")
	old := time.Now().UTC().AddDate(0, 0, -40).Truncate(24 * time.Hour)
	d := old.Format(time.DateOnly)
	key, _ := btcec.PrivKeyFromBytes([]byte{23})
	ev := signedHistoryEvent(t, key, 0, old, time.Now(), `{"name":"late"}`)

	steps := []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO historical_effect_scope(epoch,first_day,filter_version,derivation_version,closed_through,prune_sealed)
		  VALUES('shadow-test',$1::date,'fixture',1,$1::date-1,true)`, []any{d}},
		{`INSERT INTO historical_effect_days(day,epoch) VALUES($1::date,'shadow-test')`, []any{d}},
		// Represents a durable obligation accepted before the day became
		// ineligible to admit new effects.
		{`INSERT INTO historical_effects(event_key,day,kind,author,stored_at)
		  VALUES(historical_exact_key($1),$2::date,0,$3,$2::date)`, []any{ev.ID, d, ev.Pubkey}},
	}
	for _, step := range steps {
		if _, err := pool.Exec(ctx, step.sql, step.args...); err != nil {
			t.Fatal(err)
		}
	}
	seal := func(want string) {
		t.Helper()
		var result string
		if err := pool.QueryRow(ctx, "SELECT historical_seal_next()").Scan(&result); err != nil || result != want {
			t.Fatalf("historical seal=%q want %q err=%v", result, want, err)
		}
	}
	seal("pending")
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, "SELECT historical_apply_kind($1,$2::date,'stored')", ev.ID, d); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	seal("pending")
	if _, err := pool.Exec(ctx, `
		SELECT historical_apply_kind($1,$2::date,'stored'),
		       historical_apply_attributes($1,$2::date,1,'fixture','',false,false)
	`, ev.ID, d); err != nil {
		t.Fatal(err)
	}
	var removed int
	if err := pool.QueryRow(ctx, "SELECT historical_prune_sealed($1::date,1)", d).Scan(&removed); err != nil || removed != 0 {
		t.Fatalf("open day cleanup=%d err=%v", removed, err)
	}
	seal("sealed")
	if err := pool.QueryRow(ctx, "SELECT historical_prune_sealed($1::date,1)", d).Scan(&removed); err != nil || removed != 1 {
		t.Fatalf("sealed cleanup=%d err=%v", removed, err)
	}
	if err := pool.QueryRow(ctx, "SELECT historical_prune_sealed($1::date,1)", d).Scan(&removed); err != nil || removed != 2 {
		t.Fatalf("sealed membership cleanup=%d err=%v", removed, err)
	}
	if err := pool.QueryRow(ctx, "SELECT historical_prune_sealed($1::date,1)", d).Scan(&removed); err != nil || removed != 0 {
		t.Fatalf("terminal cleanup=%d err=%v", removed, err)
	}
	for _, id := range []string{ev.ID, fmt.Sprintf("%064x", 31)} {
		var admission string
		if err := pool.QueryRow(ctx, "SELECT historical_admit($1,$2::date,0,$3,'census')", id, d, ev.Pubkey).Scan(&admission); err != nil || admission != "late" {
			t.Fatalf("sealed admission=%q err=%v", admission, err)
		}
	}
	assertHistoryShadowCounts(t, pool.QueryRow(ctx, `
		SELECT (SELECT sum(events) FROM historical_kind_totals),
		       (SELECT sum(author_days) FROM historical_kind_totals),
		       (SELECT sum(events) FROM historical_attribute_totals)
	`).Scan)
	var reason string
	if err := pool.QueryRow(ctx, "SELECT partial_reason FROM historical_effect_days WHERE day=$1::date", d).Scan(&reason); err != nil || reason != "unverified_admission_scope" {
		t.Fatalf("sealed reason=%q err=%v", reason, err)
	}
}
