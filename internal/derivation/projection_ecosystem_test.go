package derivation_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestProjectEventAttributesAndProfileFields(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	handlers := derivation.NewHandlers(pool)
	pgStore := store.NewPostgresStore(pool)
	base := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	author := strings.Repeat("ab", 32)

	note := newEventForTest("attr_note", author, base.Unix(), 1, [][]string{
		{"client", "Damus"},
		{"expiration", "1893456000"},
		{"content-warning", "spoilers"},
		{"proxy", "https://example.social/n/1", "activitypub"},
		{"k", "1"},
		{"subject", "Hello"},
		{"L", "ISO-639-1"},
		{"l", "en", "ISO-639-1"},
		{"emoji", "wave", "https://cdn.example/wave.png"},
		{"e", "attr_note", "wss://relay.example.com"},
	}, "hello", base)
	profile := newEventForTest("attr_profile", author, base.Unix(), 0, [][]string{
		{"i", "github:nostrmash", "proof"},
	}, `{"name":"Ada","nip05":"ada@example.com","lud16":"ada@getalby.com","about":"hi","picture":"https://cdn.example/a.png","bot":false}`, base)
	if err := insertEvents(t, ctx, pgStore, note, profile); err != nil {
		t.Fatal(err)
	}
	if err := handlers.ProjectEventAttributes(ctx, note.ID); err != nil {
		t.Fatalf("attributes: %v", err)
	}
	if err := handlers.ProjectEventAttributes(ctx, note.ID); err != nil {
		t.Fatalf("replayed attributes: %v", err)
	}
	for range 2 {
		if err := handlers.ProjectEventAttributes(ctx, profile.ID); err != nil {
			t.Fatalf("profile attributes: %v", err)
		}
	}
	var noteClaim, profileClaim, otherProfileClaim bool
	if err := pool.QueryRow(ctx, `
		SELECT EXISTS(SELECT 1 FROM applied_stat_deltas WHERE event_id=$1 AND projection='tag_enrichment'),
		       EXISTS(SELECT 1 FROM applied_stat_deltas WHERE event_id=$2 AND projection='tag_enrichment'),
		       EXISTS(SELECT 1 FROM applied_stat_deltas WHERE event_id=$2 AND projection='event_attribute_daily')
	`, note.ID, profile.ID).Scan(&noteClaim, &profileClaim, &otherProfileClaim); err != nil ||
		!noteClaim || profileClaim || !otherProfileClaim {
		t.Fatalf("claim presence note=%t empty profile=%t normal profile=%t err=%v",
			noteClaim, profileClaim, otherProfileClaim, err)
	}
	var labels, emoji, hints int
	if err := pool.QueryRow(ctx, `
		SELECT (SELECT sum(label_count) FROM labels_daily),
		       (SELECT sum(count) FROM custom_emoji_daily),
		       (SELECT sum(hint_count) FROM relay_hint_daily)
	`).Scan(&labels, &emoji, &hints); err != nil || labels != 1 || emoji != 1 || hints != 1 {
		t.Fatalf("replayed enrichment totals: labels=%d emoji=%d hints=%d err=%v", labels, emoji, hints, err)
	}
	var client, protocol string
	var warning bool
	if err := pool.QueryRow(ctx, `
		SELECT client, proxy_protocol, content_warning FROM event_attributes WHERE event_id = $1
	`, note.ID).Scan(&client, &protocol, &warning); err != nil {
		t.Fatal(err)
	}
	if client != "Damus" || protocol != "activitypub" || !warning {
		t.Fatalf("attributes client=%s protocol=%s warning=%v", client, protocol, warning)
	}
	var subject string
	var words int
	if err := pool.QueryRow(ctx, `SELECT subject, word_count FROM event_attributes WHERE event_id = $1`, note.ID).Scan(&subject, &words); err != nil || subject != "Hello" || words != 1 {
		t.Fatalf("subject=%s words=%d err=%v", subject, words, err)
	}
	var labelCount int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM event_labels WHERE event_id = $1`, note.ID).Scan(&labelCount); err != nil || labelCount != 1 {
		t.Fatalf("labels=%d err=%v", labelCount, err)
	}
	var count int64
	if err := pool.QueryRow(ctx, `SELECT event_count FROM client_daily WHERE client = 'Damus'`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("client daily count=%d err=%v", count, err)
	}

	if err := handlers.ProjectProfileFields(ctx, profile.ID); err != nil {
		t.Fatalf("profile fields: %v", err)
	}
	var domain, status string
	var score int
	if err := pool.QueryRow(ctx, `
		SELECT f.nip05_domain, f.completeness_score, v.status
		FROM profile_fields f
		JOIN nip05_verifications v ON v.pubkey = f.pubkey
		WHERE f.pubkey = $1
	`, author).Scan(&domain, &score, &status); err != nil {
		t.Fatal(err)
	}
	if domain != "example.com" || status != "pending" || score < 4 {
		t.Fatalf("identity domain=%s status=%s score=%d", domain, status, score)
	}
	var platform string
	if err := pool.QueryRow(ctx, `SELECT platform FROM profile_external_identities WHERE pubkey = $1`, author).Scan(&platform); err != nil || platform != "github" {
		t.Fatalf("platform=%s err=%v", platform, err)
	}
	if _, err := pool.Exec(ctx, "UPDATE nip05_verifications SET status='verified', checked_at=now() WHERE pubkey=$1", author); err != nil {
		t.Fatal(err)
	}
	replacement := newEventForTest("attr_profile_next", author, base.Unix()+1, 0, nil,
		`{"name":"Ada","nip05":"ada@new.example"}`, base.Add(time.Second))
	if err := insertEvents(t, ctx, pgStore, replacement); err != nil {
		t.Fatal(err)
	}
	if err := handlers.ProjectProfileFields(ctx, replacement.ID); err != nil {
		t.Fatal(err)
	}
	var checked bool
	if err := pool.QueryRow(ctx, "SELECT nip05, status, checked_at IS NOT NULL FROM nip05_verifications WHERE pubkey=$1", author).
		Scan(&domain, &status, &checked); err != nil || domain != "ada@new.example" || status != "pending" || checked {
		t.Fatalf("replacement proof = %q, %q, checked=%t, err=%v", domain, status, checked, err)
	}
}

func TestProfileFieldsUseSameWinnerAsCanonicalMetadata(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	handlers := derivation.NewHandlers(pool)
	pgStore := store.NewPostgresStore(pool)
	now := time.Now().UTC()
	author := strings.Repeat("ab", 32)
	winner := newEventForTest("profile-b", author, now.Unix(), 0, [][]string{{"i", "github:winner"}},
		`{"name":"winner","nip05":"winner@example.org"}`, now)
	tied := newEventForTest("profile-a", author, now.Unix(), 0, [][]string{{"i", "github:tied"}},
		`{"name":"tied","nip05":"tied@example.org"}`, now)
	deleted := newEventForTest("profile-z", author, now.Unix()+1, 0, [][]string{{"i", "github:deleted"}},
		`{"name":"deleted","nip05":"deleted@example.org"}`, now)
	if err := insertEvents(t, ctx, pgStore, winner, tied, deleted); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO deletion_events (event_id, deleter_pubkey, target_event_id, created_at, derivation_version)
		VALUES ('profile-tombstone', $1, $2, $3, 1)
	`, author, deleted.ID, now.Unix()+2); err != nil {
		t.Fatal(err)
	}
	assertProjection := func(event, expectedName string) {
		t.Helper()
		if err := handlers.ProjectProfilesLatest(ctx, winner.ID); err != nil {
			t.Fatal(err)
		}
		if err := handlers.ProjectProfileFields(ctx, winner.ID); err != nil {
			t.Fatal(err)
		}
		var metadata, name, nip05, identity string
		if err := pool.QueryRow(ctx, `
			SELECT p.metadata_event_id, f.name, n.nip05, i.identity
			FROM profiles_latest p JOIN profile_fields f USING (pubkey)
			JOIN nip05_verifications n USING (pubkey)
			JOIN profile_external_identities i USING (pubkey) WHERE p.pubkey=$1
		`, author).Scan(&metadata, &name, &nip05, &identity); err != nil ||
			metadata != event || name != expectedName || identity != expectedName || nip05 != expectedName+"@example.org" {
			t.Fatalf("canonical=%q fields=%q verification=%q identity=%q err=%v", metadata, name, nip05, identity, err)
		}
	}
	// With no canonical row, the lower ID wins the tie and the newer
	// tombstoned event is skipped. A committed canonical row takes priority.
	assertProjection(tied.ID, "tied")
	for _, step := range []struct{ event, name string }{{winner.ID, "winner"}, {tied.ID, "tied"}} {
		if err := handlers.UpdateReplaceableState(ctx, step.event); err != nil {
			t.Fatal(err)
		}
		assertProjection(step.event, step.name)
	}

	// A delayed repair must wait for the same coordinate lock as the winner
	// writer, then take all fields from the replacement committed under it.
	replacement := newEventForTest("profile-next", author, now.Unix()+2, 0,
		[][]string{{"i", "github:next"}}, `{"name":"next","nip05":"next@example.org"}`, now)
	if err := insertEvents(t, ctx, pgStore, replacement); err != nil {
		t.Fatal(err)
	}
	lockCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := pool.Begin(lockCtx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(lockCtx, `SELECT relay_intel_lock_coordinate($1, 0, '')`, author); err != nil {
		t.Fatal(err)
	}
	var blocker int32
	if err := tx.QueryRow(lockCtx, "SELECT pg_backend_pid()").Scan(&blocker); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- handlers.ProjectProfileFields(lockCtx, winner.ID) }()
	for {
		var waiting bool
		if err := pool.QueryRow(lockCtx, `
			SELECT EXISTS (SELECT 1 FROM pg_locks
			WHERE locktype='advisory' AND NOT granted AND $1=ANY(pg_blocking_pids(pid)))
		`, blocker).Scan(&waiting); err != nil {
			t.Fatalf("profile repair did not wait for the canonical writer: %v", err)
		}
		if waiting {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("profile repair completed before the canonical writer: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
	}
	if _, err := tx.Exec(lockCtx, `
		UPDATE replaceable_state SET event_id=$2, created_at=$3 WHERE pubkey=$1 AND kind=0 AND d_tag=''
	`, author, replacement.ID, now.Unix()+2); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(lockCtx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var name string
	if err := pool.QueryRow(ctx, "SELECT name FROM profile_fields WHERE pubkey=$1", author).Scan(&name); err != nil || name != "next" {
		t.Fatalf("waiting repair read a stale winner: %q, %v", name, err)
	}
	assertProjection(replacement.ID, "next")
}

func TestProfileExternalIdentitiesReconcileOnlyChangedRows(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "profile-external-identity-reconciliation")
	handlers := derivation.NewHandlers(pool)
	pgStore := store.NewPostgresStore(pool)
	author := strings.Repeat("ab", 32)
	now := time.Now().UTC()
	longPlatform := strings.Repeat("x", 32)
	apply := func(id string, offset int64, tags [][]string) {
		t.Helper()
		event := newEventForTest(id, author, now.Unix()+offset, 0, tags, `{"name":"fixture"}`, now)
		if err := insertEvents(t, ctx, pgStore, event); err != nil {
			t.Fatal(err)
		}
		if err := handlers.UpdateReplaceableState(ctx, event.ID); err != nil {
			t.Fatal(err)
		}
		if err := handlers.ProjectProfileFields(ctx, event.ID); err != nil {
			t.Fatal(err)
		}
	}
	read := func(platform string) (name, proof, revision string) {
		t.Helper()
		if err := pool.QueryRow(ctx, `SELECT identity,proof,xmin::text FROM profile_external_identities WHERE pubkey=$1 AND platform=$2`, author, platform).
			Scan(&name, &proof, &revision); err != nil {
			t.Fatal(err)
		}
		return name, proof, revision
	}
	apply("identities-first", 0, [][]string{{"i", "github:owner", "proof-1"}, {"i", "forum:gone"},
		{"i", longPlatform + "a:first"}, {"i", longPlatform + "b:last"}})
	if name, _, _ := read(longPlatform); name != "last" {
		t.Fatalf("normalization collision changed precedence: %s", name)
	}
	_, _, original := read("github")
	apply("identities-second", 1, [][]string{{"i", "github:owner", "proof-1"}, {"i", "invalid"}})
	if _, _, revision := read("github"); revision != original {
		t.Fatal("an unchanged identity was rewritten")
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM profile_external_identities WHERE pubkey=$1`, author).Scan(&count); err != nil || count != 1 {
		t.Fatalf("obsolete platforms survived: %d %v", count, err)
	}
	apply("identities-third", 2, [][]string{{"i", "github:owner", "proof-2"}})
	if name, proof, revision := read("github"); name != "owner" || proof != "proof-2" || revision == original {
		t.Fatal("the changed proof did not replace the old one")
	}
	if _, err := pool.Exec(ctx, `DELETE FROM profile_external_identities WHERE pubkey=$1`, author); err != nil {
		t.Fatal(err)
	}
	if err := handlers.ProjectProfileFields(ctx, "identities-third"); err != nil {
		t.Fatal(err)
	}
	if _, proof, _ := read("github"); proof != "proof-2" {
		t.Fatal("replay did not repair the missing identity")
	}
}

func TestProjectGroupMessageAndPoll(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	reads := &surfaceRelayReads{}
	config := pool.Config()
	config.ConnConfig.Tracer = reads
	tracedPool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tracedPool.Close)
	handlers := derivation.NewHandlers(tracedPool)
	pgStore := store.NewPostgresStore(pool)
	base := time.Date(2026, 11, 5, 12, 0, 0, 0, time.UTC)
	author := strings.Repeat("cd", 32)
	message := newEventForTest("group_msg", author, base.Unix(), 9, [][]string{{"h", "dev"}}, "hello group", base)
	poll := newEventForTest("poll_evt", author, base.Unix(), 1068, [][]string{{"option", "yes", "Yes"}, {"option", "no", "No"}}, "tea?", base)
	vote := newEventForTest("poll_vote", author, base.Unix()+1, 1018, [][]string{{"e", "poll_evt"}, {"response", "yes"}}, "", base)
	if err := insertEvents(t, ctx, pgStore, message, poll, vote); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO event_relays (event_id, relay_url, pubkey) VALUES ($1, $2, $3)`, message.ID, "wss://groups.example.com", author); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{message.ID, poll.ID, vote.ID} {
		if err := handlers.ProjectSurfaces(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	if reads.count != 1 {
		t.Fatalf("group message, poll, vote required one relay read, got %d", reads.count)
	}
	var messages int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM group_messages WHERE event_id = $1`, message.ID).Scan(&messages); err != nil || messages != 1 {
		t.Fatalf("messages=%d err=%v", messages, err)
	}
	var votes int64
	if err := pool.QueryRow(ctx, `SELECT votes FROM poll_option_counts WHERE poll_event_id = $1 AND option_id = 'yes'`, poll.ID).Scan(&votes); err != nil || votes != 1 {
		t.Fatalf("votes=%d err=%v", votes, err)
	}
	var question string
	if err := pool.QueryRow(ctx, `SELECT question FROM polls WHERE event_id=$1`, poll.ID).Scan(&question); err != nil || question != "tea?" {
		t.Fatalf("question=%q err=%v", question, err)
	}
}

type surfaceRelayReads struct{ count int }

func (c *surfaceRelayReads) TraceQueryStart(ctx context.Context, _ *pgx.Conn, info pgx.TraceQueryStartData) context.Context {
	if strings.Contains(info.SQL, "FROM event_relays") {
		c.count++
	}
	return ctx
}

func (c *surfaceRelayReads) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestDailyPropagationPreservesKindMixAndExclusiveSightings(t *testing.T) {
	ctx := t.Context()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	s := store.NewPostgresStore(pool)
	h := derivation.NewHandlers(pool)
	at := time.Now().UTC().Truncate(24 * time.Hour).Add(-12 * time.Hour)
	first := at.Add(-24 * time.Hour)
	key := strings.Repeat("c", 64)
	one := newEventForTest("mix-one", key, first.Unix(), 1, nil, "one", first)
	three := newEventForTest("mix-three", key, first.Unix(), 3, nil, "", first)
	if err := insertEvents(t, ctx, s, one, three); err != nil {
		t.Fatal(err)
	}
	const a = "wss://a.example"
	const b = "wss://b.example"
	for _, sighting := range [][2]string{{one.ID, a}, {one.ID, b}, {three.ID, a}} {
		if err := s.InsertEventRelayProvenance(ctx, sighting[0], sighting[1], at, key); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		if err := h.RefreshEcosystemDailyRollup(ctx); err != nil {
			t.Fatal(err)
		}
		var matches int
		err := pool.QueryRow(ctx, `
			SELECT count(*) FROM relay_propagation_daily
			WHERE day=$1::date AND (
				(relay_url=$2 AND events_seen=2 AND exclusive_count=1 AND kind_mix='{"1":1,"3":1}'::jsonb)
				OR (relay_url=$3 AND events_seen=1 AND exclusive_count=0 AND kind_mix='{"1":1}'::jsonb))
		`, at.Format(time.DateOnly), a, b).Scan(&matches)
		if err != nil || matches != 2 {
			t.Fatalf("iteration %d, matching summaries=%d: %v", i, matches, err)
		}
	}
}

func TestRefreshEcosystemDailyRollup(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	handlers := derivation.NewHandlers(pool)
	if err := handlers.RefreshEcosystemDailyRollup(ctx); err != nil {
		t.Fatalf("rollup: %v", err)
	}
	var marked bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM ecosystem_daily_rollup)`).Scan(&marked); err != nil || !marked {
		t.Fatalf("marker missing err=%v", err)
	}
}

func TestProjectNutzapAndZapEconomics(t *testing.T) {
	ctx := context.Background()
	pool := setupSchemaPool(t, ctx, testDatabaseURL(t))
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	handlers := derivation.NewHandlers(pool)
	pgStore := store.NewPostgresStore(pool)
	base := time.Date(2026, 11, 5, 13, 0, 0, 0, time.UTC)
	sender := strings.Repeat("cd", 32)
	receiver := strings.Repeat("ef", 32)
	note := newEventForTest("zap_note", receiver, base.Unix(), 1, nil, "note", base)
	zap := newEventForTest("zap_rcpt", sender, base.Add(time.Second).Unix(), 9735, [][]string{
		{"p", receiver},
		{"e", "zap_note"},
		{"amount", "21000"},
	}, "", base.Add(time.Second))
	nutzap := newEventForTest("nut_rcpt", sender, base.Add(2*time.Second).Unix(), 9321, [][]string{
		{"p", receiver},
		{"e", "zap_note"},
		{"proof", `{"amount":21}`},
		{"mint", "https://mint.example", "sat"},
	}, "", base.Add(2*time.Second))
	if err := insertEvents(t, ctx, pgStore, note, zap, nutzap); err != nil {
		t.Fatal(err)
	}
	if err := handlers.ProjectZapReceipts(ctx, zap.ID); err != nil {
		t.Fatalf("zap: %v", err)
	}
	if err := handlers.ProjectNutzapReceipts(ctx, nutzap.ID); err != nil {
		t.Fatalf("nutzap: %v", err)
	}
	var sats, nutSats int64
	if err := pool.QueryRow(ctx, `SELECT sats_total, nutzap_sats FROM zap_daily`).Scan(&sats, &nutSats); err != nil {
		t.Fatal(err)
	}
	if sats != 21 || nutSats != 21 {
		t.Fatalf("daily sats=%d nut=%d", sats, nutSats)
	}
	var edgeSats int64
	if err := pool.QueryRow(ctx, `
		SELECT sats_total FROM zap_edges WHERE sender_pubkey = $1 AND receiver_pubkey = $2
	`, sender, receiver).Scan(&edgeSats); err != nil || edgeSats != 21 {
		t.Fatalf("edge sats=%d err=%v", edgeSats, err)
	}
}

func insertEvents(t *testing.T, ctx context.Context, pgStore *store.PostgresStore, events ...model.Event) error {
	t.Helper()
	for _, event := range events {
		tags := extractTagsFromRaw(t, event.RawJSON)
		if err := pgStore.InsertCanonicalEvent(ctx, event, tags, "wss://relay.one", event.FirstSeenAt); err != nil {
			return err
		}
	}
	return nil
}
