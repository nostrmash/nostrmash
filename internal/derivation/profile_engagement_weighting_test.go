package derivation

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/dbmigrate"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

// spam_accounts requires a 64-character hex pubkey.
const spamReplyPubkey = "abababababababababababababababababababababababababababababababab"

// Pages of two must still return every in-window reply, including two replies
// that share a timestamp, and must keep a reply to a non-root note out of the
// trending flags without dropping the replies that sort after it.
func TestLoadProfileReplyVotesPageTx_WalksEveryPage(t *testing.T) {
	ctx := context.Background()
	dbURL := dbtest.DatabaseURL(t, "profile reply pages")
	pool := dbtest.SetupSchemaPool(t, ctx, dbURL, "profile_reply_pages")
	if err := dbmigrate.Migrate(ctx, pool, "test-v1"); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	now := time.Now().UTC()
	rootAt := now.Add(-2 * time.Hour).Unix()
	replyAt := now.Add(-30 * time.Minute).Unix()
	author := "page_author"

	events := []struct {
		id, pubkey, content string
		created             int64
	}{
		{"page_root", author, "root", rootAt},
		{"page_child", author, "child note", replyAt},
		{"page_r1", "replier_a", "alpha", replyAt},
		{"page_r2", "replier_b", "beta", replyAt},
		{"page_r3", "replier_c", "gamma", replyAt + 1},
		{"page_r4", "replier_d", "delta", replyAt + 2},
		{"page_r5", "replier_e", "epsilon", replyAt + 3},
		{"page_self", author, "self", replyAt},
		{"page_old", "replier_old", "stale", now.Add(-40 * 24 * time.Hour).Unix()},
		{"page_spam", spamReplyPubkey, "spam", replyAt + 4},
	}
	for _, event := range events {
		if _, err := pool.Exec(ctx, `
			INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
			VALUES ($1, $2, $3, 1, 'sig', $4, '{}'::jsonb)
		`, event.id, event.pubkey, event.created, event.content); err != nil {
			t.Fatalf("insert event %s: %v", event.id, err)
		}
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO thread_edges (child_event_id, child_created_at, parent_event_id, derivation_version)
		VALUES ('page_child', $1, 'page_root', 1)
	`, replyAt); err != nil {
		t.Fatalf("insert thread edge: %v", err)
	}

	type contribution struct {
		source, target, pubkey string
		created                int64
	}
	contributions := []contribution{
		{"page_r1", "page_root", "replier_a", replyAt},
		{"page_r2", "page_root", "replier_b", replyAt},
		{"page_r3", "page_root", "replier_c", replyAt + 1},
		{"page_r4", "page_child", "replier_d", replyAt + 2},
		{"page_r5", "page_root", "replier_e", replyAt + 3},
		{"page_self", "page_root", author, replyAt},
		{"page_old", "page_root", "replier_old", now.Add(-40 * 24 * time.Hour).Unix()},
		{"page_spam", "page_root", spamReplyPubkey, replyAt + 4},
	}
	if _, err := pool.Exec(ctx, `INSERT INTO spam_accounts (pubkey) VALUES ($1)`, spamReplyPubkey); err != nil {
		t.Fatalf("insert spam account: %v", err)
	}
	for _, row := range contributions {
		if _, err := pool.Exec(ctx, `
			INSERT INTO reply_count_contributions (
				source_event_id, target_event_id, derivation_version,
				source_pubkey, source_created_at, target_pubkey
			) VALUES ($1, $2, 1, $3, $4, $5)
		`, row.source, row.target, row.pubkey, row.created, author); err != nil {
			t.Fatalf("insert contribution %s: %v", row.source, err)
		}
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	nowUnix := now.Unix()
	noteArgs := []any{
		author,
		nowUnix - int64((30 * 24 * time.Hour).Seconds()),
		nowUnix - int64((24 * time.Hour).Seconds()),
		false,
		3,
		0.0,
		nowUnix - int64((7 * 24 * time.Hour).Seconds()),
		maxSaneUnixCreatedAt,
	}
	votes, _, _, _, err := loadProfileReplyVotesPageTx(ctx, tx, noteArgs, 2)
	if err != nil {
		t.Fatalf("load profile reply votes: %v", err)
	}
	if len(votes) != 5 {
		t.Fatalf("got %d votes, want 5 across pages of 2", len(votes))
	}
	got := map[string]profileVote{}
	for _, vote := range votes {
		got[vote.Content] = vote
		if vote.Weight != 1 {
			t.Fatalf("content %q weight = %v, want 1", vote.Content, vote.Weight)
		}
	}
	if _, ok := got["spam"]; ok {
		t.Fatal("spam reply was scored")
	}
	for _, content := range []string{"alpha", "beta", "gamma", "epsilon"} {
		vote, ok := got[content]
		if !ok {
			t.Fatalf("missing reply %q", content)
		}
		if !vote.Trending30d || !vote.Rising24h {
			t.Fatalf("root reply %q flags trending30=%v rising24=%v", content, vote.Trending30d, vote.Rising24h)
		}
	}
	child, ok := got["delta"]
	if !ok {
		t.Fatal("missing reply to the child note")
	}
	if child.Trending30d || child.Trending24h || child.Trending7d {
		t.Fatalf("reply to a non-root note counted as trending: %+v", child)
	}
	if !child.Rising24h {
		t.Fatal("reply to a non-root note was dropped from rising")
	}

	if _, err := tx.Exec(ctx, `SET LOCAL enable_seqscan = off`); err != nil {
		t.Fatalf("disable seq scan: %v", err)
	}
	planRows, err := tx.Query(ctx, `
		EXPLAIN
		SELECT c.source_event_id
		FROM reply_count_contributions c
		WHERE c.target_pubkey = $1
		  AND c.source_created_at >= $2
		  AND c.source_created_at <= $3
		  AND (c.source_created_at, c.source_event_id, c.target_event_id) < ($4, $5, $6)
		  AND c.source_pubkey <> $1
		  AND NOT EXISTS (
			SELECT 1 FROM spam_accounts s WHERE s.pubkey = c.source_pubkey
		  )
		ORDER BY c.source_created_at DESC, c.source_event_id DESC, c.target_event_id DESC
		LIMIT 2
	`, noteArgs[0], noteArgs[1], noteArgs[7], maxSaneUnixCreatedAt+1, "", "")
	if err != nil {
		t.Fatalf("explain reply page: %v", err)
	}
	var plan strings.Builder
	for planRows.Next() {
		var line string
		if err := planRows.Scan(&line); err != nil {
			planRows.Close()
			t.Fatalf("scan explain: %v", err)
		}
		plan.WriteString(line)
		plan.WriteByte('\n')
	}
	planRows.Close()
	if err := planRows.Err(); err != nil {
		t.Fatalf("read explain: %v", err)
	}
	if !strings.Contains(plan.String(), "idx_reply_contributions_target_page") {
		t.Fatalf("reply page plan does not use the keyset index:\n%s", plan.String())
	}
	if strings.Contains(plan.String(), "Sort") {
		t.Fatalf("reply page plan sorts before the limit:\n%s", plan.String())
	}
}

// Pages of two must fold every in-window reaction, including two reactions
// from one person, and must keep a reaction to a non-root note out of the
// trending flags.
func TestLoadProfileSignalVotesPageTx_WalksEveryPage(t *testing.T) {
	ctx := context.Background()
	dbURL := dbtest.DatabaseURL(t, "profile signal pages")
	pool := dbtest.SetupSchemaPool(t, ctx, dbURL, "profile_signal_pages")
	if err := dbmigrate.Migrate(ctx, pool, "test-v1"); err != nil {
		t.Fatalf("migrate: %v", err)
	}

	now := time.Now().UTC()
	rootAt := now.Add(-2 * time.Hour).Unix()
	likeAt := now.Add(-20 * time.Minute).Unix()
	author := "signal_author"
	events := []struct {
		id, pubkey string
		created    int64
	}{
		{"sig_root", author, rootAt},
		{"sig_child", author, likeAt},
		{"like_a1", "liker_a", likeAt},
		{"like_a2", "liker_a", likeAt + 1},
		{"like_b", "liker_b", likeAt},
		{"like_c", "liker_c", likeAt + 2},
		{"like_d", "liker_d", likeAt + 3},
		{"like_self", author, likeAt},
		{"like_old", "liker_old", now.Add(-40 * 24 * time.Hour).Unix()},
	}
	for _, event := range events {
		if _, err := pool.Exec(ctx, `
			INSERT INTO events (id, pubkey, created_at, kind, sig, content, raw_json)
			VALUES ($1, $2, $3, 1, 'sig', '', '{}'::jsonb)
		`, event.id, event.pubkey, event.created); err != nil {
			t.Fatalf("insert event %s: %v", event.id, err)
		}
	}
	if _, err := pool.Exec(ctx, `
		INSERT INTO thread_edges (child_event_id, child_created_at, parent_event_id, derivation_version)
		VALUES ('sig_child', $1, 'sig_root', 1)
	`, likeAt); err != nil {
		t.Fatalf("insert thread edge: %v", err)
	}

	type reaction struct {
		id, target, pubkey string
		created            int64
	}
	reactions := []reaction{
		{"like_a1", "sig_root", "liker_a", likeAt},
		{"like_a2", "sig_root", "liker_a", likeAt + 1},
		{"like_b", "sig_root", "liker_b", likeAt},
		{"like_c", "sig_child", "liker_c", likeAt + 2},
		{"like_d", "sig_root", "liker_d", likeAt + 3},
		{"like_self", "sig_root", author, likeAt},
		{"like_old", "sig_root", "liker_old", now.Add(-40 * 24 * time.Hour).Unix()},
	}
	for _, row := range reactions {
		if _, err := pool.Exec(ctx, `
			INSERT INTO reaction_events (
				event_id, target_event_id, reactor_pubkey, content, created_at,
				derivation_version, target_pubkey
			) VALUES ($1, $2, $3, '+', $4, 1, $5)
		`, row.id, row.target, row.pubkey, row.created, author); err != nil {
			t.Fatalf("insert reaction %s: %v", row.id, err)
		}
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	nowUnix := now.Unix()
	noteArgs := []any{
		author,
		nowUnix - int64((30 * 24 * time.Hour).Seconds()),
		nowUnix - int64((24 * time.Hour).Seconds()),
		false,
		3,
		0.0,
		nowUnix - int64((7 * 24 * time.Hour).Seconds()),
		maxSaneUnixCreatedAt,
	}
	got, _, _, motion24, _, _, err := loadProfileSignalVotesPageTx(ctx, tx, noteArgs, 2)
	if err != nil {
		t.Fatalf("load profile signal votes: %v", err)
	}
	if len(got) != 4 {
		t.Fatalf("got %d reaction votes, want 4 people across pages of 2", len(got))
	}
	byPubkey := map[string]profileVote{}
	for _, vote := range got {
		if _, ok := byPubkey[vote.Pubkey]; ok {
			t.Fatalf("pubkey %s was not folded into one vote", vote.Pubkey)
		}
		byPubkey[vote.Pubkey] = vote
		if vote.Weight != 1 {
			t.Fatalf("%s weight = %v, want 1", vote.Pubkey, vote.Weight)
		}
		if vote.Content != "" {
			t.Fatalf("%s content = %q, want empty", vote.Pubkey, vote.Content)
		}
	}
	for _, pubkey := range []string{"liker_a", "liker_b", "liker_d"} {
		vote, ok := byPubkey[pubkey]
		if !ok {
			t.Fatalf("missing reaction from %s", pubkey)
		}
		if !vote.Trending30d || !vote.Rising24h {
			t.Fatalf("root reaction %s flags trending30=%v rising24=%v", pubkey, vote.Trending30d, vote.Rising24h)
		}
	}
	child, ok := byPubkey["liker_c"]
	if !ok {
		t.Fatal("missing reaction to the child note")
	}
	if child.Trending30d || child.Trending24h || child.Trending7d {
		t.Fatalf("reaction to a non-root note counted as trending: %+v", child)
	}
	if !child.Rising24h {
		t.Fatal("reaction to a non-root note was dropped from rising")
	}
	if motion24 != likeAt+3 {
		t.Fatalf("trending motion = %d, want the latest root reaction %d", motion24, likeAt+3)
	}
}
