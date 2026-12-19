package main

import (
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestObservedProofRequiresSameIndexedVersions(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "observed_proof"), "observed_proof")
	derivationbootstrap.MustMigrate(t, ctx, pool, "test-v1")
	cfg := pool.Config().ConnConfig.Copy()
	target := strings.Repeat("a", 64)
	exec := func(stmt string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, stmt, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`
		INSERT INTO events(id,pubkey,created_at,kind,sig,content,raw_json)
		SELECT 'source-'||n,lpad(to_hex(n),64,'0'),n,3,'','','{}'
		FROM generate_series(1,260) n;
		INSERT INTO replaceable_state(pubkey,kind,event_id,created_at,derivation_version)
		SELECT pubkey,kind,id,created_at,1 FROM events;
	`)
	exec(`
		INSERT INTO contact_lists_latest(pubkey,event_id,created_at,contacts_json,derivation_version)
		SELECT pubkey,id,created_at,jsonb_build_array($1::text),1 FROM events
	`, target)
	exec(`
		INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
		SELECT $1,pubkey,id,created_at,1 FROM events
	`, target)
	exec("SELECT enroll_observed_follower_certificate($1)", target)

	assertCount := func(want *int) {
		t.Helper()
		var count *int
		err := pool.QueryRow(ctx, "SELECT follower_count FROM observed_follower_certificates WHERE pubkey=$1", target).Scan(&count)
		if err != nil || (count == nil) != (want == nil) || (count != nil && *count != *want) {
			t.Fatalf("certificate count=%v want=%v err=%v", count, want, err)
		}
	}
	connect := func() *pgx.Conn {
		t.Helper()
		conn, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { closeConnection(conn) })
		return conn
	}
	read := func() (pgx.Tx, proofResult, string, []sourceProof) {
		t.Helper()
		reader, err := connect().BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reader.Rollback(ctx) })
		r, version, rows, err := prepareProof(ctx, reader, target)
		if err != nil || r.status != "prepared" {
			t.Fatalf("preparation: %#v %v", r, err)
		}
		return reader, r, version, rows
	}
	reader, r, version, rows := read()
	if r.count != 260 || r.sources != 260 {
		t.Fatalf("read count across pages: %#v", r)
	}
	assertCount(nil)

	locker, err := connect().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = locker.Rollback(ctx) })
	if _, err := locker.Exec(ctx, certificateVersionSQL+" FOR UPDATE NOWAIT", target); err != nil {
		t.Fatal(err)
	}
	if status, plan, err := compareProof(ctx, cfg, reader, target, version, rows, false); err != nil || status != "matched" || plan == "" {
		t.Fatalf("rehearsal must match while another transaction holds the certificate lock: %s %v", status, err)
	}
	assertCount(nil)
	_ = locker.Rollback(ctx)

	started := time.Now()
	exec("UPDATE contact_lists_latest SET contacts_json='[]' WHERE event_id='source-1'")
	if elapsed := time.Since(started); elapsed >= time.Second {
		t.Fatalf("ordinary source mutation blocked by proof for %s", elapsed)
	}
	if status, _, err := compareProof(ctx, cfg, reader, target, version, rows, false); err != nil || status != "changed" {
		t.Fatalf("rehearsal accepted changed provenance: %s %v", status, err)
	}
	if status, err := publishProof(ctx, cfg, reader, target, version, rows); err != nil || status != "changed" {
		t.Fatalf("published changed provenance: %s %v", status, err)
	}
	assertCount(nil)
	_ = reader.Rollback(ctx)

	exec("UPDATE contact_lists_latest SET contacts_json=jsonb_build_array($1::text) WHERE event_id='source-1'", target)
	reader, _, version, rows = read()
	exec("UPDATE replaceable_state SET created_at=100 WHERE event_id='source-1'")
	if status, err := publishProof(ctx, cfg, reader, target, version, rows); err != nil || status != "changed" {
		t.Fatalf("published changed replaceable winner: %s %v", status, err)
	}
	assertCount(nil)
	_ = reader.Rollback(ctx)
	exec("UPDATE replaceable_state SET created_at=1 WHERE event_id='source-1'")

	reader, _, version, rows = read()
	exec("UPDATE follower_edges SET derivation_version=derivation_version+1 WHERE source_event_id='source-1'")
	if status, err := publishProof(ctx, cfg, reader, target, version, rows); err != nil || status != "changed" {
		t.Fatalf("published after a provenance-only edge update: %s %v", status, err)
	}
	assertCount(nil)
	_ = reader.Rollback(ctx)

	reader, _, version, rows = read()
	exec("DELETE FROM events WHERE id='source-1'")
	if status, err := publishProof(ctx, cfg, reader, target, version, rows); err != nil || status != "changed" {
		t.Fatalf("published after canonical cascade: %s %v", status, err)
	}
	assertCount(nil)
	_ = reader.Rollback(ctx)

	reader, _, version, rows = read()
	_ = reader.Rollback(ctx)
	if status, err := publishProof(ctx, cfg, reader, target, version, rows); err == nil {
		t.Fatalf("lost snapshot was accepted: %s", status)
	}
	assertCount(nil)

	reader, r, version, rows = read()
	if status, err := publishProof(ctx, cfg, reader, target, version, rows); err != nil || status != "ready" {
		t.Fatalf("exact proof did not publish: %s %v", status, err)
	}
	assertCount(&r.count)
	if r.count != 259 {
		t.Fatalf("post-cascade proof count=%d", r.count)
	}
}
