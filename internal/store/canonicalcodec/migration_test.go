package canonicalcodec_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/canonicalcodec"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
	"github.com/nostrmash/nostrmash/internal/testutil/derivationbootstrap"
)

func TestCanonicalCodecPopulatedBackfillAndRollback(t *testing.T) {
	ctx := t.Context()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "canonical populated backfill"), "canonical_populated")
	derivationbootstrap.MustMigrate(t, ctx, pool, "canonical-populated")
	writer := store.NewPostgresStore(pool)
	cohort := signedCodecCohort(t, 0)
	insert := func(event model.Event, relay string) {
		t.Helper()
		wire := nostr.ParseAndValidate(event.RawJSON, nostr.Options{})
		if !wire.Valid() {
			t.Fatalf("fixture is not signed: %v", wire.Err)
		}
		if err := writer.InsertCanonicalEvent(ctx, event, wire.Event.Tags, relay, event.FirstSeenAt); err != nil {
			t.Fatal(err)
		}
	}
	var ids []string
	for _, row := range cohort[:32] {
		insert(row.event, "wss://fixture.invalid")
		ids = append(ids, row.event.ID)
	}
	legacy := cohort[32].event
	legacy.ID = "legacy-import-event-key"
	insert(legacy, "wss://fixture.invalid")
	ids = append(ids, legacy.ID)

	var baseline string
	if err := pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&baseline); err != nil {
		t.Fatal(err)
	}
	logCanonicalMigrationFootprint(t, ctx, pool, "original", baseline)
	if _, err := pool.Exec(ctx, `
		ALTER TABLE events
			ADD COLUMN rehearsal_key bytea,
			ADD COLUMN rehearsal_pubkey bytea,
			ADD COLUMN rehearsal_signature bytea,
			ADD COLUMN rehearsal_mask smallint,
			ADD COLUMN rehearsal_residual jsonb COMPRESSION lz4;
		CREATE UNIQUE INDEX events_rehearsal_key ON events (rehearsal_key)
		WHERE rehearsal_key IS NOT NULL;
	`); err != nil {
		t.Fatal(err)
	}
	fill := func(commit bool) int {
		t.Helper()
		count, err := backfillCanonicalTrial(ctx, pool, commit)
		if err != nil {
			t.Fatal(err)
		}
		return count
	}
	if count := fill(false); count != 8 {
		t.Fatalf("interrupted chunk attempted %d rows", count)
	}
	var stored int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM events WHERE rehearsal_key IS NOT NULL").Scan(&stored); err != nil || stored != 0 {
		t.Fatalf("interrupted backfill left %d packed rows: %v", stored, err)
	}
	if count := fill(true); count != 8 {
		t.Fatalf("first committed chunk wrote %d rows", count)
	}

	fresh := cohort[33].event
	insert(fresh, "wss://fixture.invalid")
	insert(cohort[0].event, "wss://second.fixture.invalid")
	ids = append(ids, fresh.ID)
	var sightings int
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM event_relays WHERE event_id=$1", cohort[0].event.ID).Scan(&sightings); err != nil || sightings != 2 {
		t.Fatalf("canonical replay recorded %d relay sightings: %v", sightings, err)
	}
	for range 8 {
		if fill(true) == 0 {
			break
		}
	}
	if err := pool.QueryRow(ctx, "SELECT count(*) FROM events WHERE rehearsal_key IS NOT NULL").Scan(&stored); err != nil || stored != len(ids) {
		t.Fatalf("resumed backfill has %d packed rows for %d events: %v", stored, len(ids), err)
	}
	for _, id := range ids {
		var packed canonicalcodec.Packed
		var mask int16
		if err := pool.QueryRow(ctx, `
			SELECT rehearsal_key,rehearsal_pubkey,rehearsal_signature,created_at,kind,content,rehearsal_residual,rehearsal_mask
			FROM events WHERE rehearsal_key=$1
		`, canonicalcodec.LookupID(id)).Scan(&packed.ID, &packed.Pubkey, &packed.Signature, &packed.CreatedAt,
			&packed.Kind, &packed.Content, &packed.Residual, &mask); err != nil {
			t.Fatal(err)
		}
		packed.Mask = uint16(mask)
		restored, err := packed.Reconstruct()
		if err != nil || restored.ID != id {
			t.Fatalf("packed lookup changed identifier %q: %v", id, err)
		}
		original, err := writer.GetEventRawByID(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		var same bool
		if err := pool.QueryRow(ctx, "SELECT $1::jsonb=$2::jsonb", original, restored.RawJSON).Scan(&same); err != nil || !same {
			t.Fatalf("packed lookup changed stored logical event %q: %v", id, err)
		}
		if result := nostr.ParseAndValidate(restored.RawJSON, nostr.Options{}); !result.Valid() {
			t.Fatalf("migration changed signed event %q: %v", id, result.Err)
		}
	}
	logCanonicalMigrationFootprint(t, ctx, pool, "coexistence", baseline)
	if _, err := pool.Exec(ctx, `
		ALTER TABLE events DROP COLUMN rehearsal_key, DROP COLUMN rehearsal_pubkey,
			DROP COLUMN rehearsal_signature, DROP COLUMN rehearsal_mask, DROP COLUMN rehearsal_residual;
	`); err != nil {
		t.Fatal(err)
	}
	for _, id := range ids {
		if _, err := writer.GetEventRawByID(ctx, id); err != nil {
			t.Fatalf("rollback could not read canonical event %q: %v", id, err)
		}
	}
}

func backfillCanonicalTrial(ctx context.Context, pool *pgxpool.Pool, commit bool) (int, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, `
		SELECT id,pubkey,sig,created_at,kind,content,raw_json
		FROM events WHERE rehearsal_key IS NULL ORDER BY id LIMIT 8 FOR UPDATE SKIP LOCKED
	`)
	if err != nil {
		return 0, err
	}
	batch, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (model.Event, error) {
		var event model.Event
		err := row.Scan(&event.ID, &event.Pubkey, &event.Sig, &event.CreatedAt, &event.Kind, &event.Content, &event.RawJSON)
		return event, err
	})
	if err != nil {
		return 0, err
	}
	for _, event := range batch {
		packed, err := canonicalcodec.Pack(event)
		if err != nil {
			return 0, err
		}
		tag, err := tx.Exec(ctx, `
			UPDATE events SET rehearsal_key=$2,rehearsal_pubkey=$3,rehearsal_signature=$4,
				rehearsal_mask=$5,rehearsal_residual=$6
			WHERE id=$1 AND rehearsal_key IS NULL
		`, event.ID, packed.ID, packed.Pubkey, packed.Signature, int16(packed.Mask), packed.Residual)
		if err != nil {
			return 0, err
		}
		if tag.RowsAffected() != 1 {
			return 0, errors.New("canonical row changed after claiming its backfill")
		}
	}
	if commit {
		return len(batch), tx.Commit(ctx)
	}
	return len(batch), tx.Rollback(ctx)
}

func logCanonicalMigrationFootprint(t *testing.T, ctx context.Context, pool *pgxpool.Pool, stage, baseline string) {
	t.Helper()
	var heap, indexes, toast, wal int64
	if err := pool.QueryRow(ctx, `
		SELECT pg_relation_size(oid),pg_indexes_size(oid),pg_total_relation_size(reltoastrelid),
			pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::pg_lsn)::bigint
		FROM pg_class WHERE oid='events'::regclass
	`, baseline).Scan(&heap, &indexes, &toast, &wal); err != nil {
		t.Fatal(err)
	}
	t.Logf("%s heap=%d indexes=%d toast=%d generated_wal=%d", stage, heap, indexes, toast, wal)
}
