package canonicalcodec_test

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/canonicalcodec"
	"github.com/nostrmash/nostrmash/internal/testutil/dbtest"
)

type agedEvent struct {
	event  model.Event
	cohort int32
}

func TestCanonicalCodecAgedProbe(t *testing.T) {
	if os.Getenv("RUN_CANONICAL_AGED_PROBE") != "1" {
		t.Skip("run on the disposable hosted database before other database tests")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "canonical codec aged"), "canonical_codec_aged")
	if err := store.Migrate(ctx, pool, "canonical-codec-aged"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		CREATE TABLE codec_original (LIKE events INCLUDING ALL);
		ALTER TABLE codec_original DROP COLUMN IF EXISTS content_tsv;
		ALTER TABLE codec_original ADD COLUMN cohort integer NOT NULL;
		CREATE TABLE codec_packed (LIKE codec_original INCLUDING ALL);
		ALTER TABLE codec_packed
		    ALTER COLUMN id TYPE bytea USING convert_to(id,'UTF8'),
		    ALTER COLUMN pubkey TYPE bytea USING convert_to(pubkey,'UTF8'),
		    ALTER COLUMN sig TYPE bytea USING convert_to(sig,'UTF8'),
		    ADD COLUMN flags smallint NOT NULL;
		ALTER TABLE codec_packed RENAME COLUMN raw_json TO residual;
		CREATE TABLE codec_text (LIKE codec_original INCLUDING ALL);
		ALTER TABLE codec_text ADD COLUMN flags smallint NOT NULL;
		ALTER TABLE codec_text RENAME COLUMN raw_json TO residual;
		ALTER TABLE codec_packed
		    ADD CONSTRAINT packed_residual_no_overlap CHECK ((flags & 63) = 0 OR (
		        jsonb_typeof(residual) = 'object'
		        AND ((flags & 1) = 0 OR NOT (residual ? 'id'))
		        AND ((flags & 2) = 0 OR NOT (residual ? 'pubkey'))
		        AND ((flags & 4) = 0 OR NOT (residual ? 'sig'))
		        AND ((flags & 8) = 0 OR NOT (residual ? 'created_at'))
		        AND ((flags & 16) = 0 OR NOT (residual ? 'kind'))
		        AND ((flags & 32) = 0 OR NOT (residual ? 'content'))));
		ALTER TABLE codec_text
		    ADD CONSTRAINT text_residual_no_overlap CHECK (flags BETWEEN 0 AND 63 AND (
		        flags = 0 OR (jsonb_typeof(residual) = 'object'
		        AND ((flags & 1) = 0 OR NOT (residual ? 'id'))
		        AND ((flags & 2) = 0 OR NOT (residual ? 'pubkey'))
		        AND ((flags & 4) = 0 OR NOT (residual ? 'sig'))
		        AND ((flags & 8) = 0 OR NOT (residual ? 'created_at'))
		        AND ((flags & 16) = 0 OR NOT (residual ? 'kind'))
		        AND ((flags & 32) = 0 OR NOT (residual ? 'content')))));
	`); err != nil {
		t.Fatal(err)
	}

	// Young and aged layouts see exactly the same signed events. Generate
	// them before measuring so signing time is excluded from storage costs.
	cohorts := make([][]agedEvent, 9)
	for revision := range cohorts {
		cohorts[revision] = signedCodecCohort(t, revision)
	}
	for _, layout := range []struct {
		name, table string
		layout      hydrationLayout
	}{
		{"original", "codec_original", hydrationOriginal},
		{"packed", "codec_packed", hydrationPacked},
		{"text residual", "codec_text", hydrationText},
	} {
		var startLSN string
		if _, err := pool.Exec(ctx, "CHECKPOINT"); err != nil {
			t.Fatal(err)
		}
		if err := pool.QueryRow(ctx, "SELECT pg_current_wal_insert_lsn()::text").Scan(&startLSN); err != nil {
			t.Fatal(err)
		}
		started := time.Now()
		for revision, input := range cohorts {
			if revision >= 4 {
				q := "DELETE FROM " + pgx.Identifier{layout.table}.Sanitize() + " WHERE cohort=$1"
				if _, err := pool.Exec(ctx, q, revision%4); err != nil {
					t.Fatal(err)
				}
			}
			rows := make([][]any, 0, len(input))
			for _, item := range input {
				record, err := fixtureWriteValues(item, layout.layout)
				if err != nil {
					t.Fatal(err)
				}
				rows = append(rows, record)
			}
			columns := []string{"id", "pubkey", "sig", "created_at", "kind", "content", "raw_json", "cohort", "first_seen_at", "inserted_at"}
			if layout.layout != hydrationOriginal {
				columns[6] = "residual"
				columns = append(columns, "flags")
			}
			if _, err := pool.CopyFrom(ctx, pgx.Identifier{layout.table}, columns, pgx.CopyFromRows(rows)); err != nil {
				t.Fatal(err)
			}
			if revision == 3 || revision == len(cohorts)-1 {
				logCodecAllocation(t, ctx, pool, layout.name, layout.table, revision, startLSN, time.Since(started))
			}
		}
	}

	compareHydrationPoints(t, ctx, pool, cohorts[len(cohorts)-1])
	compareWarmHydrationBatches(t, ctx, pool, cohorts)
	compareDiskColdHydration(t, ctx, pool, cohorts)
	compareConcurrentHydration(t, ctx, pool, cohorts)
}

func fixtureWriteValues(item agedEvent, layout hydrationLayout) ([]any, error) {
	e := item.event
	switch layout {
	case hydrationOriginal:
		return []any{e.ID, e.Pubkey, e.Sig, e.CreatedAt, e.Kind, e.Content, e.RawJSON, item.cohort, e.FirstSeenAt, e.InsertedAt}, nil
	case hydrationText:
		residual, flags, err := canonicalcodec.PackResidual(e)
		return []any{e.ID, e.Pubkey, e.Sig, e.CreatedAt, e.Kind, e.Content, residual, item.cohort, e.FirstSeenAt, e.InsertedAt, int16(flags)}, err
	default:
		p, err := canonicalcodec.Pack(e)
		return []any{p.ID, p.Pubkey, p.Signature, p.CreatedAt, p.Kind, p.Content, p.Residual, item.cohort, e.FirstSeenAt, e.InsertedAt, int16(p.Mask)}, err
	}
}

func signedCodecCohort(t *testing.T, revision int) []agedEvent {
	t.Helper()
	cohort := make([]agedEvent, 0, 192)
	for i := range 192 {
		timestamp := int64(1796083200 + revision*43200 + i/2)
		author := i % 53
		if i%6 == 0 {
			author = i % 3
		}
		key := sha256.Sum256(fmt.Appendf(nil, "fixture author %d", author))
		note := fmt.Sprintf("revision %d event %d ", revision, i)
		tags := [][]string{{"t", "fixture"}, {"client", "", "third"}, {"t", "fixture"}}
		var kind int
		var payload string
		switch bucket := (i*17 + revision*7) % 100; {
		case bucket < 42:
			kind = 0
			payload = fmt.Sprintf(`{"name":"fixture-%d","about":%q}`, author, note)
		case bucket < 83:
			kind = 1
			var content strings.Builder
			content.WriteString(note)
			for j := range i%93 + 1 {
				fmt.Fprintf(&content, "%08x belongs to a synthetic discussion. ", i*613+j*j*157)
			}
			payload = content.String()
		case bucket < 88:
			kind, payload = 3, ""
			contacts := 2
			if i%9 == 0 {
				contacts = 185
			}
			if i%31 == 0 {
				contacts = 944
			}
			for j := range contacts {
				tagKey := sha256.Sum256(fmt.Appendf(nil, "fixture contact %d %d", i%11, j))
				tags = append(tags, []string{"p", fmt.Sprintf("%x", tagKey)})
			}
		case bucket < 94:
			kind, payload = 7, "+"
			target := sha256.Sum256(fmt.Appendf(nil, "fixture target %d %d", revision, i))
			tags = append(tags, []string{"e", fmt.Sprintf("%x", target)})
		default:
			kind, payload = 10002, ""
			tags = append(tags, []string{"r", "wss://fixture.example", "read"})
		}
		e := signedFixtureEvent(t, key[:], timestamp, kind, payload, tags)
		e.FirstSeenAt = e.FirstSeenAt.Add(time.Duration(i%57) * time.Minute)
		e.InsertedAt = e.FirstSeenAt
		cohort = append(cohort, agedEvent{event: e, cohort: int32(revision % 4)})
	}
	return cohort
}

type hydrationLayout uint8

const (
	hydrationOriginal hydrationLayout = iota
	hydrationPacked
	hydrationChecked
	hydrationText
)

var layoutNames = [...]string{"original", "packed", "packed checked JSONB", "text residual"}

func compareHydrationPoints(t *testing.T, ctx context.Context, pool *pgxpool.Pool, events []agedEvent) {
	t.Helper()
	modes := []struct {
		name string
		mode pgx.QueryExecMode
	}{
		{"cached statement", pgx.QueryExecModeCacheStatement},
		// Isolate planning and binding on the same warm pages. This mode does
		// not measure disk or operating system cache cold starts.
		{"fresh plan", pgx.QueryExecModeExec},
	}
	var timings [2][len(layoutNames)][]time.Duration
	for i, item := range events {
		for offset := range timings {
			phase := (i + offset) % len(timings)
			for shift := range layoutNames {
				layout := hydrationLayout((i + shift) % len(layoutNames))
				started := time.Now()
				raw, err := hydratePoint(ctx, pool, item.event.ID, layout, modes[phase].mode)
				if err != nil || len(raw) == 0 {
					t.Fatalf("%s %s point hydration error=%v", layoutNames[layout], modes[phase].name, err)
				}
				timings[phase][layout] = append(timings[phase][layout], time.Since(started))
			}
		}
	}
	for phase, result := range timings {
		for layout, samples := range result {
			slices.Sort(samples)
			t.Logf("%s %s point samples=%d p95=%v p99=%v", layoutNames[layout], modes[phase].name, len(samples),
				samples[len(samples)*95/100-1], samples[len(samples)*99/100-1])
		}
	}
}

func hydratePoint(ctx context.Context, pool *pgxpool.Pool, id string, layout hydrationLayout, mode pgx.QueryExecMode) ([]byte, error) {
	if layout == hydrationOriginal {
		var raw []byte
		err := pool.QueryRow(ctx, "SELECT raw_json FROM codec_original WHERE id=$1", mode, id).Scan(&raw)
		return raw, err
	}
	if layout == hydrationText {
		event, err := scanTextResidual(pool.QueryRow(ctx, `
			SELECT id,pubkey,sig,created_at,kind,content,residual,flags FROM codec_text WHERE id=$1
		`, mode, id))
		return event.RawJSON, err
	}
	var p canonicalcodec.Packed
	var kind int32
	var flags int16
	if err := pool.QueryRow(ctx, `
		SELECT id,pubkey,sig,created_at,kind,content,residual,flags FROM codec_packed WHERE id=$1::bytea
	`, mode, canonicalcodec.LookupID(id)).Scan(&p.ID, &p.Pubkey, &p.Signature, &p.CreatedAt, &kind, &p.Content, &p.Residual, &flags); err != nil {
		return nil, err
	}
	p.Kind, p.Mask = int(kind), uint16(flags)
	event, err := layout.reconstruct(p)
	if err != nil {
		return nil, err
	}
	if event.ID != id {
		return nil, fmt.Errorf("hydrated a different event")
	}
	return event.RawJSON, nil
}

func scanTextResidual(row pgx.Row) (model.Event, error) {
	var e model.Event
	var kind int32
	var flags int16
	if err := row.Scan(&e.ID, &e.Pubkey, &e.Sig, &e.CreatedAt, &kind, &e.Content, &e.RawJSON, &flags); err != nil {
		return model.Event{}, err
	}
	e.Kind = int(kind)
	return canonicalcodec.ReconstructTextCheckedRow(e, uint16(flags))
}

func (layout hydrationLayout) reconstruct(p canonicalcodec.Packed) (model.Event, error) {
	if layout == hydrationChecked {
		return p.ReconstructCheckedRow()
	}
	return p.Reconstruct()
}

func compareWarmHydrationBatches(t *testing.T, ctx context.Context, pool *pgxpool.Pool, cohorts [][]agedEvent) {
	t.Helper()
	var durations [len(layoutNames)][]time.Duration
	const batchSize = 32
	for i := range 40 {
		ids := make([]string, 0, batchSize)
		for j := range batchSize {
			active := cohorts[len(cohorts)-1-j%4]
			ids = append(ids, active[(i*batchSize+j)%len(active)].event.ID)
		}
		for offset := range durations {
			layout := hydrationLayout((i + offset) % len(durations))
			started := time.Now()
			got, err := hydrateBatch(ctx, pool, ids, layout)
			if err != nil || len(got) != len(ids) {
				t.Fatalf("batch hydration returned %d of %d; err=%v", len(got), len(ids), err)
			}
			durations[layout] = append(durations[layout], time.Since(started))
			for j, id := range ids {
				if got[j] != id {
					t.Fatal("hydrated batch did not preserve the request order")
				}
			}
		}
	}
	for i, samples := range durations {
		slices.Sort(samples)
		t.Logf("%s warm batch=%d samples=%d p95=%v p99=%v", layoutNames[i], batchSize,
			len(samples), samples[len(samples)*95/100-1], samples[len(samples)-1])
	}
}

func hydrateBatch(ctx context.Context, pool *pgxpool.Pool, ids []string, layout hydrationLayout) ([]string, error) {
	query := `SELECT e.id,e.raw_json FROM unnest($1::text[]) WITH ORDINALITY AS req(id,i)
	          JOIN codec_original e ON e.id=req.id ORDER BY req.i`
	var keys any = ids
	switch layout {
	case hydrationText:
		query = `SELECT e.id,e.pubkey,e.sig,e.created_at,e.kind,e.content,e.residual,e.flags
		         FROM unnest($1::text[]) WITH ORDINALITY AS req(id,i)
		         JOIN codec_text e ON e.id=req.id ORDER BY req.i`
	case hydrationChecked, hydrationPacked:
		query = `SELECT e.id,e.pubkey,e.sig,e.created_at,e.kind,e.content,e.residual,e.flags
		         FROM unnest($1::bytea[]) WITH ORDINALITY AS req(id,i)
		         JOIN codec_packed e ON e.id=req.id ORDER BY req.i`
		encoded := make([][]byte, len(ids))
		for i, id := range ids {
			encoded[i] = canonicalcodec.LookupID(id)
		}
		keys = encoded
	}
	rows, err := pool.Query(ctx, query, keys)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	got := make([]string, 0, len(ids))
	for rows.Next() {
		var id string
		var raw []byte
		switch layout {
		case hydrationText:
			e, err := scanTextResidual(rows)
			if err != nil {
				return nil, err
			}
			id, raw = e.ID, e.RawJSON
		case hydrationChecked, hydrationPacked:
			var p canonicalcodec.Packed
			var kind int32
			var flags int16
			if err := rows.Scan(&p.ID, &p.Pubkey, &p.Signature, &p.CreatedAt, &kind, &p.Content, &p.Residual, &flags); err != nil {
				return nil, err
			}
			p.Kind, p.Mask = int(kind), uint16(flags)
			e, err := layout.reconstruct(p)
			if err != nil {
				return nil, err
			}
			id, raw = e.ID, e.RawJSON
		default:
			if err := rows.Scan(&id, &raw); err != nil {
				return nil, err
			}
		}
		if len(raw) == 0 {
			return nil, fmt.Errorf("empty hydrated event %q", id)
		}
		got = append(got, id)
	}
	return got, rows.Err()
}

func logCodecAllocation(t *testing.T, ctx context.Context, pool *pgxpool.Pool, name, table string, revision int, lsn string, elapsed time.Duration) {
	t.Helper()
	var heap, indexes, toast, total, wal int64
	if err := pool.QueryRow(ctx, `
		SELECT pg_relation_size(oid),pg_indexes_size(oid),pg_total_relation_size(reltoastrelid),pg_total_relation_size(oid),
		       pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$2::pg_lsn)::bigint
		FROM pg_class WHERE oid=$1::regclass
	`, table, lsn).Scan(&heap, &indexes, &toast, &total, &wal); err != nil {
		t.Fatal(err)
	}
	t.Logf("%s revision=%d heap=%d indexes=%d toast=%d total=%d wal=%d write_elapsed=%v",
		name, revision, heap, indexes, toast, total, wal, elapsed)
}
