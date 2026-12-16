package canonicalcodec_test

import (
	"context"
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
	ctx, cancel := context.WithTimeout(t.Context(), 65*time.Second)
	defer cancel()
	pool := dbtest.SetupSchemaPool(t, ctx, dbtest.DatabaseURL(t, "canonical codec aged"), "canonical_codec_aged")
	if err := store.Migrate(ctx, pool, "canonical-codec-aged"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `
		CREATE TABLE codec_original (
		    id text PRIMARY KEY, pubkey text NOT NULL, sig text NOT NULL,
		    created_at bigint NOT NULL, kind integer NOT NULL, content text NOT NULL, raw_json jsonb NOT NULL,
		    cohort integer NOT NULL);
		CREATE TABLE codec_packed (
		    id bytea PRIMARY KEY, pubkey bytea NOT NULL, sig bytea NOT NULL,
		    created_at bigint NOT NULL, kind integer NOT NULL, content text NOT NULL, residual jsonb NOT NULL,
		    cohort integer NOT NULL, flags smallint NOT NULL,
		    CONSTRAINT packed_residual_no_overlap CHECK ((flags & 63) = 0 OR (
		        jsonb_typeof(residual) = 'object'
		        AND ((flags & 1) = 0 OR NOT (residual ? 'id'))
		        AND ((flags & 2) = 0 OR NOT (residual ? 'pubkey'))
		        AND ((flags & 4) = 0 OR NOT (residual ? 'sig'))
		        AND ((flags & 8) = 0 OR NOT (residual ? 'created_at'))
		        AND ((flags & 16) = 0 OR NOT (residual ? 'kind'))
		        AND ((flags & 32) = 0 OR NOT (residual ? 'content')))));
		CREATE INDEX ON codec_original(pubkey,created_at DESC,id);
		CREATE INDEX ON codec_packed(pubkey,created_at DESC,id);
		CREATE INDEX ON codec_original(kind,created_at DESC,id);
		CREATE INDEX ON codec_packed(kind,created_at DESC,id);
	`); err != nil {
		t.Fatal(err)
	}

	// Young and aged layouts see exactly the same signed events. Generate
	// them before measuring so signing time is excluded from storage costs.
	cohorts := make([][]agedEvent, 9)
	for revision := range cohorts {
		for i := range 192 {
			n := i%66 + 1
			content := fmt.Sprintf("revision %d note %d ", revision, i)
			for k := range n {
				content += fmt.Sprintf("%08x belongs to a synthetic discussion. ", i*613+k*k*157)
			}
			e, _ := signedEvent(t, content)
			cohorts[revision] = append(cohorts[revision], agedEvent{e, int32(revision % 4)})
		}
	}
	for _, layout := range []struct {
		name, table string
		packed      bool
	}{
		{"original", "codec_original", false},
		{"packed", "codec_packed", true},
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
				e := item.event
				if !layout.packed {
					rows = append(rows, []any{e.ID, e.Pubkey, e.Sig, e.CreatedAt, e.Kind, e.Content, e.RawJSON, item.cohort})
					continue
				}
				p, err := canonicalcodec.Pack(e)
				if err != nil {
					t.Fatal(err)
				}
				rows = append(rows, []any{p.ID, p.Pubkey, p.Signature, p.CreatedAt, p.Kind, p.Content, p.Residual, item.cohort, int16(p.Mask)})
			}
			columns := []string{"id", "pubkey", "sig", "created_at", "kind", "content", "raw_json", "cohort"}
			if layout.packed {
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

	var points [2][]time.Duration
	current := cohorts[len(cohorts)-1]
	for i, item := range current {
		for offset := range 2 {
			layout := (i + offset) % 2
			id := item.event.ID
			start := time.Now()
			if layout == 0 {
				var raw []byte
				if err := pool.QueryRow(ctx, "SELECT raw_json FROM codec_original WHERE id=$1", id).Scan(&raw); err != nil || len(raw) == 0 {
					t.Fatalf("original fixture hydration err=%v", err)
				}
			} else {
				var p canonicalcodec.Packed
				var kind int32
				var flags int16
				if err := pool.QueryRow(ctx, `
					SELECT id,pubkey,sig,created_at,kind,content,residual,flags FROM codec_packed WHERE id=$1
				`, canonicalcodec.LookupID(id)).Scan(&p.ID, &p.Pubkey, &p.Signature, &p.CreatedAt, &kind, &p.Content, &p.Residual, &flags); err != nil {
					t.Fatal(err)
				}
				p.Kind, p.Mask = int(kind), uint16(flags)
				e, err := p.Reconstruct()
				if err != nil || e.ID != id || !strings.Contains(string(e.RawJSON), "synthetic discussion") {
					t.Fatalf("packed fixture hydration err=%v", err)
				}
			}
			points[layout] = append(points[layout], time.Since(start))
		}
	}
	for i, samples := range points {
		slices.Sort(samples)
		t.Logf("%s warm point samples=%d p95=%v p99=%v", []string{"original", "packed"}[i], len(samples),
			samples[len(samples)*95/100-1], samples[len(samples)*99/100-1])
	}
	compareWarmHydrationBatches(t, ctx, pool, cohorts)
}

type hydrationLayout uint8

const (
	hydrationOriginal hydrationLayout = iota
	hydrationPacked
	hydrationChecked
)

func compareWarmHydrationBatches(t *testing.T, ctx context.Context, pool *pgxpool.Pool, cohorts [][]agedEvent) {
	t.Helper()
	var durations [3][]time.Duration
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
		t.Logf("%s warm batch=%d samples=%d p95=%v p99=%v", []string{"original", "packed", "packed checked JSONB"}[i], batchSize,
			len(samples), samples[len(samples)*95/100-1], samples[len(samples)-1])
	}
}

func hydrateBatch(ctx context.Context, pool *pgxpool.Pool, ids []string, layout hydrationLayout) ([]string, error) {
	query := `SELECT e.id,e.raw_json FROM unnest($1::text[]) WITH ORDINALITY AS req(id,i)
	          JOIN codec_original e ON e.id=req.id ORDER BY req.i`
	var keys any = ids
	if layout != hydrationOriginal {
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
		if layout != hydrationOriginal {
			var p canonicalcodec.Packed
			var kind int32
			var flags int16
			if err := rows.Scan(&p.ID, &p.Pubkey, &p.Signature, &p.CreatedAt, &kind, &p.Content, &p.Residual, &flags); err != nil {
				return nil, err
			}
			p.Kind, p.Mask = int(kind), uint16(flags)
			reconstruct := p.Reconstruct
			if layout == hydrationChecked {
				reconstruct = p.ReconstructCheckedRow
			}
			e, err := reconstruct()
			if err != nil {
				return nil, err
			}
			id, raw = e.ID, e.RawJSON
		} else if err := rows.Scan(&id, &raw); err != nil {
			return nil, err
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
