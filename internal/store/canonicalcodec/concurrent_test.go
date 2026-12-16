package canonicalcodec_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/store/canonicalcodec"
	"golang.org/x/sync/errgroup"
)

func compareConcurrentHydration(t *testing.T, ctx context.Context, pool *pgxpool.Pool, cohorts [][]agedEvent) {
	t.Helper()
	const readers, batches, batchSize = 3, 32, 32
	writes := signedCodecCohort(t, len(cohorts))
	for _, layout := range []hydrationLayout{hydrationOriginal, hydrationChecked} {
		start := make(chan struct{})
		group, workload := errgroup.WithContext(ctx)
		var elapsed [readers][]time.Duration
		var writeElapsed time.Duration
		group.Go(func() error {
			<-start
			started := time.Now()
			for _, row := range writes {
				if err := insertConcurrentFixtureEvent(workload, pool, row, layout); err != nil {
					return err
				}
			}
			writeElapsed = time.Since(started)
			return nil
		})
		for reader := range readers {
			group.Go(func() error {
				<-start
				for i := range batches {
					ids := make([]string, 0, batchSize)
					for j := range batchSize {
						input := cohorts[len(cohorts)-1-j%4]
						ids = append(ids, input[(reader*43+i*7+j)%len(input)].event.ID)
					}
					started := time.Now()
					got, err := hydrateBatch(workload, pool, ids, layout)
					elapsed[reader] = append(elapsed[reader], time.Since(started))
					if err != nil {
						return err
					}
					if !slices.Equal(got, ids) {
						return errors.New("batch result changed during concurrent ingestion")
					}
				}
				return nil
			})
		}
		close(start)
		if err := group.Wait(); err != nil {
			t.Fatalf("%s concurrent ingest and hydration: %v", layoutNames[layout], err)
		}
		combined := make([]time.Duration, 0, readers*batches)
		for _, reader := range elapsed {
			combined = append(combined, reader...)
		}
		slices.Sort(combined)
		t.Logf("%s concurrent batch=32 readers=%d samples=%d p95=%v p99=%v single-row writes=%d elapsed=%v",
			layoutNames[layout], readers, len(combined), combined[len(combined)*95/100-1], combined[len(combined)-1],
			len(writes), writeElapsed)
	}
}

func insertConcurrentFixtureEvent(ctx context.Context, pool *pgxpool.Pool, row agedEvent, layout hydrationLayout) error {
	e := row.event
	if layout == hydrationOriginal {
		_, err := pool.Exec(ctx, `
			INSERT INTO codec_original(id,pubkey,sig,created_at,kind,content,raw_json,cohort,first_seen_at,inserted_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		`, e.ID, e.Pubkey, e.Sig, e.CreatedAt, e.Kind, e.Content, e.RawJSON, row.cohort, e.FirstSeenAt, e.InsertedAt)
		return err
	}
	p, err := canonicalcodec.Pack(e)
	if err != nil {
		return err
	}
	_, err = pool.Exec(ctx, `
		INSERT INTO codec_packed(id,pubkey,sig,created_at,kind,content,residual,cohort,first_seen_at,inserted_at,flags)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
	`, p.ID, p.Pubkey, p.Signature, p.CreatedAt, p.Kind, p.Content, p.Residual,
		row.cohort, e.FirstSeenAt, e.InsertedAt, int16(p.Mask))
	return err
}
