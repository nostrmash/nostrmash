package trust

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

func (p *qualificationPublisher) expiry(snapshot time.Time) time.Time {
	freshness := snapshot.Add(qualificationFreshness)
	if !p.shadowDeadline.IsZero() && p.shadowDeadline.Before(freshness) {
		return p.shadowDeadline
	}
	return freshness
}

// RunQualifiedAudienceShadow is a single supervised generation. Incomplete
// generations must be withheld before another operator attempt can start.
func (s *Trust) RunQualifiedAudienceShadow(ctx context.Context, record func(QualifiedAudienceProgress) error) (QualifiedAudienceProgress, error) {
	ctx, cancel := context.WithTimeout(ctx, qualificationBudget)
	defer cancel()
	deadline, _ := ctx.Deadline()
	progress, err := s.withQualificationPublisher(ctx, func(p *qualificationPublisher) (_ QualifiedAudienceProgress, runErr error) {
		p.shadowDeadline = deadline
		defer func() {
			if p.shadowGeneration != 0 {
				runErr = errors.Join(runErr, p.withholdShadow())
			}
		}()
		var result QualifiedAudienceProgress
		if err := p.transaction(ctx, pgx.ReadCommitted, func(pgx.Tx) error { return nil }); err != nil {
			return result, fmt.Errorf("qualification shadow resource preflight: %w", err)
		}
		for {
			step, err := p.advance(ctx)
			result = step
			if err != nil {
				return result, err
			}
			if p.shadowGeneration == 0 {
				return result, fmt.Errorf("qualification shadow could not claim a fresh generation")
			}
			if err := record(step); err != nil {
				return result, err
			}
			if step.Phase == "ready" {
				return result, nil
			}
			if step.Reconciled == 0 {
				// A publish-fence collision may clear on the next slice.
				select {
				case <-ctx.Done():
					return result, ctx.Err()
				case <-time.After(time.Second):
				}
			}
		}
	})
	if err == nil && progress.Phase != "ready" {
		return progress, fmt.Errorf("another qualification publisher holds the session lock")
	}
	return progress, err
}

func configureQualificationShadowTransaction(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, `SET LOCAL transaction_timeout='155s';
		SET LOCAL max_parallel_workers_per_gather=0;
		SET LOCAL work_mem='16MB'; SET LOCAL hash_mem_multiplier=1`); err != nil {
		return err
	}
	var limited bool
	const tempLimit = `
		SELECT setting::bigint BETWEEN 0 AND 1048576 AND unit = 'kB'
		FROM pg_settings WHERE name = 'temp_file_limit'`
	if err := tx.QueryRow(ctx, tempLimit).Scan(&limited); err != nil {
		return err
	}
	if !limited {
		if _, err := tx.Exec(ctx, `SET LOCAL temp_file_limit='1GB'`); err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, tempLimit).Scan(&limited); err != nil {
			return err
		}
		if !limited {
			return fmt.Errorf("qualification shadow temporary-file cap was not applied")
		}
	}
	return nil
}

func (p *qualificationPublisher) withholdShadow() error {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	// Hold the publisher session lock through this compare-and-set. If the
	// process is killed or loses its session, expires_at limits capture and
	// readiness to the original shadow deadline.
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		acquired := false
		err := p.fence(ctx, func(tx pgx.Tx) error {
			acquired = true
			tag, err := tx.Exec(ctx, `
				UPDATE qualified_audience_publication
				SET phase='disabled', snapshot_at=NULL, expires_at=NULL, published_at=NULL, invalidated=true
				WHERE singleton AND generation=$1
			`, p.shadowGeneration)
			if err == nil && tag.RowsAffected() != 1 {
				return fmt.Errorf("qualification shadow withholding lost generation %d", p.shadowGeneration)
			}
			return err
		})
		if err != nil {
			return fmt.Errorf("qualification shadow withholding failed: %w", err)
		}
		if acquired {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("qualification shadow withholding fence: %w", ctx.Err())
		case <-tick.C:
		}
	}
}
