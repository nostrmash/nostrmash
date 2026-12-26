package runtime

import (
	"context"
	"errors"
	"time"

	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/metrics"
)

const ecosystemDailyBudget = 90 * time.Second

// Use the existing snapshot goroutine and DB concurrency. The daily phase has
// its own deadline, result, and backoff, and cannot trigger a home retry.
type ecosystemDailySchedule struct {
	day        string
	retryAfter time.Time
	retryDelay time.Duration
}

func (s *ecosystemDailySchedule) ready(now time.Time) bool {
	day := now.UTC().Format(time.DateOnly)
	if day != s.day {
		*s = ecosystemDailySchedule{day: day}
	}
	return !now.Before(s.retryAfter)
}

func (s *ecosystemDailySchedule) finished(at time.Time, err error) {
	if err == nil || errors.Is(err, derivation.ErrEcosystemDailyBusy) {
		s.retryDelay = 0
		s.retryAfter = time.Time{}
		return
	}
	s.retryDelay = min(30*time.Minute, max(10*time.Minute, 2*s.retryDelay))
	s.retryAfter = at.Add(s.retryDelay)
}

func (s *ecosystemDailySchedule) run(ctx context.Context, log Logger, handlers *derivation.Handlers, tick time.Time) {
	if ctx.Err() != nil {
		return
	}
	if s.ready(tick) {
		runCtx, cancel := context.WithTimeout(ctx, ecosystemDailyBudget)
		err := handlers.RefreshEcosystemDailyRollupAt(runCtx, tick)
		cancel()
		switch {
		case err == nil:
			metrics.ObserveEcosystemDailyAttempt("ok")
		case errors.Is(err, derivation.ErrEcosystemDailyBusy):
			metrics.ObserveEcosystemDailyAttempt("busy")
		case ctx.Err() == nil:
			metrics.ObserveEcosystemDailyAttempt("error")
			log.Error("ecosystem_daily_rollup_failed", "error", err, "day", tick.UTC().AddDate(0, 0, -1).Format(time.DateOnly))
		}
		s.finished(time.Now(), err)
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	latest, complete, err := handlers.EcosystemDailyPublication(readCtx, time.Now())
	if err != nil {
		log.Error("ecosystem_daily_publication_read_failed", "error", err)
		return
	}
	metrics.SetEcosystemDailyPublication(latest, complete)
}
