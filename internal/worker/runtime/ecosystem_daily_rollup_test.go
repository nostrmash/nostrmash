package runtime

import (
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nostrmash/nostrmash/internal/derivation"
)

func TestEcosystemDailyBackoffAndUTCRollover(t *testing.T) {
	var schedule ecosystemDailySchedule
	now := time.Date(2026, 12, 26, 22, 0, 0, 0, time.UTC)
	spill := &pgconn.PgError{Code: "53400"}
	for _, delay := range []time.Duration{10 * time.Minute, 20 * time.Minute, 30 * time.Minute, 30 * time.Minute} {
		if !schedule.ready(now) {
			t.Fatalf("attempt at %s was unexpectedly deferred", now)
		}
		schedule.finished(now, spill)
		if schedule.ready(now.Add(delay - time.Second)) {
			t.Fatalf("attempt was allowed during %s backoff", delay)
		}
		now = now.Add(delay)
	}
	if !schedule.ready(time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)) || schedule.retryDelay != 0 {
		t.Fatal("UTC rollover inherited previous day's failure budget")
	}
	at := time.Date(2026, 12, 27, 0, 1, 0, 0, time.UTC)
	schedule.finished(at, derivation.ErrEcosystemDailyBusy)
	if !schedule.ready(at.Add(5 * time.Minute)) {
		t.Fatal("another worker's lock deferred the next regular tick")
	}
	schedule.finished(at, nil)
	if !schedule.retryAfter.IsZero() {
		t.Fatal("successful publication did not clear backoff")
	}
}
