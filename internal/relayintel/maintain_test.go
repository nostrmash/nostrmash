package relayintel

import (
	"errors"
	"testing"
	"time"
)

func TestStatsRefreshScheduleBacksOffFromCompletion(t *testing.T) {
	const interval = 10 * time.Minute
	started := time.Unix(1700000000, 0)
	var schedule statsRefreshSchedule
	for i, delay := range []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 4 * time.Minute, 5 * time.Minute, 5 * time.Minute} {
		finished := started.Add(2 * time.Minute)
		schedule.record(started, finished, interval, errors.New("statement timeout"))
		if schedule.failures != i+1 || !schedule.next.Equal(finished.Add(delay)) {
			t.Fatalf("failure %d scheduled %+v, want next attempt in %s", i+1, schedule, delay)
		}
		started = schedule.next
	}

	schedule.record(started, started.Add(time.Minute), interval, ErrStatsBusy)
	if schedule.failures != 6 || !schedule.next.Equal(started.Add(90*time.Second)) {
		t.Fatalf("busy refresh changed the retry streak: %+v", schedule)
	}
	schedule.record(started, started, interval, ErrStatsFresh)
	if schedule.failures != 0 || !schedule.next.Equal(started.Add(30*time.Second)) {
		t.Fatalf("fresh shared snapshot did not clear backoff: %+v", schedule)
	}

	schedule.record(started, started.Add(2*time.Minute), interval, nil)
	if schedule.failures != 0 || !schedule.next.Equal(started.Add(interval)) {
		t.Fatalf("successful refresh changed the regular cadence: %+v", schedule)
	}
}
