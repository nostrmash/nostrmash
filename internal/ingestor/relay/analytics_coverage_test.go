package relay

import (
	"context"
	"log/slog"
	"testing"
	"time"
)

type coverageRecorder struct {
	starts []time.Time
	ends   []time.Time
}

func (*coverageRecorder) SetRelayStatus(context.Context, string, State, string) error { return nil }

func (r *coverageRecorder) RecordAnalyticsCoverage(_ context.Context, _ string, start, end time.Time) error {
	r.starts = append(r.starts, start)
	r.ends = append(r.ends, end)
	return nil
}

func TestAnalyticsRelayCoverageRejectsReplayAndFailedConnections(t *testing.T) {
	now := time.Date(2026, 12, 12, 18, 0, 0, 0, time.UTC)
	sink := &coverageRecorder{}
	c := relayCoverage{sink: sink, log: slog.Default()}
	c.progress(t.Context(), now.Add(-time.Minute))
	c.start(StoredEventsBoundary{Since: now.Unix() + 900, SeenAt: now})
	c.progress(t.Context(), now.Add(time.Second))
	c.start(StoredEventsBoundary{Since: now.Unix() - 86400, SeenAt: now})
	c.progress(t.Context(), time.Time{})
	c.progress(t.Context(), now.Add(time.Second))
	c.fail()
	c.progress(t.Context(), now.Add(5*time.Minute))
	if len(sink.starts) != 1 || !sink.starts[0].Equal(now) || !sink.ends[0].Equal(now.Add(time.Second)) {
		t.Fatalf("unexpected continuous interval: starts=%v ends=%v", sink.starts, sink.ends)
	}
}
