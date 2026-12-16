package relay

import (
	"context"
	"log/slog"
	"time"
)

// A coverage interval begins at the primary EOSE and only advances past
// primary frames successfully handled on that same connection. Never certify
// a relay's historical replay or join intervals across disconnections.
type relayCoverage struct {
	sink RelayStatusSink
	log  *slog.Logger
	url  string
	from time.Time
	last time.Time
}

type analyticsCoverageSink interface {
	RecordAnalyticsCoverage(context.Context, string, time.Time, time.Time) error
}

func (c *relayCoverage) start(boundary StoredEventsBoundary) {
	if !boundary.Valid() {
		c.fail()
		return
	}
	c.from = boundary.SeenAt
}

func (c *relayCoverage) fail() {
	c.from = time.Time{}
}

func (c *relayCoverage) progress(ctx context.Context, at time.Time) {
	sink, ok := c.sink.(analyticsCoverageSink)
	if !ok || c.from.IsZero() || !at.After(c.from) || at.Sub(c.last) < 30*time.Second {
		return
	}
	if err := sink.RecordAnalyticsCoverage(ctx, c.url, c.from, at); err != nil {
		c.log.Warn("analytics_relay_coverage_persist_failed", "relay_url", c.url, "error", err)
		return
	}
	c.last = at
}
