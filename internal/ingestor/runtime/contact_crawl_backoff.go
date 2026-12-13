package runtime

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"
)

var (
	errCrawlRelayCoolingDown = errors.New("crawl relay cooldown")
	errCrawlRelayBudget      = errors.New("crawl relay pilot request budget exhausted")
)

type crawlRelayState struct {
	retryAfter time.Time
	requests   int64
}

// A contact-crawl relay can have only one subscription in flight. Backoff and
// the optional finite per-relay pilot ceiling apply across scheduling cycles.
type crawlBackoff struct {
	mu           sync.Mutex
	fetcher      crawlPageFetcher
	failureDelay time.Duration
	perRelayCap  int64 // zero only outside a pilot
	relays       map[string]crawlRelayState
}

func (b *crawlBackoff) FetchBoundedPage(ctx context.Context, relay string, requests []backfill.PageRequest, limits backfill.PageLimits) (backfill.PageResult, error) {
	b.mu.Lock()
	state := b.relays[relay]
	switch {
	case b.perRelayCap > 0 && state.requests >= b.perRelayCap:
		b.mu.Unlock()
		return backfill.PageResult{}, errCrawlRelayBudget
	case time.Now().Before(state.retryAfter):
		b.mu.Unlock()
		return backfill.PageResult{}, errCrawlRelayCoolingDown
	}
	state.requests++
	b.relays[relay] = state
	b.mu.Unlock()
	page, err := b.fetcher.FetchBoundedPage(ctx, relay, requests, limits)
	// Cancelling the overall cycle is independent of the relay's health.
	if ctx.Err() == nil && (err != nil || !page.EOSESeen) {
		b.mu.Lock()
		state = b.relays[relay]
		state.retryAfter = time.Now().Add(max(time.Second, b.failureDelay, page.RetryAfter))
		b.relays[relay] = state
		b.mu.Unlock()
	}
	return page, err
}
