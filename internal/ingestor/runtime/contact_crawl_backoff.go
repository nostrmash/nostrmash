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
	errCrawlRelayBusy        = errors.New("crawl relay request already in flight")
)

type crawlRelayState struct {
	retryAfter time.Time
	inFlight   bool
}

// A contact-crawl relay can have only one subscription in flight. Failed pages cool down independently.
type crawlBackoff struct {
	mu           sync.Mutex
	fetcher      crawlPageFetcher
	failureDelay time.Duration
	relays       map[string]crawlRelayState
}

func (b *crawlBackoff) FetchBoundedPage(ctx context.Context, relay string, requests []backfill.PageRequest, limits backfill.PageLimits) (backfill.PageResult, error) {
	b.mu.Lock()
	state := b.relays[relay]
	switch {
	case state.inFlight:
		b.mu.Unlock()
		return backfill.PageResult{}, errCrawlRelayBusy
	case time.Now().Before(state.retryAfter):
		b.mu.Unlock()
		return backfill.PageResult{}, errCrawlRelayCoolingDown
	}
	state.inFlight = true
	b.relays[relay] = state
	b.mu.Unlock()
	page, err := b.fetcher.FetchBoundedPage(ctx, relay, requests, limits)
	// Cancelling the overall cycle is independent of the relay's health.
	b.mu.Lock()
	state.inFlight = false
	if ctx.Err() == nil && (err != nil || !page.EOSESeen) {
		state.retryAfter = time.Now().Add(max(time.Second, b.failureDelay, page.RetryAfter))
	}
	b.relays[relay] = state
	b.mu.Unlock()
	return page, err
}
