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
	errCrawlRelayBusy        = errors.New("crawl relay request already in flight")
)

type crawlRelayState struct {
	retryAfter time.Time
	requests   int64
	inFlight   bool
}

// A contact-crawl relay can have only one subscription in flight. Backoff and
// the optional finite per-relay pilot ceiling apply across scheduling cycles.
type crawlBackoff struct {
	receipt      *crawlReceipt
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
	case state.inFlight:
		b.mu.Unlock()
		return backfill.PageResult{}, errCrawlRelayBusy
	case b.perRelayCap > 0 && state.requests >= b.perRelayCap:
		b.mu.Unlock()
		return backfill.PageResult{}, errCrawlRelayBudget
	case time.Now().Before(state.retryAfter):
		b.mu.Unlock()
		return backfill.PageResult{}, errCrawlRelayCoolingDown
	}
	if grant, ok := ctx.Value(crawlPermitGrantKey{}).(crawlPermitGrant); ok && grant.charge != nil {
		if err := grant.charge(); err != nil {
			b.mu.Unlock()
			return backfill.PageResult{}, err
		}
	}
	state.requests++
	state.inFlight = true
	b.relays[relay] = state
	b.mu.Unlock()
	page, err := b.fetcher.FetchBoundedPage(ctx, relay, requests, limits)
	// Cancelling the overall cycle is independent of the relay's health.
	b.mu.Lock()
	state.inFlight = false
	if b.receipt != nil {
		b.receipt.ResponseBytes += int64(page.BytesRead)
	}
	if ctx.Err() == nil && (err != nil || !page.EOSESeen) {
		state.retryAfter = time.Now().Add(max(time.Second, b.failureDelay, page.RetryAfter))
	}
	b.relays[relay] = state
	b.mu.Unlock()
	return page, err
}
