package runtime

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/gorilla/websocket"
	"golang.org/x/sync/errgroup"

	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/nostr"
)

const (
	crawlFilterAuthors  = 8
	crawlMaxBatch       = 32
	crawlMaxRoutes      = 4
	crawlWireReadBytes  = 3 << 20
	crawlWireWriteBytes = 64 << 10
	crawlConcurrent     = 3
)

type crawlPageFetcher interface {
	FetchBoundedPage(context.Context, string, []backfill.PageRequest, backfill.PageLimits) (backfill.PageResult, error)
}

type crawlCandidate struct {
	event   *nostr.Event
	payload []byte
	relay   string
}

type crawlAuthorResult struct {
	best     crawlCandidate
	complete bool
	rejected bool
	capped   bool
}

type crawlRelayPage struct {
	authors []string
	relay   string
	data    backfill.PageResult
	err     error
}

func fetchCrawlAuthors(ctx context.Context, fetcher crawlPageFetcher, routes map[string][]string, kind int) map[string]crawlAuthorResult {
	byRelay := make(map[string][]string)
	result := make(map[string]crawlAuthorResult, len(routes))
	for author, relays := range routes {
		result[author] = crawlAuthorResult{complete: len(relays) > 0}
		for _, relay := range relays {
			byRelay[relay] = append(byRelay[relay], author)
		}
	}

	relays := make([]string, 0, len(byRelay))
	for relay := range byRelay {
		relays = append(relays, relay)
	}
	slices.Sort(relays)
	pages := make([][]crawlRelayPage, len(relays))
	var group errgroup.Group
	group.SetLimit(crawlConcurrent)
	for i, relay := range relays {
		group.Go(func() error {
			authors := byRelay[relay]
			slices.Sort(authors)
			for chunk := range slices.Chunk(authors, crawlFilterAuthors) {
				page := crawlRelayPage{authors: chunk, relay: relay}
				if ctx.Err() != nil {
					page.err = ctx.Err()
				} else {
					frameBytes := int64(257 << 10)
					if kind == 3 {
						frameBytes = nostr.ContactListWireBytes + 1024
					}
					filters := make([]backfill.PageRequest, 0, len(chunk))
					for _, author := range chunk {
						filters = append(filters, backfill.PageRequest{Kinds: []int{kind}, Authors: []string{author}, Limit: 1})
					}
					page.data, page.err = fetcher.FetchBoundedPage(ctx, relay, filters, backfill.PageLimits{
						Timeout: 8 * time.Second, FrameBytes: frameBytes, TotalBytes: 2 << 20, Frames: 32,
						WireReadBytes: crawlWireReadBytes, WireWriteBytes: crawlWireWriteBytes,
					})
				}
				pages[i] = append(pages[i], page)
			}
			return nil
		})
	}
	// The tasks store partial responses in their slots. A relay failure cannot
	// cancel the other selected routes.
	_ = group.Wait()
	for _, relayPages := range pages {
		for _, page := range relayPages {
			mergeCrawlRelayPage(result, page, kind)
		}
	}
	return result
}

func mergeCrawlRelayPage(result map[string]crawlAuthorResult, page crawlRelayPage, kind int) {
	complete := page.err == nil && page.data.EOSESeen
	capped := errors.Is(page.err, backfill.ErrRelayPageCapped) || errors.Is(page.err, websocket.ErrReadLimit)
	state := "complete"
	if !complete {
		switch {
		case errors.Is(page.err, backfill.ErrRelayRateLimited):
			state = "throttled"
		case errors.Is(page.err, backfill.ErrRelayPageClosed):
			state = "closed"
		case capped:
			state = "capped"
		case errors.Is(page.err, errCrawlRelayCoolingDown):
			state = "cooldown"
		case errors.Is(page.err, errCrawlRelayBusy):
			state = "concurrency"
		case len(page.data.Events) == 0 && page.err != nil:
			state = "failed"
		default:
			state = "partial"
		}
	}
	metrics.ObserveContactListCrawlRelayPage(state, page.data.BytesRead)
	allowed := make(map[string]crawlAuthorResult, len(page.authors))
	for _, author := range page.authors {
		allowed[author] = crawlAuthorResult{complete: complete}
	}
	for _, payload := range page.data.Events {
		if kind == 3 && len(payload) > nostr.ContactListWireBytes {
			capped = true
			complete = false
			continue
		}
		validate := nostr.ParseAndValidate
		if kind == 3 {
			validate = nostr.ValidateContactList
		}
		event := validate(payload, nostr.Options{})
		if !event.Valid() {
			complete = false
			metrics.IncContactListCrawlPubkey("invalid_event")
			continue
		}
		candidate := event.Event
		author, exists := allowed[candidate.Pubkey]
		if !exists || candidate.Kind != kind {
			complete = false
			continue
		}
		// Different ids from the same relay in response to a limit-one filter
		// are usable hints but the response cannot certify a completed check.
		if author.best.event != nil && author.best.event.ID != candidate.ID {
			author.complete = false
		}
		if crawlEventWins(candidate, author.best.event) {
			author.best = crawlCandidate{event: candidate, payload: payload, relay: page.relay}
		}
		allowed[candidate.Pubkey] = author
	}
	for _, key := range page.authors {
		merged := result[key]
		merged.capped = merged.capped || capped
		sample := allowed[key]
		merged.complete = merged.complete && sample.complete && complete
		merged.rejected = merged.rejected || !complete && page.err == nil && page.data.EOSESeen
		if sample.best.event != nil && crawlEventWins(sample.best.event, merged.best.event) {
			merged.best = sample.best
		}
		result[key] = merged
	}
}

func crawlEventWins(candidate, current *nostr.Event) bool {
	return current == nil || candidate.CreatedAt > current.CreatedAt ||
		candidate.CreatedAt == current.CreatedAt && candidate.ID < current.ID
}
