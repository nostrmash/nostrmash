package runtime

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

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
					filters := make([]backfill.PageRequest, 0, len(chunk))
					for _, author := range chunk {
						filters = append(filters, backfill.PageRequest{Kinds: []int{kind}, Authors: []string{author}, Limit: 1})
					}
					page.data, page.err = fetcher.FetchBoundedPage(ctx, relay, filters, backfill.PageLimits{
						Timeout: 8 * time.Second, FrameBytes: 257 << 10, TotalBytes: 2 << 20, Frames: 32,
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
	state := "complete"
	if !complete {
		switch {
		case errors.Is(page.err, backfill.ErrRelayRateLimited):
			state = "throttled"
		case errors.Is(page.err, backfill.ErrRelayPageClosed):
			state = "closed"
		case errors.Is(page.err, backfill.ErrRelayPageCapped):
			state = "capped"
		case errors.Is(page.err, errCrawlRelayCoolingDown):
			state = "cooldown"
		case errors.Is(page.err, errCrawlRelayBusy):
			state = "concurrency"
		case errors.Is(page.err, errCrawlRelayBudget):
			state = "budget"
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
		event := nostr.ParseAndValidate(payload, nostr.Options{})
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

func reconcileCrawlAuthor(ctx context.Context, st contactListCrawlStore, handler backfill.MessageHandler, author string, outcome crawlAuthorResult) (storeState string, err error) {
	best := outcome.best
	if best.event != nil {
		if err := handler(ctx, best.relay, best.payload); err != nil {
			return "ingest_failed", err
		}
	}
	if !outcome.complete {
		if outcome.rejected {
			return "rejected_page", fmt.Errorf("unusable or ambiguous signed page")
		}
		return "partial", fmt.Errorf("incomplete relay check")
	}

	id := ""
	if best.event != nil {
		id = best.event.ID
	}
	check, err := st.CheckContactListCrawl(ctx, author, id)
	if err != nil {
		return "local_error", err
	}
	switch check {
	case "current", "missing":
		return check, nil
	default:
		return check, fmt.Errorf("local crawl check: %s", check)
	}
}
