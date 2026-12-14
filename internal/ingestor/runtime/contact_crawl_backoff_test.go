package runtime

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"
)

func TestContactCrawlBackoffHonorsThrottleAndIndependentRelayCaps(t *testing.T) {
	calls := 0
	fetcher := fakeCrawlFetcher(func(_ context.Context, relay string, _ []backfill.PageRequest, _ backfill.PageLimits) (backfill.PageResult, error) {
		calls++
		if relay == "busy" {
			return backfill.PageResult{RetryAfter: time.Hour}, backfill.ErrRelayRateLimited
		}
		return backfill.PageResult{EOSESeen: true}, nil
	})
	guard := &crawlBackoff{fetcher: fetcher, relays: make(map[string]crawlRelayState), perRelayCap: 1}
	request := func(relay string) error {
		_, err := guard.FetchBoundedPage(t.Context(), relay, nil, backfill.PageLimits{})
		return err
	}
	if err := request("busy"); !errors.Is(err, backfill.ErrRelayRateLimited) {
		t.Fatal(err)
	}
	if err := request("healthy"); err != nil {
		t.Fatal(err)
	}
	if err := request("healthy"); !errors.Is(err, errCrawlRelayBudget) {
		t.Fatalf("relay budget leaked: %v", err)
	}
	guard.perRelayCap = 2
	if err := request("busy"); !errors.Is(err, errCrawlRelayCoolingDown) ||
		time.Until(guard.relays["busy"].retryAfter) < 59*time.Minute {
		t.Fatalf("Retry-After not respected: %v", err)
	}
	if calls != 2 {
		t.Fatalf("dialed %d times", calls)
	}
}

func TestContactCrawlBackoffRejectsConcurrentRequestsToOneRelay(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	fetcher := fakeCrawlFetcher(func(ctx context.Context, relay string, _ []backfill.PageRequest, _ backfill.PageLimits) (backfill.PageResult, error) {
		if relay == "wss://one.example" {
			close(entered)
			select {
			case <-ctx.Done():
				return backfill.PageResult{}, ctx.Err()
			case <-release:
			}
		}
		return backfill.PageResult{EOSESeen: true}, nil
	})
	guard := &crawlBackoff{fetcher: fetcher, relays: make(map[string]crawlRelayState), perRelayCap: 1}
	result := make(chan error, 1)
	go func() {
		_, err := guard.FetchBoundedPage(ctx, "wss://one.example", nil, backfill.PageLimits{})
		result <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("first relay request did not start")
	}
	if _, err := guard.FetchBoundedPage(ctx, "wss://one.example", nil, backfill.PageLimits{}); !errors.Is(err, errCrawlRelayBusy) {
		t.Fatalf("concurrent same-relay request returned %v", err)
	}
	if _, err := guard.FetchBoundedPage(ctx, "wss://two.example", nil, backfill.PageLimits{}); err != nil {
		t.Fatalf("other relay was blocked: %v", err)
	}
	close(release)
	if err := <-result; err != nil {
		t.Fatalf("first request did not complete: %v", err)
	}
}
