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
