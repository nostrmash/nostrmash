package query

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type rankedFollowersReaderFunc func(context.Context, string, int, time.Time) (readmodel.RankedFollowers, error)

func (f rankedFollowersReaderFunc) GetRankedFollowers(ctx context.Context, key string, limit int, minPublication time.Time) (readmodel.RankedFollowers, error) {
	return f(ctx, key, limit, minPublication)
}

func TestRankedFollowersServiceBoundsAndNormalizesRequests(t *testing.T) {
	key := strings.Repeat("a", 64)
	seen := 0
	reader := rankedFollowersReaderFunc(func(ctx context.Context, target string, limit int, minPublication time.Time) (readmodel.RankedFollowers, error) {
		seen++
		if target != key || limit != 100 || time.Since(minPublication) > time.Hour+time.Second {
			t.Fatalf("unexpected lookup key=%q limit=%d minimum=%v", target, limit, minPublication)
		}
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > rankedFollowersReadTimeout {
			t.Fatalf("missing strict read deadline, got %v", deadline)
		}
		return readmodel.RankedFollowers{RunID: 2}, nil
	})
	service := Service{capabilities: serviceCapabilities{social: socialCapabilities{rankedFollowers: reader}}}
	got, err := service.GetRankedFollowers(context.Background(), " "+strings.ToUpper(key), 500, time.Hour)
	if err != nil || got.RunID != 2 {
		t.Fatalf("ranked followers result = %+v, %v", got, err)
	}
	for _, bad := range []string{"short", strings.Repeat("z", 64)} {
		if _, err := service.GetRankedFollowers(context.Background(), bad, 20, time.Hour); err == nil {
			t.Fatalf("accepted malformed key %q", bad)
		}
	}
	if seen != 1 {
		t.Fatalf("reader called %d times, want one", seen)
	}
}
