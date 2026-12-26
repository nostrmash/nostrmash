package jobs

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/metrics"
)

type fakeAuthorRecentPruner struct {
	mu               sync.Mutex
	results          []int64
	calls            int
	err              error
	lastOlderThan    time.Time
	lastPerAuthorCap int
	lastAuthorBatch  int
	lastDeleteLimit  int
	ageDeleted       int64
	capErr           error
}

func (f *fakeAuthorRecentPruner) PruneAuthorRecentEventsByAge(_ context.Context, olderThan time.Time, _ int) (int64, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.lastOlderThan = olderThan
	return f.ageDeleted, false, f.err
}

func (f *fakeAuthorRecentPruner) PruneAuthorRecentEventsByCap(_ context.Context, _ time.Time, _ string, perAuthorCap, authorBatchLimit, deleteBatchLimit int) (int64, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.lastPerAuthorCap = perAuthorCap
	f.lastAuthorBatch = authorBatchLimit
	f.lastDeleteLimit = deleteBatchLimit
	if f.capErr != nil {
		return 0, "", false, f.capErr
	}
	if len(f.results) == 0 {
		return 0, "", false, nil
	}
	n := f.results[0]
	f.results = f.results[1:]
	return n, "", len(f.results) > 0, nil
}

func (f *fakeAuthorRecentPruner) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func authorRecentCfg() AuthorRecentRetentionConfig {
	return AuthorRecentRetentionConfig{
		Enabled:          true,
		MaxAge:           90 * 24 * time.Hour,
		PerAuthorCap:     200,
		AuthorBatchLimit: 500,
		RunInterval:      6 * time.Hour,
		DeleteBatchLimit: 100,
	}
}

func TestRunAuthorRecentRetentionLoop_DisabledNoOp(t *testing.T) {
	pruner := &fakeAuthorRecentPruner{}
	log := &recorderLogger{}
	cfg := authorRecentCfg()
	cfg.Enabled = false

	RunAuthorRecentRetentionLoop(context.Background(), log, pruner, cfg)

	if pruner.callCount() != 0 {
		t.Fatalf("disabled loop must not prune, got %d calls", pruner.callCount())
	}
	if log.countInfo("author_recent_retention_disabled") != 1 {
		t.Fatal("expected author_recent_retention_disabled log")
	}
}

func TestRunAuthorRecentRetentionLoop_InvalidConfig(t *testing.T) {
	pruner := &fakeAuthorRecentPruner{}
	log := &recorderLogger{}
	cfg := authorRecentCfg()
	cfg.PerAuthorCap = 0

	RunAuthorRecentRetentionLoop(context.Background(), log, pruner, cfg)

	if pruner.callCount() != 0 {
		t.Fatalf("invalid config must not prune, got %d calls", pruner.callCount())
	}
	if len(log.errMsgs) == 0 {
		t.Fatal("expected an invalid-config error log")
	}
}

func TestRunAuthorRecentRetentionDrain_ArgumentsAndPacing(t *testing.T) {
	withShortCatchupPause(t, time.Millisecond)
	pruner := &fakeAuthorRecentPruner{results: []int64{100, 100, 10}}
	log := &recorderLogger{}
	cfg := authorRecentCfg()

	before := time.Now().UTC()
	runAuthorRecentRetentionDrain(context.Background(), log, pruner, cfg)
	after := time.Now().UTC()

	if pruner.callCount() != 4 {
		t.Fatalf("expected 4 prune calls (age + 3 cap), got %d", pruner.callCount())
	}
	if pruner.lastPerAuthorCap != cfg.PerAuthorCap || pruner.lastAuthorBatch != cfg.AuthorBatchLimit || pruner.lastDeleteLimit != cfg.DeleteBatchLimit {
		t.Fatalf("unexpected limits: cap=%d authorBatch=%d deleteLimit=%d", pruner.lastPerAuthorCap, pruner.lastAuthorBatch, pruner.lastDeleteLimit)
	}
	wantOlder := before.Add(-cfg.MaxAge)
	if pruner.lastOlderThan.Before(wantOlder.Add(-2*time.Second)) || pruner.lastOlderThan.After(after.Add(-cfg.MaxAge).Add(2*time.Second)) {
		t.Fatalf("olderThan %v not within expected window around %v", pruner.lastOlderThan, wantOlder)
	}
}

func TestRunAuthorRecentRetentionDrain_StopsOnError(t *testing.T) {
	pruner := &fakeAuthorRecentPruner{err: errors.New("db down")}
	log := &recorderLogger{}

	runAuthorRecentRetentionDrain(context.Background(), log, pruner, authorRecentCfg())

	if pruner.callCount() != 1 {
		t.Fatalf("expected drain to stop after first error, got %d calls", pruner.callCount())
	}
	if log.countInfo("author_recent_retention_pruned") != 0 {
		t.Fatal("must not log a prune on error")
	}
}

func TestAuthorRecentCyclePartialAgeThenDeadlock(t *testing.T) {
	withShortCatchupPause(t, time.Millisecond)
	pruner := &fakeAuthorRecentPruner{ageDeleted: 17, capErr: lifecycle.ErrRetentionDeadlockRetries}
	drain := authorRecentRetentionDrain(&recorderLogger{}, pruner, authorRecentCfg())
	drain.metricTarget = "test_author_recent_partial"
	if err := drain.runCycle(context.Background()); !errors.Is(err, lifecycle.ErrRetentionDeadlockRetries) {
		t.Fatalf("cycle error = %v", err)
	}
	scrape := func() string {
		rec := httptest.NewRecorder()
		metrics.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
		return rec.Body.String()
	}
	first := scrape()
	if strings.Contains(first, `nostrmash_retention_last_success_timestamp_seconds{target="test_author_recent_partial"}`) {
		t.Fatal("age batch advanced the completion heartbeat")
	}
	for _, want := range []string{
		`nostrmash_retention_cycles_total{result="deadlock_exhausted",target="test_author_recent_partial"} 1`,
		`nostrmash_retention_purged_rows_total{target="test_author_recent_partial"} 17`,
	} {
		if !strings.Contains(first, want) {
			t.Fatalf("missing metric %s", want)
		}
	}
	pruner.ageDeleted, pruner.capErr = 0, nil
	if err := drain.runCycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	second := scrape()
	if !strings.Contains(second, `nostrmash_retention_last_success_timestamp_seconds{target="test_author_recent_partial"}`) ||
		!strings.Contains(second, `nostrmash_retention_cycles_total{result="empty",target="test_author_recent_partial"} 1`) {
		t.Fatal("empty recovery did not complete")
	}
}

func TestRetentionCycleDeadlineRequiresParentCancellation(t *testing.T) {
	for _, tc := range []struct {
		worker, batch error
		want          string
	}{
		{nil, context.DeadlineExceeded, "error"},
		{nil, context.Canceled, "error"},
		{context.Canceled, context.Canceled, "canceled"},
		{context.DeadlineExceeded, context.DeadlineExceeded, "canceled"},
		{context.Canceled, context.DeadlineExceeded, "error"},
	} {
		if got := retentionCycleResult(tc.worker, tc.batch, 5); got != tc.want {
			t.Fatalf("worker=%v batch=%v result=%s, want %s", tc.worker, tc.batch, got, tc.want)
		}
	}
}
