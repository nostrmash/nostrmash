package jobs

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type fakeSearchDocsGroomer struct {
	mu                  sync.Mutex
	trimResults         []int64
	pruneResults        []int64
	pruneCalls          int
	calls               int
	err                 error
	lastFreshnessBefore time.Time
	lastMaxBodyChars    int
	lastBatchLimit      int
}

// Like the store, a trim page reports more work until the last result.
func (f *fakeSearchDocsGroomer) TrimSearchDocumentBodies(_ context.Context, freshnessBefore time.Time, maxBodyChars, batchLimit int) (int64, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.lastFreshnessBefore = freshnessBefore
	f.lastMaxBodyChars = maxBodyChars
	f.lastBatchLimit = batchLimit
	if f.err != nil {
		return 0, false, f.err
	}
	if len(f.trimResults) == 0 {
		return 0, false, nil
	}
	r := f.trimResults[0]
	f.trimResults = f.trimResults[1:]
	return r, len(f.trimResults) > 0, nil
}

func (f *fakeSearchDocsGroomer) PruneOrphanedSearchDocuments(_ context.Context, _ int) (int64, bool, error) {
	f.pruneCalls++
	if len(f.pruneResults) == 0 {
		return 0, false, nil
	}
	n := f.pruneResults[0]
	f.pruneResults = f.pruneResults[1:]
	return n, len(f.pruneResults) > 0, nil
}

func (f *fakeSearchDocsGroomer) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func searchDocsCfg() SearchDocsRetentionConfig {
	return SearchDocsRetentionConfig{
		Enabled:      true,
		BodyMaxAge:   30 * 24 * time.Hour,
		BodyMaxChars: 280,
		RunInterval:  6 * time.Hour,
		BatchLimit:   100,
	}
}

func TestRunSearchDocsRetentionLoop_DisabledNoOp(t *testing.T) {
	groomer := &fakeSearchDocsGroomer{}
	log := &recorderLogger{}
	cfg := searchDocsCfg()
	cfg.Enabled = false

	RunSearchDocsRetentionLoop(context.Background(), log, groomer, nil, cfg)

	if groomer.callCount() != 0 {
		t.Fatalf("disabled loop must not groom, got %d calls", groomer.callCount())
	}
	if log.countInfo("search_docs_retention_disabled") != 1 {
		t.Fatal("expected search_docs_retention_disabled log")
	}
}

func TestRunSearchDocsRetentionLoop_InvalidConfig(t *testing.T) {
	groomer := &fakeSearchDocsGroomer{}
	log := &recorderLogger{}
	cfg := searchDocsCfg()
	cfg.BodyMaxChars = 0

	RunSearchDocsRetentionLoop(context.Background(), log, groomer, nil, cfg)

	if groomer.callCount() != 0 {
		t.Fatalf("invalid config must not groom, got %d calls", groomer.callCount())
	}
	if len(log.errMsgs) == 0 {
		t.Fatal("expected an invalid-config error log")
	}
}

func TestSearchDocsPasses_PageUntilTheStoreReportsTheEnd(t *testing.T) {
	withShortCatchupPause(t, time.Millisecond)
	// A page can change nothing and still have more to scan.
	groomer := &fakeSearchDocsGroomer{trimResults: []int64{100, 0, 10}, pruneResults: []int64{0, 100, 10}}
	log := &recorderLogger{}
	cfg := searchDocsCfg()

	before := time.Now().UTC()
	if err := runSearchDocsTrim(context.Background(), log, groomer, cfg); err != nil {
		t.Fatal(err)
	}
	after := time.Now().UTC()
	if err := runSearchDocsPrune(context.Background(), log, groomer, cfg); err != nil {
		t.Fatal(err)
	}

	if groomer.callCount() != 3 || groomer.pruneCalls != 3 {
		t.Fatalf("expected 3 trim and 3 prune calls, got %d and %d", groomer.callCount(), groomer.pruneCalls)
	}
	if got := log.countInfo("search_docs_retention_trimmed"); got != 2 {
		t.Fatalf("expected a trimmed log for each page that trimmed rows, got %d", got)
	}
	if got := log.countInfo("retention_scan_invocation"); got != 2 {
		t.Fatalf("want one progress summary per wrapped scan, got %d", got)
	}
	if groomer.lastMaxBodyChars != cfg.BodyMaxChars || groomer.lastBatchLimit != cfg.BatchLimit {
		t.Fatalf("unexpected args: maxBodyChars=%d batchLimit=%d", groomer.lastMaxBodyChars, groomer.lastBatchLimit)
	}
	wantFreshness := before.Add(-cfg.BodyMaxAge)
	if groomer.lastFreshnessBefore.Before(wantFreshness.Add(-2*time.Second)) || groomer.lastFreshnessBefore.After(after.Add(-cfg.BodyMaxAge).Add(2*time.Second)) {
		t.Fatalf("freshnessBefore %v not within expected window around %v", groomer.lastFreshnessBefore, wantFreshness)
	}
}

func TestRunSearchDocsTrim_StopsOnError(t *testing.T) {
	groomer := &fakeSearchDocsGroomer{err: errors.New("db down")}
	log := &recorderLogger{}

	if err := runSearchDocsTrim(context.Background(), log, groomer, searchDocsCfg()); !errors.Is(err, groomer.err) {
		t.Fatalf("expected store failure, got %v", err)
	}

	if groomer.callCount() != 1 {
		t.Fatalf("expected trim to stop after first error, got %d calls", groomer.callCount())
	}
	if log.countInfo("search_docs_retention_trimmed") != 0 {
		t.Fatal("must not log a trim on error")
	}
	if len(log.errMsgs) != 1 || log.errMsgs[0] != "search_docs_retention_trim_failed" {
		t.Fatalf("expected one trim failure log, got %v", log.errMsgs)
	}
}

// The trim used to run first and return on error, so a failing trim also
// stopped the pruning.
func TestRunSearchDocsPrune_RunsWhileTheTrimFails(t *testing.T) {
	groomer := &fakeSearchDocsGroomer{err: errors.New("trim timed out"), pruneResults: []int64{7}}
	log := &recorderLogger{}

	if err := runSearchDocsPrune(context.Background(), log, groomer, searchDocsCfg()); err != nil {
		t.Fatal(err)
	}
	if groomer.pruneCalls != 1 || groomer.callCount() != 0 {
		t.Fatalf("expected 1 prune and no trim calls, got %d and %d", groomer.pruneCalls, groomer.callCount())
	}
	if log.countInfo("orphan_retention_pruned") != 1 {
		t.Fatal("expected the pruned rows to be logged")
	}
}
