package live

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
)

type historicalPageWriter interface {
	InsertBackfillEvent(context.Context, model.Event, [][]string, string, time.Time) (store.CanonicalInsertResult, error)
	RecordBackfillKindCensus(context.Context, string, string, int, int64) (bool, error)
}

type requestedBackfill struct {
	writer   historicalPageWriter
	kinds    []int
	since    *int64
	until    *int64
	verified *int64
}

func (p requestedBackfill) matches(event *nostr.Event) bool {
	return slices.Contains(p.kinds, event.Kind) &&
		(p.since == nil || event.CreatedAt >= *p.since) &&
		(p.until == nil || event.CreatedAt <= *p.until)
}

// HandleBackfillPageEvent keeps the historical cursor independent of live
// checkpoints. An invalid or mismatched payload never supplies a timestamp.
func (p *Processor) HandleBackfillPageEvent(ctx context.Context, relay string, payload []byte, kinds []int, since, until *int64) (*int64, error) {
	writer, ok := p.store.(historicalPageWriter)
	if !ok || p.lifecycleRehearsal != nil {
		return nil, errors.New("historical page ingestion requires a dedicated lifecycle writer")
	}
	page := requestedBackfill{writer: writer, kinds: kinds, since: since, until: until}
	if err := p.handle(ctx, relay, payload, time.Now().UTC(), nil, nil, &page); err != nil {
		return nil, err
	}
	return page.verified, nil
}
