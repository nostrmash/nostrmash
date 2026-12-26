package appapi

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

// Only the writer's positive canonical insert acknowledgment reaches here.
// A later provenance error does not invalidate that acknowledgment.
func (e *noteLookupEvidence) confirmed(ctx context.Context, id string, raw json.RawMessage) {
	if e.returns == nil {
		return
	}
	var source struct {
		ID        string
		Kind      int
		Pubkey    string
		CreatedAt int64 `json:"created_at"`
		Tags      [][]string
	}
	if json.Unmarshal(raw, &source) != nil || source.ID != id || source.Kind != 1 || len(source.Pubkey) != 64 {
		return
	}
	var expiry int64
	if p := nostr.ParseEventAttributes(id, source.Tags).ExpiresAt; p != nil {
		expiry = *p
	}
	lane := readmodel.AdmissionWorkloadFrom(ctx)
	if lane != readmodel.AdmissionPrimaryNote && lane != readmodel.AdmissionDeferredNote {
		return
	}
	e.returns.enroll(id, string(lane), source.Pubkey, source.CreatedAt, expiry, len(raw))
}

func (e *noteLookupEvidence) returnResult(ctx context.Context, id string, entry returnEntry, author string, hit bool) string {
	now := e.returns.now()
	if entry.expiration != 0 && entry.expiration <= now.Unix() {
		return "expired"
	}
	bounded, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	closed, err := e.frontier(bounded)
	if err != nil {
		return "eligibility_unknown"
	}
	if entry.created < closed {
		return "outside_retention"
	}
	sample := sampledNoteLookup{note: store.GuardedNoteSource{ID: id, Pubkey: author, CreatedAt: entry.created}}
	return e.eligibleRead(bounded, sample, hit, now)
}

// A failing first read must not leave the entry open to count a later success.
func (e *noteLookupEvidence) localRead(ctx context.Context, id string, err error) {
	if e.pressure != nil {
		e.pressure.observeReturn(id, readmodel.DirectLookupStarted(ctx), err)
	}
	if err == nil || errors.Is(err, readmodel.ErrNotFound) {
		e.observe(ctx, id, err == nil)
		return
	}
	if entry, _, ok := e.returns.take(id, readmodel.DirectLookupStarted(ctx)); ok {
		e.returns.finish(entry, "local_error", e.returns.now())
	}
}
