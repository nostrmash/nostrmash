package live

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

type LinkedReplyDeletionWriter interface {
	InsertLinkedReplyDeletion(context.Context, model.Event, [][]string, string, time.Time) (store.CanonicalInsertResult, error)
}

// SetLinkedReplyDeletionWriter wires the optional exception before ingest
// starts. No running role enables this writer as part of the rollout.
func (p *Processor) SetLinkedReplyDeletionWriter(writer LinkedReplyDeletionWriter) {
	p.linkedReplyDeletion = writer
}

func (p *Processor) tryLinkedReplyDeletion(ctx context.Context, relayURL string, seenAt time.Time,
	result nostr.ValidationResult, attrs nostr.EventAttributes, checkpoint CheckpointWriter) (bool, error) {
	e := result.Event
	if e.Kind != 5 {
		return false, nil
	}
	if attrs.Expired(seenAt.Unix()) {
		observeLinkedDeletionShape(ctx, "expired")
		return false, nil
	}
	if nostr.SingleDeletionTarget(e.Kind, e.Tags) == "" {
		observeLinkedDeletionShape(ctx, "other")
		return false, nil
	}
	// This aggregate includes wrong signers, missing or stale targets, and
	// repeated observations. It gives a lookup-demand upper bound, not an
	// eligibility count. The unwired production writer still performs no read.
	observeLinkedDeletionShape(ctx, "single_target")
	if p.linkedReplyDeletion == nil {
		return false, nil
	}
	event := model.Event{ID: e.ID, Pubkey: e.Pubkey, Kind: e.Kind, CreatedAt: e.CreatedAt, Sig: e.Sig,
		Content: e.Content, RawJSON: result.RawJSON, FirstSeenAt: seenAt, InsertedAt: seenAt}
	resultWrite, err := p.linkedReplyDeletion.InsertLinkedReplyDeletion(ctx, event, e.Tags, relayURL, seenAt)
	if errors.Is(err, readmodel.ErrEventWithheld) {
		return false, nil
	}
	if err != nil {
		return true, fmt.Errorf("persist linked reply deletion: %w", err)
	}
	// A denied or ambiguous store outcome never counts as confirmed.
	if resultWrite.ReplyBlocked || resultWrite.SkipRelaySightings {
		return false, nil
	}
	if checkpoint != nil {
		if err := checkpoint.MarkEventProcessed(ctx, relayURL, e.ID, e.CreatedAt); err != nil {
			observeIngestEvidence(ctx, e.Kind, "checkpoint_error")
			return true, fmt.Errorf("persist linked reply deletion checkpoint: %w", err)
		}
	}
	if resultWrite.EventInserted {
		p.validCount.Add(1)
		metrics.IncIngestOutcome("valid")
		observeIngestEvidence(ctx, e.Kind, "inserted")
	} else {
		p.dupeCount.Add(1)
		metrics.IncIngestOutcome("duplicate")
		observeIngestEvidence(ctx, e.Kind, "duplicate")
	}
	return true, nil
}

func observeLinkedDeletionShape(ctx context.Context, shape string) {
	if lane, ok := ctx.Value(evidenceLaneKey{}).(string); ok {
		metrics.IncIngestLinkedDeletionShape(lane, shape)
	}
}
