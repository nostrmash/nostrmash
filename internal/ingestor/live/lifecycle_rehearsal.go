package live

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nostrmash/nostrmash/internal/ingestor/relay"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

// SetLifecycleRehearsal is used by disposable integration fixtures. Serving
// startup only sets the preview and retains the normal writer.
func (p *Processor) SetLifecycleRehearsal(trial *store.LifecycleRehearsal, census CheckpointWriter) {
	p.lifecycleRehearsal = trial
	p.lifecycleCensusCheckpoint = census
}

func (p *Processor) lifecycleCheckpoint(ctx context.Context, kind int, primary CheckpointWriter) CheckpointWriter {
	if relay.SubscriptionMismatch(ctx, kind) != "" {
		return nil
	}
	if p.lifecycleRehearsal.AcquisitionIntent(lifecycle.Background, kind) == lifecycle.CensusOnly {
		return p.lifecycleCensusCheckpoint
	}
	return primary
}

func lifecycleReceiptPath(ctx context.Context, lookup *requestedObservation) lifecycle.AcquisitionPath {
	if lookup != nil {
		if lookup.profile != nil {
			return lifecycle.ProfileLookup
		}
		return lifecycle.EventLookup
	}
	if pool, ok := jobs.WorkerPoolFromContext(ctx); ok && pool == jobs.WorkerPoolBackfill {
		return lifecycle.Backfill
	}
	return lifecycle.Background
}

func (p *Processor) applyLifecycleRehearsal(ctx context.Context, relayURL string, seenAt time.Time, signed nostr.ValidationResult, checkpoint CheckpointWriter, lookup *requestedObservation) error {
	input := store.LifecycleIntake{Path: lifecycleReceiptPath(ctx, lookup), RelayURL: relayURL, SeenAt: seenAt}
	input.LiveObservation = input.Path == lifecycle.Background && relay.PrimaryLiveReceipt(ctx, signed.Event.Kind)
	if lookup != nil {
		input.RequestedID = lookup.eventID
		if lookup.profile != nil {
			input.RequestedPubkey = lookup.profile.pubkey
			input.RequestedCreatedAt = lookup.profile.createdAt
		}
	}
	result, err := p.lifecycleRehearsal.IngestValidated(ctx, input, signed)
	if err != nil {
		if lookup == nil && errors.Is(err, readmodel.ErrEventWithheld) {
			return nil
		}
		return err
	}
	if lookup != nil && result.Disposition != "canonical" && result.Disposition != "canonical_duplicate" {
		// The admission socket acknowledges persistence. A lookup-only
		// response belongs to the relay-backed read, outside the socket.
		return readmodel.ErrEventWithheld
	}
	if checkpoint != nil && result.VerifiedID != "" {
		if err := checkpoint.MarkEventProcessed(ctx, relayURL, result.VerifiedID, result.VerifiedCreatedAt); err != nil {
			return fmt.Errorf("persist lifecycle rehearsal checkpoint: %w", err)
		}
	}
	return nil
}
