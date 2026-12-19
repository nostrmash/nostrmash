package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store"
)

func processContactCrawlImport(ctx context.Context, events *store.PostgresStore, handlers *derivation.Handlers, claim jobs.Job) error {
	var input jobs.ContactCrawlImportPayload
	if err := json.Unmarshal(claim.Payload, &input); err != nil {
		return fmt.Errorf("decode first-import reservation: %w", err)
	}
	settleUnused := func() error {
		err := events.SettleUnusedContactCrawlImport(ctx, claim, input)
		if errors.Is(err, jobs.ErrJobNotOwned) || errors.Is(err, store.ErrLifecycleGeneration) {
			return nil
		}
		return err
	}
	// The lifetime is fixed at dispatch, even if the worker restarts or the
	// ingestor issues another lease. Expiration settles unused work.
	if !input.ValidUntil.After(time.Now()) {
		metrics.IncContactListCrawlPubkey("admission_expired")
		return settleUnused()
	}
	ctx, cancel := context.WithDeadline(ctx, input.ValidUntil)
	defer cancel()

	if len(input.Event) > jobs.ContactCrawlImportMaxBytes {
		metrics.IncContactListCrawlPubkey("admission_over_budget")
		return settleUnused()
	}
	result := nostr.ParseAndValidate(input.Event, nostr.Options{})
	if !result.Valid() || result.Event.Kind != 3 || input.Author != result.Event.Pubkey || input.ClaimToken == "" || input.Cooldown <= 0 {
		return fmt.Errorf("first-import reservation contains an invalid contact event")
	}
	if nostr.ParseEventAttributes(result.Event.ID, result.Event.Tags).Expired(time.Now().Unix()) {
		metrics.IncContactListCrawlPubkey("admission_expired")
		return settleUnused()
	}
	event := model.Event{
		ID: result.Event.ID, Pubkey: result.Event.Pubkey, Kind: result.Event.Kind,
		CreatedAt: result.Event.CreatedAt, Sig: result.Event.Sig, Content: result.Event.Content,
		RawJSON: result.RawJSON, FirstSeenAt: input.ObservedAt,
	}
	var plan derivation.ContactCrawlProfileStatsPlan
	persisted, err := events.InsertCrawledContactList(ctx, claim, event, result.Event.Tags, input.Relay,
		store.ContactCrawlImportWork{
			Authority:   store.LifecycleProposalRef{Generation: input.LifecycleGeneration, Digest: input.LifecycleDigest},
			MaxWALBytes: input.MaxWALBytes,
			WALStartLSN: input.WALStartLSN,
			Preflight: func(ctx context.Context, tx pgx.Tx) error {
				var err error
				plan, err = handlers.CheckContactCrawlFirstImportTx(ctx, tx, event, result.Event.Tags)
				return err
			},
			Project: func(ctx context.Context, tx pgx.Tx, _ string) error {
				if err := handlers.DeriveContactCrawlFirstImportTx(ctx, tx, event, result.Event.Tags, plan); err != nil {
					return err
				}
				return store.MarkContactListFirstImportFetchedTx(ctx, tx, store.ContactListCrawlEntry{
					Pubkey: input.Author, Token: input.ClaimToken,
				}, event.ID, input.Cooldown)
			},
		})
	if persisted {
		metrics.IncContactListCrawlPubkey("admission_projected")
		metrics.RecordContactListCrawlCheck()
	}
	// A physical WAL brake takes precedence over a logical deferral. It
	// can fire on abort or after a successful commit due to other writers.
	if errors.Is(err, store.ErrContactCrawlWALBudget) {
		metrics.IncContactListCrawlPubkey("admission_wal_stop")
		return err
	}
	if errors.Is(err, derivation.ErrContactCrawlHistoryBudget) {
		metrics.IncContactListCrawlPubkey("admission_history_over_budget")
		return settleUnused()
	}
	if errors.Is(err, derivation.ErrContactCrawlImportDeferred) || errors.Is(err, jobs.ErrJobNotOwned) || errors.Is(err, store.ErrContactCrawlLeaseLost) || errors.Is(err, store.ErrLifecycleGeneration) {
		metrics.IncContactListCrawlPubkey("admission_deferred")
		return settleUnused()
	}
	if err != nil {
		metrics.IncContactListCrawlPubkey("admission_failed")
		return err
	}
	if !persisted {
		metrics.IncContactListCrawlPubkey("admission_deferred")
		return settleUnused()
	}
	return nil
}
