package runtime

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/ingestor/live"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/store"
)

func newCrawlRecoveryAdmission(processor *live.Processor, queue *jobs.Queue, authority store.LifecycleProposalRef) *crawlRecoveryAdmission {
	if processor == nil || queue == nil {
		return nil
	}
	return &crawlRecoveryAdmission{
		checkSlot: queue.CheckContactCrawlImportSlot,
		handle: func(ctx context.Context, process string, work store.ContactDispatch, candidate crawlCandidate, cooldown time.Duration, origin graphPressure) error {
			entry := work.ContactListCrawlEntry
			deadline, ok := ctx.Deadline()
			if !ok || ctx.Err() != nil {
				return fmt.Errorf("crawl requires a finite window")
			}
			const wal = 512 << 20
			if len(candidate.payload) > jobs.ContactCrawlImportMaxBytes {
				return fmt.Errorf("signed contact list exceeds crawl byte budget")
			}
			observedAt := time.Now().UTC()
			verified, err := processor.ValidateContactCrawlImport(candidate.payload, observedAt)
			if err != nil {
				return err
			}
			lane := "first_import"
			if work.Predecessor != "" {
				lane = "bounded_refresh"
			}
			if verified.Event.Pubkey != entry.Pubkey || entry.Lane != lane || entry.Token == "" || cooldown <= 0 {
				return fmt.Errorf("signed contact list exceeds crawl admission scope")
			}
			if drain := observedAt.Add(jobs.ContactCrawlImportDrain); deadline.After(drain) {
				deadline = drain
			}
			payload := jobs.ContactCrawlImportPayload{
				CriticalRecovery: origin.Recovery, GraphTier: &work.Tier, GraphEpoch: origin.Epoch, GraphMount: origin.MountID, GraphPG: origin.PGSystemID, LifecycleGeneration: authority.Generation, LifecycleDigest: authority.Digest,
				Event: verified.RawJSON, Relay: candidate.relay, ObservedAt: observedAt,
				ValidUntil: deadline, Author: entry.Pubkey, ClaimToken: entry.Token, Cooldown: cooldown,
			}
			fence := func(ctx context.Context, tx pgx.Tx) error {
				if err := store.FenceContactCrawl(ctx, tx, authority); err != nil {
					return err
				}
				if err := store.ReserveContactMutation(ctx, tx, entry.Token); err != nil {
					return err
				}
				return store.LockContactCrawlFirstImportTx(ctx, tx, entry)
			}
			if work.Predecessor != "" {
				if verified.Event.ID != candidate.event.ID {
					return jobs.ErrContactCrawlRefreshGrant
				}
				return queue.EnqueueContactCrawlRefreshFenced(ctx, payload, jobs.ContactCrawlRefreshGrant{
					Process: process, Author: entry.Pubkey, PredecessorEventID: work.Predecessor,
					CandidateEventID: candidate.event.ID, ExpiresAt: deadline,
					MaxWALBytes: wal, RetirementWALBytes: jobs.ContactCrawlRetirementWAL,
				}, fence)
			}
			payload.PermitProcess, payload.MaxWALBytes = process, wal
			return queue.EnqueueContactCrawlImportFenced(ctx, payload, fence)
		},
	}
}
