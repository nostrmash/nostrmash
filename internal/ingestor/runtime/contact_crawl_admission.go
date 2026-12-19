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
		checkSlot:              queue.CheckContactCrawlImportSlot,
		maxEdgeWritesPerAuthor: store.ContactCrawlFirstImportMaxTargets * jobs.ContactCrawlImportAttempts,
		handle: func(ctx context.Context, entry store.ContactListCrawlEntry, candidate crawlCandidate, cooldown time.Duration) error {
			deadline, ok := ctx.Deadline()
			grant, granted := ctx.Value(crawlPermitGrantKey{}).(crawlPermitGrant)
			if !ok || !granted || ctx.Err() != nil {
				return fmt.Errorf("crawl first import requires an active finite reservation")
			}
			if len(candidate.payload) > jobs.ContactCrawlImportMaxBytes {
				return fmt.Errorf("signed contact list exceeds first-import byte budget")
			}
			observedAt := time.Now().UTC()
			verified, err := processor.ValidateContactCrawlImport(candidate.payload, observedAt)
			if err != nil {
				return err
			}
			if verified.Event.Pubkey != entry.Pubkey || (!grant.adaptive && entry.Pubkey != grant.author) || entry.Lane != "first_import" || entry.Token == "" || cooldown <= 0 ||
				!store.CrawlFirstImportFits(entry.Pubkey, verified.RawJSON, verified.Event.Tags) {
				return fmt.Errorf("signed contact list exceeds first-import admission scope")
			}
			if drain := observedAt.Add(jobs.ContactCrawlImportDrain); deadline.After(drain) {
				deadline = drain
			}
			return queue.EnqueueContactCrawlImportFenced(ctx, jobs.ContactCrawlImportPayload{
				LifecycleGeneration: authority.Generation, LifecycleDigest: authority.Digest,
				Event: verified.RawJSON, Relay: candidate.relay, ObservedAt: observedAt,
				ValidUntil: deadline, Author: entry.Pubkey, ClaimToken: entry.Token, Cooldown: cooldown,
				PermitProcess: grant.process, MaxWALBytes: grant.maxWALBytes,
			}, func(ctx context.Context, tx pgx.Tx) error {
				if err := store.FenceContactCrawl(ctx, tx, authority); err != nil {
					return err
				}
				return store.LockContactCrawlFirstImportTx(ctx, tx, entry)
			})
		},
	}
}
