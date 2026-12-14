package runtime

import (
	"context"
	"fmt"
	"time"

	"github.com/nostrmash/nostrmash/internal/ingestor/live"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/store"
)

func newCrawlRecoveryAdmission(processor *live.Processor, queue *jobs.Queue) *crawlRecoveryAdmission {
	if processor == nil || queue == nil {
		return nil
	}
	return &crawlRecoveryAdmission{
		checkSlot: func(ctx context.Context, grant crawlPermitGrant) error {
			if err := queue.CheckContactCrawlImportSlot(ctx, grant.process); err != nil {
				return err
			}
			if grant.predecessor != "" {
				return queue.CheckContactCrawlRefreshCapacity(ctx)
			}
			return nil
		},
		maxEdgeWritesPerAuthor: store.ContactCrawlFirstImportMaxTargets * jobs.ContactCrawlImportAttempts,
		handle: func(ctx context.Context, entry store.ContactListCrawlEntry, candidate crawlCandidate, cooldown time.Duration) error {
			deadline, ok := ctx.Deadline()
			grant, granted := ctx.Value(crawlPermitGrantKey{}).(crawlPermitGrant)
			if !ok || !granted || ctx.Err() != nil {
				return fmt.Errorf("crawl admission requires an active finite reservation")
			}
			if len(candidate.payload) > jobs.ContactCrawlImportMaxBytes {
				return fmt.Errorf("signed contact list exceeds crawl byte budget")
			}
			observedAt := time.Now().UTC()
			verified, err := processor.ValidateContactCrawlImport(candidate.payload, observedAt)
			if err != nil {
				return err
			}
			if verified.Event.Pubkey != entry.Pubkey || entry.Pubkey != grant.author || entry.Token == "" || cooldown <= 0 ||
				!store.CrawlFirstImportFits(entry.Pubkey, verified.RawJSON, verified.Event.Tags) {
				return fmt.Errorf("signed contact list exceeds crawl admission scope")
			}
			if drain := observedAt.Add(jobs.ContactCrawlImportDrain); deadline.After(drain) {
				deadline = drain
			}
			payload := jobs.ContactCrawlImportPayload{
				Event: verified.RawJSON, Relay: candidate.relay, ObservedAt: observedAt,
				ValidUntil: deadline, Author: entry.Pubkey, ClaimToken: entry.Token, Cooldown: cooldown,
			}
			if grant.predecessor != "" {
				if verified.Event.ID != grant.candidate {
					return jobs.ErrContactCrawlRefreshGrant
				}
				return queue.EnqueueContactCrawlRefresh(ctx, payload, jobs.ContactCrawlRefreshGrant{
					Process: grant.process, Author: entry.Pubkey, PredecessorEventID: grant.predecessor,
					CandidateEventID: grant.candidate, ExpiresAt: deadline,
					MaxWALBytes: grant.maxWALBytes, RetirementWALBytes: grant.retirementWALBytes,
				})
			}
			payload.PermitProcess, payload.MaxWALBytes = grant.process, grant.maxWALBytes
			return queue.EnqueueContactCrawlImport(ctx, payload)
		},
	}
}
