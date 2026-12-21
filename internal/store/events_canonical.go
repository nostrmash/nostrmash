package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nostrmash/nostrmash/internal/eventtags"
	"github.com/nostrmash/nostrmash/internal/jobs"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/traceutil"
)

type canonicalWritePath uint8

const (
	canonicalDirect canonicalWritePath = iota
	canonicalGuardedNote
	canonicalProfileLookup
	canonicalRelayLookup
	canonicalPublication
	canonicalBackfill
)

// InsertCanonicalEvent stores a canonical event, its expanded tags, and relay provenance.
// Event + tags + provenance are written in one transaction.
func (s *PostgresStore) InsertCanonicalEvent(
	ctx context.Context,
	event model.Event,
	tags [][]string,
	relayURL string,
	relaySeenAt time.Time,
) error {
	_, err := s.InsertCanonicalEventWithResult(ctx, event, tags, relayURL, relaySeenAt)
	return err
}

// InsertCanonicalEventWithResult stores canonical rows and returns whether this event id was new.
func (s *PostgresStore) InsertCanonicalEventWithResult(
	ctx context.Context,
	event model.Event,
	tags [][]string,
	relayURL string,
	relaySeenAt time.Time,
) (outcome CanonicalInsertResult, err error) {
	return s.insertCanonicalEvent(ctx, event, tags, relayURL, relaySeenAt, canonicalDirect)
}

// InsertBackfillEvent records an event from an explicitly bounded legacy
// historical page under the same runtime authority as its checkpoint.
func (s *PostgresStore) InsertBackfillEvent(ctx context.Context, event model.Event, tags [][]string,
	relayURL string, seenAt time.Time) (CanonicalInsertResult, error) {
	return s.insertCanonicalEvent(ctx, event, tags, relayURL, seenAt, canonicalBackfill)
}

// GuardedNoteVisible checks current local visibility for a signed kind-1 miss.
// The canonical writer repeats this check in the admission transaction.
func (s *PostgresStore) GuardedNoteVisible(ctx context.Context, id, pubkey string, createdAt int64) (bool, error) {
	return guardedNoteVisible(ctx, s.pool, id, pubkey, createdAt)
}

func guardedNoteVisible(ctx context.Context, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, id, pubkey string, createdAt int64) (bool, error) {
	var visible bool
	err := q.QueryRow(ctx, `
		SELECT NOT relay_intel_deleted($2, 1, '', $1, $3)
		   AND NOT EXISTS (SELECT FROM account_states WHERE pubkey=$2 AND state='blocked')
		   AND NOT EXISTS (SELECT FROM spam_accounts WHERE pubkey=$2)
	`, id, pubkey, createdAt).Scan(&visible)
	return visible, err
}

// InsertGuardedNote uses the canonical writer with the additional visible
// public-note check. This entry point serves authenticated exact-ID receipts.
func (s *PostgresStore) InsertGuardedNote(ctx context.Context, event model.Event, tags [][]string,
	relayURL string, seenAt time.Time) (CanonicalInsertResult, error) {
	if event.Kind != 1 {
		return CanonicalInsertResult{}, readmodel.ErrEventWithheld
	}
	return s.insertCanonicalEvent(ctx, event, tags, relayURL, seenAt, canonicalGuardedNote)
}

// InsertGuardedProfile accepts an exact signed profile receipt after the
// transport has verified its requested identity and observation.
func (s *PostgresStore) InsertGuardedProfile(ctx context.Context, event model.Event, tags [][]string,
	relayURL string, seenAt time.Time) (CanonicalInsertResult, error) {
	if event.Kind != 0 {
		return CanonicalInsertResult{}, readmodel.ErrEventWithheld
	}
	return s.insertCanonicalEvent(ctx, event, tags, relayURL, seenAt, canonicalProfileLookup)
}

func (s *PostgresStore) insertCanonicalEvent(ctx context.Context, event model.Event, tags [][]string,
	relayURL string, relaySeenAt time.Time, path canonicalWritePath) (outcome CanonicalInsertResult, err error) {
	started := time.Now()
	ctx, span := traceutil.StartSpan(ctx, "store.insert_canonical_event")
	defer func() {
		span.End(err)
		metrics.ObserveDBOperation("insert_canonical_event", dbResultFromErr(err), time.Since(started))
	}()
	if s == nil || s.pool == nil {
		return outcome, fmt.Errorf("store is not initialized")
	}
	if strings.TrimSpace(event.ID) == "" {
		return outcome, fmt.Errorf("event id is required")
	}
	if strings.TrimSpace(relayURL) == "" {
		return outcome, fmt.Errorf("relay url is required")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return outcome, fmt.Errorf("begin tx: %w", err)
	}
	workload := string(readmodel.AdmissionWorkloadFrom(ctx))
	txStarted := time.Now()
	defer func() {
		_ = tx.Rollback(ctx)
		if workload != "" {
			metrics.ObserveLookupAdmission(workload, "canonical_transaction", time.Since(txStarted))
		}
	}()
	switch path {
	case canonicalBackfill:
		if err := requireLegacyBackfill(ctx, tx); err != nil {
			return outcome, err
		}
		fallthrough
	case canonicalDirect:
		outcome, err = insertCanonicalEventTx(ctx, tx, event, tags, relayURL, relaySeenAt, s.jobPublisher)
	default:
		policy, closedBefore, claimErr := claimCanonicalLifecycle(ctx, tx)
		if claimErr != nil {
			return outcome, claimErr
		}
		if path == canonicalPublication {
			outcome, err = s.publishCanonicalWithPolicy(ctx, tx, policy, closedBefore, event, tags, relayURL, relaySeenAt)
		} else {
			outcome, err = s.hydrateCanonicalWithPolicy(ctx, tx, policy, closedBefore, path, event, tags, relayURL, relaySeenAt)
		}
	}
	if err != nil {
		return outcome, err
	}
	if err := tx.Commit(ctx); err != nil {
		if workload != "" {
			metrics.IncLookupAdmission(workload, "canonical", "unconfirmed_commit")
		}
		return outcome, fmt.Errorf("commit tx: %w", err)
	}
	if workload != "" {
		switch {
		case outcome.ReplyBlocked:
			metrics.IncLookupAdmission(workload, "canonical", "blocked")
		case outcome.EventInserted:
			readmodel.ObserveAdmissionInsertion(ctx)
			metrics.IncLookupAdmission(workload, "canonical", "inserted")
		default:
			metrics.IncLookupAdmission(workload, "canonical", "already_local")
		}
		if outcome.RelayRecorded {
			metrics.IncLookupAdmission(workload, "provenance", "recorded")
		} else {
			metrics.IncLookupAdmission(workload, "provenance", "not_recorded")
		}
	}
	return outcome, nil
}

func insertCanonicalEventTx(
	ctx context.Context,
	tx pgx.Tx,
	event model.Event,
	tags [][]string,
	relayURL string,
	relaySeenAt time.Time,
	publisher jobs.CanonicalEventPublisher,
) (outcome CanonicalInsertResult, err error) {
	now := time.Now().UTC()
	firstSeenAt := event.FirstSeenAt
	if firstSeenAt.IsZero() {
		firstSeenAt = now
	}
	insertedAt := event.InsertedAt
	if insertedAt.IsZero() {
		insertedAt = now
	}
	if relaySeenAt.IsZero() {
		relaySeenAt = firstSeenAt
	}

	targets := replyTargets(event.Kind, tags)
	policy := "regular"
	if targets.isReply {
		policy, err = replyIngestPolicy(ctx, tx, event)
		if err != nil {
			return outcome, err
		}
		if policy == "block" {
			if err := recordBlockedReply(ctx, tx, event, targets); err != nil {
				return outcome, err
			}
			outcome.ReplyBlocked = true
			return outcome, nil
		}
	}

	// Expansion checks the newest accepted list under the same lock. The
	// materialized CTE takes it before event, provenance and job writes
	// without adding a database round trip to kind-3 acceptance.
	err = tx.QueryRow(ctx, `
		WITH contact_list_coordinate AS MATERIALIZED (
			SELECT CASE WHEN $4::integer = 3 THEN relay_intel_lock_coordinate($2, 3, '') END
		)
		INSERT INTO events (
			id, pubkey, created_at, kind, sig, content, raw_json, first_seen_at, inserted_at, compact_reply
		)
		SELECT $1::text, $2::text, $3::bigint, $4::integer, $5::text, $6::text, $7::jsonb,
		       $8::timestamptz, $9::timestamptz, $10::boolean
		FROM contact_list_coordinate
		ON CONFLICT (id) DO UPDATE
		SET first_seen_at = LEAST(events.first_seen_at, EXCLUDED.first_seen_at)
		WHERE NOT EXCLUDED.compact_reply AND NOT events.compact_reply
		RETURNING (xmax = 0) AS inserted, compact_reply
	`,
		event.ID,
		event.Pubkey,
		event.CreatedAt,
		event.Kind,
		event.Sig,
		event.Content,
		event.RawJSON,
		firstSeenAt,
		insertedAt, policy == "compact",
	).Scan(&outcome.EventInserted, &outcome.SkipRelaySightings)
	if errors.Is(err, pgx.ErrNoRows) {
		outcome.SkipRelaySightings = true
		return outcome, nil
	}
	if err != nil {
		return outcome, fmt.Errorf("upsert event: %w", err)
	}

	if outcome.SkipRelaySightings || policy == "compact" {
		outcome.SkipRelaySightings = true
		if outcome.EventInserted {
			if err := insertCompactReplyLinks(ctx, tx, event, tags, targets); err != nil {
				return outcome, err
			}
		}
		return outcome, nil
	}
	expandedTags := ExpandEventTags(event.ID, event.Kind, tags)
	if len(expandedTags) > 0 {
		// Insert all expanded tags in a single round-trip via unnest arrays
		// instead of one Exec per tag. Tag-heavy events (e.g. large kind-3
		// contact lists) previously drove N round-trips and dominated ingest
		// latency and WAL churn. The event id is constant across rows, so it is
		// passed as a scalar rather than a repeated array column.
		tagNames := make([]string, len(expandedTags))
		tagIndexes := make([]int32, len(expandedTags))
		valueIndexes := make([]int32, len(expandedTags))
		values := make([]string, len(expandedTags))
		for i, tag := range expandedTags {
			tagNames[i] = tag.TagName
			tagIndexes[i] = int32(tag.TagIndex)
			valueIndexes[i] = int32(tag.ValueIndex)
			values[i] = tag.Value
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO event_tags (
				event_id, tag_name, tag_index, value_index, value
			)
			SELECT $1, t.tag_name, t.tag_index, t.value_index, t.value
			FROM unnest($2::text[], $3::int[], $4::int[], $5::text[])
				AS t(tag_name, tag_index, value_index, value)
			ON CONFLICT (event_id, tag_index, value_index) DO NOTHING
		`,
			event.ID,
			tagNames,
			tagIndexes,
			valueIndexes,
			values,
		)
		if err != nil {
			return outcome, fmt.Errorf("insert event tags: %w", err)
		}
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO event_relays (event_id, relay_url, seen_at, pubkey)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (event_id, relay_url) DO UPDATE
		SET seen_at = LEAST(event_relays.seen_at, EXCLUDED.seen_at),
		    pubkey = EXCLUDED.pubkey
	`,
		event.ID,
		relayURL,
		relaySeenAt,
		event.Pubkey,
	)
	if err != nil {
		return outcome, fmt.Errorf("upsert event relay: %w", err)
	}
	outcome.RelayRecorded = true

	if outcome.EventInserted {
		authoredDay := time.Unix(event.CreatedAt, 0).UTC().Format(time.DateOnly)
		if _, err := tx.Exec(ctx, "SELECT historical_admit($1,$2::date,$3,$4,'stored')",
			event.ID, authoredDay, event.Kind, event.Pubkey); err != nil {
			return outcome, fmt.Errorf("record historical admission: %w", err)
		}
		if err := indexNewAuthorFeedEventTx(ctx, tx, event, tags); err != nil {
			return outcome, err
		}
		if publisher == nil {
			return outcome, fmt.Errorf("canonical event job publisher is not configured")
		}
		if err := publisher.PublishCanonicalEventJobsTx(ctx, tx, event.ID); err != nil {
			return outcome, err
		}
	}

	return outcome, nil
}

// InsertEventRelayProvenance upserts only the relay-sighting row for an event
// that is already canonical. The live ingest dedup cache uses this on repeat
// sightings so relay activity rollups and author relay analytics (both fed
// from event_relays) stay accurate without re-running validation or the full
// canonical insert transaction.
func (s *PostgresStore) InsertEventRelayProvenance(
	ctx context.Context,
	eventID string,
	relayURL string,
	seenAt time.Time,
	pubkey string,
) (err error) {
	started := time.Now()
	defer func() {
		metrics.ObserveDBOperation("insert_event_relay_provenance", dbResultFromErr(err), time.Since(started))
	}()
	if s == nil || s.pool == nil {
		return fmt.Errorf("store is not initialized")
	}
	return insertEventRelayProvenance(ctx, s.pool, eventID, relayURL, seenAt, pubkey)
}

func (s *PostgresStore) InsertReplayProvenance(ctx context.Context, eventID, relayURL string, seenAt time.Time, pubkey string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := requireLegacyBackfill(ctx, tx); err != nil {
			return err
		}
		return insertEventRelayProvenance(ctx, tx, eventID, relayURL, seenAt, pubkey)
	})
}

func insertEventRelayProvenance(ctx context.Context, db interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, eventID, relayURL string, seenAt time.Time, pubkey string) error {
	if strings.TrimSpace(eventID) == "" {
		return fmt.Errorf("event id is required")
	}
	if strings.TrimSpace(relayURL) == "" {
		return fmt.Errorf("relay url is required")
	}
	if seenAt.IsZero() {
		seenAt = time.Now().UTC()
	}
	tag, err := db.Exec(ctx, `
		INSERT INTO event_relays (event_id, relay_url, seen_at, pubkey)
		SELECT $1::text,$2::text,$3::timestamptz,$4::text
		WHERE NOT EXISTS (SELECT FROM spam_accounts WHERE pubkey=$4)
		  AND NOT EXISTS (SELECT FROM confirmed_reply_patterns WHERE author_pubkey=$4)
		ON CONFLICT (event_id, relay_url) DO UPDATE
		SET seen_at = LEAST(event_relays.seen_at, EXCLUDED.seen_at),
		    pubkey = EXCLUDED.pubkey
	`,
		eventID,
		relayURL,
		seenAt,
		pubkey,
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23503" && pgErr.ConstraintName == "event_relays_event_id_fkey" {
			return ErrCachedSourceMissing
		}
		return fmt.Errorf("upsert event relay provenance: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrRecheckReplyPolicy
	}
	return nil
}

// ExpandEventTags deterministically expands raw Nostr tags into event_tags
// rows, applying the internal/eventtags persistence policy (allowlist +
// kind scope). Filtered tags remain available via events.raw_json.
func ExpandEventTags(eventID string, kind int, tags [][]string) []model.EventTag {
	totalValues := 0
	for _, tag := range tags {
		if len(tag) > 1 {
			totalValues += len(tag) - 1
		}
	}
	out := make([]model.EventTag, 0, totalValues)
	for tagIndex, tag := range tags {
		if len(tag) == 0 {
			continue
		}
		tagName := tag[0]
		if !eventtags.ShouldPersist(kind, tagName) {
			continue
		}
		for i := 1; i < len(tag); i++ {
			out = append(out, model.EventTag{
				EventID:    eventID,
				TagName:    tagName,
				TagIndex:   tagIndex,
				ValueIndex: i - 1,
				Value:      tag[i],
			})
		}
	}
	return out
}
