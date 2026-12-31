package derivation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nostrmash/nostrmash/internal/lifecycle"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/contactlist"
	"github.com/nostrmash/nostrmash/internal/metrics"
)

func (h *Handlers) ProjectContactListsLatest(ctx context.Context, eventID string) error {
	return h.projectContactListsLatestWithVersion(ctx, eventID, nil)
}

func (h *Handlers) projectContactListsLatestWithVersion(ctx context.Context, eventID string, versionOverride *int) error {
	if err := h.projectReplaceableListLatest(
		ctx,
		eventID,
		3,
		DerivationContactListsLatest,
		ContactListsLatestVersion,
		"Project contact_lists_latest from kind=3 replaceables",
		versionOverride,
		func(pubkey string, tags [][]string) json.RawMessage {
			encoded, _ := json.Marshal(contactlist.Targets(pubkey, tags))
			return encoded
		},
		func(tx pgx.Tx, pubkey, winnerID string, winnerCreatedAt int64, payload json.RawMessage, writeVersion int) error {
			var previousID string
			var previousCreatedAt int64
			err := tx.QueryRow(ctx, `
				SELECT event_id, created_at FROM contact_lists_latest WHERE pubkey = $1
			`, pubkey).Scan(&previousID, &previousCreatedAt)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("load previous contact list: %w", err)
			}
			tag, err := tx.Exec(ctx, `
				INSERT INTO contact_lists_latest (
					pubkey, event_id, created_at, contacts_json, derivation_version
				)
				SELECT $1, $2, $3, $4, $5
				WHERE relay_intel_may_project($1, 3, '', $2, $3, NULL::text, NULL::bigint)
				ON CONFLICT (pubkey) DO UPDATE
				SET event_id = EXCLUDED.event_id,
				    created_at = EXCLUDED.created_at,
				    contacts_json = EXCLUDED.contacts_json,
				    derivation_version = EXCLUDED.derivation_version,
				    updated_at = now()
				WHERE relay_intel_may_project(
				    EXCLUDED.pubkey, 3, '', EXCLUDED.event_id, EXCLUDED.created_at,
				    contact_lists_latest.event_id, contact_lists_latest.created_at
				)
			`, pubkey, winnerID, winnerCreatedAt, payload, writeVersion)
			if err != nil {
				return fmt.Errorf("upsert contact_lists_latest: %w", err)
			}
			if tag.RowsAffected() == 0 {
				return nil
			}

			previousFollowed, err := queryStringColumnTx(ctx, tx, `
				SELECT followed_pubkey FROM follower_edges WHERE follower_pubkey = $1
			`, pubkey)
			if err != nil {
				return fmt.Errorf("load prior follower edges for author: %w", err)
			}
			var contacts []string
			if err := json.Unmarshal(payload, &contacts); err != nil {
				return fmt.Errorf("decode contact list payload: %w", err)
			}
			impactedPubkeys := contactListImpactedPubkeys(pubkey, previousFollowed, contacts)
			if versionOverride != nil {
				impactedPubkeys = normalizeUniqueIDs(append(impactedPubkeys, contacts...))
			}
			if err := lockFollowerStatsTargets(ctx, tx, impactedPubkeys); err != nil {
				return err
			}

			followerWriteVersion, err := resolveDerivationWriteVersion(
				ctx,
				tx,
				DerivationFollowerEdges,
				FollowerEdgesVersion,
				"Project follower edges from latest contact_lists_latest state",
				versionOverride,
			)
			if err != nil {
				return err
			}
			// Prelock the union before any statement fires certificate triggers.
			// Retained edges need fresh provenance but must not invalidate their
			// audience totals or look like a removal followed by a new follow.
			if _, err := tx.Exec(ctx, "SELECT lock_observed_follower_certificates($1, $2)", previousFollowed, contacts); err != nil {
				return fmt.Errorf("lock observed follower certificates: %w", err)
			}
			if len(previousFollowed) > 0 {
				if _, err := tx.Exec(ctx, `
     DELETE FROM follower_edges e WHERE e.follower_pubkey=$1
      AND NOT EXISTS (SELECT FROM unnest($2::text[]) k WHERE k=e.followed_pubkey)
    `, pubkey, contacts); err != nil {
					return fmt.Errorf("remove obsolete follows: %w", err)
				}
				if len(contacts) > 0 {
					if _, err := tx.Exec(ctx, `
      UPDATE follower_edges SET source_event_id=$2,contact_list_created_at=$3,derivation_version=$4,updated_at=now()
      WHERE follower_pubkey=$1 AND (source_event_id,contact_list_created_at,derivation_version)
       IS DISTINCT FROM ($2,$3,$4)
     `, pubkey, winnerID, winnerCreatedAt, followerWriteVersion); err != nil {
						return fmt.Errorf("refresh follow provenance: %w", err)
					}
				}
			}
			if len(contacts) > 0 {
				if _, err := tx.Exec(ctx, `
     INSERT INTO follower_edges(followed_pubkey,follower_pubkey,source_event_id,contact_list_created_at,derivation_version)
     SELECT k,$2,$3,$4,$5 FROM unnest($1::text[]) k
     WHERE NOT EXISTS (SELECT FROM follower_edges e WHERE e.follower_pubkey=$2 AND e.followed_pubkey=k)
    `, contacts, pubkey, winnerID, winnerCreatedAt, followerWriteVersion); err != nil {
					return fmt.Errorf("insert new follows: %w", err)
				}
			}
			// A coordinate lock plus atomic projection and deltas make a
			// repeated winner a no-op for counters, including when a previously
			// applied winner returns after deletion of a newer event.
			if versionOverride == nil && previousID != "" && previousCreatedAt < winnerCreatedAt {
				if err := h.recordFollowerListTransitionTx(ctx, tx, pubkey, previousID, winnerID, contacts, previousCreatedAt, winnerCreatedAt, followerWriteVersion); err != nil {
					return err
				}
			}
			if versionOverride != nil || (previousID == winnerID && len(impactedPubkeys) > 1) {
				// Explicit repair/replay can restore missing edges and drifted
				// counters without generating follower transitions.
				if err := markFollowerStatsForRepair(ctx, tx, impactedPubkeys); err != nil {
					return err
				}
			} else if err := h.applyFollowerCountDeltasTx(ctx, tx, pubkey, previousFollowed, contacts); err != nil {
				return err
			}
			// A crawler import repairs only the baselines reserved for a
			// bounded rebuild. Existing incremental profiles retain their
			// normal discovery and analytics rescore cadence.
			if h.crawlAdmission {
				return markFollowerStatsForRepair(ctx, tx, h.crawlRebuild)
			}
			if previousID == "" && len(contacts) == 0 && h.incrementalProfilePublicStats {
				if err := markFollowerStatsForRepair(ctx, tx, []string{pubkey}); err != nil {
					return err
				}
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO pending_profile_stats_recomputes (pubkey)
				SELECT pubkey FROM unnest($1::text[]) pubkey ORDER BY pubkey COLLATE "C"
				ON CONFLICT (pubkey) DO UPDATE
				SET marked_at = GREATEST(clock_timestamp(), pending_profile_stats_recomputes.marked_at + interval '1 microsecond')
				WHERE pending_profile_stats_recomputes.claim_token IS NOT NULL
			`, impactedPubkeys); err != nil {
				return fmt.Errorf("mark profile stats dirty for contact-list impacted pubkeys: %w", err)
			}
			return nil
		},
	); err != nil {
		return err
	}
	return h.projectRelayIntelEvent(ctx, eventID)
}

// contactListImpactedPubkeys returns the pubkeys whose profile stats a
// contact-list rewrite can change: the author, and each pubkey the author
// started or stopped following. A pubkey that is followed before and after
// keeps the same followers, so its counts, mutuals, and trusted followers do
// not move. Marking those too made every republished list of N follows queue
// N recomputes that each produced an unchanged row.
func contactListImpactedPubkeys(author string, previousFollowed, contacts []string) []string {
	previous := make(map[string]struct{}, len(previousFollowed))
	for _, p := range previousFollowed {
		if p = strings.TrimSpace(p); p != "" {
			previous[p] = struct{}{}
		}
	}
	next := make(map[string]struct{}, len(contacts))
	for _, p := range contacts {
		if p = strings.TrimSpace(p); p != "" {
			next[p] = struct{}{}
		}
	}
	impacted := []string{author}
	for p := range next {
		if _, kept := previous[p]; !kept {
			impacted = append(impacted, p)
		}
	}
	for p := range previous {
		if _, kept := next[p]; !kept {
			impacted = append(impacted, p)
		}
	}
	return normalizeUniqueIDs(impacted)
}

func (h *Handlers) ProjectRelayListsLatest(ctx context.Context, eventID string) error {
	return h.projectRelayListsLatestWithVersion(ctx, eventID, nil)
}

func (h *Handlers) projectRelayListsLatestWithVersion(ctx context.Context, eventID string, versionOverride *int) error {
	if err := h.projectReplaceableListLatest(
		ctx,
		eventID,
		10002,
		DerivationRelayListsLatest,
		RelayListsLatestVersion,
		"Project relay_lists_latest from kind=10002 replaceables",
		versionOverride,
		func(_ string, tags [][]string) json.RawMessage {
			relays := make([]string, 0)
			for _, tag := range tags {
				if len(tag) < 2 || tag[0] != "r" {
					continue
				}
				value := strings.TrimSpace(tag[1])
				if value == "" {
					continue
				}
				relays = append(relays, value)
			}
			relays = normalizeUniqueIDs(relays)
			if len(relays) == 0 {
				return json.RawMessage(`[]`)
			}
			encoded, err := json.Marshal(relays)
			if err != nil {
				return json.RawMessage(`[]`)
			}
			return encoded
		},
		func(tx pgx.Tx, pubkey, winnerID string, winnerCreatedAt int64, payload json.RawMessage, writeVersion int) error {
			_, err := tx.Exec(ctx, `
				INSERT INTO relay_lists_latest (
					pubkey, event_id, created_at, relays_json, derivation_version
				)
				SELECT $1, $2, $3, $4, $5
				WHERE relay_intel_may_project($1, 10002, '', $2, $3, NULL::text, NULL::bigint)
				ON CONFLICT (pubkey) DO UPDATE
				SET event_id = EXCLUDED.event_id,
				    created_at = EXCLUDED.created_at,
				    relays_json = EXCLUDED.relays_json,
				    derivation_version = EXCLUDED.derivation_version,
				    updated_at = now()
				WHERE relay_intel_may_project(
				    EXCLUDED.pubkey, 10002, '', EXCLUDED.event_id, EXCLUDED.created_at,
				    relay_lists_latest.event_id, relay_lists_latest.created_at
				)
			`, pubkey, winnerID, winnerCreatedAt, payload, writeVersion)
			if err != nil {
				return fmt.Errorf("upsert relay_lists_latest: %w", err)
			}
			return nil
		},
	); err != nil {
		return err
	}
	// Markers are stored in relay_role_memberships. relays_json stays a URL
	// array so existing discovery and API readers keep their contract.
	return h.projectRelayIntelEvent(ctx, eventID)
}

type replaceableListPayloadBuilder func(pubkey string, tags [][]string) json.RawMessage
type replaceableListUpserter func(tx pgx.Tx, pubkey, winnerID string, winnerCreatedAt int64, payload json.RawMessage, writeVersion int) error

func (h *Handlers) projectReplaceableListLatest(
	ctx context.Context,
	eventID string,
	requiredKind int,
	derivationName string,
	derivationVersion int,
	derivationDescription string,
	versionOverride *int,
	buildPayload replaceableListPayloadBuilder,
	upsert replaceableListUpserter,
) error {
	if h == nil || h.pool == nil {
		return fmt.Errorf("handlers are not initialized")
	}
	if buildPayload == nil || upsert == nil {
		return fmt.Errorf("projection handlers are not configured")
	}
	eventID = strings.TrimSpace(eventID)
	if eventID == "" {
		return fmt.Errorf("event id is required")
	}

	// Read one immutable signed version. Avoid materializing the raw JSON
	// when this invocation was for a different kind.
	var pubkey string
	var kind int
	var winnerCreatedAt int64
	var raw []byte
	started := time.Now()
	err := h.pool.QueryRow(ctx, `
		SELECT pubkey, kind, created_at,
		       CASE WHEN kind = $2 THEN raw_json::text ELSE '' END
		FROM events
		WHERE id = $1
	`, eventID, requiredKind).Scan(&pubkey, &kind, &winnerCreatedAt, &raw)
	op := "replaceable_list_source"
	if err == nil && kind == requiredKind {
		op = "replaceable_list_source_matching"
	}
	metrics.ObserveDBOperation(op, dbResultLabel(err), time.Since(started))
	if err != nil {
		return fmt.Errorf("load event for %s: %w", derivationName, err)
	}
	if kind != requiredKind {
		return nil
	}
	tags, err := decodeEventTags(raw)
	if err != nil {
		return err
	}
	payload := buildPayload(pubkey, tags)

	tx, err := lifecycle.BeginServingTx(ctx, h.pool)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	writeVersion, err := resolveDerivationWriteVersion(
		ctx,
		tx,
		derivationName,
		derivationVersion,
		derivationDescription,
		versionOverride,
	)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `SELECT relay_intel_lock_coordinate($1, $2, '')`, pubkey, requiredKind); err != nil {
		return fmt.Errorf("lock replaceable list coordinate: %w", err)
	}
	if err := upsert(tx, pubkey, eventID, winnerCreatedAt, payload, writeVersion); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}
