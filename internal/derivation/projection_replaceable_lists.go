package derivation

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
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
		func(tags [][]string) json.RawMessage {
			contacts := make([]string, 0)
			for _, tag := range tags {
				if len(tag) < 2 || tag[0] != "p" {
					continue
				}
				value := strings.TrimSpace(tag[1])
				if value == "" {
					continue
				}
				contacts = append(contacts, value)
			}
			contacts = normalizeUniqueIDs(contacts)
			if len(contacts) == 0 {
				return json.RawMessage(`[]`)
			}
			encoded, err := json.Marshal(contacts)
			if err != nil {
				return json.RawMessage(`[]`)
			}
			return encoded
		},
		func(tx pgx.Tx, pubkey, winnerID string, winnerCreatedAt int64, payload json.RawMessage, writeVersion int) error {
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

			previousFollowed := make([]string, 0)
			rows, err := tx.Query(ctx, `
				SELECT followed_pubkey
				FROM follower_edges
				WHERE follower_pubkey = $1
			`, pubkey)
			if err != nil {
				return fmt.Errorf("load prior follower edges for author: %w", err)
			}
			for rows.Next() {
				var followedPubkey string
				if err := rows.Scan(&followedPubkey); err != nil {
					rows.Close()
					return fmt.Errorf("scan prior follower edge row: %w", err)
				}
				previousFollowed = append(previousFollowed, followedPubkey)
			}
			if err := rows.Err(); err != nil {
				rows.Close()
				return fmt.Errorf("read prior follower edge rows: %w", err)
			}
			rows.Close()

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
			if _, err := tx.Exec(ctx, `
				DELETE FROM follower_edges
				WHERE follower_pubkey = $1
			`, pubkey); err != nil {
				return fmt.Errorf("delete follower edges for author: %w", err)
			}

			var contacts []string
			if err := json.Unmarshal(payload, &contacts); err != nil {
				return fmt.Errorf("decode contact list payload: %w", err)
			}
			for _, followedPubkey := range contacts {
				followedPubkey = strings.TrimSpace(followedPubkey)
				if followedPubkey == "" {
					continue
				}
				if _, err := tx.Exec(ctx, `
					INSERT INTO follower_edges (
						followed_pubkey,
						follower_pubkey,
						source_event_id,
						contact_list_created_at,
						derivation_version
					)
					VALUES ($1, $2, $3, $4, $5)
					ON CONFLICT (followed_pubkey, follower_pubkey) DO UPDATE
					SET source_event_id = EXCLUDED.source_event_id,
					    contact_list_created_at = EXCLUDED.contact_list_created_at,
					    derivation_version = EXCLUDED.derivation_version,
					    updated_at = now()
				`, followedPubkey, pubkey, winnerID, winnerCreatedAt, followerWriteVersion); err != nil {
					return fmt.Errorf("upsert follower edge: %w", err)
				}
			}
			// A kind=3 contact list rewrite changes the follow graph for
			// the author and for every pubkey it starts or stops
			// following. True edge-diff gains are always
			// recorded to follower_gain_events (every "new followers"
			// reader uses them). When incremental profile stats are
			// enabled we additionally apply ±1 follower/following deltas
			// directly from the edge diff, and ±1 trusted_follower_count
			// when the author is in the published trust graph. Otherwise (and always for
			// discovery-stats) we enqueue dirty markers for out-of-band
			// recompute.
			//
			// Dirty markers are written inside the same transaction as
			// the contact_lists_latest / follower_edges writes so that a
			// rollback of the bundle step also rolls back the markers.
			if err := h.recordFollowerGainEventsTx(ctx, tx, winnerID, pubkey, previousFollowed, contacts, winnerCreatedAt, followerWriteVersion); err != nil {
				return err
			}
			if err := h.applyFollowerCountDeltasTx(ctx, tx, winnerID, pubkey, previousFollowed, contacts, versionOverride); err != nil {
				return err
			}
			impactedPubkeys := contactListImpactedPubkeys(pubkey, previousFollowed, contacts)
			if len(impactedPubkeys) == 0 {
				return nil
			}
			if _, err := tx.Exec(ctx, `
				INSERT INTO pending_profile_stats_recomputes (pubkey)
				SELECT unnest($1::text[])
				ON CONFLICT (pubkey) DO UPDATE SET marked_at = now()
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
		func(tags [][]string) json.RawMessage {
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

type replaceableListPayloadBuilder func(tags [][]string) json.RawMessage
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

	var pubkey string
	var kind int
	if err := h.pool.QueryRow(ctx, `
		SELECT pubkey, kind
		FROM events
		WHERE id = $1
	`, eventID).Scan(&pubkey, &kind); err != nil {
		return fmt.Errorf("load event for %s: %w", derivationName, err)
	}
	if kind != requiredKind {
		return nil
	}

	var winnerID string
	var winnerCreatedAt int64
	if err := h.pool.QueryRow(ctx, `
		SELECT id, created_at
		FROM events
		WHERE id = $1
	`, eventID).Scan(&winnerID, &winnerCreatedAt); err != nil {
		return fmt.Errorf("load event row for %s: %w", derivationName, err)
	}

	tags, err := h.loadEventTags(ctx, winnerID)
	if err != nil {
		return err
	}
	payload := buildPayload(tags)

	tx, err := h.pool.Begin(ctx)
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
	if err := upsert(tx, pubkey, winnerID, winnerCreatedAt, payload, writeVersion); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	return nil
}
