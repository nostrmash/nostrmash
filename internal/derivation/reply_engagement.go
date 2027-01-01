package derivation

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
)

// The recompute reads the projected edge. Reversing with the current
// parent instead can debit another reply when the parent arrived later.
// Take the row lock before touching any stats or claims, in both directions.
func lockedReplyRecipient(ctx context.Context, tx pgx.Tx, source, target string) (string, error) {
	var recipient string
	err := tx.QueryRow(ctx, `
		SELECT COALESCE(target_pubkey,'') FROM reply_count_contributions
		WHERE source_event_id=$1 AND target_event_id=$2 FOR UPDATE
		`, source, target).Scan(&recipient)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read projected reply recipient: %w", err)
	}
	return recipient, nil
}

// PostgreSQL 18 returns both sides of the actual conflict update, including
// the case where two bundle attempts raced to insert the first edge.
func (h *Handlers) upsertReplyContribution(ctx context.Context, tx pgx.Tx, source, target string, version int, author string, created int64) error {
	var replaced bool
	var previous, current string
	err := tx.QueryRow(ctx, `
		INSERT INTO reply_count_contributions (
		source_event_id,target_event_id,derivation_version,source_pubkey,source_created_at,target_pubkey
		)
		VALUES ($1,$2,$3,$4,$5,(SELECT pubkey FROM events WHERE id=$2))
		ON CONFLICT (source_event_id,target_event_id) DO UPDATE SET
		derivation_version=EXCLUDED.derivation_version,
		source_pubkey=EXCLUDED.source_pubkey, source_created_at=EXCLUDED.source_created_at,
		target_pubkey=EXCLUDED.target_pubkey, projected_at=now()
		RETURNING old.source_event_id IS NOT NULL, COALESCE(old.target_pubkey,''), COALESCE(new.target_pubkey,'')
		`, source, target, version, author, created).Scan(&replaced, &previous, &current)
	if err != nil {
		return err
	}
	if !h.incrementalAuthorActivityDaily || !replaced || previous == current {
		return nil
	}
	if previous != "" && current != "" {
		return errors.New("reply target changed signing key")
	}
	if current == author || previous == author {
		return nil
	}
	// New bundles claim their own credits later. A reprojected reply can
	// change the recipient of an existing claim. Never replay the author's
	// post, advance a window, or infer one projection's claim from another.
	var daily, hourly bool
	err = tx.QueryRow(ctx, `
		SELECT EXISTS(SELECT FROM applied_stat_deltas WHERE event_id=$1 AND projection=$2),
		EXISTS(SELECT FROM applied_stat_deltas WHERE event_id=$1 AND projection=$3)
		`, source, statDeltaAuthorActivityDaily, statDeltaAuthorHourlyActivity).Scan(&daily, &hourly)
	if err != nil {
		return fmt.Errorf("check reply credits: %w", err)
	}
	at := time.Unix(created, 0).UTC()
	date := at.Truncate(24 * time.Hour)
	recipient, sign := current, int64(1)
	if recipient == "" {
		recipient, sign = previous, -1
	}
	if daily {
		v, err := resolveDerivationWriteVersion(ctx, tx, DerivationAuthorActivityDaily, AuthorActivityDailyVersion, "Project per-author daily post cadence and engagement aggregates", nil)
		if err != nil {
			return err
		}
		for _, d := range []activityDailyDelta{
			{pubkey: author, activityDate: date, engagementGiven: sign},
			{pubkey: recipient, activityDate: date, engagementReceived: sign},
		} {
			if err := upsertAuthorActivityDailyDeltaTx(ctx, tx, d, v); err != nil {
				return err
			}
		}
	}
	if hourly {
		d := hourlyActivityDelta{pubkey: recipient, engagementReceived: sign, replyReceived: sign}
		if err := upsertAuthorHourlyActivityDeltaTx(ctx, tx, d, date, int16(at.Weekday()), int16(at.Hour()), AuthorActivityWindowsVersion); err != nil {
			return err
		}
	}
	if !daily && !hourly {
		return nil
	}
	// Reprojection can be a standalone job and may lose the old target.
	// Preserve the existing in-flight claim invalidation and key deduplication.
	keys := []string{author, recipient}
	sort.Strings(keys)
	if _, err := tx.Exec(ctx, markProfileStatsSQL, keys); err != nil {
		return fmt.Errorf("mark changed reply profiles: %w", err)
	}
	if _, err := tx.Exec(ctx, markAuthorAnalyticsSQL, keys); err != nil {
		return fmt.Errorf("mark changed reply authors: %w", err)
	}
	return nil
}
