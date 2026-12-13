package derivation

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Expand one account change from the indexed sources of ranking signals. Keep
// the underlying observations so reversing a decision uses the same path.
func (h *Handlers) ExpandSpamRankChange(ctx context.Context) error {
	return pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		var author string
		err := tx.QueryRow(ctx, `SELECT pubkey FROM spam_rank_changes ORDER BY pubkey LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&author)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		cutoff := time.Now().UTC().Add(-30 * 24 * time.Hour).Unix()
		_, err = tx.Exec(ctx, `
		WITH engagements(note,profile) AS (
		 SELECT target_event_id,target_pubkey FROM reply_count_contributions WHERE source_pubkey=$1 AND source_created_at >= $2
		 UNION ALL SELECT target_event_id,target_pubkey FROM reaction_events WHERE reactor_pubkey=$1 AND created_at >= $2
		 UNION ALL SELECT target_event_id,target_pubkey FROM repost_events WHERE reposter_pubkey=$1 AND created_at >= $2
		 UNION ALL SELECT event_id,receiver_pubkey FROM zap_receipts WHERE sender_pubkey=$1 AND created_at >= $2
		), affected(kind,id) AS (
		 SELECT 'note',note FROM engagements
		 UNION SELECT 'note',te.root_event_id FROM events e JOIN thread_edges te ON te.child_event_id=e.id
		   WHERE e.pubkey=$1 AND e.kind=1 AND e.created_at >= $2 AND NOT e.compact_reply
		 UNION SELECT 'profile',profile FROM engagements
		 UNION SELECT 'profile',e.pubkey FROM engagements g JOIN events e ON e.id=g.note WHERE g.profile IS NULL
		 UNION SELECT 'profile',f.followed_pubkey FROM follower_gain_events f WHERE f.follower_pubkey=$1 AND f.gained_at >= $2
		 UNION SELECT 'profile',f.followed_pubkey FROM follower_edges f WHERE f.follower_pubkey=$1
		 UNION SELECT 'profile',$1
		 UNION SELECT 'bookmark',be.target_event_id FROM bookmark_edges be WHERE be.bookmarker_pubkey=$1
		 UNION SELECT 'bookmark',rs.event_id FROM bookmark_edges be JOIN replaceable_state rs
		   ON rs.kind=30023 AND rs.pubkey=split_part(be.target_address,':',2)
		   AND be.target_address=('30023:'||rs.pubkey||':'||rs.d_tag)
		   WHERE be.bookmarker_pubkey=$1 AND be.target_address<>''
		)
		INSERT INTO spam_rank_refresh(target_type,target_id)
		SELECT kind,id FROM affected WHERE id<>'' ORDER BY kind,id
		ON CONFLICT(target_type,target_id) DO UPDATE SET retry_at='-infinity'
		`, author, cutoff)
		if err != nil {
			return fmt.Errorf("queue affected ranks: %w", err)
		}
		_, err = tx.Exec(ctx, `DELETE FROM spam_rank_changes WHERE pubkey=$1`, author)
		return err
	})
}

// Refresh one target per transaction so a large review does not hold a long
// transaction over unrelated notes or profiles. A failed target stays queued.
func (h *Handlers) RefreshNextSpamRank(ctx context.Context) (bool, error) {
	var kind, id string
	err := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, `SELECT target_type,target_id FROM spam_rank_refresh WHERE retry_at<=now() ORDER BY retry_at,target_type,target_id LIMIT 1 FOR UPDATE SKIP LOCKED`).Scan(&kind, &id)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		now := time.Now().UTC().Unix()
		switch kind {
		case "profile":
			weighting := h.engagementWeighting.normalized()
			locked, err := tryLockFollowerStatsTarget(ctx, tx, id)
			if err != nil {
				return err
			}
			if !locked {
				return deferSpamRankRefresh(ctx, tx, &kind, &id)
			}
			// A derive bundle can hold these locks until its statement timeout.
			// Waiting here used to fail the refresh and retry the same pubkey.
			for _, namespace := range []string{pubkeyLockNamespaceProfilePublicStats, pubkeyLockNamespaceProfileDiscoveryStats} {
				locked, err := tryLockPubkeyForWriteTx(ctx, tx, id, namespace)
				if err != nil {
					return err
				}
				if !locked {
					return deferSpamRankRefresh(ctx, tx, &kind, &id)
				}
			}
			if err := lockPubkeyForWriteTx(ctx, tx, id, pubkeyLockNamespaceProfilePublicStats); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE profile_public_stats SET trusted_follower_count=`+trustedFollowerCountSQL+` WHERE pubkey=$1`, id, weighting.MaxHops, weighting.UntrustedWeight); err != nil {
				return err
			}
			if err := h.refreshProfileDiscoveryStatsTx(ctx, tx, id, ProfileDiscoveryStatsVersion, now); err != nil {
				return err
			}
		case "note":
			root, err := hasThreadSummary(ctx, tx, id)
			if err != nil {
				return err
			}
			if root {
				if err := h.refreshThreadSummaryTx(ctx, tx, id, ThreadSummaryVersion); err != nil {
					return err
				}
			}
			if err := h.refreshNoteDiscoveryStatsTx(ctx, tx, id, NoteDiscoveryStatsVersion, now); err != nil {
				return err
			}
		case "bookmark":
			if err := recomputeBookmarkStatsTx(ctx, tx, []string{id}, BookmarkListsVersion); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unknown rank target type %q", kind)
		}
		_, err = tx.Exec(ctx, `DELETE FROM spam_rank_refresh WHERE target_type=$1 AND target_id=$2`, kind, id)
		return err
	})
	if err != nil && id != "" && ctx.Err() == nil {
		_, delayErr := h.pool.Exec(ctx, `UPDATE spam_rank_refresh SET retry_at=now()+interval '1 minute' WHERE target_type=$1 AND target_id=$2`, kind, id)
		err = errors.Join(err, delayErr)
	}
	return id != "", err
}

func deferSpamRankRefresh(ctx context.Context, tx pgx.Tx, kind, id *string) error {
	if _, err := tx.Exec(ctx, `UPDATE spam_rank_refresh SET retry_at=now()+interval '1 minute' WHERE target_type=$1 AND target_id=$2`, *kind, *id); err != nil {
		return err
	}
	*kind, *id = "", ""
	return nil
}
