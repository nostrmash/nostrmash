package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// InsertLinkedReplyDeletion is a guarded writer for a previously signature-
// validated kind-5 event. It exists for offline qualification. The runtime
// retains its current gate until this writer is explicitly wired.
func (s *PostgresStore) InsertLinkedReplyDeletion(ctx context.Context, event model.Event, tags [][]string,
	relayURL string, seenAt time.Time) (CanonicalInsertResult, error) {
	target := nostr.SingleDeletionTarget(event.Kind, tags)
	if target == "" || target == event.ID {
		return CanonicalInsertResult{}, readmodel.ErrEventWithheld
	}
	ctx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	// Take a fresh snapshot after locking the target so a previous writer's
	// tombstone is visible even on databases with a stricter default.
	options := pgx.TxOptions{IsoLevel: pgx.ReadCommitted}
	return s.insertCanonicalEvent(ctx, event, tags, relayURL, seenAt, options, func(ctx context.Context, tx pgx.Tx) error {
		return lockLinkedReplyDeletion(ctx, tx, event, target)
	})
}

func lockLinkedReplyDeletion(ctx context.Context, tx pgx.Tx, event model.Event, target string) error {
	// Serialize alternate deletions of one reply on the existing canonical
	// row. Keep its parent and the projected edge valid through commit.
	var id string
	err := tx.QueryRow(ctx, `
		SELECT reply.id
		FROM events reply
		JOIN thread_edges edge ON edge.child_event_id=reply.id
		JOIN events parent ON parent.id=edge.parent_event_id
		WHERE reply.id=$1 AND reply.pubkey=$2 AND reply.kind=1
		  AND reply.created_at<=$3 AND NOT reply.compact_reply AND NOT edge.parent_missing
		  AND parent.kind=1 AND parent.id<>reply.id
		FOR UPDATE OF reply NOWAIT FOR SHARE OF edge,parent NOWAIT
	`, target, event.Pubkey, event.CreatedAt).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return readmodel.ErrEventWithheld
	}
	if err != nil {
		return fmt.Errorf("lock signed deletion target: %w", err)
	}
	// A second READ COMMITTED statement sees the previous targeted write.
	// At most 33 exact-value index entries are examined, including unusual
	// tag positions. Saturation is indeterminate and keeps the existing gate.
	var allowed bool
	err = tx.QueryRow(ctx, `
		WITH refs AS MATERIALIZED (
		  SELECT event_id,value_index FROM event_tags
		  WHERE tag_name='e' AND value=$1 LIMIT 33
		)
		SELECT NOT EXISTS (SELECT FROM account_states WHERE pubkey=$2 AND state='blocked')
		       AND NOT EXISTS (SELECT FROM spam_accounts WHERE pubkey=$2)
		       AND CASE WHEN EXISTS (
		         SELECT FROM events d WHERE d.id=$3 AND d.pubkey=$2 AND d.kind=5
		       ) THEN true
		       ELSE (SELECT count(*)<33 FROM refs)
		         AND NOT EXISTS (
		           SELECT FROM refs JOIN events d ON d.id=refs.event_id
		           WHERE refs.value_index=0 AND d.pubkey=$2 AND d.kind=5
		         )
		         AND NOT relay_intel_deleted($2,1,'',reply.id,reply.created_at)
		       END
		FROM events reply WHERE reply.id=$1
	`, target, event.Pubkey, event.ID).Scan(&allowed)
	if err != nil {
		return fmt.Errorf("recheck deletion authority: %w", err)
	}
	if !allowed {
		return readmodel.ErrEventWithheld
	}
	return nil
}
