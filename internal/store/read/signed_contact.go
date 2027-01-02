package read

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// LocalSignedContactList reads the accepted source without waiting for a
// graph projection. A tie crossing the bounded window is unresolved.
// Fail closed when a surviving replaceable head identifies a better version.
func (s *Read) LocalSignedContactList(ctx context.Context, author string) (json.RawMessage, error) {
	var raw []byte
	var id string
	var created int64
	var unresolved bool
	err := s.pool.QueryRow(ctx, `
 SELECT coalesce(winner.id,''),coalesce(winner.created_at,0),
 winner.verification_over_budget OR EXISTS(
   SELECT FROM replaceable_state r WHERE r.pubkey=source.pubkey AND r.kind=3 AND r.d_tag=''
     AND (winner.id IS NULL OR r.created_at>winner.created_at OR (r.created_at=winner.created_at AND r.event_id<winner.id))
     AND NOT relay_intel_deleted(r.pubkey,3,'',r.event_id,r.created_at)
 ),
 CASE WHEN octet_length(e.raw_json::text)<=$2 THEN e.raw_json END
 FROM (VALUES($1::text)) source(pubkey)`+nostr.NewestAcceptedContactListSQL+`
 LEFT JOIN events e ON e.id=winner.id AND e.kind=3 AND e.pubkey=source.pubkey`, author, 2*nostr.ContactListWireBytes).Scan(&id, &created, &unresolved, &raw)
	if err != nil {
		return nil, err
	}
	if unresolved {
		return nil, errors.New("contact list winner unresolved")
	}
	if id == "" {
		return nil, nil
	}
	var compact bytes.Buffer
	if json.Compact(&compact, raw) != nil {
		return nil, errors.New("contact list payload unavailable")
	}
	checked := nostr.ValidateContactList(compact.Bytes(), nostr.Options{})
	if !checked.Valid() || checked.Event.Kind != 3 || checked.Event.Pubkey != author || checked.Event.ID != id || checked.Event.CreatedAt != created {
		return nil, errors.New("contact list source mismatch")
	}
	if nostr.ParseEventAttributes(id, checked.Event.Tags).Expired(time.Now().Unix()) {
		return nil, nil
	}
	return compact.Bytes(), nil
}

// RemoteContactCandidateAllowed checks a validated observation against the
// locally known deletion and version fences without writing or projecting it.
func (s *Read) RemoteContactCandidateAllowed(ctx context.Context, author, id string, createdAt int64) (bool, error) {
	var allowed bool
	err := s.pool.QueryRow(ctx, `
 SELECT NOT relay_intel_deleted(source.pubkey,3,'',$2,$3)
 AND NOT winner.verification_over_budget
 AND (winner.id IS NULL OR winner.created_at<$3 OR (winner.created_at=$3 AND winner.id>=$2))
 AND NOT EXISTS (
   SELECT FROM replaceable_state r
   WHERE r.pubkey=source.pubkey AND r.kind=3 AND r.d_tag=''
     AND (r.created_at>$3 OR (r.created_at=$3 AND r.event_id<$2))
     AND NOT relay_intel_deleted(r.pubkey,3,'',r.event_id,r.created_at)
 )
 AND NOT EXISTS (
   SELECT FROM contact_list_crawl q
   WHERE q.pubkey=source.pubkey AND q.deferred_id IS NOT NULL
     AND (q.deferred_expires_at IS NULL OR q.deferred_expires_at>extract(epoch FROM statement_timestamp()))
     AND (q.deferred_created_at>$3 OR (q.deferred_created_at=$3 AND q.deferred_id<$2))
     AND NOT relay_intel_deleted(q.pubkey,3,'',q.deferred_id,q.deferred_created_at)
 )
 FROM (VALUES($1::text)) source(pubkey)`+nostr.NewestAcceptedContactListSQL, author, id, createdAt).Scan(&allowed)
	return allowed, err
}

// ContactVersionDeleted checks applicable local evidence for a remote version.
func (s *Read) ContactVersionDeleted(ctx context.Context, author, id string, createdAt int64) (bool, error) {
	deleted, err := s.DeletedContactVersions(ctx, author, []string{id}, []int64{createdAt})
	return len(deleted) != 0, err
}

// DeletedContactVersions evaluates one bounded page against a single database
// snapshot. It uses the same deletion predicate as canonical contact reads.
func (s *Read) DeletedContactVersions(ctx context.Context, author string, ids []string, createdAt []int64) ([]string, error) {
	if len(ids) != len(createdAt) || len(ids) > readmodel.MaxContactLookupFrames {
		return nil, errors.New("invalid contact deletion page")
	}
	var deleted []string
	err := s.pool.QueryRow(ctx, `
 SELECT ARRAY(SELECT version.id
 FROM unnest($2::text[], $3::bigint[]) AS version(id, created_at)
 WHERE relay_intel_deleted($1,3,'',version.id,version.created_at))`,
		author, ids, createdAt).Scan(&deleted)
	return deleted, err
}
