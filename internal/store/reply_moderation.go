package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
)

type moderationTargets struct {
	parent, root, parentAddress, rootAddress string
	isReply                                  bool
}

func replyTargets(kind int, tags [][]string) moderationTargets {
	var t moderationTargets
	switch kind {
	case 1:
		refs := nostr.DeriveETagReferences(tags)
		t.parent = nostr.FirstETagByRelation(refs, "reply")
		t.root = nostr.FirstETagByRelation(refs, "root")
		if t.parent == "" {
			t.parent = t.root
		}
		if t.root == "" {
			t.root = t.parent
		}
		t.isReply = t.parent != ""
	case 1111:
		t.isReply = true
		t.parent, t.root = nostr.FirstExactTag(tags, "e"), nostr.FirstExactTag(tags, "E")
		t.parentAddress, t.rootAddress = nostr.FirstAddress(tags, "a"), nostr.FirstAddress(tags, "A")
	}
	return t
}

func replyIngestPolicy(ctx context.Context, tx pgx.Tx, event model.Event) (string, error) {
	var policy string
	err := tx.QueryRow(ctx, `
        SELECT CASE WHEN EXISTS (SELECT FROM spam_accounts WHERE pubkey=$1) THEN 'block'
                    WHEN EXISTS (SELECT FROM confirmed_reply_patterns WHERE author_pubkey=$1
                         AND content_sha256=encode(sha256(convert_to(lower(trim($2::text)),'UTF8')),'hex'))
                    THEN 'compact' ELSE 'regular' END`, event.Pubkey, event.Content).Scan(&policy)
	if err != nil {
		return "", fmt.Errorf("read reply moderation: %w", err)
	}
	return policy, nil
}

func recordBlockedReply(ctx context.Context, tx pgx.Tx, event model.Event, t moderationTargets) error {
	parent := t.parent
	if parent == "" {
		parent = t.parentAddress
	}
	if parent == "" {
		parent = t.root
	}
	if parent == "" {
		parent = t.rootAddress
	}
	_, err := tx.Exec(ctx, `
        WITH stamp AS (SELECT (now() AT TIME ZONE 'UTC')::date AS day)
        INSERT INTO spam_reply_daily(pubkey,slot,day,observations,samples)
        SELECT $1, (day - DATE '1970-01-01') % 30, day, 1,
               jsonb_build_array(jsonb_build_object('id',$2::text,'parent',left($3::text,256),'text',left($4::text,256)))
        FROM stamp
        ON CONFLICT(pubkey,slot) DO UPDATE SET day=EXCLUDED.day,
          observations=CASE WHEN spam_reply_daily.day=EXCLUDED.day THEN spam_reply_daily.observations+1 ELSE 1 END,
          samples=CASE WHEN spam_reply_daily.day<>EXCLUDED.day THEN EXCLUDED.samples
                       WHEN jsonb_array_length(spam_reply_daily.samples)<3 AND
                            NOT spam_reply_daily.samples @> jsonb_build_array(jsonb_build_object('id',$2::text))
                       THEN spam_reply_daily.samples || EXCLUDED.samples ELSE spam_reply_daily.samples END`,
		event.Pubkey, event.ID, parent, event.Content)
	if err != nil {
		return fmt.Errorf("record suppressed reply observation: %w", err)
	}
	return nil
}

func insertCompactReplyLinks(ctx context.Context, tx pgx.Tx, event model.Event, tags [][]string, t moderationTargets) error {
	var err error
	if event.Kind == 1 {
		_, err = tx.Exec(ctx, `INSERT INTO thread_edges(child_event_id,child_created_at,parent_event_id,root_event_id,parent_missing,root_missing,derivation_version)
            VALUES($1,$2,$3,$4,NOT EXISTS(SELECT FROM events WHERE id=$3),NOT EXISTS(SELECT FROM events WHERE id=$4),1)`,
			event.ID, event.CreatedAt, t.parent, t.root)
	} else {
		_, err = tx.Exec(ctx, `INSERT INTO comment_edges(source_event_id,parent_event_id,root_event_id,parent_address,root_address,author_pubkey,created_at,derivation_version)
            VALUES($1,$2,$3,$4,$5,$6,$7,1)`, event.ID, t.parent, t.root, t.parentAddress, t.rootAddress, event.Pubkey, event.CreatedAt)
	}
	if err != nil {
		return fmt.Errorf("store compact reply link: %w", err)
	}
	attrs := nostr.ParseEventAttributes(event.ID, tags)
	if attrs.ExpiresAt != nil || attrs.ContentWarning {
		_, err = tx.Exec(ctx, `INSERT INTO event_attributes(event_id, expires_at, content_warning, content_warning_reason,derivation_version)
            VALUES ($1,$2,$3,$4,1)`, event.ID, attrs.ExpiresAt, attrs.ContentWarning, attrs.ContentWarningReason)
	}
	return err
}
