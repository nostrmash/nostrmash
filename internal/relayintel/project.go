package relayintel

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nostrmash/nostrmash/internal/metrics"
)

// Project writes the winning role projection for one event.
// A losing event is a no-op. Replaying the winner reconciles its memberships.
func Project(ctx context.Context, tx pgx.Tx, in EventInput) error {
	if tx == nil || !HandlesKind(in.Kind) {
		return nil
	}
	parsed, err := Parse(in)
	if err != nil {
		return err
	}
	if parsed.Clear {
		return clearIfWinner(ctx, tx, in)
	}
	if parsed.Head.EventID == "" {
		return nil
	}
	head := parsed.Head
	if err := LockCoordinate(ctx, tx, head.Pubkey, head.SourceKind, head.DTag); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `SELECT relay_intel_lock_coordinate($1, $2, $3)`, head.Pubkey, head.SourceKind, head.DTag); err != nil && !SchemaMissing(err) {
		return fmt.Errorf("lock canonical coordinate: %w", err)
	}
	var locked string
	err = tx.QueryRow(ctx, `
		SELECT event_id FROM relay_config_heads
		WHERE pubkey = $1 AND source_kind = $2 AND d_tag = $3
		FOR UPDATE
	`, head.Pubkey, head.SourceKind, head.DTag).Scan(&locked)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) && !SchemaMissing(err) {
		return fmt.Errorf("lock relay config head: %w", err)
	}
	blocked, err := deletionBlocks(ctx, tx, head.Pubkey, head.SourceKind, head.DTag, head.EventID, head.CreatedAt)
	if err != nil {
		return err
	}
	if blocked {
		return nil
	}
	memberCount, memberDigest := MembershipDigest(parsed.Members)
	tag, err := tx.Exec(ctx, `
		INSERT INTO relay_config_heads (
			pubkey, source_kind, d_tag, event_id, created_at,
			explicitly_empty, client_side_only, declaration_source,
			invalid_endpoint_count, truncated, title, needs_replay,
			membership_count, membership_digest
		)
		SELECT $1, $2, $3, $4, $5,
			$6, $7, $8,
			$9, $10, $11, false,
			$12, $13
		WHERE relay_intel_may_project($1, $2, $3, $4, $5, NULL::text, NULL::bigint)
		ON CONFLICT (pubkey, source_kind, d_tag) DO UPDATE
		SET event_id = EXCLUDED.event_id,
		    created_at = EXCLUDED.created_at,
		    explicitly_empty = EXCLUDED.explicitly_empty,
		    client_side_only = EXCLUDED.client_side_only,
		    declaration_source = EXCLUDED.declaration_source,
		    invalid_endpoint_count = EXCLUDED.invalid_endpoint_count,
		    truncated = EXCLUDED.truncated,
		    title = EXCLUDED.title,
		    needs_replay = false,
		    membership_count = EXCLUDED.membership_count,
		    membership_digest = EXCLUDED.membership_digest,
		    updated_at = now()
		WHERE relay_intel_may_project(
		    EXCLUDED.pubkey, EXCLUDED.source_kind, EXCLUDED.d_tag,
		    EXCLUDED.event_id, EXCLUDED.created_at,
		    relay_config_heads.event_id, relay_config_heads.created_at
		)
	`, head.Pubkey, head.SourceKind, head.DTag, head.EventID, head.CreatedAt,
		head.ExplicitlyEmpty, head.ClientSideOnly, head.DeclarationSource,
		head.InvalidEndpoints, head.Truncated, head.Title, memberCount, memberDigest)
	if err != nil {
		return fmt.Errorf("upsert relay config head: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return nil
	}
	return replaceMembers(ctx, tx, head, parsed.Members, memberCount)
}

// ErrNotReady means the role tables are not in this database yet.
var ErrNotReady = errors.New("relay intelligence schema is not ready")

// ErrInvalidInput is a caller error. The message is safe to return.
var ErrInvalidInput = errors.New("invalid relay intelligence input")

// SchemaMissing reports a query that failed because a role table does not exist.
func LockCoordinate(ctx context.Context, tx pgx.Tx, pubkey string, kind int, dTag string) error {
	_, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, fmt.Sprintf("%s:%d:%s", pubkey, kind, dTag))
	if err != nil && !SchemaMissing(err) {
		return fmt.Errorf("lock relay coordinate: %w", err)
	}
	return nil
}

func SchemaMissing(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "42P01"
}

func deletionBlocks(ctx context.Context, tx pgx.Tx, pubkey string, kind int, dTag, eventID string, createdAt int64) (bool, error) {
	var one int
	err := tx.QueryRow(ctx, `
		SELECT 1 FROM deletion_events
		WHERE target_event_id = $1 AND deleter_pubkey = $2
		LIMIT 1
	`, eventID, pubkey).Scan(&one)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		if SchemaMissing(err) {
			return false, nil
		}
		return false, fmt.Errorf("check event deletion: %w", err)
	}
	addressSQL := `
		SELECT 1 FROM deletion_addresses
		WHERE pubkey = $1 AND kind = $2 AND created_at >= $4 AND d_tag = $3
		LIMIT 1
	`
	addressArgs := []any{pubkey, kind, dTag, createdAt}
	if !AddressableKind(kind) {
		addressSQL = `
			SELECT 1 FROM deletion_addresses
			WHERE pubkey = $1 AND kind = $2 AND created_at >= $3
			LIMIT 1
		`
		addressArgs = []any{pubkey, kind, createdAt}
	}
	err = tx.QueryRow(ctx, addressSQL, addressArgs...).Scan(&one)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, pgx.ErrNoRows) || SchemaMissing(err) {
		return false, nil
	}
	return false, fmt.Errorf("check address deletion: %w", err)
}

func wrapDB(err error) error {
	if err == nil || errors.Is(err, pgx.ErrNoRows) || errors.Is(err, ErrNotReady) {
		return err
	}
	if SchemaMissing(err) {
		return fmt.Errorf("%w", ErrNotReady)
	}
	return err
}

func clearIfWinner(ctx context.Context, tx pgx.Tx, in EventInput) error {
	if err := LockCoordinate(ctx, tx, in.Pubkey, in.Kind, ""); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `SELECT relay_intel_lock_coordinate($1, $2, '')`, in.Pubkey, in.Kind); err != nil && !SchemaMissing(err) {
		return fmt.Errorf("lock canonical coordinate: %w", err)
	}
	blocked, err := deletionBlocks(ctx, tx, in.Pubkey, in.Kind, "", in.EventID, in.CreatedAt)
	if err != nil || blocked {
		return err
	}
	var existingID string
	var existingCreated int64
	err = tx.QueryRow(ctx, `
		SELECT event_id, created_at
		FROM relay_config_heads
		WHERE pubkey = $1 AND source_kind = $2 AND d_tag = ''
	`, in.Pubkey, in.Kind).Scan(&existingID, &existingCreated)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("load relay config head: %w", err)
	}
	if err == nil && !wins(in.CreatedAt, in.EventID, existingCreated, existingID) {
		return nil
	}
	source := SourceModern
	if in.Kind == KindLegacyContact {
		source = SourceLegacy
	}
	head := Head{
		Pubkey: in.Pubkey, SourceKind: in.Kind, EventID: in.EventID, CreatedAt: in.CreatedAt,
		ExplicitlyEmpty: true, DeclarationSource: source,
	}
	emptyCount, emptyDigest := MembershipDigest(nil)
	tag, err := tx.Exec(ctx, `
		INSERT INTO relay_config_heads (
			pubkey, source_kind, d_tag, event_id, created_at,
			explicitly_empty, client_side_only, declaration_source,
			invalid_endpoint_count, truncated, title, needs_replay,
			membership_count, membership_digest
		)
		SELECT $1, $2, '', $3, $4,
			true, false, $5,
			0, false, '', false,
			$6, $7
		WHERE relay_intel_may_project($1, $2, '', $3, $4, NULL::text, NULL::bigint)
		ON CONFLICT (pubkey, source_kind, d_tag) DO UPDATE
		SET event_id = EXCLUDED.event_id,
		    created_at = EXCLUDED.created_at,
		    explicitly_empty = true,
		    declaration_source = EXCLUDED.declaration_source,
		    invalid_endpoint_count = 0,
		    truncated = false,
		    needs_replay = false,
		    membership_count = EXCLUDED.membership_count,
		    membership_digest = EXCLUDED.membership_digest,
		    updated_at = now()
		WHERE relay_intel_may_project(
		    EXCLUDED.pubkey, EXCLUDED.source_kind, EXCLUDED.d_tag,
		    EXCLUDED.event_id, EXCLUDED.created_at,
		    relay_config_heads.event_id, relay_config_heads.created_at
		)
	`, head.Pubkey, head.SourceKind, head.EventID, head.CreatedAt, head.DeclarationSource, emptyCount, emptyDigest)
	if err != nil {
		return fmt.Errorf("record cleared relay head: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return nil
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM relay_role_memberships
		WHERE pubkey = $1 AND source_kind = $2 AND d_tag = ''
		  AND created_at <= $3
	`, in.Pubkey, in.Kind, in.CreatedAt); err != nil {
		return fmt.Errorf("delete cleared memberships: %w", err)
	}
	return nil
}

// MembershipDigest is the canonical text of one bounded membership set.
// relay_intel_membership_digest builds the same text from the stored rows.
func MembershipDigest(members []Membership) (int, string) {
	type row struct{ role, url, marker string }
	chosen := make([]row, 0, len(members))
	index := map[string]int{}
	for _, member := range members {
		key := member.Role + "\x00" + member.URLKey
		if at, ok := index[key]; ok {
			chosen[at].marker = member.Marker
			continue
		}
		index[key] = len(chosen)
		chosen = append(chosen, row{role: member.Role, url: member.URLKey, marker: member.Marker})
	}
	sort.Slice(chosen, func(i, j int) bool {
		if chosen[i].role != chosen[j].role {
			return chosen[i].role < chosen[j].role
		}
		if chosen[i].url != chosen[j].url {
			return chosen[i].url < chosen[j].url
		}
		return chosen[i].marker < chosen[j].marker
	})
	var b strings.Builder
	for i, item := range chosen {
		if i > 0 {
			b.WriteByte(30)
		}
		b.WriteString(item.role)
		b.WriteByte(31)
		b.WriteString(item.url)
		b.WriteByte(31)
		b.WriteString(item.marker)
	}
	return len(chosen), b.String()
}

func replaceMembers(ctx context.Context, tx pgx.Tx, head Head, members []Membership, distinctMembers int) error {
	roles, keys := make([]string, len(members)), make([]string, len(members))
	urls, types := make([]string, len(members)), make([]string, len(members))
	sources, markers := make([]string, len(members)), make([]string, len(members))
	public := make([]bool, len(members))
	for i, member := range members {
		roles[i], keys[i] = member.Role, member.URLKey
		urls[i], types[i] = member.EndpointURL, member.EndpointType
		sources[i], markers[i], public[i] = member.DeclarationSource, member.Marker, member.PublicSafe
	}
	// The caller holds the coordinate locks. The delete and upsert touch disjoint
	// keys. Keep the last parsed row when multiple endpoints share one URL key.
	result, err := tx.Exec(ctx, `
		WITH desired AS MATERIALIZED (
			SELECT DISTINCT ON (role, url_key) role, url_key, endpoint_url, endpoint_type,
			       declaration_source, marker, public_safe
			FROM unnest($6::text[], $7::text[], $8::text[], $9::text[], $10::text[], $11::text[], $12::boolean[])
			     WITH ORDINALITY AS m(role, url_key, endpoint_url, endpoint_type, declaration_source, marker, public_safe, position)
			ORDER BY role, url_key, position DESC
		), removed AS (
			DELETE FROM relay_role_memberships AS existing
			WHERE existing.pubkey = $1 AND existing.source_kind = $2 AND existing.d_tag = $3
			  AND NOT EXISTS (SELECT 1 FROM desired WHERE desired.role = existing.role AND desired.url_key = existing.url_key)
		)
		INSERT INTO relay_role_memberships AS existing (
			pubkey, role, url_key, source_kind, d_tag, endpoint_url, endpoint_type,
			source_event_id, created_at, declaration_source, marker, public_safe
		)
		SELECT $1, role, url_key, $2, $3, endpoint_url, endpoint_type, $4, $5, declaration_source, marker, public_safe
		FROM desired
		ON CONFLICT (pubkey, role, url_key, source_kind, d_tag) DO UPDATE
		SET endpoint_url = EXCLUDED.endpoint_url,
		    endpoint_type = EXCLUDED.endpoint_type,
		    source_event_id = EXCLUDED.source_event_id,
		    created_at = EXCLUDED.created_at,
		    declaration_source = EXCLUDED.declaration_source,
		    marker = EXCLUDED.marker,
		    public_safe = EXCLUDED.public_safe,
		    updated_at = now()
		WHERE (existing.endpoint_url, existing.endpoint_type, existing.source_event_id, existing.created_at,
		       existing.declaration_source, existing.marker, existing.public_safe)
		   IS DISTINCT FROM
		      (EXCLUDED.endpoint_url, EXCLUDED.endpoint_type, EXCLUDED.source_event_id, EXCLUDED.created_at,
		       EXCLUDED.declaration_source, EXCLUDED.marker, EXCLUDED.public_safe)
	`, head.Pubkey, head.SourceKind, head.DTag, head.EventID, head.CreatedAt,
		roles, keys, urls, types, sources, markers, public)
	if err != nil {
		return fmt.Errorf("reconcile relay role memberships: %w", err)
	}
	if unchanged := int64(distinctMembers) - result.RowsAffected(); unchanged > 0 {
		metrics.AddRelayIntelMembershipUnchanged(unchanged)
	}
	return nil
}
