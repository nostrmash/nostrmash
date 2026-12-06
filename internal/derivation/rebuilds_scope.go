package derivation

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
)

func (h *Handlers) scopeEventIDs(ctx context.Context, scope ProjectionRebuildScope) ([]string, error) {
	switch scope.Type {
	case RebuildScopeEvent:
		return h.queryEventIDs(ctx, `SELECT $1::text WHERE NOT EXISTS (SELECT FROM events WHERE id=$1 AND compact_reply)`, scope.EventID)
	case RebuildScopePubkey:
		return h.queryEventIDs(ctx, `
			SELECT id
			FROM events
			WHERE pubkey = $1 AND NOT compact_reply
			ORDER BY created_at ASC, id ASC
		`, scope.Pubkey)
	case RebuildScopeTimeRange:
		return h.queryEventIDs(ctx, `
			SELECT id
			FROM events
			WHERE created_at >= $1 AND NOT compact_reply
			  AND created_at <= $2
			ORDER BY created_at ASC, id ASC
		`, *scope.StartCreatedAt, *scope.EndCreatedAt)
	case RebuildScopeFull:
		return h.queryEventIDs(ctx, `
			SELECT id
			FROM events WHERE NOT compact_reply
			ORDER BY created_at ASC, id ASC
		`)
	default:
		return nil, fmt.Errorf("unsupported rebuild scope type %q", scope.Type)
	}
}

func (h *Handlers) queryEventIDs(ctx context.Context, query string, args ...any) ([]string, error) {
	rows, err := h.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query scope events: %w", err)
	}
	defer rows.Close()
	ids := make([]string, 0)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan scope event id: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read scope events: %w", err)
	}
	return ids, nil
}

func (h *Handlers) queryEventIDsByKinds(ctx context.Context, kinds ...int) ([]string, error) {
	if len(kinds) == 0 {
		return nil, fmt.Errorf("at least one kind is required")
	}
	return h.queryEventIDs(ctx, `
		SELECT id
		FROM events
		WHERE kind = ANY($1::int[]) AND NOT compact_reply
		ORDER BY created_at ASC, id ASC
	`, kinds)
}

func (h *Handlers) rebuildProjectEventIDs(
	ctx context.Context,
	derivationName string,
	eventIDs []string,
	project func(context.Context, string, *int) error,
	versionOverride *int,
) error {
	for _, eventID := range eventIDs {
		if err := project(ctx, eventID, versionOverride); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				continue
			}
			return fmt.Errorf("rebuild %s for event %s: %w", derivationName, eventID, err)
		}
	}
	return nil
}

func normalizeRebuildScope(scope ProjectionRebuildScope) (ProjectionRebuildScope, error) {
	out := ProjectionRebuildScope{
		Type: strings.ToLower(strings.TrimSpace(scope.Type)),
	}
	switch out.Type {
	case RebuildScopeFull:
		return out, nil
	case RebuildScopeEvent, "event-scoped":
		out.Type = RebuildScopeEvent
		out.EventID = strings.TrimSpace(scope.EventID)
		if out.EventID == "" {
			return out, fmt.Errorf("event_id is required for event rebuild scope")
		}
		return out, nil
	case RebuildScopePubkey, "pubkey-scoped":
		out.Type = RebuildScopePubkey
		out.Pubkey = strings.TrimSpace(scope.Pubkey)
		if out.Pubkey == "" {
			return out, fmt.Errorf("pubkey is required for pubkey rebuild scope")
		}
		return out, nil
	case RebuildScopeTimeRange, "time-range":
		out.Type = RebuildScopeTimeRange
		if scope.StartCreatedAt == nil || scope.EndCreatedAt == nil {
			return out, fmt.Errorf("start_created_at and end_created_at are required for time_range rebuild scope")
		}
		if *scope.StartCreatedAt > *scope.EndCreatedAt {
			return out, fmt.Errorf("start_created_at must be <= end_created_at")
		}
		out.StartCreatedAt = scope.StartCreatedAt
		out.EndCreatedAt = scope.EndCreatedAt
		return out, nil
	default:
		return out, fmt.Errorf("unsupported rebuild scope type %q", scope.Type)
	}
}
