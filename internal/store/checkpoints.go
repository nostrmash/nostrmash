package store

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nostrmash/nostrmash/internal/model"
)

// GetIngestCheckpoint returns a checkpoint for relay/mode/filter_group, if present.
func (s *PostgresStore) GetIngestCheckpoint(
	ctx context.Context,
	relayURL string,
	mode string,
	filterGroup string,
) (*model.IngestCheckpoint, error) {
	if s == nil || s.pool == nil {
		return nil, fmt.Errorf("store is not initialized")
	}
	return getIngestCheckpoint(ctx, s.pool, relayURL, mode, filterGroup)
}

func getIngestCheckpoint(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}, relayURL, mode, filterGroup string) (*model.IngestCheckpoint, error) {
	relayURL = strings.TrimSpace(relayURL)
	mode = strings.TrimSpace(mode)
	filterGroup = strings.TrimSpace(filterGroup)
	if relayURL == "" || mode == "" || filterGroup == "" {
		return nil, fmt.Errorf("relay url, mode, and filter group are required")
	}

	var checkpoint model.IngestCheckpoint
	err := db.QueryRow(ctx, `
		SELECT relay_url, mode, filter_group, since, "until", cursor, last_event_id, last_progress_at,
		       last_connected_at, last_disconnected_at, eose_seen_at, eose_since, status, last_error, last_error_at, reconnect_count, updated_at
		FROM ingest_checkpoints
		WHERE relay_url = $1 AND mode = $2 AND filter_group = $3
	`,
		relayURL, mode, filterGroup,
	).Scan(
		&checkpoint.RelayURL,
		&checkpoint.Mode,
		&checkpoint.FilterGroup,
		&checkpoint.Since,
		&checkpoint.Until,
		&checkpoint.Cursor,
		&checkpoint.LastEventID,
		&checkpoint.LastProgressAt,
		&checkpoint.LastConnectedAt,
		&checkpoint.LastDisconnectedAt,
		&checkpoint.EOSESeenAt,
		&checkpoint.EOSESince,
		&checkpoint.Status,
		&checkpoint.LastError,
		&checkpoint.LastErrorAt,
		&checkpoint.ReconnectCount,
		&checkpoint.UpdatedAt,
	)
	if err != nil {
		if err == pgx.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("select checkpoint: %w", err)
	}
	return &checkpoint, nil
}

// UpsertIngestCheckpoint writes/updates checkpoint state atomically by key.
func (s *PostgresStore) UpsertIngestCheckpoint(ctx context.Context, checkpoint model.IngestCheckpoint) error {
	if s == nil || s.pool == nil {
		return fmt.Errorf("store is not initialized")
	}
	if strings.TrimSpace(checkpoint.Mode) == model.ModeBackfill {
		return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			if err := requireLegacyBackfill(ctx, tx); err != nil {
				return err
			}
			return upsertIngestCheckpoint(ctx, tx, checkpoint)
		})
	}
	return upsertIngestCheckpoint(ctx, s.pool, checkpoint)
}

func upsertIngestCheckpoint(ctx context.Context, db interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, checkpoint model.IngestCheckpoint) error {
	checkpoint.RelayURL = strings.TrimSpace(checkpoint.RelayURL)
	checkpoint.Mode = strings.TrimSpace(checkpoint.Mode)
	checkpoint.FilterGroup = strings.TrimSpace(checkpoint.FilterGroup)
	checkpoint.Status = strings.TrimSpace(checkpoint.Status)
	if checkpoint.RelayURL == "" || checkpoint.Mode == "" || checkpoint.FilterGroup == "" {
		return fmt.Errorf("relay url, mode, and filter group are required")
	}
	if checkpoint.Status == "" {
		return fmt.Errorf("checkpoint status is required")
	}
	updatedAt := checkpoint.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}

	_, err := db.Exec(ctx, `
		INSERT INTO ingest_checkpoints (
			relay_url, mode, filter_group, since, "until", cursor, last_event_id, last_progress_at,
			last_connected_at, last_disconnected_at, eose_seen_at, eose_since, status, last_error, last_error_at, reconnect_count, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
		ON CONFLICT (relay_url, mode, filter_group) DO UPDATE
		SET since = EXCLUDED.since,
			"until" = EXCLUDED."until",
			cursor = EXCLUDED.cursor,
			last_event_id = EXCLUDED.last_event_id,
			last_progress_at = EXCLUDED.last_progress_at,
			last_connected_at = EXCLUDED.last_connected_at,
			last_disconnected_at = EXCLUDED.last_disconnected_at,
			eose_since = CASE
			    WHEN EXCLUDED.eose_seen_at IS NOT NULL AND (
			        ingest_checkpoints.eose_seen_at IS NULL OR EXCLUDED.eose_seen_at > ingest_checkpoints.eose_seen_at
			    ) THEN EXCLUDED.eose_since ELSE ingest_checkpoints.eose_since END,
			eose_seen_at = greatest(ingest_checkpoints.eose_seen_at, EXCLUDED.eose_seen_at),
			status = EXCLUDED.status,
			last_error = EXCLUDED.last_error,
			last_error_at = EXCLUDED.last_error_at,
			reconnect_count = EXCLUDED.reconnect_count,
			updated_at = EXCLUDED.updated_at
	`,
		checkpoint.RelayURL,
		checkpoint.Mode,
		checkpoint.FilterGroup,
		checkpoint.Since,
		checkpoint.Until,
		checkpoint.Cursor,
		checkpoint.LastEventID,
		checkpoint.LastProgressAt,
		checkpoint.LastConnectedAt,
		checkpoint.LastDisconnectedAt,
		checkpoint.EOSESeenAt,
		checkpoint.EOSESince,
		checkpoint.Status,
		checkpoint.LastError,
		checkpoint.LastErrorAt,
		checkpoint.ReconnectCount,
		updatedAt,
	)
	if err != nil {
		return fmt.Errorf("upsert checkpoint: %w", err)
	}
	return nil
}

// SaveAnalyticsRelayCoverage records progress of one uninterrupted live subscription.
func (s *PostgresStore) SaveAnalyticsRelayCoverage(ctx context.Context, url, group string, start, end time.Time) error {
	return saveAnalyticsRelayCoverage(ctx, s.pool, url, group, start, end)
}

func saveAnalyticsRelayCoverage(ctx context.Context, db interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}, url, group string, start, end time.Time) error {
	_, err := db.Exec(ctx, `
		INSERT INTO analytics_relay_coverage (relay_url, filter_group, started_at, observed_through)
		VALUES ($1,$2,$3,$4)
		ON CONFLICT (relay_url,filter_group,started_at) DO UPDATE
		SET observed_through = greatest(analytics_relay_coverage.observed_through, excluded.observed_through)
	`, url, group, start, end)
	if err != nil {
		return fmt.Errorf("save Analytics relay coverage: %w", err)
	}
	return nil
}
