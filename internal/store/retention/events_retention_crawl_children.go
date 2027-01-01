package retention

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

const maxCrawlRetirementFKs = 64

type crawlRetireFK struct {
	schema, table, column string
	indexed, leafCascade  bool
}

// Check the migrated database's actual foreign keys. A zero-child probe is
// necessary even for projected tables the scoped writer should have moved to
// the new winner. Refuse an unindexed FK, an unexpected cascading relation,
// or unsupported schema changes rather than leaving the cascade unpriced.
func checkCrawlRetirementChildren(ctx context.Context, tx pgx.Tx, eventID string) (count, bytes int64, err error) {
	// These relation locks are compatible with ordinary DML. Take the
	// same mode a delete needs to stabilize event FKs and the supported leaf
	// tables against concurrent ALTER TABLE and CREATE TRIGGER operations.
	if _, err := tx.Exec(ctx, `
		LOCK TABLE events, author_recent_events, event_relays, event_tags,
		           event_references, event_urls, event_attributes IN ROW EXCLUSIVE MODE NOWAIT
	`); err != nil {
		return 0, 0, err
	}
	// The lifecycle statement barrier validates our bound writer, and the
	// existing note-delete trigger only handles kind 1. Any new owner
	// of event-delete work needs its own bound before this path can use it.
	var hasEventDeleteTrigger bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (
		    SELECT 1 FROM pg_trigger t WHERE t.tgrelid='events'::regclass
		      AND NOT t.tgisinternal AND t.tgenabled<>'D' AND (t.tgtype::int & 8)<>0
                  AND NOT (t.tgname='lifecycle_write_barrier' AND t.tgtype=62
                           AND t.tgfoid='require_active_lifecycle_writer()'::regprocedure)
		      AND NOT (t.tgname='trg_search_document_note_delete'
		               AND t.tgfoid='delete_search_document_note()'::regprocedure)
		)
	`).Scan(&hasEventDeleteTrigger); err != nil {
		return 0, 0, err
	}
	if hasEventDeleteTrigger {
		return 0, 0, fmt.Errorf("%w: unsupported event delete trigger", ErrCrawlRetirementDeferred)
	}
	fks, err := crawlRetireForeignKeys(ctx, tx)
	if err != nil {
		return 0, 0, err
	}
	for _, fk := range fks {
		if !fk.indexed {
			return count, bytes, fmt.Errorf("%w: no bounded probe for %s.%s", ErrCrawlRetirementDeferred, fk.table, fk.column)
		}
		table := pgx.Identifier{fk.schema, fk.table}.Sanitize()
		column := pgx.Identifier{fk.column}.Sanitize()
		if !fk.leafCascade {
			// The predecessor is already locked FOR UPDATE. An FK insert
			// cannot finish while that lock is held, and this new READ
			// COMMITTED statement sees references committed before the lock.
			// A reference owned elsewhere only requires an existence check.
			var exists bool
			err := tx.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM "+table+" WHERE "+column+"=$1)", eventID).Scan(&exists)
			if err != nil {
				return count, bytes, fmt.Errorf("probe crawl predecessor dependents in %s.%s: %w", fk.table, fk.column, err)
			}
			if exists {
				return count, bytes, fmt.Errorf("%w: dependent state in %s.%s needs its owning retention path", ErrCrawlRetirementDeferred, fk.table, fk.column)
			}
			continue
		}

		cap := int64(crawlRetireMaxChildren) - count
		var childCount, childBytes int64
		err := tx.QueryRow(ctx, `
			SELECT count(*), coalesce(sum(bytes),0) FROM (
				SELECT pg_column_size(child) AS bytes FROM `+table+` child
				WHERE child.`+column+`=$1 LIMIT $2 FOR UPDATE NOWAIT
			) bounded
		`, eventID, cap+1).Scan(&childCount, &childBytes)
		count += childCount
		bytes += childBytes
		if err != nil {
			return count, bytes, fmt.Errorf("probe crawl predecessor dependents in %s.%s: %w", fk.table, fk.column, err)
		}
		if childCount > cap || bytes > crawlRetireMaxChildBytes {
			return count, bytes, fmt.Errorf("%w: %w at %s.%s", ErrCrawlRetirementDeferred, ErrCrawlRetirementOversized, fk.table, fk.column)
		}
	}
	return count, bytes, nil
}

func crawlRetireForeignKeys(ctx context.Context, tx pgx.Tx) ([]crawlRetireFK, error) {
	rows, err := tx.Query(ctx, `
		SELECT namespace.nspname, rel.relname, col.attname,
		       cardinality(c.conkey)=1 AND parent.attname='id' AND rel.relkind='r'
		       AND EXISTS (
		           SELECT 1 FROM pg_index i
		           JOIN pg_class idx ON idx.oid=i.indexrelid
		           JOIN pg_am am ON am.oid=idx.relam
		           WHERE i.indrelid=c.conrelid AND i.indkey[0]=col.attnum
		             AND i.indpred IS NULL AND i.indisvalid AND i.indisready AND i.indislive
		             AND am.amname='btree'
		       ) AS indexed,
		       c.confdeltype='c' AND namespace.nspname=current_schema()
		       AND rel.relname IN ('author_recent_events','event_relays','event_tags','event_references','event_urls','event_attributes')
		       AND NOT EXISTS (
		           SELECT 1 FROM pg_constraint d WHERE d.contype='f' AND d.confrelid=c.conrelid
		       )
		       AND NOT EXISTS (
		           SELECT 1 FROM pg_trigger t WHERE t.tgrelid=c.conrelid
		             AND NOT t.tgisinternal AND t.tgenabled<>'D' AND (t.tgtype::int & 8)<>0
                  AND NOT (t.tgname='lifecycle_write_barrier' AND t.tgtype=62
                           AND t.tgfoid='require_active_lifecycle_writer()'::regprocedure)
		       ) AS leaf_cascade
		FROM pg_constraint c
		JOIN pg_class rel ON rel.oid=c.conrelid
		JOIN pg_namespace namespace ON namespace.oid=rel.relnamespace
		JOIN pg_attribute col ON col.attrelid=c.conrelid AND col.attnum=c.conkey[1]
		JOIN pg_attribute parent ON parent.attrelid=c.confrelid AND parent.attnum=c.confkey[1]
		WHERE c.contype='f' AND c.confrelid='events'::regclass
		ORDER BY namespace.nspname,rel.relname,col.attname LIMIT $1
	`, maxCrawlRetirementFKs+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	fks := make([]crawlRetireFK, 0, maxCrawlRetirementFKs)
	for rows.Next() {
		var fk crawlRetireFK
		if err := rows.Scan(&fk.schema, &fk.table, &fk.column, &fk.indexed, &fk.leafCascade); err != nil {
			return nil, err
		}
		fks = append(fks, fk)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(fks) == 0 || len(fks) > maxCrawlRetirementFKs {
		return nil, fmt.Errorf("%w: unsupported event foreign key inventory", ErrCrawlRetirementDeferred)
	}
	return fks, nil
}

// trimCrawlRetirementChildren removes one small batch of duplicate storage
// after the canonical predecessor and retirement attempt are locked. The
// original signed event and all graph provenance stay intact. The catalogue
// check refuses foreign keys or delete triggers that could add more work.
func trimCrawlRetirementChildren(ctx context.Context, tx pgx.Tx, eventID string) (int64, int64, error) {
	const maxTrimRows = 64
	if _, err := tx.Exec(ctx, `LOCK TABLE event_relays, event_tags IN ROW EXCLUSIVE MODE NOWAIT`); err != nil {
		return 0, 0, err
	}
	fks, err := crawlRetireForeignKeys(ctx, tx)
	if err != nil {
		return 0, 0, err
	}
	for _, fk := range fks {
		if fk.table != "event_relays" && fk.table != "event_tags" {
			continue
		}
		if !fk.indexed || !fk.leafCascade {
			return 0, 0, fmt.Errorf("%w: auxiliary table %s is no longer a safe leaf", ErrCrawlRetirementDeferred, fk.table)
		}
		table := pgx.Identifier{fk.schema, fk.table}.Sanitize()
		column := pgx.Identifier{fk.column}.Sanitize()
		selection := "ORDER BY tag_index, value_index LIMIT $2"
		eligible := "true"
		if fk.table == "event_relays" {
			// Do not remove any first sighting. Read a bounded set before
			// checking the flag because some historical rows all carry it.
			selection = "ORDER BY relay_url LIMIT $2 OFFSET 1"
			eligible = "NOT is_first_seen"
		}
		var count, size int64
		err := tx.QueryRow(ctx, `
			WITH locked AS MATERIALIZED (
			    SELECT ctid, pg_column_size(child) AS bytes, `+eligible+` AS removable FROM `+table+` child
			    WHERE child.`+column+`=$1 `+selection+` FOR UPDATE NOWAIT
			), sized AS (SELECT coalesce(sum(bytes) FILTER (WHERE removable),0) AS bytes FROM locked),
			removed AS (
			    DELETE FROM `+table+` child USING locked l, sized s
			    WHERE child.ctid=l.ctid AND l.removable AND s.bytes<=$3 RETURNING 1
			)
			SELECT (SELECT count(*) FROM removed), (SELECT bytes FROM sized)
		`, eventID, maxTrimRows, crawlRetireMaxChildBytes).Scan(&count, &size)
		if err != nil {
			return 0, 0, err
		}
		if size > crawlRetireMaxChildBytes {
			return 0, size, fmt.Errorf("%w: auxiliary bytes exceed the batch allowance", ErrCrawlRetirementDeferred)
		}
		if count > 0 {
			return count, size, nil
		}
	}
	return 0, 0, fmt.Errorf("%w: no eligible auxiliary rows for partial cleanup", ErrCrawlRetirementDeferred)
}
