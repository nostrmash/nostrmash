// The operator verifies or builds one generation of bounded discovery indexes.
// It leaves existing generations and the active reader configuration intact.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
)

func main() {
	var floor string
	var current string
	flag.StringVar(&floor, "floor", "", "UTC date (defaults to 31 complete days ago)")
	flag.StringVar(&current, "rotate-from", "", "active verified UTC floor for the 91-day rotation check")
	build := flag.Bool("build", false, "build missing indexes after verifying an approved operating window")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Getenv("DATABASE_URL"), floor, current, *build); err != nil {
		slog.Error("discovery rank generation", "error", err)
		os.Exit(1)
	}
}

type rankIndex struct {
	name string
	keys string
}

func generation(day time.Time) []rankIndex {
	var indexes []rankIndex
	for _, window := range []string{"24h", "7d", "30d"} {
		suffix := window + "_" + day.Format("20060102")
		keys := "score_" + window + " DESC, created_at DESC, event_id"
		indexes = append(indexes, rankIndex{"note_rank_" + suffix, keys})
		indexes = append(indexes, rankIndex{"note_lang_rank_" + suffix, "primary_language, " + keys})
	}
	return indexes
}

func (i rankIndex) predicate(floor int64) string {
	predicate := fmt.Sprintf("(created_at >= %d)", floor)
	if strings.HasPrefix(i.keys, "primary_language") {
		predicate = "(" + predicate + " AND (primary_language IS NOT NULL))"
	}
	return predicate
}

func nextFloor(today time.Time, rawFloor, current string) (time.Time, string, error) {
	if rawFloor != "" && current != "" {
		return time.Time{}, "", errors.New("use either --floor or --rotate-from")
	}
	if current != "" {
		active, err := time.Parse(time.DateOnly, current)
		if err != nil || active.After(today.AddDate(0, 0, -31)) || active.Before(today.AddDate(0, 0, -121)) {
			return time.Time{}, "", errors.New("invalid or overdue active floor; use a fresh --floor for recovery")
		}
		if !active.After(today.AddDate(0, 0, -91)) {
			// A fixed successor is idempotent even when validation and
			// deployment take several runs.
			return active.AddDate(0, 0, 60), current, nil
		}
		return active, current, nil
	}
	if rawFloor == "" {
		rawFloor = today.AddDate(0, 0, -31).Format(time.DateOnly)
	}
	day, err := time.Parse(time.DateOnly, rawFloor)
	if err != nil || day.Before(today.AddDate(0, 0, -121)) || day.After(today.AddDate(0, 0, -31)) {
		return time.Time{}, "", errors.New("floor must be a UTC date between 31 and 121 days ago")
	}
	return day, "", nil
}

func run(ctx context.Context, databaseURL, floor, current string, build bool) error {
	day, prior, err := nextFloor(time.Now().UTC().Truncate(24*time.Hour), floor, current)
	if err != nil {
		return err
	}
	if databaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	ctx, cancel := context.WithTimeout(ctx, 55*time.Minute)
	defer cancel()
	cfg, err := pgx.ParseConfig(databaseURL)
	if err != nil {
		return errors.New("invalid database connection settings")
	}
	cfg.RuntimeParams["lock_timeout"] = "2s"
	cfg.RuntimeParams["statement_timeout"] = "8min"
	cfg.RuntimeParams["temp_file_limit"] = "64MB"
	cfg.RuntimeParams["maintenance_work_mem"] = "64MB"
	cfg.RuntimeParams["max_parallel_maintenance_workers"] = "0"
	db, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return errors.New("could not connect to generation target")
	}
	defer func() { _ = db.Close(context.Background()) }()
	var lock bool
	if err := db.QueryRow(ctx, "SELECT pg_try_advisory_lock(1067408534,1)").Scan(&lock); err != nil {
		return err
	}
	if !lock {
		return errors.New("another discovery index generation operation is active")
	}
	var schema string
	if err := db.QueryRow(ctx, "SELECT current_schema()").Scan(&schema); err != nil {
		return err
	}
	if prior != "" {
		active, _ := time.Parse(time.DateOnly, prior)
		for _, index := range generation(active) {
			valid, err := verifyIndex(ctx, db, schema, index, active.Unix())
			if err != nil {
				return err
			}
			if !valid {
				return fmt.Errorf("active generation is missing %s; preserve fallback and investigate", index.name)
			}
		}
	}
	for _, index := range generation(day) {
		valid, err := verifyIndex(ctx, db, schema, index, day.Unix())
		if err != nil {
			return err
		}
		if valid {
			continue
		}
		if !build {
			return fmt.Errorf("generation index %s is missing", index.name)
		}
		sql := fmt.Sprintf("CREATE INDEX CONCURRENTLY %s ON %s USING btree (%s) WHERE %s",
			pgx.Identifier{index.name}.Sanitize(), pgx.Identifier{schema, "note_discovery_stats"}.Sanitize(),
			index.keys, index.predicate(day.Unix()))
		if _, err := db.Exec(ctx, sql); err != nil {
			return fmt.Errorf("build %s: %w", index.name, err)
		}
		valid, err = verifyIndex(ctx, db, schema, index, day.Unix())
		if err != nil {
			return err
		}
		if !valid {
			return fmt.Errorf("build did not publish %s", index.name)
		}
	}
	fmt.Printf("NOSTRMASH_DISCOVERY_RANK_FLOOR_UTC=%s\n", day.Format(time.DateOnly))
	return nil
}

func verifyIndex(ctx context.Context, db *pgx.Conn, schema string, index rankIndex, floor int64) (bool, error) {
	var ready, rightTable bool
	var definition string
	err := db.QueryRow(ctx, `
		SELECT i.indisvalid AND i.indisready AND i.indislive,
		       t.relname='note_discovery_stats' AND t.relnamespace=n.oid,
		       pg_get_indexdef(c.oid)
		  FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
		  JOIN pg_index i ON i.indexrelid=c.oid JOIN pg_class t ON t.oid=i.indrelid
		 WHERE n.nspname=$1 AND c.relname=$2
	`, schema, index.name).Scan(&ready, &rightTable, &definition)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// The catalog may spell a bigint threshold with a cast. The keys, their
	// order, method, predicate and table still must match exactly.
	casted := fmt.Sprintf("'%d'::bigint", floor)
	definition = strings.ReplaceAll(definition, casted, fmt.Sprint(floor))
	keysAndPredicate := " USING btree (" + index.keys + ") WHERE " + index.predicate(floor)
	if !ready || !rightTable || !strings.HasSuffix(definition, keysAndPredicate) || strings.HasPrefix(definition, "CREATE UNIQUE") {
		return false, fmt.Errorf("index %s is invalid or has a different definition; retain prior generation", index.name)
	}
	return true, nil
}
