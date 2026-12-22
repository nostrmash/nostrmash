// Command observed-audience-proof verifies one enrolled pending target using
// bounded read batches and a short, version-checked certification transaction.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
)

func main() {
	target := flag.String("target", "", "existing enrolled pending target pubkey")
	finalize := flag.Bool("finalize", false, "certify only if the final snapshot matches every verified tuple")
	rehearse := flag.Bool("rehearse", false, "run the final tuple comparison without updating or locking the certificate")
	flag.Parse()
	if !regexp.MustCompile(`^[0-9a-f]{64}$`).MatchString(*target) || flag.NArg() != 0 {
		log.Fatal("supply exactly one already enrolled target")
	}
	if *finalize && *rehearse {
		log.Fatal("choose either -finalize or -rehearse")
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		log.Fatal("DATABASE_URL is required")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
	defer cancel()
	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		log.Fatal("invalid DATABASE_URL")
	}
	r, err := runProof(ctx, cfg, *target, *finalize, *rehearse)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("outcome=%s sources=%d count=%d read=%s slowest_page=%s publication=%s\n",
		r.status, r.sources, r.count, r.readDuration, r.slowestPage, r.publishDuration)
	if r.plan != "" {
		fmt.Print(r.plan)
	}
	if r.status != "ready" && r.status != "prepared" && r.status != "matched" {
		os.Exit(1)
	}
}

const edgeLimit = 42000
const pageSize = 128

type sourceProof struct {
	follower      string
	edgeVersion   string
	sourceVersion string
	valid         bool
}

type proofResult struct {
	status          string
	sources, count  int
	readDuration    time.Duration
	slowestPage     time.Duration
	publishDuration time.Duration
	plan            string
}

func runProof(ctx context.Context, cfg *pgx.ConnConfig, target string, finalize, rehearse bool) (proofResult, error) {
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return proofResult{}, fmt.Errorf("connect certificate reader: %w", err)
	}
	defer closeConnection(conn)
	reader, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return proofResult{}, err
	}
	// Keep the snapshot open until finalization. PostgreSQL retains the
	// verified row versions, so a deleted tuple slot cannot be reused under
	// our same ctid/xmin comparison. No certificate row lock is taken here.
	result, certificateVersion, proved, err := prepareProof(ctx, reader, target)
	if err != nil || result.status != "prepared" || (!finalize && !rehearse) {
		return result, err
	}
	started := time.Now()
	result.status, result.plan, err = compareProof(ctx, cfg, reader, target, certificateVersion, proved, finalize)
	result.publishDuration = time.Since(started)
	return result, err
}

func closeConnection(conn *pgx.Conn) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = conn.Close(ctx)
}

func prepareProof(ctx context.Context, tx pgx.Tx, target string) (result proofResult, version string, proved []sourceProof, err error) {
	started := time.Now()
	defer func() { result.readDuration = time.Since(started) }()
	if _, err := tx.Exec(ctx, proofDeadlines); err != nil {
		return result, "", nil, err
	}
	err = tx.QueryRow(ctx, certificateVersionSQL, target).Scan(&version)
	if err == pgx.ErrNoRows {
		result.status = "not_pending"
		return result, "", nil, nil
	}
	if err != nil {
		return result, "", nil, err
	}
	var candidates int
	if err := tx.QueryRow(ctx, candidateCountSQL, target, edgeLimit+1).Scan(&candidates); err != nil {
		return result, "", nil, err
	}
	if candidates > edgeLimit {
		result.status = "edge_budget"
		return result, "", nil, nil
	}

	proved = make([]sourceProof, 0, candidates)
	for cursor := ""; ; {
		began := time.Now()
		rows, err := tx.Query(ctx, readPageSQL, target, cursor, pageSize+1)
		if err != nil {
			return result, "", nil, err
		}
		page, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (sourceProof, error) {
			var p sourceProof
			err := row.Scan(&p.follower, &p.edgeVersion, &p.sourceVersion, &p.valid)
			return p, err
		})
		if err != nil {
			return result, "", nil, err
		}
		result.slowestPage = max(result.slowestPage, time.Since(began))
		last := len(page) <= pageSize
		if !last {
			cursor = page[pageSize].follower
			page = page[:pageSize]
		}
		for _, source := range page {
			result.sources++
			if !source.valid {
				result.status = "projection_conflict"
				return result, "", nil, nil
			}
			if source.sourceVersion != "" {
				result.count++
			}
		}
		proved = append(proved, page...)
		if last {
			break
		}
	}
	if len(proved) != candidates {
		return result, "", nil, fmt.Errorf("certificate snapshot changed during read")
	}
	result.status = "prepared"
	return result, version, proved, nil
}

func publishProof(ctx context.Context, cfg *pgx.ConnConfig, reader pgx.Tx, target, version string, proved []sourceProof) (string, error) {
	status, _, err := compareProof(ctx, cfg, reader, target, version, proved, true)
	return status, err
}

func compareProof(ctx context.Context, cfg *pgx.ConnConfig, reader pgx.Tx, target, version string, proved []sourceProof, finalize bool) (string, string, error) {
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return "", "", fmt.Errorf("connect certificate comparator: %w", err)
	}
	defer closeConnection(conn)
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return "", "", err
	}
	if _, err := tx.Exec(ctx, proofDeadlines+`
		CREATE TEMP TABLE verified_observed_sources (
			follower text PRIMARY KEY, edge_version text NOT NULL, source_version jsonb
		) ON COMMIT DROP;
	`); err != nil {
		return "", "", err
	}
	n, err := tx.CopyFrom(ctx, pgx.Identifier{"pg_temp", "verified_observed_sources"},
		[]string{"follower", "edge_version", "source_version"},
		pgx.CopyFromSlice(len(proved), func(i int) ([]any, error) {
			p := proved[i]
			var sourceVersion any
			if p.sourceVersion != "" {
				sourceVersion = p.sourceVersion
			}
			return []any{p.follower, p.edgeVersion, sourceVersion}, nil
		}))
	if err != nil {
		return "", "", err
	}
	if n != int64(len(proved)) {
		return "", "", fmt.Errorf("certificate proof staging incomplete")
	}
	versionSQL, decisionSQL := certificateVersionSQL, compareSQL
	if finalize {
		versionSQL += " FOR UPDATE NOWAIT"
		decisionSQL = publishSQL
	}
	var current string
	err = tx.QueryRow(ctx, versionSQL, target).Scan(&current)
	if err == pgx.ErrNoRows || (err == nil && current != version) {
		return "changed", "", nil
	}
	if err != nil {
		return "", "", err
	}
	var status string
	if err := tx.QueryRow(ctx, decisionSQL, target, edgeLimit+1, len(proved)).Scan(&status); err != nil {
		return "", "", err
	}
	// Fail if the proof snapshot was lost due to a disconnect or server
	// timeout while the final statement was running.
	if _, err := reader.Exec(ctx, "SELECT 1"); err != nil {
		return "", "", fmt.Errorf("certificate verification snapshot lost: %w", err)
	}
	if !finalize {
		if err := tx.QueryRow(ctx, certificateVersionSQL, target).Scan(&current); err == pgx.ErrNoRows || (err == nil && current != version) {
			return "changed", "", nil
		} else if err != nil {
			return "", "", err
		}
		rows, err := tx.Query(ctx, "EXPLAIN (COSTS OFF) "+compareSQL, target, edgeLimit+1, len(proved))
		if err != nil {
			return "", "", err
		}
		planLines, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return "", "", err
		}
		if status == "ready" {
			status = "matched"
		}
		return status, strings.Join(planLines, "\n") + "\n", tx.Rollback(ctx)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", "", err
	}
	return status, "", nil
}
