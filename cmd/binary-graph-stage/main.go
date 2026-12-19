// The shadow seeder copies complete signers in bounded transactions. The
// runner supplies the checkpoint from the last successful JSON output.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
)

func main() {
	after := flag.String("after", "", "last completed signer from the previous invocation")
	batch := flag.Int("signers", 16, "signers to copy (maximum 64, one commit per signer)")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := stage(ctx, os.Getenv("DATABASE_URL"), *after, *batch); err != nil {
		slog.Error("binary graph staging paused", "error", err)
		os.Exit(1)
	}
}

type copyReceipt struct {
	State  string `json:"state"`
	After  string `json:"after"`
	Copied int    `json:"copied"`
}

func stage(parent context.Context, databaseURL string, after string, batch int) error {
	if batch < 1 || batch > 64 {
		return errors.New("batch must contain 1 to 64 signers")
	}
	if after != "" {
		id, err := hex.DecodeString(after)
		if err != nil || len(id) != 32 || hex.EncodeToString(id) != after {
			return errors.New("resume anchor must be an exact lowercase 32-byte pubkey")
		}
	}
	ctx, cancel := context.WithTimeout(parent, 90*time.Second)
	defer cancel()
	cfg, err := pgx.ParseConfig(databaseURL)
	if err != nil || databaseURL == "" {
		return errors.New("a valid DATABASE_URL is required")
	}
	cfg.RuntimeParams["lock_timeout"] = "500ms"
	cfg.RuntimeParams["statement_timeout"] = "3s"
	cfg.RuntimeParams["application_name"] = "nostrmash-binary-graph-shadow"
	db, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return errors.New("could not connect to graph staging database")
	}
	defer func() { _ = db.Close(context.Background()) }()
	var enabled bool
	if err := db.QueryRow(ctx, "SELECT EXISTS(SELECT FROM binary_graph_control WHERE mirror_enabled)").Scan(&enabled); err != nil {
		return err
	}
	if !enabled {
		return errors.New("the binary mirror must be installed and enabled before copying")
	}
	// Repeated indexed successor probes avoid enumerating every duplicate
	// legacy edge of a hot signer. Empty signed winners are independently
	// enumerated from contact_lists_latest.
	rows, err := db.Query(ctx, `
		WITH RECURSIVE signers(pubkey,step) AS (
		    SELECT $1::text,0
		    UNION ALL
		    SELECT successor.pubkey,s.step+1 FROM signers s
		    CROSS JOIN LATERAL (
		      (SELECT pubkey FROM contact_lists_latest WHERE pubkey>s.pubkey ORDER BY pubkey LIMIT 1)
		      UNION ALL
		      (SELECT follower_pubkey FROM follower_edges WHERE follower_pubkey>s.pubkey ORDER BY follower_pubkey LIMIT 1)
		      ORDER BY pubkey LIMIT 1
		    ) successor
		  WHERE s.step < $2
		)
		SELECT pubkey FROM signers WHERE step>0 ORDER BY step
	`, after, batch)
	if err != nil {
		return err
	}
	signers, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	output := json.NewEncoder(os.Stdout)
	for committed, signer := range signers {
		var n int
		// graph_seed_signer takes the kind-3 coordinate lock. Each SELECT
		// commits independently. Record an anchor only after commit.
		if err := db.QueryRow(ctx, "SELECT graph_seed_signer($1)", signer).Scan(&n); err != nil {
			return fmt.Errorf("signer copy failed after %d committed signers in this invocation: %w", committed, err)
		}
		if err := output.Encode(copyReceipt{State: "copied", After: signer, Copied: n}); err != nil {
			return err
		}
		after = signer
	}
	state := "more"
	if len(signers) < batch {
		state = "end_of_cursor"
	}
	return output.Encode(copyReceipt{State: state, After: after})
}
