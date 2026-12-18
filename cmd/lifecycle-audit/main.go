// Command lifecycle-audit prices one configured lifecycle policy against
// indexed, read-only application data. It never schedules work.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/store/retention"
)

func run() error {
	at := flag.String("at", "", "explicit RFC3339 observation boundary")
	pages := flag.Int("pages", 1, "read-only pages to compare, maximum 4")
	size := flag.Int("size", 64, "rows per page, maximum 128")
	flag.Parse()
	boundary, err := time.Parse(time.RFC3339, *at)
	if err != nil || boundary.After(time.Now()) || flag.NArg() != 0 ||
		*pages < 1 || *pages > 4 || *size < 1 || *size > 128 {
		return fmt.Errorf("provide a past -at observation boundary and at most 4 pages of 128 rows")
	}
	effective, err := config.ResolveLifecyclePolicy([]byte(os.Getenv("NOSTRMASH_LIFECYCLE_POLICY")))
	if err != nil {
		return err
	}
	horizon := effective.Retention[lifecycle.Canonical]
	if effective.Application != "preview" || horizon.Mode != lifecycle.Finite {
		return fmt.Errorf("audit requires an explicit finite canonical background policy")
	}
	dsn := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if dsn == "" {
		return fmt.Errorf("DATABASE_URL is required")
	}
	pg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return err
	}
	pg.MaxConns = 1
	pg.ConnConfig.RuntimeParams["application_name"] = "nostrmash-lifecycle-audit"
	pg.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := pgxpool.NewWithConfig(ctx, pg)
	if err != nil {
		return err
	}
	defer pool.Close()

	reader := retention.New(pool)
	request := retention.LifecyclePreviewRequest{
		Generation: effective.Generation, AsOf: boundary, Days: *horizon.Days, Limit: *size,
	}
	results := make([]retention.LifecyclePreviewReport, 0, *pages)
	for i := 0; i < *pages; i++ {
		report, err := reader.PreviewLifecycle(ctx, request)
		if err != nil {
			return err
		}
		results = append(results, report)
		if !report.PageFull {
			break
		}
		request.After = report.Next
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		Digest  string                             `json:"policy_digest"`
		Reports []retention.LifecyclePreviewReport `json:"pages"`
	}{effective.Digest, results})
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
