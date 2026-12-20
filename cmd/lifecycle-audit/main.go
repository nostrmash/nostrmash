// Command lifecycle-audit prices one configured lifecycle policy against
// indexed, read-only application data. It never schedules work.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/store/retention"
)

type pinManifest struct {
	PolicyDigest string   `json:"policy_digest"`
	Owner        string   `json:"owner"`
	EventIDs     []string `json:"event_ids"`
}

func readPins(path, digest string) (pinManifest, error) {
	const maxPinBytes = 20 * 1024
	file, err := os.Open(path)
	if err != nil {
		return pinManifest{}, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maxPinBytes+1))
	if err != nil {
		return pinManifest{}, err
	}
	if len(raw) > maxPinBytes {
		return pinManifest{}, fmt.Errorf("pin manifest exceeds 20 KiB")
	}
	var pins pinManifest
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&pins); err != nil {
		return pinManifest{}, fmt.Errorf("invalid pin manifest: %w", err)
	}
	if _, err := decoder.Token(); err != io.EOF || pins.PolicyDigest != digest ||
		(pins.Owner != "smartflowsocial" && pins.Owner != "operator") ||
		len(pins.EventIDs) < 1 || len(pins.EventIDs) > 256 {
		return pinManifest{}, fmt.Errorf("pin manifest requires a matching digest, a supported owner and 1–256 event IDs")
	}
	return pins, nil
}

func run() error {
	at := flag.String("at", "", "explicit RFC3339 observation boundary")
	pages := flag.Int("pages", 1, "read-only pages to compare, maximum 4")
	size := flag.Int("size", 64, "rows per page, maximum 128")
	family := flag.String("family", "canonical_background", "inspect canonical_background or superseded_versions")
	pinFile := flag.String("pins", "", "optional local manifest of additive protected references")
	custody := flag.Bool("registered-custody", false, "require four current signed inventories for this proposed generation")
	activeCustody := flag.Bool("active-custody", false, "require four current signed inventories for this elected generation")
	exactKind1 := flag.Bool("exact-kind1-candidates", false, "output at most 32 exact candidate hashes from one active-custody page")
	afterSeen := flag.String("after-first-seen", "", "resume exact kind-1 review after this RFC3339 observation time")
	afterID := flag.String("after-id", "", "resume exact kind-1 review after this event ID at the observation time")
	expirySQL := flag.Bool("print-kind1-expiry-install-sql", false, "print the separate DBA installation SQL without connecting to a database")
	expiryUpgradeSQL := flag.Bool("print-kind1-expiry-frontier-upgrade-sql", false, "print the exact dormant actor upgrade without a database connection")
	flag.Parse()
	if *expirySQL || *expiryUpgradeSQL {
		if flag.NFlag() != 1 || flag.NArg() != 0 {
			return fmt.Errorf("render the expiry installation SQL as a standalone operation")
		}
		sql := retention.Kind1ExpiryInstallSQL()
		if *expiryUpgradeSQL {
			var err error
			sql, err = retention.Kind1ExpiryFrontierUpgradeSQL()
			if err != nil {
				return err
			}
		}
		_, err := io.WriteString(os.Stdout, sql)
		return err
	}
	boundary, err := time.Parse(time.RFC3339, *at)
	if err != nil || boundary.After(time.Now()) || flag.NArg() != 0 ||
		*pages < 1 || *pages > 4 || *size < 1 || *size > 128 {
		return fmt.Errorf("provide a past -at observation boundary and at most 4 pages of 128 rows")
	}
	if *custody && *activeCustody {
		return fmt.Errorf("select either staged or active custody evidence")
	}
	if *exactKind1 && (!*activeCustody || *pages != 1 || *family != "canonical_background" || *pinFile != "") {
		return fmt.Errorf("exact kind-1 candidates require one page of canonical background with active custody")
	}
	if (*afterSeen != "" || *afterID != "") && (!*exactKind1 || *afterSeen == "" || *afterID == "") {
		return fmt.Errorf("supply the complete observation-time and ID cursor for one exact kind-1 page")
	}
	effective, err := config.LoadLifecyclePolicy()
	if err != nil {
		return err
	}
	selected := lifecycle.Family(*family)
	if effective.Application != "preview" || selected != lifecycle.Canonical && selected != lifecycle.Superseded {
		return fmt.Errorf("audit requires an explicit policy and a supported family")
	}
	horizon := effective.Retention[selected]
	if selected == lifecycle.Canonical && horizon.Mode != lifecycle.Finite {
		return fmt.Errorf("canonical background audit requires a finite horizon")
	}
	if selected == lifecycle.Superseded && (*pinFile != "" || *custody || *activeCustody) {
		return fmt.Errorf("the superseded-versions audit measures local references only")
	}
	var pins pinManifest
	if *pinFile != "" {
		pins, err = readPins(*pinFile, effective.Digest)
		if err != nil {
			return err
		}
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
	if selected == lifecycle.Superseded {
		var cursor retention.SupersededCursor
		results := make([]retention.SupersededPreview, 0, *pages)
		for i := 0; i < *pages; i++ {
			report, err := reader.PreviewSupersededLifecycle(ctx, effective, boundary, cursor, *size)
			if err != nil {
				return err
			}
			results = append(results, report)
			if report.Scanned < *size {
				break
			}
			cursor = report.Next
		}
		return json.NewEncoder(os.Stdout).Encode(struct {
			Digest string                        `json:"policy_digest"`
			Pages  []retention.SupersededPreview `json:"pages"`
		}{effective.Digest, results})
	}
	request := retention.LifecyclePreviewRequest{
		Generation: effective.Generation, AsOf: boundary, Days: *horizon.Days, Limit: *size,
		ProtectedIDs: pins.EventIDs,
	}
	if *custody || *activeCustody {
		request.EvidenceDigest = effective.Digest
		request.ActiveEvidence = *activeCustody
	}
	if *exactKind1 {
		if *afterSeen != "" {
			seen, err := time.Parse(time.RFC3339Nano, *afterSeen)
			if err != nil || !seen.Before(boundary) {
				return fmt.Errorf("the candidate cursor requires a past RFC3339 observation time")
			}
			request.After = retention.LifecycleCursor{FirstSeenAt: seen, ID: *afterID}
		}
		page, err := reader.PreviewKind1ExpiryPage(ctx, request)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(page)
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
		Owner   string                             `json:"supplied_pin_owner,omitempty"`
		Reports []retention.LifecyclePreviewReport `json:"pages"`
	}{effective.Digest, pins.Owner, results})
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
