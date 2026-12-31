package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/derivation"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/store/retention"
)

func readCrawlRetirementPermit(path string) (retention.CrawlRetirementPermit, error) {
	const limit = 4096
	var permit retention.CrawlRetirementPermit
	info, err := os.Lstat(path)
	if err != nil {
		return permit, err
	}
	if !info.Mode().IsRegular() || info.Size() > limit || info.Mode().Perm()&0022 != 0 {
		return permit, fmt.Errorf("retirement permit must be a regular, privately writable file of at most %d bytes", limit)
	}
	file, err := os.Open(path)
	if err != nil {
		return permit, err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil {
		return permit, err
	}
	if !os.SameFile(info, opened) || opened.Mode().Perm()&0022 != 0 {
		return permit, fmt.Errorf("retirement permit changed while being opened")
	}
	raw, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return permit, err
	}
	if len(raw) > limit {
		return permit, fmt.Errorf("retirement permit exceeds %d bytes", limit)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&permit); err != nil {
		return permit, err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return permit, fmt.Errorf("unexpected trailing data in retirement permit")
	}
	return permit, nil
}

func runCrawlRetirement(ctx context.Context, log *slog.Logger, args []string) error {
	if len(args) != 1 {
		return fmt.Errorf("usage: worker crawl-retirement <operator-permit.json>")
	}
	permit, err := readCrawlRetirementPermit(args[0])
	if err != nil {
		return fmt.Errorf("read scoped retirement permit: %w", err)
	}
	cfg, err := config.LoadWorker()
	if err != nil {
		return fmt.Errorf("load worker config: %w", err)
	}
	policy := cfg.ReplaceableRetention
	if !policy.Enabled {
		return fmt.Errorf("replaceable event retention is disabled")
	}
	now := time.Now().UTC()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	pool, err := store.OpenPool(ctx, cfg.Shared.Database.URL, 2, "nostrmash-scoped-crawl-retirement")
	if err != nil {
		return err
	}
	defer pool.Close()
	ctx, err = store.EnsureServingSchemaReady(ctx, pool, "scoped-crawl-retirement", false, cfg.Shared.Lifecycle, cfg.Shared.LifecyclePin)
	if err != nil {
		return fmt.Errorf("verify scoped crawl retirement authority: %w", err)
	}
	sweeper := retention.New(pool)
	sweeper.SetIncrementalStatsReverser(derivation.NewHandlers(pool))
	result, err := sweeper.PurgeCrawlRefreshPredecessor(
		ctx, now.Add(-policy.MinAge), now.Add(-policy.DeadGrace), permit,
	)
	log.Info("scoped_crawl_retirement_result", "event_id", permit.EventID, "deleted", result.Deleted,
		"trimmed", result.Trimmed, "child_rows", result.ChildRows, "child_bytes", result.ChildBytes,
		"wal_bytes", result.WALBytes, "duration_ms", time.Since(now).Milliseconds(), "error", err)
	return err
}
