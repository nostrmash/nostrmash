package trustworker

import (
	"context"
	"log/slog"
	"time"

	"github.com/nostrmash/nostrmash/internal/store/trust"
)

type qualifiedAudiencePublisher interface {
	AdvanceQualifiedAudience(context.Context) (trust.QualifiedAudienceProgress, error)
}

func runQualifiedAudienceShadow(ctx context.Context, log *slog.Logger, publisher qualifiedAudiencePublisher) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	var previous trust.QualifiedAudienceProgress
	for {
		started := time.Now()
		progress, err := publisher.AdvanceQualifiedAudience(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			log.Error("qualified_audience_shadow_failed", "phase", progress.Phase,
				"generation", progress.Generation, "duration_ms", time.Since(started).Milliseconds(), "error", err)
		} else if progress.Generation != 0 &&
			(progress.Generation != previous.Generation || progress.Phase != previous.Phase || progress.Reconciled != 0) {
			log.Info("qualified_audience_shadow_advanced", "phase", progress.Phase, "generation", progress.Generation,
				"duration_ms", time.Since(started).Milliseconds(), "reconciled", progress.Reconciled)
			previous = progress
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
