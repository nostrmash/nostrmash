package runtime

import (
	"context"
	"time"

	"github.com/nostrmash/nostrmash/internal/derivation"
)

// Each tick claims at most one moderation decision and spends a bounded
// amount of worker time draining affected targets. Multiple workers can share it.
func runSpamRankRefresh(ctx context.Context, log Logger, h *derivation.Handlers) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := h.ExpandSpamRankChange(ctx); err != nil {
				log.Error("spam_rank_expand_failed", "error", err)
			}
			end := time.Now().Add(2 * time.Second)
			for time.Now().Before(end) && ctx.Err() == nil {
				worked, err := h.RefreshNextSpamRank(ctx)
				if err != nil {
					log.Error("spam_rank_refresh_failed", "error", err)
					break
				}
				if !worked {
					break
				}
			}
		}
	}
}
