package live

import (
	"context"

	"github.com/nostrmash/nostrmash/internal/ingestor/relay"
	"github.com/nostrmash/nostrmash/internal/metrics"
)

type evidenceLaneKey struct{}

// WithEvidenceLane attaches the admission lane to telemetry without using
// relay URLs or keys as metric labels.
func WithEvidenceLane(ctx context.Context, lane string) context.Context {
	switch lane {
	case "configured", "registry", "hydration":
		return context.WithValue(ctx, evidenceLaneKey{}, lane)
	default:
		return ctx
	}
}

func observeIngestEvidence(ctx context.Context, kind int, outcome string) {
	lane, ok := ctx.Value(evidenceLaneKey{}).(string)
	if !ok {
		return
	}
	class := evidenceKind(kind)
	metrics.IncIngestClassOutcome(lane, class, outcome)
	if slot := relay.EvidenceSlot(ctx); slot != "" {
		metrics.IncIngestRelaySlotOutcome(slot, class, outcome)
	}
}

func evidenceKind(kind int) string {
	switch kind {
	case -1:
		return "unknown"
	case 0:
		return "profile"
	case 3:
		return "contacts"
	case 10002:
		return "relay_list"
	case 1:
		return "note"
	case 1111:
		return "comment"
	case 30311:
		return "live_activity"
	case 20, 21, 22, 30023, 34235, 34236:
		return "media_or_article"
	case 5:
		return "deletion"
	case 4, 1059:
		return "message"
	case 6, 7, 16, 1018, 1311, 9321, 9735:
		return "engagement"
	default:
		return "other"
	}
}

func observeSubscriptionMatch(ctx context.Context, kind int, cached bool) {
	outcome := relay.SubscriptionMismatch(ctx, kind)
	if outcome == "" {
		return
	}
	if cached {
		outcome += "_cached_id"
	}
	observeIngestEvidence(ctx, kind, outcome)
}
