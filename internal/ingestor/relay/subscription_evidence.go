package relay

import (
	"context"
	"slices"
)

type subscriptionEvidence struct {
	name      string
	kinds     []int
	afterEOSE bool
}

type subscriptionEvidenceKey struct{}

func (m Message) withSubscriptionEvidence(ctx context.Context) context.Context {
	if m.subscription == nil {
		return ctx
	}
	return context.WithValue(ctx, subscriptionEvidenceKey{}, m.subscription)
}

// SubscriptionMismatch compares a known event kind with the subscription
// declared by the relay. The result is telemetry only.
func SubscriptionMismatch(ctx context.Context, kind int) string {
	source, ok := ctx.Value(subscriptionEvidenceKey{}).(*subscriptionEvidence)
	switch {
	case !ok:
		return ""
	case source.name == "unknown":
		return "unexpected_subscription"
	case !slices.Contains(source.kinds, kind):
		return "unexpected_" + source.name + "_kind"
	default:
		return ""
	}
}

// VerifiedSubscriptionLane identifies the local subscription that carried a
// verified kind. Frames outside the declared filters cannot advance a lane.
func VerifiedSubscriptionLane(ctx context.Context, kind int) string {
	source, ok := ctx.Value(subscriptionEvidenceKey{}).(*subscriptionEvidence)
	if !ok || !slices.Contains(source.kinds, kind) {
		return ""
	}
	switch source.name {
	case "primary", "census":
		return source.name
	default:
		return ""
	}
}

// PrimaryLiveReceipt identifies a frame delivered after the primary stored
// boundary. A fixture replay or hydrate path does not carry this evidence.
func PrimaryLiveReceipt(ctx context.Context, kind int) bool {
	source, ok := ctx.Value(subscriptionEvidenceKey{}).(*subscriptionEvidence)
	return ok && source.name == "primary" && source.afterEOSE && slices.Contains(source.kinds, kind)
}
