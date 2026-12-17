package relay

import (
	"context"
	"slices"
)

type subscriptionEvidence struct {
	name  string
	kinds []int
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
