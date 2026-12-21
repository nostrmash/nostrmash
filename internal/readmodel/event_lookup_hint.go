package readmodel

import "context"

type eventLookupHintKey struct{}

type EventLookupHint struct {
	ID     string
	Author string
	Relays []string
}

// WithEventLookupHint carries routing advice for one exact event. The lookup
// client still validates the returned ID and treats each relay URL as untrusted.
func WithEventLookupHint(ctx context.Context, hint EventLookupHint) context.Context {
	if hint.Author == "" && len(hint.Relays) == 0 {
		return ctx
	}
	return context.WithValue(ctx, eventLookupHintKey{}, hint)
}

func EventLookupHintFor(ctx context.Context, eventID string) (EventLookupHint, bool) {
	hint, ok := ctx.Value(eventLookupHintKey{}).(EventLookupHint)
	return hint, ok && hint.ID == eventID
}
