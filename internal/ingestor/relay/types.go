package relay

import (
	"context"
	"log/slog"
	"time"
)

// State describes a relay connection lifecycle phase.
type State string

const (
	StateConnecting   State = "connecting"
	StateHealthy      State = "healthy"
	StateLagging      State = "lagging"
	StateBackingOff   State = "backing_off"
	StateDisabled     State = "disabled"
	StateErrored      State = "errored"
	StateDisconnected State = "disconnected"
)

// Status is the internal relay lifecycle snapshot for metrics/admin use.
type Status struct {
	URL          string
	State        State
	Since        time.Time
	LastProgress time.Time
	LastError    string
	Attempts     int
	Backoff      time.Duration
}

// Config controls relay lifecycle behavior.
type Config struct {
	Relays []string

	Allowlist      []string
	DisabledRelays []string

	ConnectTimeout time.Duration
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	LagThreshold   time.Duration

	StatusSink RelayStatusSink
}

// RelayStatusSink records durable relay lifecycle status transitions.
type RelayStatusSink interface {
	SetRelayStatus(ctx context.Context, relayURL string, state State, lastError string) error
}

// Message is an event payload or an ordered end-of-stored-events marker.
type Message struct {
	Payload       []byte
	StoredEvents  *StoredEventsBoundary
	PrimaryAt     time.Time
	PrimaryClosed bool
	subscription  *subscriptionEvidence
}

// StoredEventsBoundary records the bounds from one acknowledged live REQ.
type StoredEventsBoundary struct {
	Census bool
	Since  int64
	SeenAt time.Time
}

func (b StoredEventsBoundary) Valid() bool {
	return b.Since >= 0 && !b.SeenAt.IsZero() && b.Since <= b.SeenAt.Unix()
}

type storedEventsSink interface {
	RecordStoredEvents(context.Context, string, StoredEventsBoundary) error
}

func recordStoredEvents(ctx context.Context, sink RelayStatusSink, log *slog.Logger, relayURL string, boundary StoredEventsBoundary) {
	if recorder, ok := sink.(storedEventsSink); ok {
		if err := recorder.RecordStoredEvents(ctx, relayURL, boundary); err != nil {
			log.Warn("relay_eose_persist_failed", "relay_url", relayURL, "error", err)
		}
	}
}

// Connection represents an active relay connection.
type Connection interface {
	// Done closes when the connection drops. Err may be nil for clean close.
	Done() <-chan error
	Messages() <-chan Message
	Close() error
}

// Connector establishes relay connections.
type Connector interface {
	Connect(ctx context.Context, relayURL string) (Connection, error)
}

// SinceResolution describes a computed live subscription cursor.
type SinceResolution struct {
	Since                    int64
	Strategy                 string
	CheckpointSince          *int64
	BootstrapLookbackSeconds int64
	OverlapSeconds           int64
}

// SinceResolver computes per-relay "since" values for live subscriptions.
type SinceResolver interface {
	ResolveSince(ctx context.Context, relayURL string) (SinceResolution, error)
}
