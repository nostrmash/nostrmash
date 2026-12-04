// Package relayvisit defines the handoff between the Registry and outbox probes.
package relayvisit

import (
	"context"
	"time"

	"github.com/gorilla/websocket"
)

// ClaimBaseline reserves an independently due baseline at the outbox endpoint.
// A nil lease leaves the outbox on its normal standalone path.
type ClaimBaseline func(ctx context.Context, key, endpoint string) Baseline

type Baseline interface {
	ConnectTimeout() time.Duration
	Check(ctx context.Context, conn *websocket.Conn, elapsed time.Duration) Session
	Release(ctx context.Context)
}

// Session describes the socket after the anonymous baseline closes its REQ.
type Session struct {
	SubscriptionID string
	Challenge      string
	Reusable       bool
}
