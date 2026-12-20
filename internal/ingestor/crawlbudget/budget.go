// Package crawlbudget reserves worst-case resource use before dispatching
// work during an explicitly scoped contact-list crawl pilot.
package crawlbudget

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var ErrStopped = errors.New("contact-list crawl pilot stopped")

// Resources stores upper bounds rather than observed usage. Reserve a full
// attempt even if some requests fail or accepted events project after stop.
type Resources struct {
	Authors             int64 `json:"authors"`
	Requests            int64 `json:"requests"`
	Bytes               int64 `json:"bytes"`
	Edges               int64 `json:"edges"`
	FirstImportAttempts int64 `json:"first_import_attempts"`
	WALBytes            int64 `json:"wal_bytes"`
}

func (r Resources) nonnegative() bool {
	return r.Authors >= 0 && r.Requests >= 0 && r.Bytes >= 0 && r.Edges >= 0 && r.FirstImportAttempts >= 0 && r.WALBytes >= 0
}

func (r Resources) within(remaining Resources) bool {
	return r.Authors <= remaining.Authors && r.Requests <= remaining.Requests &&
		r.Bytes <= remaining.Bytes && r.Edges <= remaining.Edges && r.FirstImportAttempts <= remaining.FirstImportAttempts && r.WALBytes <= remaining.WALBytes
}

func (r Resources) subtract(used Resources) Resources {
	return Resources{
		Authors: r.Authors - used.Authors, Requests: r.Requests - used.Requests,
		Bytes: r.Bytes - used.Bytes, Edges: r.Edges - used.Edges,
		FirstImportAttempts: r.FirstImportAttempts - used.FirstImportAttempts,
		WALBytes:            r.WALBytes - used.WALBytes,
	}
}

// Lease is a finite grant for a specific ingestor process. Its totals never
// reset when the pressure signal is renewed. An old lease cannot authorize a
// new process after a crash. To activate that process an operator must issue a
// grant explicitly bound to its fresh identity.
type Lease struct {
	Process   string    `json:"process"`
	ExpiresAt time.Time `json:"expires_at"`
	Maximum   Resources `json:"maximum"`
}

// Pressure must come from the trusted budget observer. HealthyUntil caps the
// remaining validity of the measurements used to issue this heartbeat.
type Pressure struct {
	HealthyUntil time.Time `json:"healthy_until"`
	Safe         bool      `json:"safe"`
	Suspended    bool      `json:"suspended,omitempty"`
}

// Guard latches hard stops for all dispatches on the lease, including
// concurrent callers. It owns the lifetime context that cancels in-flight work.
type Guard struct {
	mu           sync.Mutex
	ctx          context.Context
	stop         context.CancelFunc
	work         context.Context
	cancelWork   context.CancelFunc
	lease        Lease
	expiration   *time.Timer
	remaining    Resources
	healthyUntil time.Time
	reason       string
}

func New(ctx context.Context, process string, lease Lease, now time.Time) (*Guard, error) {
	if process == "" || process != lease.Process || !lease.ExpiresAt.After(now) ||
		!lease.Maximum.nonnegative() || lease.Maximum.Authors == 0 || lease.Maximum.Requests == 0 ||
		lease.Maximum.Bytes == 0 || lease.Maximum.Edges == 0 {
		return nil, fmt.Errorf("%w: invalid or expired grant for this process", ErrStopped)
	}
	ctx, stop := context.WithCancel(ctx)
	work, cancelWork := context.WithCancel(ctx)
	g := &Guard{ctx: ctx, stop: stop, work: work, cancelWork: cancelWork, lease: lease, remaining: lease.Maximum}
	g.mu.Lock()
	g.expiration = time.AfterFunc(time.Until(lease.ExpiresAt), g.expire)
	g.mu.Unlock()
	return g, nil
}

func (g *Guard) expire() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.reason == "" && !g.lease.ExpiresAt.After(time.Now()) {
		g.stopLocked("lease expired")
	}
}

// Renew extends the current process grant's deadline with fresh pressure.
// It never refills a resource, revives a latched guard, or extends a task
// already dispatched with its own deadline.
func (g *Guard) Renew(lease Lease, pressure Pressure, now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.checkPressure(pressure, now)
	if g.reason != "" || g.ctx.Err() != nil {
		return
	}
	if lease.Process != g.lease.Process || lease.Maximum != g.lease.Maximum || lease.ExpiresAt.Before(g.lease.ExpiresAt) {
		g.stopLocked("renewal changed the existing reservation")
		return
	}
	if g.work != nil && lease.ExpiresAt.After(g.lease.ExpiresAt) {
		g.lease.ExpiresAt = lease.ExpiresAt
		g.expiration.Reset(time.Until(lease.ExpiresAt))
	}
}

// Observe cancels in-flight work on a hard resource stop. Dispatchers must
// also bound each request by the heartbeat deadline returned from Reserve.
func (g *Guard) Observe(pressure Pressure, now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.checkPressure(pressure, now)
}

func (g *Guard) checkPressure(pressure Pressure, now time.Time) {
	if g.reason != "" {
		return
	}
	switch {
	case !g.lease.ExpiresAt.After(now):
		g.stopLocked("lease expired")
	case (!g.healthyUntil.IsZero() && !g.healthyUntil.After(now)) || !pressure.HealthyUntil.After(now):
		g.stopLocked("pressure telemetry expired")
	case pressure.Suspended && !pressure.Safe:
		if g.work != nil {
			g.cancelWork()
			g.work = nil
		}
		g.healthyUntil = pressure.HealthyUntil
	case pressure.Suspended:
		g.stopLocked("conflicting pressure authorization")
	case !pressure.Safe:
		g.stopLocked("pressure limit breached")
	default:
		if g.work == nil {
			g.work, g.cancelWork = context.WithCancel(g.ctx)
		}
		g.healthyUntil = pressure.HealthyUntil
	}
}

func (g *Guard) stopLocked(reason string) {
	g.reason = reason
	g.expiration.Stop()
	g.stop()
}

// Reserve authorizes a batch before claim/admission and never refunds it.
// The returned context is canceled by a stop, lease expiry or telemetry
// expiry. The caller cancels it after its finite work finishes.
func (g *Guard) Reserve(pressure Pressure, maximum Resources, now time.Time) (context.Context, context.CancelFunc, error) {
	return g.admit(pressure, maximum, now, true)
}

// Check permits one bounded queue lookup without spending a network or
// projection reservation. Reserve still owns the atomic debit at dispatch.
func (g *Guard) Check(pressure Pressure, maximum Resources, now time.Time) (context.Context, context.CancelFunc, error) {
	return g.admit(pressure, maximum, now, false)
}

func (g *Guard) admit(pressure Pressure, maximum Resources, now time.Time, charge bool) (context.Context, context.CancelFunc, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.checkPressure(pressure, now)
	if g.reason == "" && g.ctx.Err() == nil && (!maximum.nonnegative() || !maximum.within(g.remaining)) {
		g.stopLocked("insufficient remaining reservation")
	}
	if g.reason != "" {
		return nil, nil, fmt.Errorf("%w: %s", ErrStopped, g.reason)
	}
	if g.ctx.Err() != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrStopped, g.ctx.Err())
	}
	if g.work == nil {
		return nil, nil, fmt.Errorf("%w: pressure recovery pending", ErrStopped)
	}
	if charge {
		g.remaining = g.remaining.subtract(maximum)
	}
	deadline := pressure.HealthyUntil
	if g.lease.ExpiresAt.Before(deadline) {
		deadline = g.lease.ExpiresAt
	}
	ctx, cancel := context.WithDeadline(g.work, deadline)
	return ctx, cancel, nil
}

func (g *Guard) Done() <-chan struct{} {
	return g.ctx.Done()
}

func (g *Guard) Close() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.reason == "" {
		g.stopLocked("closed")
	}
}
