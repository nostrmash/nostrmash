package relay

import (
	"context"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/relayurl"
)

// DesiredSetProvider returns the current desired active relay URLs.
type DesiredSetProvider interface {
	GetDesiredActiveRelays(ctx context.Context) ([]string, error)
}

type DesiredSetFunc func(context.Context) ([]string, error)

func (f DesiredSetFunc) GetDesiredActiveRelays(ctx context.Context) ([]string, error) { return f(ctx) }

const (
	dynamicFailureLimit = 3
	dynamicCooldown     = 10 * time.Minute
	// This is an upper bound on metric cardinality. The admission policy
	// separately decides whether another relay may be connected.
	maxEvidenceSlots = 20
)

// Reconciler dynamically adds and removes relay connections to match a desired set,
// without requiring full restart of the relay manager.
type Reconciler struct {
	log           *slog.Logger
	connector     Connector
	handler       MessageHandler
	statusSink    RelayStatusSink
	provider      DesiredSetProvider
	pollInterval  time.Duration
	drainTimeout  time.Duration
	connectConfig Config
	guarded       bool
	dynamicSlots  int
	awaitDial     func(context.Context) error

	mu           sync.Mutex
	managers     map[string]*managedRelay
	cooling      map[string]time.Time
	fallbackURLs []string
	healthy      int
	assignment   uint64
}

type managedRelay struct {
	cancel       context.CancelFunc
	done         chan struct{}
	draining     bool
	evidenceSlot int
}

// ReconcilerConfig controls reconciliation behavior.
type ReconcilerConfig struct {
	PollInterval  time.Duration
	DrainTimeout  time.Duration
	FallbackURLs  []string
	ConnectConfig Config
	// Guarded retains the configured baseline and rate-limits its additions.
	Guarded      bool
	DynamicSlots int
	AwaitDial    func(context.Context) error
}

// NewReconciler creates a reconciler that polls a desired set provider and
// adjusts relay connections accordingly.
func NewReconciler(
	log *slog.Logger,
	connector Connector,
	handler MessageHandler,
	statusSink RelayStatusSink,
	provider DesiredSetProvider,
	cfg ReconcilerConfig,
) *Reconciler {
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 30 * time.Second
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 10 * time.Second
	}
	if cfg.ConnectConfig.ConnectTimeout <= 0 {
		cfg.ConnectConfig.ConnectTimeout = 10 * time.Second
	}
	return &Reconciler{
		log:           log,
		connector:     connector,
		handler:       handler,
		statusSink:    statusSink,
		provider:      provider,
		pollInterval:  cfg.PollInterval,
		drainTimeout:  cfg.DrainTimeout,
		connectConfig: cfg.ConnectConfig,
		guarded:       cfg.Guarded,
		dynamicSlots:  cfg.DynamicSlots,
		awaitDial:     cfg.AwaitDial,
		managers:      make(map[string]*managedRelay),
		cooling:       make(map[string]time.Time),
		fallbackURLs:  cfg.FallbackURLs,
	}
}

// Run starts the reconciliation loop and blocks until ctx is cancelled.
func (r *Reconciler) Run(ctx context.Context) {
	r.reconcileOnce(ctx)

	ticker := time.NewTicker(r.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			r.drainAll()
			return
		case <-ticker.C:
			r.reconcileOnce(ctx)
		}
	}
}

func (r *Reconciler) reconcileOnce(ctx context.Context) {
	var desired []string
	var err error
	if r.provider != nil {
		poll, cancel := context.WithTimeout(ctx, r.connectConfig.ConnectTimeout)
		desired, err = r.provider.GetDesiredActiveRelays(poll)
		cancel()
	}
	if err != nil {
		r.log.Warn("relay_reconciler_fetch_desired_failed", "error", err)
		if !r.guarded {
			return
		}
		desired = nil
	}
	if r.guarded {
		desired = r.guardedDesired(desired)
	} else if len(desired) == 0 {
		if len(r.fallbackURLs) > 0 {
			r.log.Info("relay_reconciler_using_fallback", "fallback_count", len(r.fallbackURLs))
			desired = r.fallbackURLs
		} else {
			r.log.Warn("relay_reconciler_empty_desired_set")
			return
		}
	}

	desiredSet := make(map[string]struct{}, len(desired))
	ordered := make([]string, 0, len(desired))
	for _, u := range desired {
		normalized, err := normalizeRelayURL(u)
		if err != nil {
			r.log.Warn("relay_reconciler_normalize_failed", "url", u, "error", err)
			continue
		}
		if _, ok := desiredSet[normalized]; !ok {
			desiredSet[normalized] = struct{}{}
			ordered = append(ordered, normalized)
		}
	}

	r.mu.Lock()

	var added, removed int
	var drained []*managedRelay

	for url, managed := range r.managers {
		_, wanted := desiredSet[url]
		if !wanted && !managed.draining {
			managed.cancel()
			managed.draining = true
			removed++
			metrics.IncRelayReconcilerAction("remove")
		}
		if managed.draining {
			drained = append(drained, managed)
		}
	}
	r.mu.Unlock()

	r.waitForManagers(drained)

	r.mu.Lock()
	stillDraining := false
	for url, managed := range r.managers {
		if managed.draining {
			select {
			case <-managed.done:
				delete(r.managers, url)
			default:
				stillDraining = true
			}
		}
	}
	if !stillDraining && ctx.Err() == nil {
		addedDynamic := false
		for _, url := range ordered {
			if _, exists := r.managers[url]; exists {
				continue
			}
			if r.guarded && !slices.Contains(r.fallbackURLs, url) {
				if addedDynamic {
					continue
				}
				addedDynamic = true
			}
			r.startRelayLocked(ctx, url)
			added++
			metrics.IncRelayReconcilerAction("add")
		}
	}
	activeCount := len(r.managers)
	r.mu.Unlock()

	if added > 0 || removed > 0 {
		r.log.Info("relay_reconciler_applied",
			"added", added,
			"removed", removed,
			"active", activeCount,
		)
	}
}

func (r *Reconciler) guardedDesired(candidates []string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := time.Now()
	for url, until := range r.cooling {
		if !until.After(now) {
			delete(r.cooling, url)
		}
	}
	urls := append([]string(nil), r.fallbackURLs...)
	remaining := r.dynamicSlots
	for _, candidate := range candidates {
		if remaining == 0 {
			break
		}
		url, err := relayurl.Normalize(candidate, relayurl.NormalizeOptions{RequireTLS: true})
		if err != nil || relayurl.Validate(url, relayurl.ValidateOptions{}) != nil ||
			slices.Contains(r.connectConfig.DisabledRelays, url) || slices.Contains(urls, url) {
			continue
		}
		if _, cooling := r.cooling[url]; cooling {
			continue
		}
		urls = append(urls, url)
		remaining--
	}
	return urls
}

type evidenceSlotKey struct{}

// EvidenceSlot identifies the bounded slot assigned to a guarded relay.
// Other producers, including hydration, have no assignment.
func EvidenceSlot(ctx context.Context) string {
	slot, _ := ctx.Value(evidenceSlotKey{}).(string)
	return slot
}

// freeEvidenceSlotLocked assigns a slot only after the previous manager using
// it has finished. The slot has no influence on relay selection or admission.
func (r *Reconciler) freeEvidenceSlotLocked() int {
	if !r.guarded {
		return 0
	}
	var used [maxEvidenceSlots + 1]bool
	for _, manager := range r.managers {
		used[manager.evidenceSlot] = true
	}
	for i := 1; i < len(used); i++ {
		if !used[i] {
			return i
		}
	}
	return 0
}

func (r *Reconciler) startRelayLocked(parentCtx context.Context, relayURL string) {
	relayCtx, cancel := context.WithCancel(parentCtx)
	done := make(chan struct{})
	slot := r.freeEvidenceSlotLocked()
	r.managers[relayURL] = &managedRelay{cancel: cancel, done: done, evidenceSlot: slot}

	var label string
	if slot != 0 {
		label = strconv.Itoa(slot)
		r.assignment++
		relayCtx = context.WithValue(relayCtx, evidenceSlotKey{}, label)
		metrics.SetIngestRelaySlotAssignment(label, r.assignment)
		r.log.Info("ingest_relay_slot_assigned", "slot", label, "assignment", r.assignment, "relay_url", relayURL)
	}
	go func() {
		defer close(done)
		if label != "" {
			defer metrics.SetIngestRelaySlotAssignment(label, 0)
		}
		if r.guarded {
			defer func() {
				statusCtx, cancel := context.WithTimeout(context.WithoutCancel(relayCtx), 2*time.Second)
				defer cancel()
				r.reportStatus(statusCtx, relayURL, StateDisconnected, "reconciler_drain")
			}()
		}
		r.runSingleRelay(relayCtx, relayURL)
	}()
}

func (r *Reconciler) runSingleRelay(ctx context.Context, relayURL string) {
	backoff := newBoundedBackoff(r.connectConfig.InitialBackoff, r.connectConfig.MaxBackoff)
	dynamic := r.guarded && !slices.Contains(r.fallbackURLs, relayURL)
	consecutiveFailures := 0

	for {
		if err := ctx.Err(); err != nil {
			r.reportStatus(ctx, relayURL, StateDisconnected, "reconciler_drain")
			return
		}
		if r.awaitDial != nil && r.awaitDial(ctx) != nil {
			return
		}

		r.reportStatus(ctx, relayURL, StateConnecting, "")

		connectCtx, cancel := context.WithTimeout(ctx, r.connectConfig.ConnectTimeout)
		conn, err := r.connector.Connect(connectCtx, relayURL)
		cancel()
		failedBeforeUse := true
		if err != nil {
			r.reportStatus(ctx, relayURL, StateErrored, err.Error())
		} else {
			if !r.guarded {
				backoff.Reset()
			}
			r.reportStatus(ctx, relayURL, StateHealthy, "")
			r.addHealthy(1)
			failedBeforeUse = r.streamMessages(ctx, relayURL, conn, backoff)
			r.addHealthy(-1)
		}
		if ctx.Err() != nil {
			return
		}
		if failedBeforeUse && dynamic {
			consecutiveFailures++
			if consecutiveFailures == dynamicFailureLimit {
				r.mu.Lock()
				r.cooling[relayURL] = time.Now().Add(dynamicCooldown)
				r.mu.Unlock()
				metrics.IncRelayReconcilerAction("cooldown")
				r.log.Info("relay_reconciler_candidate_cooled", "relay_url", relayURL, "duration", dynamicCooldown.String())
				return
			}
		} else {
			consecutiveFailures = 0
		}
		if !sleepContext(ctx, backoff.Next()) {
			return
		}
	}
}

// streamMessages reports an endpoint failure before the primary subscription
// made progress. Handler errors and cancellation do not count against a relay.
func (r *Reconciler) streamMessages(ctx context.Context, relayURL string, conn Connection, backoff *boundedBackoff) bool {
	defer conn.Close()

	coverage := relayCoverage{sink: r.statusSink, log: r.log, url: relayURL}
	usable := false
	done := monitorDone(conn)

	for {
		select {
		case <-ctx.Done():
			return false
		case message, ok := <-conn.Messages():
			if !ok {
				detail := "connection_closed"
				select {
				case err := <-conn.Done():
					if err != nil {
						detail = err.Error()
					}
				default:
				}
				r.reportStatus(ctx, relayURL, StateErrored, detail)
				return !usable
			}
			if message.StoredEvents != nil {
				recordStoredEvents(ctx, r.statusSink, r.log, relayURL, *message.StoredEvents)
				if message.StoredEvents.Census {
					continue
				}
				if message.StoredEvents.Valid() {
					backoff.Reset()
					usable = true
				}
				coverage.start(*message.StoredEvents)
				continue
			}
			if r.handler != nil {
				if err := r.handler(message.withSubscriptionEvidence(ctx), relayURL, message.Payload); err != nil {
					coverage.fail()
					r.log.Warn("relay_reconciler_handler_failed",
						"relay_url", relayURL,
						"error", err,
					)
					if r.guarded {
						// Resume from the last successful checkpoint on this relay.
						return false
					}
					continue
				}
			}
			usable = usable || !message.PrimaryAt.IsZero()
			coverage.progress(ctx, message.PrimaryAt)
		case err, ok := <-done:
			if !ok || err != nil {
				errStr := "connection_closed"
				if err != nil {
					errStr = err.Error()
				}
				r.reportStatus(ctx, relayURL, StateErrored, errStr)
			}
			return !usable
		}
	}
}

func (r *Reconciler) reportStatus(ctx context.Context, relayURL string, state State, lastError string) {
	if r.statusSink == nil {
		return
	}
	if err := r.statusSink.SetRelayStatus(ctx, relayURL, state, lastError); err != nil {
		r.log.Warn("relay_reconciler_status_persist_failed",
			"relay_url", relayURL,
			"state", state,
			"error", err,
		)
	}
}

func (r *Reconciler) drainAll() {
	r.mu.Lock()
	pending := make([]*managedRelay, 0, len(r.managers))
	for url, managed := range r.managers {
		managed.cancel()
		pending = append(pending, managed)
		delete(r.managers, url)
	}
	r.mu.Unlock()

	r.waitForManagers(pending)
}

// waitForManagers blocks until every supplied relay goroutine has exited or the
// shared drain timeout elapses, whichever comes first. Callers must have
// already cancelled each manager's context.
func (r *Reconciler) waitForManagers(managed []*managedRelay) {
	if len(managed) == 0 {
		return
	}
	deadline := time.NewTimer(r.drainTimeout)
	defer deadline.Stop()
	for _, m := range managed {
		if m == nil || m.done == nil {
			continue
		}
		select {
		case <-m.done:
		case <-deadline.C:
			r.log.Warn("relay_reconciler_drain_timeout", "drain_timeout", r.drainTimeout.String())
			return
		}
	}
}

// RelayHealth reports connected relays and the number currently managed.
// A quiet connected relay still counts as healthy.
func (r *Reconciler) RelayHealth() (healthy, tracked int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	healthy = r.healthy
	if healthy < 0 {
		healthy = 0
	}
	return healthy, len(r.managers)
}

func (r *Reconciler) addHealthy(delta int) {
	r.mu.Lock()
	r.healthy += delta
	r.mu.Unlock()
}

// Snapshot returns currently managed relay URLs.
func (r *Reconciler) Snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.managers))
	for url := range r.managers {
		out = append(out, url)
	}
	return out
}
