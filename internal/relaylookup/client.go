package relaylookup

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/nostrmash/nostrmash/internal/logging"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/relayurl"
)

type Client struct {
	startupEvents       [6]string
	startupProfiles     [3]string
	mu                  sync.RWMutex
	eventRelays         []string
	registryRelays      []string
	registryRefreshedAt time.Time
	profileRelays       []string
	timeout             time.Duration
	maxFanout           int
	log                 *slog.Logger
	lookupSlots         chan struct{}
	optionalSlots       chan struct{}
	directWaiters       chan struct{}
	pageBytes           int
	profileHedge        bool
	publicOnly          bool
	preferEvent         func(context.Context, readmodel.EventLookupHint, []string) string

	// One optional permit serializes these increments. Odd only while an
	// admitted optional execution owns a shared slot. Telemetry only.
	optionalEpoch atomic.Uint64

	events   exactEventLookups
	profiles profileLookups
	refresh  *profileRefresh
	ranking  *relayRanking

	// dialCooldownUntil tracks relays whose last dial failed. A dead
	// relay otherwise pins every lookup to the full per-relay timeout,
	// because collectFromRelays waits for all fanout goroutines:
	// production ran for days with the directory relay unreachable and
	// every profile fallback stuck at the timeout ceiling. Relays in
	// cooldown are skipped (freeing their fanout slot for a healthy
	// relay) and re-probed after the cooldown expires.
	cooldownMu        sync.Mutex
	dialCooldownUntil map[string]time.Time
	now               func() time.Time
}

// dialFailureCooldown is how long a relay is skipped after a failed
// dial. Long enough to keep the timeout tax off the hot path, short
// enough that a recovered relay rejoins quickly.
const dialFailureCooldown = 60 * time.Second

const (
	boundedLookupSlots    = 2
	maxBoundedLookupSlots = 3
	optionalLookupSlots   = 1
	directLookupSlotWait  = 175 * time.Millisecond
	boundedRelayFanout    = 3
	boundedFrameBytes     = 256 << 10
	boundedPageBytes      = 1 << 20
)

// Config configures a split event/profile fallback client.
type Config struct {
	EventURLs        []string
	ProfileURLs      []string
	Timeout          time.Duration
	MaxFanout        int
	LookupSlots      int
	Bounded          bool
	ProfileHedge     bool
	PublicOnly       bool
	PreferEventRelay func(context.Context, readmodel.EventLookupHint, []string) string
}

func NewClient(relays []string, timeout time.Duration, maxFanout int) *Client {
	return NewSplitClient(Config{
		EventURLs:   relays,
		ProfileURLs: relays,
		Timeout:     timeout,
		MaxFanout:   maxFanout,
	})
}

func NewSplitClient(cfg Config) *Client {
	eventRelays := WithoutDirectoryRelays(normalizeRelays(cfg.EventURLs))
	profileRelays := normalizeRelays(cfg.ProfileURLs)
	if len(profileRelays) == 0 {
		for _, url := range normalizeRelays(cfg.EventURLs) {
			if IsDirectoryRelay(url) {
				profileRelays = append(profileRelays, url)
			}
		}
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	maxFanout := cfg.MaxFanout
	if maxFanout <= 0 {
		maxFanout = max(len(eventRelays), len(profileRelays))
	}
	client := &Client{
		profiles:          newProfileLookups(),
		profileHedge:      cfg.ProfileHedge,
		publicOnly:        cfg.PublicOnly,
		preferEvent:       cfg.PreferEventRelay,
		eventRelays:       eventRelays,
		profileRelays:     profileRelays,
		timeout:           timeout,
		maxFanout:         maxFanout,
		log:               logging.New("relaylookup"),
		dialCooldownUntil: make(map[string]time.Time),
		now:               time.Now,
	}
	copy(client.startupEvents[:], eventRelays)
	copy(client.startupProfiles[:], profileRelays)
	if cfg.Bounded {
		client.lookupSlots = make(chan struct{}, min(max(cfg.LookupSlots, boundedLookupSlots), maxBoundedLookupSlots))
		client.optionalSlots = make(chan struct{}, optionalLookupSlots)
		client.events = newExactEventLookups()
		client.directWaiters = make(chan struct{}, cap(client.lookupSlots))
		client.pageBytes = boundedPageBytes
		client.maxFanout = min(client.maxFanout, boundedRelayFanout)
	}
	return client
}

// LookupCapacity reports the bounded total and optional lookup limits.
func (c *Client) LookupCapacity() (int, int) {
	return cap(c.lookupSlots), cap(c.optionalSlots)
}

// withoutCooledDownRelays drops relays whose last dial failed within the
// cooldown window. If every candidate is cooling down, the original list
// is returned so lookups degrade to trying (and re-probing) dead relays
// rather than silently skipping fallback entirely.
func (c *Client) withoutCooledDownRelays(relays []string) []string {
	ready := c.readyRelays(relays)
	if len(ready) == 0 {
		return relays
	}
	return ready
}

func (c *Client) readyRelays(relays []string) []string {
	now := c.now()
	c.cooldownMu.Lock()
	defer c.cooldownMu.Unlock()
	out := make([]string, 0, len(relays))
	for _, relay := range relays {
		if until, ok := c.dialCooldownUntil[relay]; ok && now.Before(until) {
			continue
		}
		out = append(out, relay)
	}
	return out
}

func (c *Client) markDialFailure(relay string) {
	c.cooldownMu.Lock()
	c.dialCooldownUntil[relay] = c.now().Add(dialFailureCooldown)
	c.cooldownMu.Unlock()
}

func (c *Client) markDialSuccess(relay string) {
	c.cooldownMu.Lock()
	delete(c.dialCooldownUntil, relay)
	c.cooldownMu.Unlock()
}

func (c *Client) Enabled() bool {
	if c == nil || c.maxFanout <= 0 {
		return false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.eventRelays) > 0 || len(c.profileRelays) > 0
}

func (c *Client) EventRelays() []string {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return append([]string(nil), c.eventRelays...)
}

func (c *Client) ProfileRelays() []string {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	return append([]string(nil), c.profileRelays...)
}

// profileLookupRelays returns the relays used for profile fallback:
// directory relays first, padded with general event relays. General
// relays also carry kind-0 metadata, so padding keeps profile fallback
// alive when the directory relays are unreachable — production ran with
// the default single-directory list (purplepag.es) and every profile
// fallback returned relay_exhausted for days while that relay was down.
// collectFromRelays caps the list at maxFanout, so directory relays
// keep priority and padding only consumes leftover fanout slots.
func (c *Client) profileLookupRelays() []string {
	if c == nil {
		return nil
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make([]string, 0, len(c.profileRelays)+len(c.eventRelays))
	seen := make(map[string]struct{}, cap(out))
	for _, relay := range c.profileRelays {
		if _, exists := seen[relay]; exists {
			continue
		}
		seen[relay] = struct{}{}
		out = append(out, relay)
	}
	for _, relay := range c.eventRelays {
		if _, exists := seen[relay]; exists {
			continue
		}
		seen[relay] = struct{}{}
		out = append(out, relay)
	}
	return out
}

// SetRegistryRelays replaces the runtime pool and records which candidates
// came from the eligible registry snapshot rather than the configured floor.
func (c *Client) SetRegistryRelays(relays, floor []string, limit int) []string {
	eligible := MergeEventFallbackRelays(relays, nil, limit)
	merged := MergeEventFallbackRelays(eligible, floor, limit)
	c.mu.Lock()
	c.eventRelays = merged
	c.registryRelays = eligible
	c.registryRefreshedAt = c.now()
	c.mu.Unlock()
	return slices.Clone(merged)
}

// SetConfiguredRankingEligibility updates ranking health without adding
// lookup destinations. The configured event and profile pools remain the
// authority for where guarded lookups may send requests.
func (c *Client) SetConfiguredRankingEligibility(healthy map[string]struct{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var eligible []string
	for _, pool := range [][]string{c.eventRelays, c.profileRelays} {
		for _, url := range pool {
			if _, ok := healthy[url]; ok && !slices.Contains(eligible, url) {
				eligible = append(eligible, url)
			}
		}
	}
	c.registryRelays = eligible
	c.registryRefreshedAt = c.now()
}

func (c *Client) FetchEventsByIDs(ctx context.Context, ids []string) (map[string]json.RawMessage, error) {
	observed, err := c.FetchObservedEventsByIDs(ctx, ids)
	if observed == nil {
		return nil, err
	}
	out := make(map[string]json.RawMessage, len(observed))
	for id, event := range observed {
		out[id] = event.RawJSON
	}
	return out, err
}

// FetchObservedEventsByIDs returns validated events and attributable receipts.
// A valid signed event delivered without an attributable subscription can
// satisfy a read, but cannot end the fanout early or be offered for admission.
func (c *Client) FetchObservedEventsByIDs(ctx context.Context, ids []string) (map[string]readmodel.ObservedEvent, error) {
	ids = normalizeStrings(ids)
	out := make(map[string]readmodel.ObservedEvent, len(ids))
	relays := c.EventRelays()
	if c == nil || len(ids) == 0 {
		return out, nil
	}
	if len(relays) == 0 {
		if (c.publicOnly || c.Enabled()) && wantsEventCompletion(ctx) {
			return out, readmodel.ErrFallbackLookupIncomplete
		}
		return out, nil
	}
	if c.lookupSlots != nil && len(ids) == 1 && isLookupKey(ids[0]) && readmodel.DirectLookupCaller(ctx, "event") != "" {
		if _, hinted := readmodel.EventLookupHintFor(ctx, ids[0]); !hinted {
			return c.fetchSharedExactEvent(ctx, ids[0], relays)
		}
	}
	found, err := c.fetchObservedEvents(ctx, ids, relays, nil)
	if len(ids) == 1 && readmodel.DirectLookupCaller(ctx, "event") != "" {
		observeWaiter("event", "unshared", len(found) > 0, err, false)
	}
	return found, err
}

func wantsEventCompletion(ctx context.Context) bool {
	return readmodel.DirectLookupCaller(ctx, "event") != "" || readmodel.WantsExactSearchStatus(ctx) || readmodel.NativeThreadFocus(ctx)
}

func (c *Client) fetchObservedEvents(ctx context.Context, ids, relays, serving []string) (map[string]readmodel.ObservedEvent, error) {
	release, err := c.reserveLookup(ctx, "event")
	if err != nil {
		return nil, err
	}
	budget := lookupEvaluationBudget(ctx, c.timeout)
	var preferred string
	defer func() {
		release()
		if len(ids) == 1 && ctx.Err() == nil {
			c.maybeEvaluateLookup(ctx, "event", ids[0], relays, budget, preferred != "")
		}
	}()

	if c.preferEvent != nil && len(ids) == 1 && c.maxFanout >= 2 && len(relays) > c.maxFanout {
		if hint, ok := readmodel.EventLookupHintFor(ctx, ids[0]); ok {
			preferred = c.preferEvent(ctx, hint, relays)
		}
	}
	targets := newLookupTargets(ids, false)
	ranked := serving != nil
	if !ranked {
		serving = relays
	} else if !slices.Equal(relays, serving) {
		metrics.IncLookupRelayEvaluation("event", "selected")
	}
	page, err := c.queryRelayPages(ctx, "event", serving, map[string]any{"ids": ids}, relayQueryOptions{
		fanout: c.maxFanout, targets: targets, preferred: preferred, ranked: ranked,
	})
	if err != nil {
		return nil, err
	}
	out := make(map[string]readmodel.ObservedEvent, len(targets.winners))
	for id, match := range targets.winners {
		out[id] = readmodel.ObservedEvent{RawJSON: match.raw, RelayObservations: match.receipts}
	}
	if len(out) == 0 && wantsEventCompletion(ctx) {
		return out, page.incompleteError()
	}
	return out, nil
}

// FetchEventsByAuthor fetches recent events authored by one pubkey from the
// configured event relays. Results are validated, filtered to the requested
// author and kinds, and deduplicated by event id. Used by the query-layer
// thin-profile fallback when the local store has too few events for an author.
func (c *Client) FetchEventsByAuthor(ctx context.Context, pubkey string, kinds []int, limit int) ([]json.RawMessage, error) {
	return c.fetchEventsByAuthorRelays(ctx, pubkey, kinds, limit, nil, c.maxFanout, false)
}

// FetchEventsByAuthorOnRelays is FetchEventsByAuthor plus extra relays, used
// for an author's write relays that are not in the fallback set. Every dialed
// relay keeps its own page. Callers sort by created_at and trim, so a newer
// event that only a write relay returned is not dropped because the base
// relays filled the page first.
func (c *Client) FetchEventsByAuthorOnRelays(ctx context.Context, pubkey string, kinds []int, limit int, extra []string) ([]json.RawMessage, error) {
	if len(extra) == 0 {
		return c.FetchEventsByAuthor(ctx, pubkey, kinds, limit)
	}
	base := c.EventRelays()
	if c.maxFanout > 0 && c.maxFanout < len(base) {
		base = append([]string{}, base[:c.maxFanout]...)
	}
	relays := mergeRelayURLs(base, extra)
	return c.fetchEventsByAuthorRelays(ctx, pubkey, kinds, limit, relays, len(relays), true)
}

func mergeRelayURLs(base, extra []string) []string {
	out := append([]string{}, base...)
	seen := make(map[string]struct{}, len(base)+len(extra))
	for _, relayURL := range base {
		seen[relayURL] = struct{}{}
	}
	for _, relayURL := range extra {
		relayURL = strings.TrimSpace(relayURL)
		if relayURL == "" {
			continue
		}
		if _, dup := seen[relayURL]; dup {
			continue
		}
		seen[relayURL] = struct{}{}
		out = append(out, relayURL)
	}
	return out
}

func (c *Client) fetchEventsByAuthorRelays(ctx context.Context, pubkey string, kinds []int, limit int, relays []string, fanout int, keepEveryRelayPage bool) ([]json.RawMessage, error) {
	if !c.Enabled() {
		return []json.RawMessage{}, nil
	}
	pubkey = strings.TrimSpace(pubkey)
	if pubkey == "" {
		return []json.RawMessage{}, nil
	}
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	if relays == nil {
		relays = c.EventRelays()
	}

	filter := map[string]any{
		"authors": []string{pubkey},
		"limit":   limit,
	}
	normalizedKinds := make([]int, 0, len(kinds))
	for _, kind := range kinds {
		if kind >= 0 {
			normalizedKinds = append(normalizedKinds, kind)
		}
	}
	if len(normalizedKinds) > 0 {
		filter["kinds"] = normalizedKinds
	}
	// Each relay is asked for one page. When write relays are added, keep every
	// relay's page. Stopping after the first full base page would cancel a
	// slower write relay, and trimming in arrival order would drop its newer
	// events before the caller sorts by created_at.
	resultCap := limit
	if keepEveryRelayPage && len(relays) > 0 {
		resultCap = limit * len(relays)
	}

	events, err := c.collectFromRelaysFanout(ctx, relays, filter, resultCap, fanout)
	if err != nil {
		return nil, err
	}

	allowedKinds := make(map[int]struct{}, len(normalizedKinds))
	for _, kind := range normalizedKinds {
		allowedKinds[kind] = struct{}{}
	}
	seen := make(map[string]struct{}, len(events))
	out := make([]json.RawMessage, 0, len(events))
	for _, raw := range events {
		evt, validatedRaw, validateErr := validateFetchedEvent(raw)
		if validateErr != nil {
			c.log.Debug("fallback_author_event_validation_failed", "error", validateErr)
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(evt.Pubkey), pubkey) {
			continue
		}
		if len(allowedKinds) > 0 {
			if _, ok := allowedKinds[evt.Kind]; !ok {
				continue
			}
		}
		if _, exists := seen[evt.ID]; exists {
			continue
		}
		seen[evt.ID] = struct{}{}
		out = append(out, validatedRaw)
		if len(out) >= resultCap {
			break
		}
	}
	return out, nil
}

func (c *Client) collectFromRelaysFanout(ctx context.Context, relays []string, filter map[string]any, maxEvents int, fanout int) ([]json.RawMessage, error) {
	page, err := c.collectRelayPages(ctx, relays, filter, maxEvents, fanout)
	if err != nil {
		return nil, err
	}
	return page.rawEvents(), nil
}

// complete records a matching end-of-stored-events response from every selected
// relay. Other readers can still use partial event data after a timeout.
type relayPage struct {
	events    []readmodel.RelayEventObservation
	complete  bool
	contacted bool // The subscription REQ was successfully written.
	timedOut  bool
	relays    []string
}

func (p relayPage) rawEvents() []json.RawMessage {
	events := make([]json.RawMessage, 0, len(p.events))
	for _, observation := range p.events {
		events = append(events, observation.RawJSON)
	}
	return events
}

func (p relayPage) incompleteError() error {
	if p.complete {
		return nil
	}
	if p.timedOut {
		return errors.Join(readmodel.ErrFallbackLookupIncomplete, context.DeadlineExceeded)
	}
	return readmodel.ErrFallbackLookupIncomplete
}

func (c *Client) collectRelayPages(ctx context.Context, relays []string, filter map[string]any, maxEvents int, fanout int) (relayPage, error) {
	if len(relays) == 0 {
		return relayPage{}, nil
	}
	release, err := c.reserveLookup(ctx, "event")
	if err != nil {
		return relayPage{}, err
	}
	defer release()
	return c.queryRelayPages(ctx, "event", relays, filter, relayQueryOptions{maxEvents: maxEvents, fanout: fanout})
}

func (c *Client) reserveLookup(ctx context.Context, entity string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.lookupSlots == nil {
		return func() {}, nil
	}
	surface := readmodel.FallbackSurfaceFrom(ctx)
	optional := surface.Optional()
	direct := !optional && readmodel.DirectLookupCaller(ctx, entity) != ""
	if optional {
		if len(c.directWaiters) > 0 {
			metrics.IncLookupFallbackRejection(entity, string(surface))
			return nil, readmodel.ErrFallbackLookupBusy
		}
		// Hold one of the shared slots open for direct lookups.
		select {
		case c.optionalSlots <- struct{}{}:
		default:
			metrics.IncLookupFallbackRejection(entity, string(surface))
			return nil, readmodel.ErrFallbackLookupBusy
		}
	}
	select {
	case c.lookupSlots <- struct{}{}:
	default:
		err := readmodel.ErrFallbackLookupBusy
		if optional {
			<-c.optionalSlots
		} else if direct {
			err = c.waitForDirectLookupSlot(ctx, entity)
		}
		if err != nil {
			if errors.Is(err, readmodel.ErrFallbackLookupBusy) {
				metrics.IncLookupFallbackRejection(entity, string(surface))
			}
			return nil, err
		}
	}
	heldSince := time.Now()
	if optional {
		c.optionalEpoch.Add(1)
	}
	lane := lookupLane(optional, direct)
	metrics.AddLookupFallbackSlots(lane, 1)
	return func() {
		if optional {
			c.optionalEpoch.Add(1)
		}
		metrics.AddLookupFallbackSlots(lane, -1)
		<-c.lookupSlots
		elapsed := time.Since(heldSince)
		if optional {
			<-c.optionalSlots
		}
		metrics.RecordLookupSlotRelease(entity, lane, elapsed)
	}, nil
}

func lookupLane(optional, direct bool) string {
	if optional {
		return "optional"
	}
	if direct {
		return "direct"
	}
	return "other"
}

func (c *Client) waitForDirectLookupSlot(ctx context.Context, entity string) error {
	started := time.Now()
	result := "queue_full"
	before := c.optionalEpoch.Load()
	defer func() {
		elapsed := time.Since(started)
		after := c.optionalEpoch.Load()
		overlap := "none"
		switch {
		case before != after:
			overlap = "changed"
		case before%2 == 1:
			overlap = "held"
		}
		metrics.ObserveLookupFallbackSlotWait(entity, result, elapsed, overlap)
	}()
	select {
	case c.directWaiters <- struct{}{}:
		defer func() { <-c.directWaiters }()
	default:
		return readmodel.ErrFallbackLookupBusy
	}
	timer := time.NewTimer(directLookupSlotWait)
	defer timer.Stop()
	select {
	case c.lookupSlots <- struct{}{}:
		result = "admitted"
		return nil
	case <-timer.C:
		result = "wait_expired"
		return readmodel.ErrFallbackLookupBusy
	case <-ctx.Done():
		result = "canceled"
		return ctx.Err()
	}
}

func relayTimedOut(ctx context.Context, err error) bool {
	var netErr net.Error
	return errors.Is(ctx.Err(), context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout())
}

// relayDialError marks a failure to establish the websocket connection
// (DNS, TCP, TLS, or upgrade), as opposed to protocol errors on an
// established connection. Dial failures feed the per-relay cooldown.
type relayDialError struct {
	status   int
	relayURL string
	err      error
}

func (e *relayDialError) Error() string {
	return fmt.Sprintf("dial relay %s: %v", e.relayURL, e.err)
}

func (e *relayDialError) Unwrap() error { return e.err }

func queryRelay(
	ctx context.Context,
	entity, relayURL string,
	filter map[string]any,
	maxEvents, maxBytes int,
	accept func(readmodel.RelayEventObservation) string,
	publicOnly bool,
) (relayPage, error) {
	group := relayMetricsGroup(relayURL)
	connectStarted := time.Now()
	dial := (&net.Dialer{}).DialContext
	if publicOnly {
		dial = relayurl.DialPublic
	}
	// The websocket dialer sets the deadline but a canceled context
	// cannot interrupt its HTTP upgrade read. A sibling may already
	// have satisfied the lookup, which waits for every relay to exit.
	var stopUpgradeClose func() bool
	dialer := websocket.Dialer{NetDialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		raw, err := dial(ctx, network, addr)
		if err == nil {
			stopUpgradeClose = context.AfterFunc(ctx, func() { _ = raw.Close() })
		}
		return raw, err
	}}
	conn, resp, err := dialer.DialContext(ctx, relayURL, nil)
	if stopUpgradeClose != nil {
		stopUpgradeClose()
	}
	connectResult := "connected"
	if err != nil {
		connectResult = relayPhaseError(ctx, err)
	}
	metrics.ObserveLookupRelayPhase(entity, group, "connect", connectResult, time.Since(connectStarted))
	if resp != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		failure := &relayDialError{relayURL: relayURL, err: err}
		if resp != nil {
			failure.status = resp.StatusCode
		}
		return relayPage{}, failure
	}
	defer conn.Close()
	if maxBytes > 0 {
		conn.SetReadLimit(int64(boundedFrameBytes))
	}

	// Force-close the connection when the context is cancelled so that
	// a blocking ReadMessage unblocks immediately instead of waiting
	// for the deadline.
	closeCh := make(chan struct{})
	defer close(closeCh)
	go func() {
		select {
		case <-ctx.Done():
			conn.Close()
		case <-closeCh:
		}
	}()

	subID := fmt.Sprintf("nm-fallback-%d", time.Now().UnixNano())
	req := []any{"REQ", subID, filter}
	rawReq, err := json.Marshal(req)
	if err != nil {
		return relayPage{}, fmt.Errorf("marshal fallback REQ: %w", err)
	}
	responseStarted := time.Now()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetWriteDeadline(deadline)
		_ = conn.SetReadDeadline(deadline)
	}
	if err := conn.WriteMessage(websocket.TextMessage, rawReq); err != nil {
		metrics.ObserveLookupRelayPhase(entity, group, "response", relayPhaseError(ctx, err), time.Since(responseStarted))
		return relayPage{}, fmt.Errorf("write fallback REQ: %w", err)
	}

	out := relayPage{contacted: true}
	responseResult := "read_error"
	readBytes := 0
	firstValid := false
	badEvent := false
	filterLimit, _ := filter["limit"].(int)
	matchingEvents := 0
	issues := make(map[string]struct{})
	recordIssue := func(issue string) {
		if _, seen := issues[issue]; !seen {
			metrics.IncLookupRelayReadIssue(entity, group, issue)
			issues[issue] = struct{}{}
		}
	}
	for {
		_, frame, err := conn.ReadMessage()
		if err != nil {
			out.timedOut = relayTimedOut(ctx, err)
			switch {
			case errors.Is(err, websocket.ErrReadLimit):
				responseResult = "frame_limit"
			default:
				responseResult = relayPhaseError(ctx, err)
				if responseResult == "error" {
					responseResult = "read_error"
				}
			}
			break
		}
		received := time.Now().UTC()
		readBytes += len(frame)
		if maxBytes > 0 && readBytes > maxBytes {
			responseResult = "byte_limit"
			break
		}
		var envelope []json.RawMessage
		if err := json.Unmarshal(frame, &envelope); err != nil || len(envelope) < 2 {
			continue
		}
		var envelopeType, subscription string
		if err := json.Unmarshal(envelope[0], &envelopeType); err != nil {
			continue
		}
		matches := json.Unmarshal(envelope[1], &subscription) == nil && subscription == subID
		switch envelopeType {
		case "EOSE", "CLOSED":
			if !matches {
				recordIssue("wrong_subscription")
				continue
			}
			if envelopeType == "CLOSED" {
				responseResult = "relay_closed"
			} else if badEvent {
				responseResult = "eose_invalid"
			} else if accept != nil && filterLimit > 0 && matchingEvents >= filterLimit {
				// An EOSE at the filter limit can hide another requested author.
				responseResult = "eose_at_filter_limit"
			} else {
				out.complete = true
				responseResult = "eose"
			}
			goto done
		case "EVENT":
			if len(envelope) < 3 || len(bytes.TrimSpace(envelope[2])) == 0 {
				if matches {
					badEvent = true
					recordIssue("invalid_event")
				}
				continue
			}
			obs := readmodel.RelayEventObservation{RawJSON: bytes.TrimSpace(envelope[2])}
			if matches {
				matchingEvents++
				obs.RelayURL, obs.ObservedAt = relayURL, received
			} else {
				recordIssue("wrong_subscription")
			}
			if accept != nil {
				issue := accept(obs)
				if issue != "" {
					recordIssue(issue)
					badEvent = badEvent || matches
				} else if !firstValid {
					firstValid = true
					metrics.ObserveLookupRelayPhase(entity, group, "first_valid", "matched", received.Sub(responseStarted))
				}
				continue
			}
			out.events = append(out.events, obs)
			if maxEvents > 0 && len(out.events) >= maxEvents {
				responseResult = "event_limit"
				goto done
			}
		}
	}
done:
	metrics.ObserveLookupRelayPhase(entity, group, "response", responseResult, time.Since(responseStarted))
	if ctx.Err() == nil {
		_ = conn.SetWriteDeadline(time.Now().Add(25 * time.Millisecond))
		_ = conn.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`["CLOSE","%s"]`, subID)))
	}
	return out, nil
}

func relayPhaseError(ctx context.Context, err error) string {
	switch {
	case relayTimedOut(ctx, err):
		return "timeout"
	case errors.Is(ctx.Err(), context.Canceled):
		return "canceled"
	default:
		return "error"
	}
}

func relayMetricsGroup(relayURL string) string {
	host := relayHost(relayURL)
	if _, known := directoryRelayHosts[host]; known {
		return host
	}
	if IsDirectoryRelay(relayURL) {
		return "other_directory"
	}
	return "general"
}

func validateFetchedEvent(raw json.RawMessage) (*nostr.Event, json.RawMessage, error) {
	result := nostr.ParseAndValidate(raw, nostr.Options{})
	if !result.Valid() {
		if result.Err != nil {
			return nil, nil, fmt.Errorf("event validation failed: %s", result.Err.Error())
		}
		return nil, nil, fmt.Errorf("event validation failed")
	}
	return result.Event, result.RawJSON, nil
}

func normalizeRelays(relays []string) []string {
	out := make([]string, 0, len(relays))
	seen := make(map[string]struct{}, len(relays))
	for _, relay := range relays {
		relay = strings.TrimSpace(relay)
		if relay == "" {
			continue
		}
		if _, ok := seen[relay]; ok {
			continue
		}
		seen[relay] = struct{}{}
		out = append(out, relay)
	}
	return out
}

func normalizeStrings(values []string) []string {
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}
