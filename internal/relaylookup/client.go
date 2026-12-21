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
	"time"

	"github.com/gorilla/websocket"

	"github.com/nostrmash/nostrmash/internal/logging"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type Client struct {
	mu            sync.RWMutex
	eventRelays   []string
	profileRelays []string
	timeout       time.Duration
	maxFanout     int
	log           *slog.Logger
	lookupSlots   chan struct{}
	optionalSlots chan struct{}
	pageBytes     int

	// dialCooldownUntil tracks relays whose last dial failed. A dead
	// relay otherwise pins every lookup to the full per-relay timeout,
	// because collectFromRelays waits for all fanout goroutines:
	// production ran for days with the directory relay unreachable and
	// every profile fallback stuck at the timeout ceiling. Relays in
	// cooldown are skipped (freeing their fanout slot for a healthy
	// relay) and re-probed after the cooldown expires.
	profiles profileLookups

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
	boundedRelayFanout    = 3
	boundedFrameBytes     = 256 << 10
	boundedPageBytes      = 1 << 20
)

// Config configures a split event/profile fallback client.
type Config struct {
	EventURLs   []string
	ProfileURLs []string
	Timeout     time.Duration
	MaxFanout   int
	LookupSlots int
	Bounded     bool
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
		eventRelays:       eventRelays,
		profileRelays:     profileRelays,
		timeout:           timeout,
		maxFanout:         maxFanout,
		log:               logging.New("relaylookup"),
		dialCooldownUntil: make(map[string]time.Time),
		now:               time.Now,
	}
	if cfg.Bounded {
		client.lookupSlots = make(chan struct{}, min(max(cfg.LookupSlots, boundedLookupSlots), maxBoundedLookupSlots))
		client.optionalSlots = make(chan struct{}, optionalLookupSlots)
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
	if len(relays) == 0 {
		return relays
	}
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
	if len(out) == 0 {
		return relays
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

// SetEventRelays replaces the event-lookup relay list. Directory relays are dropped.
func (c *Client) SetEventRelays(relays []string) {
	if c == nil {
		return
	}
	normalized := WithoutDirectoryRelays(normalizeRelays(relays))
	c.mu.Lock()
	c.eventRelays = normalized
	c.mu.Unlock()
}

func (c *Client) FetchEventsByIDs(ctx context.Context, ids []string) (map[string]json.RawMessage, error) {
	if !c.Enabled() {
		return map[string]json.RawMessage{}, nil
	}
	normalizedIDs := normalizeStrings(ids)
	if len(normalizedIDs) == 0 {
		return map[string]json.RawMessage{}, nil
	}

	page, err := c.collectRelayPages(ctx, c.EventRelays(), map[string]any{
		"ids": normalizedIDs,
	}, len(normalizedIDs), c.maxFanout)
	if err != nil {
		return nil, err
	}
	requestedSet := make(map[string]struct{}, len(normalizedIDs))
	for _, id := range normalizedIDs {
		requestedSet[id] = struct{}{}
	}
	found := filterRequestedValidatedEvents(page.rawEvents(), requestedSet, c.log)
	if len(found) == 0 && readmodel.DirectLookupCaller(ctx, "event") != "" {
		return found, page.incompleteError()
	}
	return found, nil
}

// FetchObservedEventsByIDs returns validated events and attributable receipts.
// The read-only response can still use a valid signed event whose delivery
// could not be tied to the requested relay subscription.
func (c *Client) FetchObservedEventsByIDs(ctx context.Context, ids []string) (map[string]readmodel.ObservedEvent, error) {
	requested := normalizeStrings(ids)
	observations := make(map[string]readmodel.ObservedEvent)
	if !c.Enabled() || len(requested) == 0 {
		return observations, nil
	}
	page, err := c.collectRelayPages(ctx, c.EventRelays(), map[string]any{"ids": requested}, len(requested), c.maxFanout)
	if err != nil {
		return nil, err
	}
	requestedSet := make(map[string]struct{}, len(requested))
	for _, id := range requested {
		requestedSet[id] = struct{}{}
	}
	type receiptKey struct{ eventID, relayURL string }
	first := make(map[receiptKey]readmodel.RelayEventObservation, len(page.events))
	for _, receipt := range page.events {
		event, raw, err := validateFetchedEvent(receipt.RawJSON)
		if err != nil {
			continue
		}
		if _, ok := requestedSet[event.ID]; !ok {
			continue
		}
		if _, ok := observations[event.ID]; !ok {
			observations[event.ID] = readmodel.ObservedEvent{RawJSON: raw}
		}
		if receipt.RelayURL == "" || receipt.ObservedAt.IsZero() {
			continue
		}
		key := receiptKey{eventID: event.ID, relayURL: receipt.RelayURL}
		if previous, ok := first[key]; !ok || receipt.ObservedAt.Before(previous.ObservedAt) {
			first[key] = receipt
		}
	}
	for key, receipt := range first {
		observation := observations[key.eventID]
		observation.RelayObservations = append(observation.RelayObservations, receipt)
		observations[key.eventID] = observation
	}
	for id, observation := range observations {
		slices.SortFunc(observation.RelayObservations, func(a, b readmodel.RelayEventObservation) int {
			if chronological := a.ObservedAt.Compare(b.ObservedAt); chronological != 0 {
				return chronological
			}
			return strings.Compare(a.RelayURL, b.RelayURL)
		})
		if len(observation.RelayObservations) > 0 {
			observation.RawJSON = observation.RelayObservations[0].RawJSON
			observations[id] = observation
		}
	}
	if len(observations) == 0 && readmodel.DirectLookupCaller(ctx, "event") != "" {
		return observations, page.incompleteError()
	}
	return observations, nil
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

func (c *Client) fetchProfileBatch(ctx context.Context, pubkeys []string) (map[string]readmodel.ObservedProfile, error) {
	page, err := c.queryRelayPages(ctx, "profile", c.profileLookupRelays(), map[string]any{
		"kinds":   []int{0},
		"authors": pubkeys,
		"limit":   len(pubkeys) * 2,
	}, len(pubkeys)*2, c.maxFanout)
	if err != nil {
		return nil, err
	}
	requestedSet := make(map[string]struct{}, len(pubkeys))
	for _, pubkey := range pubkeys {
		requestedSet[pubkey] = struct{}{}
	}

	winners := make(map[string]readmodel.ObservedProfile, len(pubkeys))
	for _, observation := range page.events {
		evt, _, validateErr := validateFetchedEvent(observation.RawJSON)
		if validateErr != nil {
			page.complete = false
			c.log.Debug("fallback_profile_validation_failed", "error", validateErr)
			continue
		}
		pubkey := strings.TrimSpace(evt.Pubkey)
		if evt.Kind != 0 || pubkey == "" {
			continue
		}
		if _, requested := requestedSet[pubkey]; !requested {
			continue
		}
		winner, exists := winners[pubkey]
		if exists {
			if evt.ID == winner.MetadataEventID {
				if observation.RelayURL != "" {
					winner.RelayObservations = append(winner.RelayObservations, observation)
					winners[pubkey] = winner
				}
				continue
			}
			if evt.CreatedAt < winner.MetadataCreatedAt {
				continue
			}
			if evt.CreatedAt == winner.MetadataCreatedAt && evt.ID >= winner.MetadataEventID {
				continue
			}
		}

		profileJSON := json.RawMessage(`{}`)
		if strings.TrimSpace(evt.Content) != "" {
			var obj map[string]any
			if err := json.Unmarshal([]byte(evt.Content), &obj); err == nil {
				if encoded, encErr := json.Marshal(obj); encErr == nil {
					profileJSON = encoded
				}
			}
		}

		winner = readmodel.ObservedProfile{Profile: readmodel.Profile{
			Pubkey:            pubkey,
			MetadataEventID:   strings.TrimSpace(evt.ID),
			MetadataCreatedAt: evt.CreatedAt,
			ProfileJSON:       profileJSON,
		}}
		if observation.RelayURL != "" {
			winner.RelayObservations = []readmodel.RelayEventObservation{observation}
		}
		winners[pubkey] = winner
	}
	return winners, page.incompleteError()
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
	events   []readmodel.RelayEventObservation
	complete bool
	timedOut bool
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
	return c.queryRelayPages(ctx, "event", relays, filter, maxEvents, fanout)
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
	if optional {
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
		return func() {
			<-c.lookupSlots
			if optional {
				<-c.optionalSlots
			}
		}, nil
	default:
		if optional {
			<-c.optionalSlots
		}
		metrics.IncLookupFallbackRejection(entity, string(surface))
		return nil, readmodel.ErrFallbackLookupBusy
	}
}

// queryRelayPages runs after the caller has reserved lookup capacity.
func (c *Client) queryRelayPages(ctx context.Context, entity string, relays []string, filter map[string]any, maxEvents int, fanout int) (relayPage, error) {
	if c.lookupSlots != nil && (fanout < 1 || fanout > c.maxFanout) {
		fanout = c.maxFanout
	}
	configured := relays
	if fanout > 0 && fanout < len(configured) {
		configured = configured[:fanout]
	}
	relays = c.withoutCooledDownRelays(relays)
	if fanout > 0 && fanout < len(relays) {
		relays = relays[:fanout]
	}
	if len(relays) == 0 {
		return relayPage{}, nil
	}
	type relayResult struct {
		page     relayPage
		err      error
		timedOut bool
	}
	results := make(chan relayResult, len(relays))
	relayCtx, cancelAll := context.WithCancel(ctx)
	defer cancelAll()
	var wg sync.WaitGroup
	for _, relayURL := range relays {
		wg.Add(1)
		go func(relayURL string) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					results <- relayResult{err: fmt.Errorf("relay query panicked (%s): %v", relayURL, r)}
				}
			}()
			relayCallCtx, cancel := context.WithTimeout(relayCtx, c.timeout)
			defer cancel()
			page, err := queryRelay(relayCallCtx, entity, relayURL, filter, maxEvents, c.pageBytes)
			var dialErr *relayDialError
			switch {
			case errors.As(err, &dialErr):
				// Don't penalize a relay when our own deadline expired
				// mid-dial because another relay already satisfied the
				// lookup and collectFromRelays canceled the group.
				if relayCtx.Err() == nil {
					c.markDialFailure(relayURL)
				}
			case err == nil:
				c.markDialSuccess(relayURL)
			}
			results <- relayResult{page: page, err: err, timedOut: page.timedOut || (err != nil && relayTimedOut(relayCallCtx, err))}
		}(relayURL)
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	out := relayPage{complete: slices.Equal(configured, relays)}
	successes := 0
	for result := range results {
		out.timedOut = out.timedOut || result.timedOut
		if result.err != nil {
			out.complete = false
			c.log.Debug("fallback_relay_query_failed", "error", result.err)
			continue
		}
		successes++
		out.complete = out.complete && result.page.complete
		out.events = append(out.events, result.page.events...)
		if maxEvents > 0 && len(out.events) >= maxEvents {
			cancelAll()
		}
	}
	if out.timedOut {
		metrics.IncLookupFallbackTimeout(entity, string(readmodel.FallbackSurfaceFrom(ctx)))
	}
	if successes == 0 {
		if out.timedOut {
			return relayPage{}, fmt.Errorf("all fallback relay queries failed: %w", context.DeadlineExceeded)
		}
		return relayPage{}, fmt.Errorf("all fallback relay queries failed")
	}
	return out, nil
}

func relayTimedOut(ctx context.Context, err error) bool {
	var netErr net.Error
	return errors.Is(ctx.Err(), context.DeadlineExceeded) || (errors.As(err, &netErr) && netErr.Timeout())
}

// relayDialError marks a failure to establish the websocket connection
// (DNS, TCP, TLS, or upgrade), as opposed to protocol errors on an
// established connection. Dial failures feed the per-relay cooldown.
type relayDialError struct {
	relayURL string
	err      error
}

func (e *relayDialError) Error() string {
	return fmt.Sprintf("dial relay %s: %v", e.relayURL, e.err)
}

func (e *relayDialError) Unwrap() error { return e.err }

func queryRelay(ctx context.Context, entity, relayURL string, filter map[string]any, maxEvents, maxBytes int) (relayPage, error) {
	group := relayMetricsGroup(relayURL)
	connectStarted := time.Now()
	dialer := websocket.Dialer{}
	conn, resp, err := dialer.DialContext(ctx, relayURL, nil)
	connectResult := "connected"
	if err != nil {
		connectResult = relayPhaseError(ctx, err)
	}
	metrics.ObserveLookupRelayPhase(entity, group, "connect", connectResult, time.Since(connectStarted))
	if resp != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return relayPage{}, &relayDialError{relayURL: relayURL, err: err}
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
	if err := conn.WriteMessage(websocket.TextMessage, rawReq); err != nil {
		metrics.ObserveLookupRelayPhase(entity, group, "response", relayPhaseError(ctx, err), time.Since(responseStarted))
		return relayPage{}, fmt.Errorf("write fallback REQ: %w", err)
	}

	// Set a single read deadline for the entire read phase. gorilla/websocket
	// treats any read error (including timeouts) as fatal — calling ReadMessage
	// again after an error panics.
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetReadDeadline(deadline)
	}

	out := relayPage{events: make([]readmodel.RelayEventObservation, 0, 8)}
	responseResult := "incomplete"
	readBytes := 0
	for {
		_, frame, err := conn.ReadMessage()
		if err != nil {
			out.timedOut = relayTimedOut(ctx, err)
			responseResult = relayPhaseError(ctx, err)
			break
		}
		received := time.Now().UTC()
		readBytes += len(frame)
		if maxBytes > 0 && readBytes > maxBytes {
			responseResult = "limit"
			break
		}
		var envelope []json.RawMessage
		if err := json.Unmarshal(frame, &envelope); err != nil || len(envelope) == 0 {
			continue
		}
		var envelopeType string
		if err := json.Unmarshal(envelope[0], &envelopeType); err != nil {
			continue
		}
		switch envelopeType {
		case "EOSE":
			var subscription string
			out.complete = len(envelope) >= 2 && json.Unmarshal(envelope[1], &subscription) == nil && subscription == subID
			if out.complete {
				responseResult = "eose"
			}
			goto done
		case "EVENT":
			if len(envelope) >= 3 {
				rawEvent := bytes.TrimSpace(envelope[2])
				if len(rawEvent) > 0 {
					observation := readmodel.RelayEventObservation{RawJSON: rawEvent}
					var subscription string
					if json.Unmarshal(envelope[1], &subscription) == nil && subscription == subID {
						observation.RelayURL = relayURL
						observation.ObservedAt = received
					}
					out.events = append(out.events, observation)
				}
				if maxEvents > 0 && len(out.events) >= maxEvents {
					responseResult = "limit"
					goto done
				}
			}
		}
	}
done:
	metrics.ObserveLookupRelayPhase(entity, group, "response", responseResult, time.Since(responseStarted))
	_ = conn.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`["CLOSE","%s"]`, subID)))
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

func filterRequestedValidatedEvents(
	events []json.RawMessage,
	requestedSet map[string]struct{},
	log *slog.Logger,
) map[string]json.RawMessage {
	out := make(map[string]json.RawMessage, len(requestedSet))
	for _, raw := range events {
		evt, validatedRaw, validateErr := validateFetchedEvent(raw)
		if validateErr != nil {
			if log != nil {
				log.Debug("fallback_event_validation_failed", "error", validateErr)
			}
			continue
		}
		if _, requested := requestedSet[evt.ID]; !requested {
			continue
		}
		if _, exists := out[evt.ID]; exists {
			continue
		}
		out[evt.ID] = validatedRaw
		if len(out) >= len(requestedSet) {
			break
		}
	}
	return out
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
