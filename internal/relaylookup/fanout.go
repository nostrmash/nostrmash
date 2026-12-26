package relaylookup

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type relayQueryOptions struct {
	fanout    int
	maxEvents int // Raw page cap for author feeds. Target lookups use byte and time limits.
	targets   *lookupTargets
	freshness time.Duration
	hedge     bool
	preferred string
	ranked    bool
}

type relaySelection struct {
	required  []string
	selected  []string
	cooldown  string
	preferred bool
}

type relayResult struct {
	url      string
	page     relayPage
	err      error
	timedOut bool
}

type relayUpdate struct {
	match  targetMatch
	result relayResult
}

// queryRelayPages runs after the caller has reserved lookup capacity.
func (c *Client) queryRelayPages(ctx context.Context, entity string, relays []string, filter map[string]any, opts relayQueryOptions) (relayPage, error) {
	fanout := opts.fanout
	if c.lookupSlots != nil && (fanout < 1 || fanout > c.maxFanout) {
		fanout = c.maxFanout
	}
	if !opts.ranked && c.ranking != nil && opts.targets != nil && len(opts.targets.wanted) == 1 && opts.preferred == "" && !opts.hedge &&
		readmodel.DirectLookupCaller(ctx, entity) != "" {
		ranked := c.rankLookupRelays(entity, relays, fanout)
		if !slices.Equal(relays, ranked) {
			metrics.IncLookupRelayEvaluation(entity, "selected")
		}
		relays = ranked
	}
	selection := c.selectRelayCoverage(relays, fanout, opts.preferred)
	return c.querySelectedRelayPages(ctx, entity, filter, opts, selection)
}

func (c *Client) selectRelayCoverage(relays []string, fanout int, preferred string) relaySelection {
	required := relayPrefix(relays, fanout)
	healthy := c.readyRelays(relays)
	cooldown := "unchanged"
	if len(healthy) == 0 && len(relays) != 0 {
		healthy = relays
		cooldown = "all_cooling"
	} else if !slices.Equal(required, relayPrefix(healthy, fanout)) {
		cooldown = "skipped_required"
	}
	selected := selectLookupRelays(healthy, fanout, preferred)
	return relaySelection{
		required:  required,
		selected:  selected,
		cooldown:  cooldown,
		preferred: !slices.Equal(selected, relayPrefix(healthy, fanout)),
	}
}

func sameRelayCoverage(required, covered []string) bool {
	return len(required) == len(covered) && coversRequiredRelays(required, covered)
}

func coversRequiredRelays(required, covered []string) bool {
	for _, relay := range required {
		if !slices.Contains(covered, relay) {
			return false
		}
	}
	return len(required) != 0
}

func (c *Client) querySelectedRelayPages(ctx context.Context, entity string, filter map[string]any, opts relayQueryOptions, selection relaySelection) (relayPage, error) {
	relays := selection.selected
	surface := string(readmodel.FallbackSurfaceFrom(ctx))
	started := time.Now()
	reason := "no_relays"
	defer func() {
		metrics.ObserveLookupFallbackExecution(entity, surface, reason, time.Since(started))
	}()
	metrics.AddLookupRelayCoverage(entity, surface, "required", len(selection.required))
	metrics.AddLookupRelayCoverage(entity, surface, "selected", len(relays))
	metrics.AddLookupRelayCoverage(entity, surface, selection.cooldown, 1)
	if selection.preferred {
		metrics.AddLookupRelayCoverage(entity, surface, "preferred_substitution", 1)
	}
	if len(relays) == 0 {
		return relayPage{}, nil
	}

	relayCtx, cancelAll := context.WithCancel(ctx)
	defer cancelAll()
	updates := make(chan relayUpdate, len(relays))
	coverageChanged := !sameRelayCoverage(selection.required, relays)
	orderChanged := !slices.Equal(selection.required, relays)
	switch {
	case coverageChanged:
		metrics.AddLookupRelayCoverage(entity, surface, "different_membership", 1)
	case orderChanged:
		metrics.AddLookupRelayCoverage(entity, surface, "order_only", 1)
	default:
		metrics.AddLookupRelayCoverage(entity, surface, "same_order", 1)
	}
	out := relayPage{}
	answered := make([]string, 0, len(relays))

	lead := relays
	var spare string
	var hedgeDone <-chan time.Time
	if opts.hedge && len(relays) == 3 {
		lead, spare = relays[:2], relays[2]
		timer := time.NewTimer(profileHedgeDelay)
		defer timer.Stop()
		hedgeDone = timer.C
	}
	pending := 0
	startRelay := func(url string) {
		out.relays = append(out.relays, url)
		pending++
		go c.readSelectedRelay(relayCtx, entity, url, filter, opts, updates)
	}
	for _, url := range lead {
		startRelay(url)
	}
	decideHedge := func() {
		hedgeDone = nil
		if spare == "" {
			return
		}
		if opts.targets.satisfied() {
			metrics.IncProfileRelayHedge("skipped_fresh")
		} else if relayCtx.Err() == nil {
			metrics.IncProfileRelayHedge("started")
			startRelay(spare)
		} else {
			out.timedOut = out.timedOut || errors.Is(relayCtx.Err(), context.DeadlineExceeded)
		}
		spare = ""
	}
	var freshness *time.Timer
	var freshnessDone <-chan time.Time
	defer func() {
		if freshness != nil {
			freshness.Stop()
		}
	}()
	stop := ""
	successes := 0
	contacted := 0
	for pending > 0 || spare != "" {
		if pending == 0 {
			decideHedge()
			continue
		}
		select {
		case <-hedgeDone:
			decideHedge()
		case <-freshnessDone:
			freshnessDone = nil
			stop = "freshness_window"
			decideHedge()
			cancelAll()
		case update := <-updates:
			if update.match.event != nil {
				if stop == "satisfied" {
					// Keep receipts already in flight without extending the exact lookup.
					opts.targets.add(update.match)
					continue
				}
				if stop != "" || !opts.targets.add(update.match) {
					continue
				}
				if opts.freshness == 0 {
					stop = "satisfied"
					cancelAll()
				} else if freshness == nil {
					freshness = time.NewTimer(opts.freshness)
					freshnessDone = freshness.C
				}
				continue
			}
			pending--
			result := update.result
			out.timedOut = out.timedOut || result.timedOut
			if result.err != nil {
				c.log.Debug("fallback_relay_query_failed", "error", result.err)
				continue
			}
			successes++
			if result.page.contacted {
				contacted++
			}
			if result.page.complete {
				answered = append(answered, result.url)
			}
			out.events = append(out.events, result.page.events...)
			if opts.maxEvents > 0 && len(out.events) >= opts.maxEvents {
				stop = "event_limit"
				cancelAll()
			}
		}
	}
	metrics.AddLookupRelayCoverage(entity, surface, "contact_attempted", len(out.relays))
	metrics.AddLookupRelayCoverage(entity, surface, "req_written", contacted)
	metrics.AddLookupRelayCoverage(entity, surface, "valid_eose", len(answered))
	out.complete = ctx.Err() == nil && coversRequiredRelays(selection.required, answered)
	if out.complete {
		metrics.AddLookupRelayCoverage(entity, surface, "all_required_answered", 1)
		if orderChanged {
			metrics.AddLookupRelayCoverage(entity, surface, "changed_order_all_required_answered", 1)
		}
	}
	if out.timedOut {
		metrics.IncLookupFallbackTimeout(entity, surface)
	}
	switch {
	case stop != "":
		reason = stop
	case out.complete:
		reason = "complete"
	case out.timedOut:
		reason = "timeout"
	case ctx.Err() != nil:
		reason = "canceled"
	case successes == 0:
		reason = "relay_error"
	case coverageChanged:
		reason = "coverage_changed"
	default:
		reason = "incomplete"
	}
	if successes == 0 {
		if out.timedOut {
			return out, fmt.Errorf("all fallback relay queries failed: %w", context.DeadlineExceeded)
		}
		return out, fmt.Errorf("all fallback relay queries failed")
	}
	return out, nil
}

func (c *Client) readSelectedRelay(ctx context.Context, entity, url string, filter map[string]any, opts relayQueryOptions, updates chan<- relayUpdate) {
	result := relayResult{url: url}
	defer func() {
		if r := recover(); r != nil {
			result.err = fmt.Errorf("relay query panicked (%s): %v", url, r)
		}
		updates <- relayUpdate{result: result}
	}()
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var accept func(readmodel.RelayEventObservation) string
	if opts.targets != nil {
		accept = func(obs readmodel.RelayEventObservation) string {
			match, issue := opts.targets.match(obs)
			if match.event != nil {
				select {
				case updates <- relayUpdate{match: match}:
				case <-callCtx.Done():
				}
			}
			return issue
		}
	}
	page, err := queryRelay(callCtx, entity, url, filter, opts.maxEvents, c.pageBytes, accept, c.publicOnly || (opts.preferred != "" && url == opts.preferred))
	var dialErr *relayDialError
	marked := false
	switch {
	case errors.As(err, &dialErr) && ctx.Err() == nil:
		c.markDialFailure(url)
		marked = true
	case err == nil:
		c.markDialSuccess(url)
	}
	result = relayResult{url: url, page: page, err: err, timedOut: page.timedOut || (err != nil && relayTimedOut(callCtx, err))}
	metrics.IncLookupRelayAttempt(entity, c.startupPosition(entity, url), attemptDisposition(dialErr, marked, result))
}

func relayPrefix(relays []string, fanout int) []string {
	if fanout > 0 && fanout < len(relays) {
		return relays[:fanout]
	}
	return relays
}

// Preserve the two baseline positions. A vetted destination outside the
// normal fan-out can replace its last member, never expand it.
func selectLookupRelays(healthy []string, fanout int, preferred string) []string {
	selected := relayPrefix(healthy, fanout)
	if preferred == "" || len(selected) < 2 || slices.Contains(selected, preferred) || !slices.Contains(healthy, preferred) {
		return selected
	}
	selected = slices.Clone(selected)
	selected[len(selected)-1] = preferred
	return selected
}
