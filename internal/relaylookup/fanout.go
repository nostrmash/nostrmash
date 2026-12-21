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
}

type relayResult struct {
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
	configured := relayPrefix(relays, fanout)
	relays = relayPrefix(c.withoutCooledDownRelays(relays), fanout)
	surface := string(readmodel.FallbackSurfaceFrom(ctx))
	started := time.Now()
	reason := "no_relays"
	defer func() {
		metrics.ObserveLookupFallbackExecution(entity, surface, reason, time.Since(started))
	}()
	if len(relays) == 0 {
		return relayPage{}, nil
	}

	relayCtx, cancelAll := context.WithCancel(ctx)
	defer cancelAll()
	updates := make(chan relayUpdate, len(relays))
	for _, relayURL := range relays {
		go c.readSelectedRelay(relayCtx, entity, relayURL, filter, opts, updates)
	}

	coverageChanged := !slices.Equal(configured, relays)
	out := relayPage{complete: !coverageChanged, relays: relays}
	var freshness *time.Timer
	var freshnessDone <-chan time.Time
	defer func() {
		if freshness != nil {
			freshness.Stop()
		}
	}()
	stop := ""
	successes := 0
	for pending := len(relays); pending > 0; {
		select {
		case <-freshnessDone:
			freshnessDone = nil
			stop = "freshness_window"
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
				out.complete = false
				c.log.Debug("fallback_relay_query_failed", "error", result.err)
				continue
			}
			successes++
			out.complete = out.complete && result.page.complete
			out.events = append(out.events, result.page.events...)
			if opts.maxEvents > 0 && len(out.events) >= opts.maxEvents {
				stop = "event_limit"
				cancelAll()
			}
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
	var result relayResult
	defer func() {
		if r := recover(); r != nil {
			result.err = fmt.Errorf("relay query panicked (%s): %v", url, r)
		}
		updates <- relayUpdate{result: result}
	}()
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var accept func(readmodel.RelayEventObservation) string
	maxBytes := c.pageBytes
	if opts.targets != nil {
		maxBytes = boundedPageBytes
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
	page, err := queryRelay(callCtx, entity, url, filter, opts.maxEvents, maxBytes, accept)
	var dialErr *relayDialError
	switch {
	case errors.As(err, &dialErr) && ctx.Err() == nil:
		c.markDialFailure(url)
	case err == nil:
		c.markDialSuccess(url)
	}
	result = relayResult{page: page, err: err, timedOut: page.timedOut || (err != nil && relayTimedOut(callCtx, err))}
}

func relayPrefix(relays []string, fanout int) []string {
	if fanout > 0 && fanout < len(relays) {
		return relays[:fanout]
	}
	return relays
}
