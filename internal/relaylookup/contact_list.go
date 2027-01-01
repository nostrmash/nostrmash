package relaylookup

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/nostrmash/nostrmash/internal/ingestor/backfill"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/relayurl"
)

const contactPageLimit = 2

// FetchBoundedContactList reads one author's current list from an explicit
// subset of the configured event routes. A result represents the selected
// relays' observations. If an error accompanies a signed candidate, use it
// only as version evidence. This method has no persistence authority.
func (c *Client) FetchBoundedContactList(ctx context.Context, author string, approved []string) (json.RawMessage, error) {
	if c == nil || c.lookupSlots == nil || !isLookupKey(author) ||
		len(approved) == 0 || len(approved) > min(c.maxFanout, 3) {
		return nil, readmodel.ErrFallbackLookupIncomplete
	}
	configured := c.EventRelays()
	relays := make([]string, 0, len(approved))
	for _, route := range approved {
		normalized, err := relayurl.NormalizePublic(route)
		if err != nil || !strings.HasPrefix(normalized, "wss://") ||
			!slices.Contains(configured, normalized) || slices.Contains(relays, normalized) {
			return nil, readmodel.ErrFallbackLookupIncomplete
		}
		relays = append(relays, normalized)
	}
	if len(c.readyRelays(relays)) != len(relays) || !c.contactRoutesReady(relays) {
		return nil, readmodel.ErrFallbackLookupIncomplete
	}
	ctx = readmodel.WithFallbackSurface(ctx, readmodel.FallbackContactList)
	if !readmodel.FallbackSurfaceFrom(ctx).Optional() {
		return nil, readmodel.ErrFallbackLookupIncomplete
	}
	release, err := c.reserveLookup(ctx, "contact_list")
	if err != nil {
		return nil, err
	}
	defer release()
	ctx, cancel := context.WithTimeout(ctx, min(c.timeout, 5*time.Second))
	defer cancel()
	fetcher := backfill.WebsocketFetcher{ConnectTimeout: min(c.timeout, 2*time.Second), PublicOnly: true}
	return readContactListPages(ctx, author, relays, func(ctx context.Context, route string, requests []backfill.PageRequest, limits backfill.PageLimits) (backfill.PageResult, error) {
		page, err := fetcher.FetchBoundedPage(ctx, route, requests, limits)
		if !errors.Is(ctx.Err(), context.Canceled) && (err != nil || !page.EOSESeen) {
			c.deferContactRoute(route, max(dialFailureCooldown, page.RetryAfter))
		}
		return page, err
	})
}

// Keep contact-only cooldowns off the existing event and profile lookup paths.
func (c *Client) contactRoutesReady(routes []string) bool {
	c.cooldownMu.Lock()
	defer c.cooldownMu.Unlock()
	now := c.now()
	for _, route := range routes {
		if now.Before(c.contactCooldownUntil[route]) {
			return false
		}
		delete(c.contactCooldownUntil, route)
	}
	return true
}

func (c *Client) deferContactRoute(route string, delay time.Duration) {
	c.cooldownMu.Lock()
	defer c.cooldownMu.Unlock()
	if c.contactCooldownUntil == nil {
		c.contactCooldownUntil = make(map[string]time.Time)
	}
	until := c.now().Add(delay)
	if c.contactCooldownUntil[route].Before(until) {
		c.contactCooldownUntil[route] = until
	}
}

type contactPageFetch func(context.Context, string, []backfill.PageRequest, backfill.PageLimits) (backfill.PageResult, error)

func readContactListPages(ctx context.Context, author string, relays []string, fetch contactPageFetch) (json.RawMessage, error) {
	var group errgroup.Group
	pages := make([]backfill.PageResult, len(relays))
	for i, relay := range relays {
		group.Go(func() error {
			requests := []backfill.PageRequest{{Kinds: []int{3}, Authors: []string{author}, Limit: contactPageLimit}}
			limits := backfill.PageLimits{
				Timeout: 5 * time.Second, FrameBytes: nostr.ContactListWireBytes + 1024,
				TotalBytes: 2 << 20, Frames: 16, WireReadBytes: 3 << 20, WireWriteBytes: 64 << 10,
			}
			page, err := fetch(ctx, relay, requests, limits)
			pages[i] = page
			if err != nil {
				return errors.Join(readmodel.ErrFallbackLookupIncomplete, err)
			}
			if !page.EOSESeen || len(page.Events) >= contactPageLimit {
				return readmodel.ErrFallbackLookupIncomplete
			}
			return nil
		})
	}
	observationErr := group.Wait()
	if err := ctx.Err(); err != nil {
		observationErr = errors.Join(readmodel.ErrFallbackLookupIncomplete, err)
	}
	var winner *nostr.Event
	var raw json.RawMessage
	for _, page := range pages {
		for _, payload := range page.Events {
			candidate := nostr.ValidateContactList(payload, nostr.Options{})
			if !candidate.Valid() || candidate.Event.Pubkey != author {
				observationErr = errors.Join(observationErr, readmodel.ErrFallbackLookupIncomplete)
				continue
			}
			evt := candidate.Event
			if winner == nil || evt.CreatedAt > winner.CreatedAt || evt.CreatedAt == winner.CreatedAt && evt.ID < winner.ID {
				winner, raw = evt, candidate.RawJSON
			}
		}
	}
	// A signed candidate from a partial observation is only version evidence.
	// Callers must never serve it when observationErr is non-nil.
	return raw, observationErr
}
