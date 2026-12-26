package relaylookup

import (
	"errors"
	"net"
	"net/http"
	"slices"
)

// These are the normalized initial pool positions. A hint, ranking change,
// registry refresh or cooldown must never relabel the same destination.
func (c *Client) startupPosition(entity, url string) string {
	pool := c.startupEvents[:]
	if entity == "profile" {
		pool = c.startupProfiles[:]
	}
	if i := slices.Index(pool, url); url != "" && i >= 0 {
		return [...]string{"first", "second", "third", "fourth", "fifth", "sixth"}[i]
	}
	return "other"
}

func attemptDisposition(dial *relayDialError, marked bool, result relayResult) string {
	if dial == nil {
		switch {
		case result.err != nil:
			return "response_error"
		case result.page.complete:
			return "answered"
		default:
			return "partial"
		}
	}
	if !marked {
		return "dial_abandoned"
	}
	var dns *net.DNSError
	switch {
	case dial.status == http.StatusTooManyRequests:
		return "cooldown_429"
	case dial.status == http.StatusForbidden:
		return "cooldown_403"
	case dial.status >= 500 && dial.status < 600:
		return "cooldown_5xx"
	case dial.status != 0:
		return "cooldown_other_http"
	case result.timedOut:
		return "cooldown_timeout"
	case errors.As(dial, &dns):
		return "cooldown_dns"
	default:
		return "cooldown_transport"
	}
}
