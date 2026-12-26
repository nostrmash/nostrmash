package api_primal

import (
	"context"
	"errors"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/traceutil"
)

func (g WSGateway) dialectLabel() string {
	if g.opts.Dialect == WSDialectPrimalV1 {
		return "primal_v1"
	}
	return "legacy"
}

func (g WSGateway) observePrimalRequest(requestKind, outcome string, d time.Duration) {
	metrics.ObservePrimalWSRequestLabeled(g.dialectLabel(), requestKind, requestKind, outcome, d)
}

func (g WSGateway) handleRequestFilters(ctx context.Context, subID string, remoteAddr string, filters []any) [][]any {
	frames := make([][]any, 0)
	for _, rawFilter := range filters {
		requestKind := "unknown"
		start := time.Now()
		requestCtx, span := traceutil.StartSpan(ctx, "primal_ws.request",
			traceutil.KV("ws.sub_id", subID),
			traceutil.KV("ws.remote_addr", remoteAddr),
		)
		if err := ctx.Err(); err != nil {
			g.observePrimalRequest(requestKind, primalLookupOutcome(err), time.Since(start))
			g.log.Warn("compat_ws_request", "sub_id", subID, "request_kind", requestKind, "outcome", "timeout", "duration_ms", time.Since(start).Milliseconds(), "remote_addr", remoteAddr)
			frames = append(frames, []any{"NOTICE", subID, "request_timeout"})
			span.End(err)
			break
		}
		filter, ok := rawFilter.(map[string]any)
		if !ok {
			g.observePrimalRequest(requestKind, "invalid_filter", time.Since(start))
			g.log.Warn("compat_ws_request", "sub_id", subID, "request_kind", requestKind, "outcome", "invalid_filter", "duration_ms", time.Since(start).Milliseconds(), "remote_addr", remoteAddr)
			frames = append(frames, []any{"NOTICE", subID, "invalid filter payload"})
			span.End(errors.New("invalid filter payload"))
			continue
		}
		requestKind = requestKindFromFilter(filter)
		if _, isCache := filter["cache"]; isCache {
			if _, known := g.cacheRoutes()[requestKind]; !known {
				requestKind = "cache"
			}
		}
		eventFrames, err := g.resolveFilter(requestCtx, filter)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
				g.observePrimalRequest(requestKind, primalLookupOutcome(err), time.Since(start))
				g.log.Warn("compat_ws_request", "sub_id", subID, "request_kind", requestKind, "outcome", "timeout", "duration_ms", time.Since(start).Milliseconds(), "remote_addr", remoteAddr)
				frames = append(frames, []any{"NOTICE", subID, "request_timeout"})
				span.End(err)
				break
			}
			outcome := "error"
			var lookup *primalLookupNotice
			switch {
			case errors.As(err, &lookup):
				outcome = primalLookupOutcome(lookup.cause)
			case errors.Is(err, errUnknownPrimalAPI), errors.Is(err, errUnsupportedCache):
				outcome = "unsupported_request"
			}
			g.observePrimalRequest(requestKind, outcome, time.Since(start))
			g.log.Warn("compat_ws_request", "sub_id", subID, "request_kind", requestKind, "outcome", "error", "error", err.Error(), "duration_ms", time.Since(start).Milliseconds(), "remote_addr", remoteAddr)
			frames = append(frames, []any{"NOTICE", subID, err.Error()})
			span.End(err)
			continue
		}
		g.observePrimalRequest(requestKind, "ok", time.Since(start))
		g.log.Info("compat_ws_request", "sub_id", subID, "request_kind", requestKind, "outcome", "ok", "events_emitted", len(eventFrames), "duration_ms", time.Since(start).Milliseconds(), "remote_addr", remoteAddr)
		for _, event := range eventFrames {
			frames = append(frames, []any{"EVENT", subID, event})
		}
		span.End(nil)
	}
	return frames
}
