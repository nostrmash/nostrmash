package api

import (
	"context"
	"errors"
	"net/http"
)

// The two native writers are synchronous. Follow only the local compression
// wrapper. No request-scoped writer reference escapes into detached work.
func markDirectOutcome(w http.ResponseWriter, result string) {
	if gz, ok := w.(*gzipResponseWriter); ok {
		w = gz.ResponseWriter
	}
	if sw, ok := w.(*statusWriter); ok && !sw.committed {
		sw.reason = result
	}
}

func (w *statusWriter) directResult(r *http.Request, panicked bool) string {
	switch {
	case panicked:
		return "panic"
	case w.writeFailed:
		return "write_failure"
	case !w.committed && errors.Is(r.Context().Err(), context.DeadlineExceeded):
		return "deadline"
	case !w.committed && r.Context().Err() != nil:
		return "canceled"
	case w.reason != "":
		return w.reason
	case w.directCode >= 500:
		return "server_error"
	case w.directCode == 404:
		return "not_found"
	case w.directCode == 429:
		return "other_429"
	case w.directCode >= 400:
		return "other_4xx"
	case w.directCode >= 300:
		return "redirect"
	default:
		return "success"
	}
}
