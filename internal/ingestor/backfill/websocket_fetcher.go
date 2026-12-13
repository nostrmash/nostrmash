package backfill

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
)

// WebsocketFetcher retrieves one backfill page per REQ.
type WebsocketFetcher struct {
	Log *slog.Logger

	ConnectTimeout time.Duration
	IdleTimeout    time.Duration
}

// PageLimits bounds locally accepted relay data, including unsolicited frames.
// A bounded request with an empty result is complete only if EOSE was seen.
type PageLimits struct {
	Timeout    time.Duration
	FrameBytes int64
	TotalBytes int64
	Frames     int
}

func (f WebsocketFetcher) FetchPage(ctx context.Context, relayURL string, request PageRequest) (PageResult, error) {
	return f.fetchPage(ctx, relayURL, []PageRequest{request}, PageLimits{})
}

// FetchBoundedPage sends independent filters on one subscription. A relay's
// declared per-filter limits never replace the local transport limits.
func (f WebsocketFetcher) FetchBoundedPage(ctx context.Context, relayURL string, requests []PageRequest, limits PageLimits) (PageResult, error) {
	if limits.Timeout <= 0 || limits.FrameBytes <= 0 || limits.TotalBytes < limits.FrameBytes || limits.Frames <= 0 {
		return PageResult{}, fmt.Errorf("invalid bounded relay page limits")
	}
	ctx, cancel := context.WithTimeout(ctx, limits.Timeout)
	defer cancel()
	return f.fetchPage(ctx, relayURL, requests, limits)
}

func (f WebsocketFetcher) fetchPage(ctx context.Context, relayURL string, requests []PageRequest, limits PageLimits) (PageResult, error) {
	if len(requests) == 0 {
		return PageResult{}, fmt.Errorf("at least one relay filter is required")
	}
	for _, request := range requests {
		if request.Limit <= 0 {
			return PageResult{}, fmt.Errorf("page limit must be > 0")
		}
	}
	if f.ConnectTimeout <= 0 {
		f.ConnectTimeout = 10 * time.Second
	}
	if f.IdleTimeout <= 0 {
		f.IdleTimeout = 3 * time.Second
	}

	connectCtx, cancelConnect := context.WithTimeout(ctx, f.ConnectTimeout)
	defer cancelConnect()

	dialer := websocket.Dialer{
		Proxy: http.ProxyFromEnvironment,
	}
	conn, resp, err := dialer.DialContext(connectCtx, relayURL, nil)
	if resp != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return PageResult{}, fmt.Errorf("dial websocket: %w", err)
	}
	defer conn.Close()
	if limits.FrameBytes > 0 {
		conn.SetReadLimit(limits.FrameBytes)
		_ = conn.SetWriteDeadline(time.Now().Add(limits.Timeout))
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	subID := fmt.Sprintf("nm-backfill-%d", time.Now().UnixNano())
	req := make([]any, 0, len(requests)+2)
	req = append(req, "REQ", subID)
	for _, request := range requests {
		req = append(req, buildFilter(request))
	}
	reqRaw, err := json.Marshal(req)
	if err != nil {
		return PageResult{}, fmt.Errorf("marshal backfill req: %w", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, reqRaw); err != nil {
		return PageResult{}, fmt.Errorf("write backfill req: %w", err)
	}

	result := PageResult{}

	readFailed := false
	defer func() {
		if readFailed || limits.Frames > 0 {
			return
		}
		closeMsg, _ := json.Marshal([]any{"CLOSE", subID})
		_ = conn.WriteMessage(websocket.TextMessage, closeMsg)
	}()

	for frames := 1; ; frames++ {
		if err := ctx.Err(); err != nil {
			readFailed = true
			return result, err
		}

		// One deadline for the whole idle window. Timing out is a finished
		// read; the connection cannot be read again.
		_ = conn.SetReadDeadline(time.Now().Add(f.IdleTimeout))
		_, frame, err := conn.ReadMessage()
		if err != nil {
			readFailed = true
			if ctx.Err() != nil {
				return result, ctx.Err()
			}
			if websocket.IsCloseError(err,
				websocket.CloseNormalClosure,
				websocket.CloseGoingAway,
				websocket.CloseNoStatusReceived,
				websocket.CloseAbnormalClosure,
			) {
				return result, nil
			}
			if ne, ok := err.(interface{ Timeout() bool }); ok && ne.Timeout() {
				return result, nil
			}
			return result, fmt.Errorf("read relay frame: %w", err)
		}

		result.BytesRead += int64(len(frame))
		if limits.Frames > 0 && (frames > limits.Frames || result.BytesRead > limits.TotalBytes) {
			return result, fmt.Errorf("relay response exceeded bounded page limits")
		}
		envType, gotSubID, payload, ok := parseNostrEnvelope(frame)
		if !ok || gotSubID != subID {
			if limits.Frames > 0 {
				return result, fmt.Errorf("unexpected frame in bounded relay subscription")
			}
			continue
		}
		switch envType {
		case "EVENT":
			result.Events = append(result.Events, payload)
		case "CLOSED":
			if limits.Frames > 0 {
				return result, fmt.Errorf("relay closed the bounded subscription")
			}
		case "EOSE":
			result.EOSESeen = true
			return result, nil
		}
	}
}

func buildFilter(request PageRequest) map[string]any {
	filter := map[string]any{
		"kinds": request.Kinds,
		"limit": request.Limit,
	}
	if len(request.Authors) > 0 {
		filter["authors"] = request.Authors
	}
	if request.Since != nil {
		filter["since"] = *request.Since
	}
	if request.Until != nil {
		filter["until"] = *request.Until
	}
	return filter
}

func parseNostrEnvelope(frame []byte) (envType string, subID string, payload []byte, ok bool) {
	var env []json.RawMessage
	if err := json.Unmarshal(frame, &env); err != nil || len(env) < 2 {
		return "", "", nil, false
	}
	if err := json.Unmarshal(env[0], &envType); err != nil {
		return "", "", nil, false
	}
	if err := json.Unmarshal(env[1], &subID); err != nil {
		return "", "", nil, false
	}
	if envType == "EVENT" && len(env) >= 3 {
		return envType, subID, env[2], true
	}
	if envType == "EOSE" || envType == "CLOSED" {
		return envType, subID, nil, true
	}
	return "", "", nil, false
}
