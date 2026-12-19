package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/relayurl"
)

// NostrConnector dials a relay, sends one live REQ, and streams EVENT payloads.
type NostrConnector struct {
	Log                 *slog.Logger
	Kinds               []int
	CensusKinds         []int
	ReadLimit           int64
	PublicOnly          bool
	MessageBuffer       int
	FilterGroup         string
	SinceResolver       SinceResolver
	CensusSinceResolver SinceResolver
}

func (c NostrConnector) Connect(ctx context.Context, relayURL string) (Connection, error) {
	dialer := websocket.Dialer{
		Proxy: http.ProxyFromEnvironment,
	}
	if c.PublicOnly {
		dialer.Proxy = nil
		dialer.NetDialContext = relayurl.DialPublic
	}
	conn, resp, err := dialer.DialContext(ctx, relayURL, nil)
	if resp != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		return nil, fmt.Errorf("dial websocket: %w", err)
	}
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetWriteDeadline(deadline)
	}

	subID := fmt.Sprintf("nm-live-%d", time.Now().UnixNano())
	since := time.Now().UTC().Unix()
	resumeStrategy := "bootstrap_lookback"
	var checkpointSince *int64
	var overlapSeconds int64
	var bootstrapLookbackSeconds int64
	if c.SinceResolver != nil {
		resolution, err := c.SinceResolver.ResolveSince(ctx, relayURL)
		if err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("resolve relay since: %w", err)
		}
		since = resolution.Since
		resumeStrategy = resolution.Strategy
		checkpointSince = resolution.CheckpointSince
		overlapSeconds = resolution.OverlapSeconds
		bootstrapLookbackSeconds = resolution.BootstrapLookbackSeconds
	}
	censusSince := since
	censusStrategy := ""
	if len(c.CensusKinds) > 0 && c.CensusSinceResolver != nil {
		resolution, err := c.CensusSinceResolver.ResolveSince(ctx, relayURL)
		if err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("resolve census since: %w", err)
		}
		censusSince = resolution.Since
		censusStrategy = resolution.Strategy
	}
	req := []any{
		"REQ",
		subID,
		map[string]any{
			"kinds": c.Kinds,
			"since": since,
		},
	}
	reqRaw, err := json.Marshal(req)
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("marshal relay subscription: %w", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, reqRaw); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("write relay subscription: %w", err)
	}
	if len(c.CensusKinds) > 0 {
		censusReq, err := json.Marshal([]any{
			"REQ",
			subID + "-census",
			map[string]any{"kinds": c.CensusKinds, "since": censusSince},
		})
		if err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("marshal census subscription: %w", err)
		}
		if err := conn.WriteMessage(websocket.TextMessage, censusReq); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("write census subscription: %w", err)
		}
	}

	if c.ReadLimit > 0 {
		conn.SetReadLimit(c.ReadLimit)
	}
	_ = conn.SetWriteDeadline(time.Time{})
	wsConn := newWSRelayConnection(conn, c.MessageBuffer)
	go wsConn.readLoop(subID, since, censusSince, c.CensusSinceResolver != nil, c.Kinds, c.CensusKinds)

	if c.Log != nil {
		c.Log.Info(
			"relay_subscription_started",
			"relay_url", relayURL,
			"filter_group", c.FilterGroup,
			"kinds", c.Kinds,
			"since", since,
			"resume_strategy", resumeStrategy,
			"checkpoint_since", checkpointSince,
			"resume_overlap_seconds", overlapSeconds,
			"bootstrap_lookback_seconds", bootstrapLookbackSeconds,
			"subscription_id", subID,
			"census_since", censusSince,
			"census_resume_strategy", censusStrategy,
		)
	}
	return wsConn, nil
}

type wsRelayConnection struct {
	conn *websocket.Conn

	msgs chan Message
	done chan error

	readCtx    context.Context
	cancelRead context.CancelFunc
	closeOnce  sync.Once
}

func newWSRelayConnection(conn *websocket.Conn, buffer int) *wsRelayConnection {
	if buffer <= 0 {
		buffer = 128
	}
	readCtx, cancel := context.WithCancel(context.Background())
	wsConn := &wsRelayConnection{
		conn:       conn,
		msgs:       make(chan Message, buffer),
		done:       make(chan error, 1),
		readCtx:    readCtx,
		cancelRead: cancel,
	}
	go func() {
		<-readCtx.Done()
		_ = conn.Close()
	}()
	return wsConn
}

func (c *wsRelayConnection) Done() <-chan error {
	return c.done
}

func (c *wsRelayConnection) Messages() <-chan Message {
	return c.msgs
}

// monitorDone leaves websocket termination to the ordered message stream.
func monitorDone(conn Connection) <-chan error {
	if _, ok := conn.(*wsRelayConnection); ok {
		return nil
	}
	return conn.Done()
}

func (c *wsRelayConnection) Close() error {
	c.closeWith(nil)
	return nil
}

func (c *wsRelayConnection) readLoop(subscriptionID string, since, censusSince int64, split bool, primaryKinds, censusKinds []int) {
	defer close(c.msgs)
	acknowledged, censusAcknowledged := false, false
	primary := &subscriptionEvidence{name: "primary", kinds: primaryKinds}
	livePrimary := &subscriptionEvidence{name: "primary", kinds: primaryKinds, afterEOSE: true}
	census := &subscriptionEvidence{name: "census", kinds: censusKinds}
	unknown := &subscriptionEvidence{name: "unknown"}

	for {
		_, frame, err := c.conn.ReadMessage()
		if err != nil {
			c.closeWith(err)
			return
		}
		message, ok := decodeRelayMessage(frame, subscriptionID, since, primary, census, unknown)
		if !ok {
			continue
		}
		if message.PrimaryClosed {
			c.closeWith(fmt.Errorf("primary relay subscription closed"))
			return
		}
		if boundary := message.StoredEvents; boundary != nil {
			if boundary.Census {
				if !split || censusAcknowledged {
					continue
				}
				censusAcknowledged = true
				boundary.Since = censusSince
			} else {
				if acknowledged {
					continue
				}
				acknowledged = true
				primary = livePrimary
			}
		}
		select {
		case c.msgs <- message:
		case <-c.readCtx.Done():
			c.closeWith(nil)
			return
		}
	}
}

func (c *wsRelayConnection) closeWith(err error) {
	c.closeOnce.Do(func() {
		c.cancelRead()
		_ = c.conn.WriteControl(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, "closing"),
			time.Now().Add(time.Second),
		)
		_ = c.conn.Close()
		if closeErr := sanitizeCloseErr(err); closeErr != nil {
			c.done <- closeErr
		}
		close(c.done)
	})
}

func sanitizeCloseErr(err error) error {
	if err == nil {
		return nil
	}
	if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
		return nil
	}
	return err
}

func decodeRelayMessage(frame []byte, subscriptionID string, since int64, primary, census, unknown *subscriptionEvidence) (Message, bool) {
	trimmed := bytes.TrimSpace(frame)
	if len(trimmed) == 0 {
		return Message{}, false
	}

	var envelope []json.RawMessage
	if err := json.Unmarshal(trimmed, &envelope); err != nil {
		return Message{}, false
	}
	if len(envelope) == 0 {
		return Message{}, false
	}

	var envelopeType string
	if err := json.Unmarshal(envelope[0], &envelopeType); err != nil {
		return Message{}, false
	}
	switch envelopeType {
	case "EVENT":
		if len(envelope) < 3 {
			return Message{Payload: trimmed, subscription: unknown}, true
		}
		message := Message{Payload: bytes.TrimSpace(envelope[2]), subscription: unknown}
		var id string
		if json.Unmarshal(envelope[1], &id) == nil && subscriptionID != "" {
			switch {
			case id == subscriptionID:
				message.PrimaryAt = time.Now().UTC()
				message.subscription = primary
			case census != nil && len(census.kinds) != 0 && id == subscriptionID+"-census":
				message.subscription = census
			}
		}
		return message, true
	case "CLOSED":
		var id string
		if len(envelope) >= 2 && json.Unmarshal(envelope[1], &id) == nil && id == subscriptionID && subscriptionID != "" {
			return Message{PrimaryClosed: true}, true
		}
	case "EOSE":
		var id string
		if len(envelope) == 2 && subscriptionID != "" && json.Unmarshal(envelope[1], &id) == nil {
			switch {
			case id == subscriptionID:
				return Message{StoredEvents: &StoredEventsBoundary{Since: since, SeenAt: time.Now().UTC()}}, true
			case id == subscriptionID+"-census" && census != nil && len(census.kinds) != 0:
				return Message{StoredEvents: &StoredEventsBoundary{Census: true, SeenAt: time.Now().UTC()}}, true
			}
		}
	}
	return Message{}, false
}
