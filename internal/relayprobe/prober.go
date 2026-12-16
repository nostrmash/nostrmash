package relayprobe

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/relayregistry"
	"github.com/nostrmash/nostrmash/internal/relayurl"
	"github.com/nostrmash/nostrmash/internal/relayvisit"
)

// ProbeResult holds the outcome of a single relay probe.
type ProbeResult struct {
	ObservedAt       time.Time
	ConnectOK        bool
	SubscribeOK      bool
	EOSEOK           bool
	ConnectLatencyMs float64
	EOSELatencyMs    float64
	Status           relayregistry.ProbeStatus
	ErrorCode        string
	ErrorText        string
	SampleYieldCount int
	SampleDupRatio   float64
}

// ProbeConfig controls probe behavior.
type ProbeConfig struct {
	ConnectTimeout time.Duration
	EOSETimeout    time.Duration
	PublicOnly     bool
}

// Prober tests relay health by connecting, subscribing, and waiting for EOSE.
type Prober struct {
	cfg ProbeConfig
}

func NewProber(cfg ProbeConfig) *Prober {
	if cfg.ConnectTimeout <= 0 {
		cfg.ConnectTimeout = 10 * time.Second
	}
	if cfg.EOSETimeout <= 0 {
		cfg.EOSETimeout = 15 * time.Second
	}
	return &Prober{cfg: cfg}
}

// Probe tests a relay's health: connect, subscribe with a small filter, wait for EOSE.
func (p *Prober) Probe(ctx context.Context, relayURL string) ProbeResult {
	connectStart := time.Now()
	dialer := websocket.Dialer{
		Proxy:            http.ProxyFromEnvironment,
		HandshakeTimeout: p.cfg.ConnectTimeout,
	}
	if p.cfg.PublicOnly {
		dialer.Proxy = nil
		dialer.NetDialContext = relayurl.DialPublic
	}
	conn, resp, err := dialer.DialContext(ctx, relayURL, nil)
	metrics.IncRelayProbeDial(metrics.ProbeRegistry, err)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	connectElapsed := time.Since(connectStart)
	if err != nil {
		return connectFailure(err, connectElapsed)
	}
	defer conn.Close()
	conn.SetReadLimit(256 << 10)
	session := p.checkBaseline(ctx, conn, connectElapsed)
	_ = conn.WriteControl(websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
	return session.Result
}

func connectFailure(err error, elapsed time.Duration) ProbeResult {
	return ProbeResult{
		ObservedAt: time.Now().UTC(), Status: relayregistry.ProbeStatusConnectFailed,
		ConnectLatencyMs: float64(elapsed.Milliseconds()), ErrorCode: "connect_failed", ErrorText: truncateError(err),
	}
}

type baselineResult struct {
	Result ProbeResult
	relayvisit.Session
}

func (p *Prober) checkBaseline(ctx context.Context, conn *websocket.Conn, elapsed time.Duration) (session baselineResult) {
	session.Result = ProbeResult{
		Status: relayregistry.ProbeStatusUnknownError, ConnectOK: true,
		ConnectLatencyMs: float64(elapsed.Milliseconds()),
	}
	result := &session.Result
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()

	subID := fmt.Sprintf("nm-probe-%d", time.Now().UnixNano())
	session.SubscriptionID = subID
	defer func() {
		result.ObservedAt = time.Now().UTC()
		if result.SubscribeOK && session.Reusable {
			_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
			closeMsg, _ := json.Marshal([]string{"CLOSE", subID})
			_ = conn.WriteMessage(websocket.TextMessage, closeMsg)
		}
	}()
	req := []any{
		"REQ", subID,
		map[string]any{
			"kinds": []int{0},
			"limit": 1,
		},
	}
	reqRaw, err := json.Marshal(req)
	if err != nil {
		result.Status = relayregistry.ProbeStatusProtocolError
		result.ErrorCode = "marshal_failed"
		result.ErrorText = truncateError(err)
		return session
	}
	_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if err := conn.WriteMessage(websocket.TextMessage, reqRaw); err != nil {
		result.Status = relayregistry.ProbeStatusSubscribeFailed
		result.ErrorCode = "subscribe_failed"
		result.ErrorText = truncateError(err)
		return session
	}
	result.SubscribeOK = true

	eoseStart := time.Now()
	eoseDeadline := time.Now().Add(p.cfg.EOSETimeout)
	if err := conn.SetReadDeadline(eoseDeadline); err != nil {
		result.Status = relayregistry.ProbeStatusProtocolError
		result.ErrorCode = "set_read_deadline_failed"
		result.ErrorText = truncateError(err)
		return session
	}

	var eventCount int
	for {
		_, frame, err := conn.ReadMessage()
		if err != nil {
			if time.Now().After(eoseDeadline) {
				result.Status = relayregistry.ProbeStatusEOSETimeout
				result.ErrorCode = "eose_timeout"
				result.ErrorText = "EOSE not received within timeout"
			} else {
				result.Status = relayregistry.ProbeStatusProtocolError
				result.ErrorCode = "read_failed"
				result.ErrorText = truncateError(err)
			}
			result.EOSELatencyMs = float64(time.Since(eoseStart).Milliseconds())
			result.SampleYieldCount = eventCount
			return session
		}

		msgType, subject := frameTypeAndSubject(frame)
		switch msgType {
		case "AUTH":
			session.Challenge = subject
		case "EVENT":
			if subject == subID {
				eventCount++
			}
		case "EOSE":
			if subject != subID {
				continue
			}
			result.EOSEOK = true
			result.EOSELatencyMs = float64(time.Since(eoseStart).Milliseconds())
			result.SampleYieldCount = eventCount
			result.Status = relayregistry.ProbeStatusOK
			session.Reusable = true
			return session
		case "NOTICE":
			result.Status = relayregistry.ProbeStatusRateLimited
			result.ErrorCode = "notice"
			result.ErrorText = truncateError(fmt.Errorf("%s", frame))
			result.EOSELatencyMs = float64(time.Since(eoseStart).Milliseconds())
			result.SampleYieldCount = eventCount
			session.Reusable = true
			return session
		case "CLOSED":
			if subject != subID {
				continue
			}
			session.Reusable = true
			// The REQ write already succeeded. CLOSED is the relay ending
			// the subscription, not a failure to subscribe.
			result.Status = relayregistry.ProbeStatusSubscriptionClosed
			result.ErrorCode = "subscription_closed"
			result.ErrorText = truncateError(fmt.Errorf("%s", frame))
			result.EOSELatencyMs = float64(time.Since(eoseStart).Milliseconds())
			result.SampleYieldCount = eventCount
			return session
		}
	}
}

func frameTypeAndSubject(frame []byte) (string, string) {
	var envelope []json.RawMessage
	if err := json.Unmarshal(frame, &envelope); err != nil || len(envelope) == 0 {
		return "unknown", ""
	}
	var msgType, subject string
	if err := json.Unmarshal(envelope[0], &msgType); err != nil {
		return "unknown", ""
	}
	if len(envelope) > 1 {
		_ = json.Unmarshal(envelope[1], &subject)
	}
	return msgType, subject
}

func truncateError(err error) string {
	s := err.Error()
	if len(s) > 200 {
		return s[:200]
	}
	return s
}
