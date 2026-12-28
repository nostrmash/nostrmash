package hydration

import (
	"context"
	"net/http"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// Only the active writer knows this ingest policy. The private read contains
// no event, identifier or receipt. It never acquires or grants a write.
const bridgePath = "/event/bridge-policy"
const bridgeHeader = "X-NostrMash-Bridge-Policy"

func serveBridgePolicy(mux *http.ServeMux, drop bool) {
	value := "v1-continue"
	if drop {
		value = "v1-withhold"
	}
	mux.HandleFunc("HEAD "+bridgePath, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set(bridgeHeader, value)
		w.WriteHeader(http.StatusNoContent)
	})
}

// CheckNoteBridge is called only on a verified kind-1 proxy marker. A nil
// result requires all ordinary visibility and admission checks to continue.
// One bounded, fresh Unix connection avoids waiting behind a canonical write
// or reusing the previous writer's connection across replacement.
func (c *ProfileAdmissionClient) CheckNoteBridge(ctx context.Context) error {
	if c == nil || c.bridge == nil {
		return readmodel.ErrBridgePolicyUnavailable
	}
	select {
	case c.checking <- struct{}{}:
		defer func() { <-c.checking }()
	default:
		return readmodel.ErrBridgePolicyUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 150*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, "http://admission"+bridgePath, nil)
	if err != nil {
		return readmodel.ErrBridgePolicyUnavailable
	}
	res, err := c.bridge.Do(req)
	if err != nil {
		return readmodel.ErrBridgePolicyUnavailable
	}
	defer res.Body.Close()
	values := res.Header.Values(bridgeHeader)
	if ctx.Err() != nil || res.StatusCode != http.StatusNoContent || len(values) != 1 {
		return readmodel.ErrBridgePolicyUnavailable
	}
	switch values[0] {
	case "v1-withhold":
		return readmodel.ErrEventWithheld
	case "v1-continue":
		return nil
	default:
		return readmodel.ErrBridgePolicyUnavailable
	}
}
