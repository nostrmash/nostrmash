package apptrustworker

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestQualificationPressureRejectsMissingStaleAndReplayedHeartbeats(t *testing.T) {
	now := time.Now().UnixMilli()
	fresh := fmt.Sprintf("ready %d\n", now)
	for _, test := range []struct {
		name      string
		input     string
		wantReady bool
	}{
		{name: "missing"},
		{name: "bad payload", input: "ready\n"},
		{name: "stale", input: fmt.Sprintf("ready %d\n", now-60_000)},
		{name: "future", input: fmt.Sprintf("ready %d\n", now+60_000)},
		{name: "disconnected", input: fresh, wantReady: true},
		{name: "replay", input: fresh + fresh, wantReady: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			ready := make(chan struct{})
			superviseQualificationPressure(ctx, cancel, strings.NewReader(test.input), ready)
			if ctx.Err() == nil {
				t.Fatal("pressure cancellation was lost")
			}
			select {
			case <-ready:
				if !test.wantReady {
					t.Fatal("invalid pressure opened the gate")
				}
			default:
				if test.wantReady {
					t.Fatal("valid initial observation did not open the gate")
				}
			}
		})
	}
}
