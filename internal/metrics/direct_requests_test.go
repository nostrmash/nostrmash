package metrics

import (
	"strings"
	"testing"
)

func TestNativeRequestSeriesStartAtRoleActivation(t *testing.T) {
	ensureRegistered()
	count := func(want int) {
		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, f := range families {
			if strings.HasPrefix(f.GetName(), "nostrmash_direct_http_") {
				n += len(f.Metric)
			}
		}
		if n != want {
			t.Fatalf("native series = %d, want %d", n, want)
		}
	}
	// Clear this test's labels between runs in the same process.
	t.Cleanup(directReceived.Reset)
	t.Cleanup(directReuse.Reset)
	t.Cleanup(directInFlight.Reset)
	t.Cleanup(directFinished.Reset)
	count(0)
	for range 2 {
		s := NativeRequests()
		if len(s) != 4 {
			t.Fatal(len(s))
		}
		count(4*(2+15) + 2)
	}
}
