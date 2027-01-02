package metrics

import (
	"strings"
	"testing"
)

func TestNativeRequestSeriesStartAtRoleActivation(t *testing.T) {
	ensureRegistered()
	count := func(want, wantCauses int) {
		families, err := registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		n, causes := 0, 0
		for _, f := range families {
			if f.GetName() == "nostrmash_native_thread_focus_failures_total" {
				for _, m := range f.Metric {
					if len(m.Label) != 1 || m.Label[0].GetName() != "cause" || m.Label[0].GetValue() == "private" {
						t.Fatal("unexpected thread failure label")
					}
					causes++
				}
			}
			if strings.HasPrefix(f.GetName(), "nostrmash_direct_http_") {
				n += len(f.Metric)
			}
		}
		if causes != wantCauses {
			t.Fatalf("thread causes = %d, want %d", causes, wantCauses)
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
	t.Cleanup(threadFailures.Reset)
	count(0, 0)
	for range 2 {
		s := NativeRequests()
		if len(s) != 5 {
			t.Fatal(len(s))
		}
		count(5*(2+15)+2, 10)
		IncNativeThreadFocusFailure("private")
		count(5*(2+15)+2, 10)
	}
}
