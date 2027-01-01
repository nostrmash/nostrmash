package appapi

import (
	"context"
	"fmt"
	"hash/maphash"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/readmodel"
)

// Exercise the actual one-place socket client. Only the unrelated request
// occupying its place should reach the admission handler.
func TestProfileCallerPressure(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "profile-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "admission")
	listener, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	held, release := make(chan struct{}), make(chan struct{})
	srv := http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			close(held)
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		w.WriteHeader(http.StatusNoContent)
	})}
	go func() { _ = srv.Serve(listener) }()
	defer srv.Close()
	client, err := hydration.NewProfileAdmissionClient(path)
	if err != nil {
		t.Fatal(err)
	}
	c, now, ack := testReturns(t, 1)
	c.sampleEvery = 2
	c.versioned = true
	pressure, err := newPressureCohort(c)
	if err != nil {
		t.Fatal(err)
	}
	pressure.now = c.now
	counts := map[string]int{}
	pressure.record = func(lane, result, age string, size int) {
		if lane != "profile_caller_pressure" || result == "enrolled" && (age != "initial" || size != 2) {
			t.Errorf("bad dimensions or size")
		}
		counts[result]++
	}
	p := profilePersistence{client: client, cohort: c, pressure: pressure, visible: func(context.Context, string, string, int64) (bool, error) {
		t.Error("unexpected visibility query")
		return false, nil
	}}
	v := readmodel.ObservedProfile{Profile: readmodel.Profile{MetadataEventID: strings.Repeat("b", 64), MetadataCreatedAt: 10}, RelayObservations: []readmodel.RelayEventObservation{{RawJSON: []byte("{}")}}}
	for i := range 2048 {
		key := fmt.Sprintf("%064x", i)
		if maphash.String(c.seed, key)%16 == 1 {
			v.Pubkey = key
			break
		}
	}
	if v.Pubkey == "" {
		t.Fatal("no sample")
	}
	p.observeCallerPressure(v, pressureResponse(t))
	p.observeCallerPressure(v, context.DeadlineExceeded)
	p.observeCallerPressure(v, context.Canceled)
	done := make(chan error, 1)
	go func() {
		_, err := client.AdmitFallbackNote(t.Context(), "other", v.RelayObservations)
		done <- err
	}()
	defer func() {
		close(release)
		if err := <-done; err != nil {
			t.Error(err)
		}
		if requests.Load() != 1 {
			t.Errorf("unexpected requests %d", requests.Load())
		}
	}()
	select {
	case <-held:
	case <-time.After(time.Second):
		t.Fatal("socket did not start")
	}
	attempt := func(x readmodel.ObservedProfile, refresh bool) {
		var err error
		if refresh {
			err = p.persistRefresh(t.Context(), x)
		} else {
			err = p.PersistFallbackProfile(t.Context(), x)
		}
		if why, _ := hydration.LookupAdmissionFailure(err); why != "caller_busy" {
			t.Fatal("pressure outcome changed", err)
		}
	}
	attempt(v, true)
	marked := v
	marked.Bridged = true
	attempt(marked, false)
	empty := v
	empty.RelayObservations = nil
	attempt(empty, false)
	if len(counts) != 0 {
		t.Fatal(counts)
	}
	earlier := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileSummary, "web")
	*now = time.Now()
	attempt(v, false)
	later := v
	later.MetadataEventID = strings.Repeat("a", 64)
	attempt(later, false)
	p.ObserveLocalProfile(earlier, v.Pubkey, v.Profile, nil)
	p.ObserveLocalProfile(t.Context(), v.Pubkey, v.Profile, nil)
	if counts["enrolled"] != 1 || len(counts) != 1 {
		t.Fatal(counts)
	}
	ctx := readmodel.WithDirectLookup(t.Context(), readmodel.FallbackProfileByPubkey, "web")
	var group sync.WaitGroup
	for range 24 {
		group.Go(func() { p.ObserveLocalProfile(ctx, v.Pubkey, later.Profile, nil) })
	}
	group.Wait()
	if counts["observed_newer_local_hit"] != 1 || len(counts) != 2 || len(ack) != 0 {
		t.Fatal(counts, ack)
	}
	attempt(v, false)
	*now = now.Add(returnWindow)
	pressure.expire(*now)
	if counts["no_return"] != 1 || counts["enrolled"] != 2 {
		t.Fatal(counts)
	}
}

func TestObservedProfileVersions(t *testing.T) {
	key, id := strings.Repeat("a", 64), strings.Repeat("b", 64)
	for _, tc := range []struct {
		key, id string
		ts      int64
		err     error
		want    string
	}{
		{key, id, 10, nil, "observed_local_hit"},
		{key, id, 11, nil, "local_error"},
		{key, key, 10, nil, "observed_newer_local_hit"},
		{key, key, 9, nil, "observed_stale_version"},
		{key, strings.Repeat("c", 64), 10, nil, "observed_stale_version"},
		{key, strings.Repeat("c", 64), 11, nil, "observed_newer_local_hit"},
		{id, key, 10, nil, "local_error"},
		{key, "", 10, nil, "local_error"},
		{"", "", 0, readmodel.ErrNotFound, "observed_local_miss"},
		{"", "", 0, context.Canceled, "local_error"},
	} {
		got := observedProfileVersion(key, readmodel.Profile{Pubkey: tc.key, MetadataEventID: tc.id, MetadataCreatedAt: tc.ts}, tc.err, returnEntry{created: 10}, id)
		if got != tc.want {
			t.Errorf("got %s, expected %s", got, tc.want)
		}
	}
}

func BenchmarkProfileObserverNoEntry(b *testing.B) {
	keys := make([]string, 1024)
	for i := range keys {
		keys[i] = fmt.Sprintf("%064x", i)
	}
	ctx := readmodel.WithDirectLookup(b.Context(), readmodel.FallbackProfileSummary, "web")
	for _, name := range []string{"confirmed_only", "with_caller_pressure"} {
		b.Run(name, func(b *testing.B) {
			c, err := newReturnCohort(16384, 2)
			if err != nil {
				b.Fatal(err)
			}
			p := profilePersistence{cohort: c}
			if name == "with_caller_pressure" {
				p.pressure, err = newPressureCohort(c)
				if err != nil {
					b.Fatal(err)
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				p.ObserveLocalProfile(ctx, keys[i%len(keys)], readmodel.Profile{}, readmodel.ErrNotFound)
			}
		})
	}
}
