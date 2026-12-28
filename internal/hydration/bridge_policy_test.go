package hydration

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestBridgePolicyUsesCurrentWriterIndependentlyOfReceipts(t *testing.T) {
	dir, e := os.MkdirTemp("/tmp", "nmb-")
	if e != nil {
		t.Fatal(e)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "admit.sock")
	c, e := NewProfileAdmissionClient(path)
	if e != nil {
		t.Fatal(e)
	}
	check := func(want error) {
		t.Helper()
		if err := c.CheckNoteBridge(t.Context()); !errors.Is(err, want) {
			t.Fatalf("policy %v, want %v", err, want)
		}
	}
	for _, drop := range []bool{false, true, false} {
		check(readmodel.ErrBridgePolicyUnavailable)
		func() {
			ln, release, err := ListenForProfileAdmission(path)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)
			go func() {
				done <- ServeLookupAdmission(ctx, ln, time.Hour, nil, func(context.Context, EventObservation) error { return nil }, drop)
			}()
			defer func() {
				cancel()
				if err := <-done; err != nil {
					t.Error(err)
				}
			}()
			var want error
			if drop {
				want = readmodel.ErrEventWithheld
			}
			c.slot <- struct{}{}
			check(want)
			<-c.slot
			write := func() error {
				_, err := c.AdmitFallbackNote(ctx, "fixture", []readmodel.RelayEventObservation{{RawJSON: []byte("{}")}})
				return err
			}
			for range 3 {
				check(want)
				if err := write(); err != nil {
					t.Fatal(err)
				}
			}
			check(want)
			if reason, _ := LookupAdmissionFailure(write()); reason != "rate_limited" {
				t.Fatalf("quota %v", reason)
			}
		}()
	}
}

func TestBridgePolicyAmbiguousIsUnavailable(t *testing.T) {
	dir, e := os.MkdirTemp("/tmp", "nmb-")
	if e != nil {
		t.Fatal(e)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "admit.sock")
	c, err := NewProfileAdmissionClient(path)
	if err != nil {
		t.Fatal(err)
	}
	ln, release, err := ListenForProfileAdmission(path)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	responses := make(chan func(http.ResponseWriter, *http.Request), 1)
	server := http.Server{ReadHeaderTimeout: time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "HEAD" || r.URL.RequestURI() != bridgePath || r.ContentLength != 0 {
			t.Error("unexpected request")
		}
		select {
		case next := <-responses:
			next(w, r)
		default:
			t.Error("extra policy request")
		}
	})}
	go func() { _ = server.Serve(ln) }()
	defer server.Close()
	unavailable := func(ctx context.Context) {
		t.Helper()
		if err := c.CheckNoteBridge(ctx); !errors.Is(err, readmodel.ErrBridgePolicyUnavailable) {
			t.Fatalf("policy %v", err)
		}
	}
	for _, tc := range []struct {
		status int
		values []string
	}{
		{404, nil}, {405, nil}, {503, []string{"v1-continue"}}, {204, nil}, {204, []string{"unknown"}},
		{204, []string{"v1-continue", "v1-withhold"}}, {204, []string{"v1-continue", "v1-continue"}},
		{307, []string{"v1-continue"}},
	} {
		responses <- func(w http.ResponseWriter, _ *http.Request) {
			for _, v := range tc.values {
				w.Header().Add(bridgeHeader, v)
			}
			if tc.status == 307 {
				w.Header().Set("Location", "/event")
			}
			w.WriteHeader(tc.status)
		}
		unavailable(t.Context())
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	unavailable(ctx)
	c.checking <- struct{}{}
	unavailable(t.Context())
	<-c.checking
	responses <- func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() }
	start := time.Now()
	unavailable(t.Context())
	if time.Since(start) > time.Second {
		t.Fatal("unbounded wait")
	}
}
