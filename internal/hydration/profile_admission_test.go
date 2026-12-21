package hydration

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

func TestLookupRoutesShareReceiptQuota(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "nml-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	path := filepath.Join(dir, "lookup.sock")
	listener, release, err := ListenForProfileAdmission(path)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	stopped := make(chan error, 1)
	events := make(chan EventObservation, 3)
	workloads := make(chan readmodel.AdmissionWorkload, 4)
	go func() {
		stopped <- ServeLookupAdmission(ctx, listener, time.Hour,
			func(ctx context.Context, _ ProfileObservation) error {
				workloads <- readmodel.AdmissionWorkloadFrom(ctx)
				return nil
			},
			func(ctx context.Context, obs EventObservation) error {
				workloads <- readmodel.AdmissionWorkloadFrom(ctx)
				events <- obs
				return nil
			})
	}()
	defer func() {
		cancel()
		if err := <-stopped; err != nil {
			t.Error(err)
		}
	}()
	client, err := NewProfileAdmissionClient(path)
	if err != nil {
		t.Fatal(err)
	}
	receipt := readmodel.RelayEventObservation{RawJSON: []byte(`{"sig":"original"}`), RelayURL: "wss://one.example", ObservedAt: time.Now()}
	profile := readmodel.ObservedProfile{RelayObservations: []readmodel.RelayEventObservation{receipt}}
	if err := client.PersistProfileRefresh(ctx, profile); err != nil {
		t.Fatal(err)
	}
	for _, workload := range []readmodel.AdmissionWorkload{readmodel.AdmissionDeferredNote, readmodel.AdmissionProfileRefresh} {
		writeCtx := readmodel.WithAdmissionWorkload(ctx, workload)
		if err := client.PersistFallbackEventObservations(writeCtx, "wanted", []readmodel.RelayEventObservation{receipt}); err != nil {
			t.Fatal(err)
		}
	}
	err = client.PersistFallbackEventObservations(ctx, "wanted", []readmodel.RelayEventObservation{receipt})
	reason, retryable := LookupAdmissionFailure(err)
	if err == nil || !strings.Contains(err.Error(), "HTTP 429") || reason != "rate_limited" || !retryable {
		t.Fatalf("event lookup received an independent quota or lost retry classification: %v", err)
	}
	if len(events) != 2 || (<-events).EventID != "wanted" || (<-events).EventID != "wanted" {
		t.Fatal("incorrect event observation reached the shared listener")
	}
	for _, want := range []readmodel.AdmissionWorkload{readmodel.AdmissionProfileRefresh, readmodel.AdmissionDeferredNote, readmodel.AdmissionOtherNote} {
		if got := <-workloads; got != want {
			t.Fatalf("admission workload = %q, want %q", got, want)
		}
	}
}

func TestProfileAdmissionPreservesOrderedReceipts(t *testing.T) {
	root, err := os.MkdirTemp("/tmp", "nmp-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(root) })
	path := filepath.Join(root, "admit.sock")
	listener, release, err := ListenForProfileAdmission(path)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, releaseSecond, err := ListenForProfileAdmission(path); err == nil {
		releaseSecond()
		t.Fatal("second ingestor bound the same admission socket")
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("unexpected socket permissions: %v, %v", info, err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	requests := make(chan ProfileObservation, 3)
	done := make(chan error, 1)
	go func() {
		done <- ServeProfileAdmission(ctx, listener, time.Second, func(_ context.Context, obs ProfileObservation) error {
			requests <- obs
			if obs.Pubkey == "resource-hold" {
				return errors.New("intake held")
			}
			return nil
		})
	}()
	client, err := NewProfileAdmissionClient(path)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	raw := []byte(`{"sig":"original","tags":[["x","repeated"],["x","repeated"]],"extension":{"value":true}}`)
	profile := readmodel.ObservedProfile{Profile: readmodel.Profile{Pubkey: "requested", MetadataEventID: "original", MetadataCreatedAt: now.Unix()},
		RelayObservations: []readmodel.RelayEventObservation{
			{RawJSON: raw, RelayURL: "wss://later.example", ObservedAt: now},
			{RawJSON: raw, RelayURL: "wss://earlier.example", ObservedAt: now.Add(-time.Hour)},
		}}
	if err := client.PersistFallbackProfile(ctx, profile); err != nil {
		t.Fatal(err)
	}
	for _, want := range []readmodel.RelayEventObservation{profile.RelayObservations[1], profile.RelayObservations[0]} {
		select {
		case got := <-requests:
			if got.Pubkey != profile.Pubkey || got.EventID != profile.MetadataEventID || got.CreatedAt != profile.MetadataCreatedAt ||
				got.Receipt.RelayURL != want.RelayURL || !got.Receipt.ObservedAt.Equal(want.ObservedAt) ||
				!bytes.Equal(got.Receipt.RawJSON, want.RawJSON) {
				t.Fatalf("unexpected observation: %+v", got)
			}
		default:
			t.Fatal("no admission receipt")
		}
	}
	profile.Pubkey = "resource-hold"
	if err := client.PersistFallbackProfile(ctx, profile); err == nil {
		t.Fatal("resource hold reported successful hydration")
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("listener did not drain")
	}
}

func TestProfileAdmissionReceiptWindow(t *testing.T) {
	window := receiptWindow{interval: time.Second}
	start := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	for i := range 3 {
		if !window.allow(start.Add(time.Duration(i) * time.Millisecond)) {
			t.Fatalf("initial signed receipt %d was refused", i+1)
		}
	}
	if window.allow(start.Add(2*time.Second)) || !window.allow(start.Add(3*time.Second)) || window.allow(start.Add(3*time.Second)) {
		t.Fatal("receipt window did not bound repeated lookup work")
	}
}

type admissionRoundTripFunc func(*http.Request) (*http.Response, error)

func (f admissionRoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestPrimaryNoteAdmissionFollowersHaveIndependentDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		finish := make(chan struct{})
		calls := 0
		client := &ProfileAdmissionClient{client: &http.Client{Transport: admissionRoundTripFunc(
			func(req *http.Request) (*http.Response, error) {
				calls++
				close(started)
				select {
				case <-finish:
					header := http.Header{}
					header.Set(admissionResultHeader, "inserted")
					return &http.Response{StatusCode: http.StatusNoContent, Header: header, Body: http.NoBody}, nil
				case <-req.Context().Done():
					return nil, req.Context().Err()
				}
			},
		)}}
		workload := readmodel.WithAdmissionWorkload(t.Context(), readmodel.AdmissionPrimaryNote)
		owner, cancel := context.WithTimeout(workload, 20*time.Millisecond)
		defer cancel()
		receipts := []readmodel.RelayEventObservation{{RawJSON: []byte("{}"), ObservedAt: time.Now()}}
		ownerErr := make(chan error, 1)
		go func() {
			_, err := client.AdmitFallbackNote(owner, "shared", receipts)
			ownerErr <- err
		}()
		<-started
		followerOK := make(chan bool, 1)
		go func() {
			result, err := client.AdmitFallbackNote(workload, "shared", receipts)
			followerOK <- result.Present && result.Inserted && err == nil
		}()
		synctest.Wait()
		if err := <-ownerErr; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("short caller: %v", err)
		}
		close(finish)
		if !<-followerOK || calls != 1 {
			t.Fatalf("follower lost the shared admission, calls=%d", calls)
		}
	})
}

func TestPrimaryNoteAdmissionCancelsWhenAllCallersLeave(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started := make(chan struct{})
		done := make(chan struct{})
		client := &ProfileAdmissionClient{client: &http.Client{Transport: admissionRoundTripFunc(
			func(req *http.Request) (*http.Response, error) {
				close(started)
				<-req.Context().Done()
				close(done)
				return nil, req.Context().Err()
			},
		)}}
		workload := readmodel.WithAdmissionWorkload(t.Context(), readmodel.AdmissionPrimaryNote)
		ctx, cancel := context.WithCancel(workload)
		result := make(chan error, 1)
		go func() {
			_, err := client.AdmitFallbackNote(ctx, "shared", []readmodel.RelayEventObservation{{RawJSON: []byte("{}")}})
			result <- err
		}()
		<-started
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected canceled admission: %v", err)
		}
		<-done
		synctest.Wait()
		if client.busy || client.note != nil {
			t.Fatal("canceled flight held admission capacity")
		}
	})
}

func TestEventAdmissionKeepsConfirmedInsertWhenFollowUpFails(t *testing.T) {
	now := time.Now()
	receipts := []readmodel.RelayEventObservation{
		{RawJSON: []byte("{}"), RelayURL: "wss://first.example", ObservedAt: now},
		{RawJSON: []byte("{}"), RelayURL: "wss://second.example", ObservedAt: now.Add(time.Millisecond)},
	}
	for _, laterStatus := range []int{http.StatusTooManyRequests, http.StatusForbidden} {
		calls := 0
		client := &ProfileAdmissionClient{client: &http.Client{Transport: admissionRoundTripFunc(
			func(*http.Request) (*http.Response, error) {
				calls++
				header := http.Header{}
				if calls == 1 {
					header.Set(admissionResultHeader, "inserted")
					return &http.Response{StatusCode: http.StatusNoContent, Header: header, Body: http.NoBody}, nil
				}
				return &http.Response{StatusCode: laterStatus, Header: header, Body: http.NoBody}, nil
			},
		)}}
		outcome, err := client.AdmitFallbackNote(t.Context(), "note", receipts)
		if !outcome.Inserted || !outcome.Present || calls != 2 {
			t.Fatalf("confirmed insertion was lost: %+v, %v, calls=%d", outcome, err, calls)
		}
		if laterStatus == http.StatusForbidden && !errors.Is(err, readmodel.ErrEventWithheld) ||
			laterStatus == http.StatusTooManyRequests && err != nil {
			t.Fatalf("unexpected final result for status %d: %v", laterStatus, err)
		}
	}
}
