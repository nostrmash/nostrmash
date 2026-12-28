package hydration

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
				workload := readmodel.AdmissionWorkloadFrom(ctx)
				workloads <- workload
				events <- obs
				if workload == readmodel.AdmissionDeferredNote {
					readmodel.ObserveAdmissionInsertion(ctx)
				}
				return nil
			}, false)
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
	invalidFollowUp := receipt
	invalidFollowUp.ObservedAt = receipt.ObservedAt.Add(time.Millisecond)
	invalidFollowUp.RawJSON = make([]byte, maxProfileObservationSize+1)
	deferred := readmodel.WithAdmissionWorkload(ctx, readmodel.AdmissionDeferredNote)
	outcome, err := client.AdmitFallbackNote(deferred, "wanted", []readmodel.RelayEventObservation{receipt, invalidFollowUp})
	if !outcome.Inserted || !outcome.Present || !errors.Is(err, readmodel.ErrInvalidLookupReceipt) {
		t.Fatalf("confirmed insertion was lost after a later receipt error: %+v, %v", outcome, err)
	}
	other := readmodel.WithAdmissionWorkload(ctx, readmodel.AdmissionProfileRefresh)
	outcome, err = client.AdmitFallbackNote(other, "wanted", []readmodel.RelayEventObservation{receipt})
	if outcome.Inserted || !outcome.Present || err != nil {
		t.Fatalf("acknowledged presence was misreported as an insertion: %+v, %v", outcome, err)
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
		done <- ServeProfileAdmission(ctx, listener, time.Second, func(receiptCtx context.Context, obs ProfileObservation) error {
			requests <- obs
			if obs.Pubkey == "resource-hold" {
				return errors.New("intake held")
			}
			readmodel.ObserveAdmissionInsertion(receiptCtx)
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
	confirmed := 0
	observed := readmodel.WithAdmissionInsertionObserver(ctx, func() { confirmed++ })
	if err := client.PersistFallbackProfile(observed, profile); err != nil {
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
	if err := client.PersistFallbackProfile(observed, profile); err == nil {
		t.Fatal("resource hold reported successful hydration")
	}
	if confirmed != 1 {
		t.Fatalf("expected one confirmation across two receipts and one hold, got %d", confirmed)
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

func TestProfileAdmissionWithheldIsNotWriterOutage(t *testing.T) {
	dir, err := os.MkdirTemp("/tmp", "nmp-")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	path := filepath.Join(dir, "profile.sock")
	listener, release, err := ListenForProfileAdmission(path)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	stopped := make(chan error, 1)
	go func() {
		stopped <- ServeProfileAdmission(ctx, listener, time.Hour, func(_ context.Context, obs ProfileObservation) error {
			switch obs.Pubkey {
			case "excluded":
				return errors.Join(errors.New("policy"), readmodel.ErrEventWithheld)
			case "untrusted":
				return readmodel.ErrLookupTrustExcluded
			default:
				return errors.New("intake held")
			}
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
	observed := readmodel.WithAdmissionInsertionObserver(ctx, func() { t.Error("rejected profile counted as inserted") })
	for _, tc := range []struct {
		key, reason string
		retry       bool
	}{
		{"excluded", "withheld", false},
		{"untrusted", "trust_excluded", false},
		{"unavailable", "writer_unavailable", true},
		{"excluded", "rate_limited", true}, // All three rejections still consume receipt quota.
	} {
		profile := readmodel.ObservedProfile{
			Profile:           readmodel.Profile{Pubkey: tc.key},
			RelayObservations: []readmodel.RelayEventObservation{{RawJSON: []byte(`{}`), ObservedAt: time.Now()}},
		}
		err := client.PersistFallbackProfile(observed, profile)
		_, retry := LookupAdmissionFailure(err)
		if got := admissionResult(err); got != tc.reason || retry != tc.retry {
			t.Errorf("%s: got %s retry=%t, want %s retry=%t", tc.key, got, retry, tc.reason, tc.retry)
		}
	}
}
