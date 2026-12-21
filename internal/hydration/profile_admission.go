package hydration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"golang.org/x/sys/unix"
)

const (
	profileAdmissionTimeout   = 3 * time.Second
	maxProfileObservationSize = 256 << 10
	maxProfileObservations    = 8
	admissionWorkloadHeader   = "X-Nostrmash-Admission-Workload"
	admissionResultHeader     = "X-Nostrmash-Admission-Result"
	primaryContentionCooldown = 250 * time.Millisecond
)

// ProfileObservation binds one signed receipt to the profile requested by
// the caller. It carries no authority to bypass the listener's admission.
type ProfileObservation struct {
	Pubkey    string
	EventID   string
	CreatedAt int64
	Receipt   readmodel.RelayEventObservation
}

// EventObservation binds a signed receipt to one requested event ID.
type EventObservation struct {
	EventID string
	Receipt readmodel.RelayEventObservation
}

type lookupAdmissionError struct {
	reason string
	err    error
}

func (e lookupAdmissionError) Error() string { return e.err.Error() }
func (e lookupAdmissionError) Unwrap() error { return e.err }

// LookupAdmissionFailure separates transient intake pressure from a receipt
// that the canonical writer rejected. All reason labels are fixed here.
func LookupAdmissionFailure(err error) (reason string, retryable bool) {
	var failure lookupAdmissionError
	var timeout net.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &timeout) && timeout.Timeout():
		return "timeout", true
	case errors.Is(err, context.Canceled):
		return "canceled", true
	case errors.Is(err, readmodel.ErrDeferredAdmissionPressure):
		return "shared_pressure", true
	case errors.Is(err, readmodel.ErrLookupTrustExcluded):
		return "trust_excluded", false
	case errors.Is(err, readmodel.ErrLookupReceiptExpired):
		return "expired_receipt", false
	case errors.Is(err, readmodel.ErrInvalidLookupReceipt):
		return "invalid_receipt", false
	case errors.As(err, &failure):
		return failure.reason, true
	default:
		return "writer_error", false
	}
}

// NoteAdmission describes durable presence acknowledged by the writer. An
// older listener can confirm presence without identifying an insertion.
type NoteAdmission struct {
	Present  bool
	Inserted bool
}

type noteAdmissionFlight struct {
	id       string
	receipts []readmodel.RelayEventObservation
	done     chan struct{}
	cancel   context.CancelFunc
	waiters  int
	result   NoteAdmission
	err      error
}

type ProfileAdmissionClient struct {
	client *http.Client

	mu              sync.Mutex
	busy            bool
	closed          bool
	lastPrimaryBusy time.Time
	note            *noteAdmissionFlight
}

func NewProfileAdmissionClient(path string) (*ProfileAdmissionClient, error) {
	if !filepath.IsAbs(path) {
		return nil, errors.New("profile admission requires an absolute Unix socket path")
	}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "unix", path)
		},
		MaxConnsPerHost: 1,
	}
	return &ProfileAdmissionClient{
		client: &http.Client{Transport: transport, Timeout: profileAdmissionTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}, nil
}

// admissionWorkload gives mixed revisions a route-appropriate default. The
// header only attributes work. Both routes still use the same guarded writer.
func admissionWorkload(route string, workload readmodel.AdmissionWorkload) readmodel.AdmissionWorkload {
	if route == "/profile" {
		if workload == readmodel.AdmissionProfileRefresh || workload == readmodel.AdmissionOtherProfile {
			return workload
		}
		return readmodel.AdmissionPrimaryProfile
	}
	switch workload {
	case readmodel.AdmissionPrimaryNote, readmodel.AdmissionDeferredNote:
		return workload
	default:
		return readmodel.AdmissionOtherNote
	}
}

func (c *ProfileAdmissionClient) PersistProfileRefresh(ctx context.Context, profile readmodel.ObservedProfile) error {
	return c.PersistFallbackProfile(readmodel.WithAdmissionWorkload(ctx, readmodel.AdmissionProfileRefresh), profile)
}

func (c *ProfileAdmissionClient) PersistFallbackProfile(ctx context.Context, profile readmodel.ObservedProfile) (err error) {
	workload := admissionWorkload("/profile", readmodel.AdmissionWorkloadFrom(ctx))
	defer func() { metrics.IncLookupAdmission(string(workload), "client", admissionResult(err)) }()
	if err := c.acquire(ctx, workload); err != nil {
		return err
	}
	defer c.release()
	_, err = c.persistObservations(ctx, "/profile", workload, profile.RelayObservations, func(receipt readmodel.RelayEventObservation) any {
		return ProfileObservation{Pubkey: profile.Pubkey, EventID: profile.MetadataEventID,
			CreatedAt: profile.MetadataCreatedAt, Receipt: receipt}
	})
	return err
}

func (c *ProfileAdmissionClient) PersistFallbackEventObservations(ctx context.Context, id string, receipts []readmodel.RelayEventObservation) error {
	_, err := c.AdmitFallbackNote(ctx, id, receipts)
	return err
}

func (c *ProfileAdmissionClient) AdmitFallbackNote(ctx context.Context, id string, receipts []readmodel.RelayEventObservation) (result NoteAdmission, err error) {
	workload := admissionWorkload("/event", readmodel.AdmissionWorkloadFrom(ctx))
	defer func() { metrics.IncLookupAdmission(string(workload), "client", admissionResult(err)) }()
	if workload == readmodel.AdmissionPrimaryNote {
		return c.admitSharedNote(ctx, id, receipts, workload)
	}
	if err := c.acquire(ctx, workload); err != nil {
		return result, err
	}
	defer c.release()
	return c.sendNote(ctx, id, receipts, workload)
}

func (c *ProfileAdmissionClient) sendNote(ctx context.Context, id string, receipts []readmodel.RelayEventObservation,
	workload readmodel.AdmissionWorkload) (NoteAdmission, error) {
	return c.persistObservations(ctx, "/event", workload, receipts, func(receipt readmodel.RelayEventObservation) any {
		return EventObservation{EventID: id, Receipt: receipt}
	})
}

func (c *ProfileAdmissionClient) acquire(ctx context.Context, workload readmodel.AdmissionWorkload) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.acquireLocked(ctx, workload)
}

func (c *ProfileAdmissionClient) acquireLocked(ctx context.Context, workload readmodel.AdmissionWorkload) error {
	if c.closed {
		return context.Canceled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	now := time.Now()
	if workload == readmodel.AdmissionDeferredNote && now.Sub(c.lastPrimaryBusy) < primaryContentionCooldown {
		return lookupAdmissionError{"foreground_pressure", errors.New("recent primary admission contention")}
	}
	if c.busy {
		if workload == readmodel.AdmissionPrimaryNote || workload == readmodel.AdmissionPrimaryProfile {
			c.lastPrimaryBusy = now
		}
		return lookupAdmissionError{"caller_busy", errors.New("lookup admission caller is busy")}
	}
	c.busy = true
	return nil
}

func (c *ProfileAdmissionClient) release() {
	c.mu.Lock()
	c.busy = false
	c.mu.Unlock()
}

func (c *ProfileAdmissionClient) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	if c.note != nil {
		c.note.cancel()
	}
	c.client.CloseIdleConnections()
}

// Share only the same independently validated signed observation batch. A
// read with a distinct genuine receipt can still submit its own provenance.
func sameReceipt(a, b readmodel.RelayEventObservation) bool {
	return a.RelayURL == b.RelayURL && a.ObservedAt.Equal(b.ObservedAt) && bytes.Equal(a.RawJSON, b.RawJSON)
}

func (c *ProfileAdmissionClient) admitSharedNote(ctx context.Context, id string, receipts []readmodel.RelayEventObservation,
	workload readmodel.AdmissionWorkload) (NoteAdmission, error) {
	if len(receipts) == 0 || len(receipts) > maxProfileObservations {
		return NoteAdmission{}, invalidReceiptCount()
	}
	c.mu.Lock()
	if c.closed || ctx.Err() != nil {
		c.mu.Unlock()
		if err := ctx.Err(); err != nil {
			return NoteAdmission{}, err
		}
		return NoteAdmission{}, context.Canceled
	}
	flight := c.note
	if flight != nil && flight.waiters > 0 && id == flight.id && slices.EqualFunc(receipts, flight.receipts, sameReceipt) {
		flight.waiters++
		metrics.IncLookupAdmission(string(workload), "client_slot", "shared")
	} else {
		if err := c.acquireLocked(ctx, workload); err != nil {
			c.mu.Unlock()
			return NoteAdmission{}, err
		}
		work, cancel := context.WithTimeout(context.WithoutCancel(ctx), profileAdmissionTimeout)
		flight = &noteAdmissionFlight{id: id, receipts: slices.Clone(receipts), done: make(chan struct{}), cancel: cancel, waiters: 1}
		c.note = flight
		go func() {
			defer cancel()
			flight.result, flight.err = c.sendNote(work, id, flight.receipts, workload)
			c.mu.Lock()
			c.note = nil
			c.busy = false
			close(flight.done)
			c.mu.Unlock()
		}()
	}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		flight.waiters--
		if flight.waiters == 0 {
			flight.cancel()
		}
	}()
	select {
	case <-ctx.Done():
		// The receipt may have reached commit even when this caller leaves.
		return NoteAdmission{}, lookupAdmissionError{"transport", ctx.Err()}
	case <-flight.done:
		return flight.result, flight.err
	}
}

// AmbiguousAdmission reports outcomes that can lose a response around commit.
func AmbiguousAdmission(err error) bool {
	var failure lookupAdmissionError
	return errors.As(err, &failure) &&
		(failure.reason == "transport" || failure.reason == "timeout" || failure.reason == "writer_unavailable")
}

func invalidReceiptCount() error {
	return fmt.Errorf("%w: lookup admission requires bounded signed relay observations", readmodel.ErrInvalidLookupReceipt)
}

func (c *ProfileAdmissionClient) persistObservations(ctx context.Context, route string, workload readmodel.AdmissionWorkload,
	observations []readmodel.RelayEventObservation, envelope func(readmodel.RelayEventObservation) any) (result NoteAdmission, err error) {
	if len(observations) == 0 || len(observations) > maxProfileObservations {
		return result, invalidReceiptCount()
	}
	ctx, cancel := context.WithTimeout(ctx, profileAdmissionTimeout)
	defer cancel()
	receipts := slices.Clone(observations)
	slices.SortStableFunc(receipts, func(a, b readmodel.RelayEventObservation) int {
		if workload == readmodel.AdmissionDeferredNote {
			return b.ObservedAt.Compare(a.ObservedAt)
		}
		return a.ObservedAt.Compare(b.ObservedAt)
	})
	for _, receipt := range receipts {
		inserted, err := c.sendReceipt(ctx, route, workload, receipt, envelope)
		if err != nil {
			if result.Present {
				metrics.IncLookupAdmission(string(workload), "provenance_follow_up", admissionResult(err))
				if !errors.Is(err, readmodel.ErrEventWithheld) && !errors.Is(err, readmodel.ErrLookupReadThrough) {
					return result, nil
				}
			}
			return result, err
		}
		if result.Present {
			metrics.IncLookupAdmission(string(workload), "provenance_follow_up", "accepted")
		}
		if route == "/event" {
			result.Present = true
			result.Inserted = result.Inserted || inserted
		}
	}
	return result, nil
}

func (c *ProfileAdmissionClient) sendReceipt(ctx context.Context, route string, workload readmodel.AdmissionWorkload,
	receipt readmodel.RelayEventObservation, envelope func(readmodel.RelayEventObservation) any) (bool, error) {
	if len(receipt.RawJSON) > maxProfileObservationSize {
		return false, fmt.Errorf("%w: relay observation exceeds the frame limit", readmodel.ErrInvalidLookupReceipt)
	}
	payload, err := json.Marshal(envelope(receipt))
	if err != nil {
		return false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://admission"+route, bytes.NewReader(payload))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(admissionWorkloadHeader, string(workload))
	started := time.Now()
	resp, err := c.client.Do(req)
	metrics.ObserveLookupAdmission(string(workload), "round_trip", time.Since(started))
	if err != nil {
		metrics.IncLookupAdmission(string(workload), "receipt_response", "ambiguous_transport")
		return false, lookupAdmissionError{"transport", err}
	}
	_ = resp.Body.Close()
	responseErr := admissionResponseError(resp)
	metrics.IncLookupAdmission(string(workload), "receipt_response", admissionResult(responseErr))
	return resp.Header.Get(admissionResultHeader) == "inserted", responseErr
}

func admissionResponseError(resp *http.Response) error {
	statusError := fmt.Errorf("lookup admission responded with HTTP %d", resp.StatusCode)
	switch resp.StatusCode {
	case http.StatusNoContent:
		return nil
	case http.StatusForbidden:
		return readmodel.ErrEventWithheld
	case http.StatusAccepted:
		if resp.Header.Get(admissionResultHeader) == "outside_retention" {
			return readmodel.ErrLookupOutsideRetention
		}
		return readmodel.ErrLookupReadThrough
	case http.StatusTooManyRequests:
		switch resp.Header.Get(admissionResultHeader) {
		case "shared_pressure":
			return readmodel.ErrDeferredAdmissionPressure
		case "writer_busy":
			return lookupAdmissionError{"writer_busy", statusError}
		default:
			return lookupAdmissionError{"rate_limited", statusError}
		}
	case http.StatusGatewayTimeout:
		return lookupAdmissionError{"timeout", statusError}
	case http.StatusServiceUnavailable:
		return lookupAdmissionError{"writer_unavailable", statusError}
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		switch resp.Header.Get(admissionResultHeader) {
		case "expired_receipt":
			return readmodel.ErrLookupReceiptExpired
		case "trust_excluded":
			return readmodel.ErrLookupTrustExcluded
		default:
			return fmt.Errorf("%w: %v", readmodel.ErrInvalidLookupReceipt, statusError)
		}
	default:
		return statusError
	}
}

func admissionResult(err error) string {
	switch {
	case err == nil:
		return "accepted"
	case errors.Is(err, readmodel.ErrEventWithheld):
		return "withheld"
	case errors.Is(err, readmodel.ErrLookupOutsideRetention):
		return "outside_retention"
	case errors.Is(err, readmodel.ErrLookupReadThrough):
		return "read_through"
	default:
		reason, _ := LookupAdmissionFailure(err)
		return reason
	}
}

// ListenForProfileAdmission opens a socket inside an owner-only directory
// shared with the API. The lock distinguishes a stale socket from a live
// listener during normal ingestor restarts.
func ListenForProfileAdmission(path string) (net.Listener, func(), error) {
	if !filepath.IsAbs(path) {
		return nil, nil, errors.New("profile admission requires an absolute Unix socket path")
	}
	parent, err := os.Lstat(filepath.Dir(path))
	if err != nil {
		return nil, nil, err
	}
	if !parent.IsDir() || parent.Mode().Perm()&0o077 != 0 {
		return nil, nil, errors.New("profile admission socket requires an owner-only directory")
	}
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, nil, err
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		_ = lock.Close()
		return nil, nil, fmt.Errorf("profile admission socket lock: %w", err)
	}
	if old, statErr := os.Lstat(path); statErr == nil {
		if old.Mode()&os.ModeSocket == 0 {
			_ = lock.Close()
			return nil, nil, errors.New("profile admission path is occupied by a non-socket")
		}
		if conn, dialErr := net.DialTimeout("unix", path, 100*time.Millisecond); dialErr == nil {
			_ = conn.Close()
			_ = lock.Close()
			return nil, nil, errors.New("profile admission path has a live listener")
		} else if !errors.Is(dialErr, unix.ECONNREFUSED) {
			_ = lock.Close()
			return nil, nil, dialErr
		}
		if err := os.Remove(path); err != nil {
			_ = lock.Close()
			return nil, nil, err
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		_ = lock.Close()
		return nil, nil, statErr
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		_ = lock.Close()
		return nil, nil, err
	}
	release := func() {
		_ = listener.Close()
		_ = lock.Close()
	}
	if err := os.Chmod(path, 0o600); err != nil {
		release()
		return nil, nil, err
	}
	return listener, release, nil
}

// receiptWindow lets a bounded three-relay lookup submit its original receipts
// together while limiting repeated lookups to a share of the global budget.
// The server calls allow only while holding its single request slot.
type receiptWindow struct {
	interval time.Duration
	stamps   [3]time.Time
	next     int
}

func (w *receiptWindow) allow(now time.Time) bool {
	if now.Sub(w.stamps[w.next]) < time.Duration(len(w.stamps))*w.interval {
		return false
	}
	w.stamps[w.next] = now
	w.next = (w.next + 1) % len(w.stamps)
	return true
}

// ServeProfileAdmission serves guarded profile lookups on a private socket.
func ServeProfileAdmission(ctx context.Context, listener net.Listener, receiptInterval time.Duration, admit func(context.Context, ProfileObservation) error) error {
	return ServeLookupAdmission(ctx, listener, receiptInterval, admit, nil)
}

// ServeLookupAdmission shares a single request slot and receipt window across both lookup routes.
func ServeLookupAdmission(ctx context.Context, listener net.Listener, receiptInterval time.Duration,
	admitProfile func(context.Context, ProfileObservation) error, admitEvent func(context.Context, EventObservation) error) error {
	slot := make(chan struct{}, 1)
	window := receiptWindow{interval: receiptInterval}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /profile", lookupAdmissionHandler(slot, &window, admitProfile, func(observation ProfileObservation) int {
		return len(observation.Receipt.RawJSON)
	}))
	if admitEvent != nil {
		mux.HandleFunc("POST /event", lookupAdmissionHandler(slot, &window, admitEvent, func(observation EventObservation) int {
			return len(observation.Receipt.RawJSON)
		}))
	}
	server := http.Server{Handler: mux, ReadHeaderTimeout: time.Second, ReadTimeout: 2 * time.Second,
		WriteTimeout: 6 * time.Second, IdleTimeout: 2 * time.Second, MaxHeaderBytes: 4096,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	drained := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(drained)
		shutdown, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		defer cancel()
		if server.Shutdown(shutdown) != nil {
			_ = server.Close()
		}
	})
	defer func() {
		if !stop() {
			<-drained
		}
	}()
	err := server.Serve(listener)
	if errors.Is(err, http.ErrServerClosed) || ctx.Err() != nil {
		return nil
	}
	return err
}

func lookupAdmissionHandler[T any](slot chan struct{}, window *receiptWindow, admit func(context.Context, T) error, size func(T) int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		workload := admissionWorkload(r.URL.Path, readmodel.AdmissionWorkload(r.Header.Get(admissionWorkloadHeader)))
		observe := func(stage, result string) { metrics.IncLookupAdmission(string(workload), stage, result) }
		select {
		case slot <- struct{}{}:
			defer func() { <-slot }()
		default:
			observe("server_slot", "writer_busy")
			w.Header().Set(admissionResultHeader, "writer_busy")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxProfileObservationSize+4096))
		decoder.DisallowUnknownFields()
		var observation T
		if err := decoder.Decode(&observation); err != nil || size(observation) > maxProfileObservationSize {
			observe("receipt", "invalid_receipt")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
			observe("receipt", "invalid_receipt")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if !window.allow(time.Now()) {
			observe("receipt_quota", "rate_limited")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		request, cancel := context.WithTimeout(readmodel.WithAdmissionWorkload(r.Context(), workload), profileAdmissionTimeout)
		defer cancel()
		var inserted bool
		request = readmodel.WithAdmissionInsertionObserver(request, func() { inserted = true })
		err := admit(request, observation)
		observe("writer", admissionResult(err))
		if err != nil {
			switch {
			case errors.Is(err, readmodel.ErrLookupOutsideRetention):
				w.Header().Set(admissionResultHeader, "outside_retention")
				w.WriteHeader(http.StatusAccepted)
			case errors.Is(err, readmodel.ErrDeferredAdmissionPressure):
				w.Header().Set(admissionResultHeader, "shared_pressure")
				w.WriteHeader(http.StatusTooManyRequests)
			case errors.Is(err, readmodel.ErrLookupTrustExcluded):
				w.Header().Set(admissionResultHeader, "trust_excluded")
				w.WriteHeader(http.StatusUnprocessableEntity)
			case errors.Is(err, readmodel.ErrLookupReceiptExpired):
				w.Header().Set(admissionResultHeader, "expired_receipt")
				w.WriteHeader(http.StatusUnprocessableEntity)
			case errors.Is(err, readmodel.ErrInvalidLookupReceipt):
				w.WriteHeader(http.StatusUnprocessableEntity)
			case errors.Is(err, context.DeadlineExceeded):
				w.WriteHeader(http.StatusGatewayTimeout)
			case errors.Is(err, readmodel.ErrLookupReadThrough):
				w.WriteHeader(http.StatusAccepted)
			case r.URL.Path == "/event" && errors.Is(err, readmodel.ErrEventWithheld):
				w.WriteHeader(http.StatusForbidden)
			default:
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			return
		}
		if inserted {
			w.Header().Set(admissionResultHeader, "inserted")
		}
		w.WriteHeader(http.StatusNoContent)
	}
}
