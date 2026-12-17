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
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
	"golang.org/x/sys/unix"
)

const (
	profileAdmissionTimeout   = 3 * time.Second
	maxProfileObservationSize = 256 << 10
	maxProfileObservations    = 8
)

// ProfileObservation binds one signed receipt to the profile requested by
// the caller. It carries no authority to bypass the listener's admission.
type ProfileObservation struct {
	Pubkey    string
	EventID   string
	CreatedAt int64
	Receipt   readmodel.RelayEventObservation
}

type ProfileAdmissionClient struct {
	client *http.Client
	slot   chan struct{}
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
		slot: make(chan struct{}, 1),
	}, nil
}

func (c *ProfileAdmissionClient) PersistFallbackProfile(ctx context.Context, profile readmodel.ObservedProfile) error {
	select {
	case c.slot <- struct{}{}:
		defer func() { <-c.slot }()
	default:
		return errors.New("profile admission caller is busy")
	}
	if len(profile.RelayObservations) == 0 || len(profile.RelayObservations) > maxProfileObservations {
		return errors.New("profile admission requires bounded signed relay observations")
	}
	ctx, cancel := context.WithTimeout(ctx, profileAdmissionTimeout)
	defer cancel()
	receipts := slices.Clone(profile.RelayObservations)
	slices.SortStableFunc(receipts, func(a, b readmodel.RelayEventObservation) int {
		return a.ObservedAt.Compare(b.ObservedAt)
	})
	for _, receipt := range receipts {
		if len(receipt.RawJSON) > maxProfileObservationSize {
			return errors.New("profile observation exceeds the frame limit")
		}
		payload, err := json.Marshal(ProfileObservation{
			Pubkey: profile.Pubkey, EventID: profile.MetadataEventID,
			CreatedAt: profile.MetadataCreatedAt, Receipt: receipt,
		})
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://admission/profile", bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := c.client.Do(req)
		if err != nil {
			return err
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			return fmt.Errorf("profile admission responded with HTTP %d", resp.StatusCode)
		}
	}
	return nil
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

func ServeProfileAdmission(ctx context.Context, listener net.Listener, receiptInterval time.Duration, admit func(context.Context, ProfileObservation) error) error {
	slot := make(chan struct{}, 1)
	window := receiptWindow{interval: receiptInterval}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /profile", func(w http.ResponseWriter, r *http.Request) {
		select {
		case slot <- struct{}{}:
			defer func() { <-slot }()
		default:
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxProfileObservationSize+4096))
		decoder.DisallowUnknownFields()
		var observation ProfileObservation
		if err := decoder.Decode(&observation); err != nil || len(observation.Receipt.RawJSON) > maxProfileObservationSize {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if !window.allow(time.Now()) {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		request, cancel := context.WithTimeout(r.Context(), profileAdmissionTimeout)
		defer cancel()
		if err := admit(request, observation); err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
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
