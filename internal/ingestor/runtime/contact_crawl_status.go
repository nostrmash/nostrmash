package runtime

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"
)

// This is an acknowledgement only. The ingestor never reads it. Only the
// operator can write the actual permit on the separate read-only mount.
const crawlStatusPath = "/tmp/nostrmash-crawl-status.json"

type crawlReceipt struct {
	Process       string `json:"process"`
	Requests      int64  `json:"requests"`
	ResponseBytes int64  `json:"response_bytes"`
	RetryUntil    int64  `json:"retry_until"`
	SignedBytes   int    `json:"signed_bytes"`
	Targets       int    `json:"targets"`
	Complete      bool   `json:"complete"`
}

type crawlStatus struct {
	Ready string       `json:"ready"`
	Last  crawlReceipt `json:"last"`
}

func (s crawlStatus) publish(path string) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".crawl-status-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	err = json.NewEncoder(f).Encode(s)
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), path)
}

// Reset only the spent request counters after closing the old grant. A
// replacement grant cannot cancel a relay throttle.
func (b *crawlBackoff) finishGrant(r *crawlReceipt) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for key, state := range b.relays {
		r.Requests += state.requests
		if state.retryAfter.After(time.Now()) {
			r.RetryUntil = max(r.RetryUntil, state.retryAfter.Unix()+1)
		}
		state.requests = 0
		b.relays[key] = state
	}
	b.receipt = nil
}
