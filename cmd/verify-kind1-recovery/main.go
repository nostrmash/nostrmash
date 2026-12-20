// Command verify-kind1-recovery validates a physical reread of the reviewed
// UTF-8 raw_json::text records, one per line in ascending event ID order.
// There is no database connection or ticket authority in this command.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/store/retention"
)

var errRefused = errors.New("signed recovery does not match the reviewed page")

const maxPayload = 1 << 20
const digest = "97325861bdbecc47f3e318842946f0305ee3d84237e4f67d77e924adbd3c7a62"

func read(path string, limit int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, errRefused
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 || info.Size() > limit {
		return nil, errRefused
	}
	b, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(b)) != info.Size() {
		return nil, errRefused
	}
	return b, nil
}
func verify(page retention.Kind1ExpiryPage, raw []byte) error {
	n := len(page.PayloadByID)
	if n < 1 || n > 32 || page.Generation != 1 || page.Digest != digest || len(page.EvidenceReceipts) != 4 || page.AsOf.IsZero() ||
		!page.Cutoff.Equal(page.AsOf.UTC().AddDate(0, 0, -90)) || page.Scanned < n || page.Scanned > 128 ||
		page.PayloadBytes <= 0 || page.PayloadBytes > maxPayload || int64(len(raw)) != page.PayloadBytes+int64(n) || raw[len(raw)-1] != '\n' {
		return errRefused
	}
	receipts := map[int64]bool{}
	for _, id := range page.EvidenceReceipts {
		if id <= 0 || receipts[id] {
			return errRefused
		}
		receipts[id] = true
	}
	lines := bytes.Split(raw[:len(raw)-1], []byte{'\n'})
	if len(lines) != n {
		return errRefused
	}
	var previous string
	for _, line := range lines {
		r := nostr.ParseAndValidate(line, nostr.Options{})
		if !r.Valid() || r.Event.Kind != 1 || r.Event.ID <= previous || !time.Unix(r.Event.CreatedAt, 0).Before(page.Cutoff) || fmt.Sprintf("%x", sha256.Sum256(line)) != page.PayloadByID[r.Event.ID] {
			return errRefused
		}
		previous = r.Event.ID
	}
	return nil
}
func run() error {
	if len(os.Args) != 3 {
		return errRefused
	}
	manifest, err := read(os.Args[1], 65536)
	if err != nil {
		return errRefused
	}
	var page retention.Kind1ExpiryPage
	if err = json.Unmarshal(manifest, &page); err != nil {
		return errRefused
	}
	raw, err := read(os.Args[2], maxPayload+32)
	if err != nil || verify(page, raw) != nil {
		return errRefused
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"signed_backup_sha256": fmt.Sprintf("%x", sha256.Sum256(raw)), "manifest_sha256": fmt.Sprintf("%x", sha256.Sum256(manifest)), "notes": len(page.PayloadByID), "payload_bytes": page.PayloadBytes})
}
func main() {
	if run() != nil {
		fmt.Fprintln(os.Stderr, errRefused)
		os.Exit(1)
	}
}
