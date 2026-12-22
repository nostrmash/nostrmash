package appapi

import (
	"context"
	"hash/maphash"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

const (
	noteLookupSampleSize   = 16
	maxSampledNoteLookups  = 4096
	noteLookupSampleWindow = 30 * time.Minute
	maxNoteRelayLabels     = 20
)

type noteLookupDisposition uint8

const (
	noteRelayRecovered noteLookupDisposition = iota
	noteCanonicalInserted
	noteAlreadyLocal
	noteReadThrough
	noteOutsideRetention
	noteWithheld
	noteDeferred
	noteAdmissionUnsuccessful
	noteTrustExcluded
)

var noteLookupDispositionLabels = [...]string{
	"relay_recovered", "canonical_inserted", "already_local", "read_through",
	"outside_retention", "withheld", "deferred", "admission_unsuccessful", "trust_excluded",
}

type sampledNoteLookup struct {
	until       time.Time
	admitted    bool
	note        store.GuardedNoteSource
	expiration  *int64
	disposition uint16
}

// Track a stable sample of note IDs inside this process. Only aggregate
// counters are exported. An admitted sample is checked by the next real read.
type noteLookupEvidence struct {
	seed    maphash.Seed
	mu      sync.Mutex
	samples map[string]sampledNoteLookup
	reader  guardedNoteReader
	relays  []string
	cohort  map[string]noteRecoveryCohortEntry
}

func newNoteLookupEvidence(relays []string) *noteLookupEvidence {
	return &noteLookupEvidence{
		seed: maphash.MakeSeed(), samples: make(map[string]sampledNoteLookup),
		relays: slices.Clone(relays[:min(len(relays), maxNoteRelayLabels)]),
	}
}

func (e *noteLookupEvidence) observe(ctx context.Context, id string, hit bool) {
	if maphash.String(e.seed, id)%noteLookupSampleSize != 0 {
		return
	}
	e.mu.Lock()
	now := time.Now()
	cohort, inCohort := e.cohort[id]
	if inCohort {
		delete(e.cohort, id)
	}
	sample := e.samples[id]
	tracked := now.Before(sample.until)
	justAdmitted := tracked && sample.admitted
	switch {
	case tracked && sample.admitted && hit:
		metrics.IncNoteLookupLocality("admitted_local_hit")
	case tracked && sample.admitted:
		metrics.IncNoteLookupLocality("admitted_local_miss")
	case tracked && hit:
		metrics.IncNoteLookupLocality("repeat_local_hit")
	case tracked:
		metrics.IncNoteLookupLocality("repeat_local_miss")
	case !hit:
		metrics.IncNoteLookupLocality("first_local_miss")
	}
	if hit {
		delete(e.samples, id)
	} else if !tracked {
		if len(e.samples) >= maxSampledNoteLookups {
			for victim := range e.samples {
				delete(e.samples, victim)
				break
			}
		}
		e.samples[id] = sampledNoteLookup{until: now.Add(noteLookupSampleWindow)}
	} else if sample.admitted {
		sample.admitted = false
		e.samples[id] = sample
	}
	e.mu.Unlock()
	var result string
	if justAdmitted && sample.note.ID != "" {
		result = e.eligibleRead(ctx, sample, hit, now)
		if result != "" {
			metrics.IncNoteLookupLocality("next_" + result)
		}
	}
	if inCohort {
		if now.Sub(cohort.admitted) < noteRecoveryCohortLifetime {
			if result == "" {
				result = e.eligibleRead(ctx, cohort.sample, hit, now)
			}
			if result == "" {
				result = "eligibility_unknown"
			}
			metrics.IncNoteRecoveryCohort(result)
			slog.Info("note_recovery_cohort_return", "event_id", id, "outcome", result)
		} else {
			metrics.IncNoteRecoveryCohort("tracking_expired")
		}
	}
}

// Use the original signed expiration and an indexed visibility check for the
// first observed local read after a confirmed insertion.
func (e *noteLookupEvidence) eligibleRead(ctx context.Context, sample sampledNoteLookup, hit bool, now time.Time) string {
	if sample.expiration != nil && *sample.expiration <= now.Unix() {
		return "expired"
	}
	if e.reader == nil {
		return ""
	}
	bounded, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	visible, err := e.reader.GuardedNoteReadThrough(bounded, []store.GuardedNoteSource{sample.note})
	switch {
	case err != nil:
		return "eligibility_unknown"
	case !visible[sample.note.ID]:
		return "withheld_or_unproven"
	case hit:
		return "eligible_local_hit"
	default:
		return "eligible_local_miss"
	}
}

func (e *noteLookupEvidence) admitted(id string) {
	e.mu.Lock()
	now := time.Now()
	var tracked bool
	sample := e.samples[id]
	if now.Before(sample.until) && sample.record(noteCanonicalInserted) {
		sample.admitted = true
		e.samples[id] = sample
		tracked = e.captureCohortAdmission(sample, now)
	}
	e.mu.Unlock()
	if tracked {
		metrics.IncNoteRecoveryCohort("confirmed_insert")
		slog.Info("note_recovery_cohort_insert", "event_id", id, "pubkey", sample.note.Pubkey,
			"created_at", sample.note.CreatedAt, "expires_at", sample.expiration, "ack_at", now.UTC())
	}
}

const (
	noteRecoveryCohortLifetime = 48 * time.Hour
	maxNoteRecoveryCohort      = 1024
)

type noteRecoveryCohortEntry struct {
	sample   sampledNoteLookup
	admitted time.Time
}

// The existing sample selects the admission cohort. Keep confirmed entries
// independently of the shorter general lookup tracker.
func (e *noteLookupEvidence) captureCohortAdmission(sample sampledNoteLookup, now time.Time) bool {
	if e.cohort == nil || sample.note.ID == "" {
		return false
	}
	if _, exists := e.cohort[sample.note.ID]; exists {
		return false
	}
	if len(e.cohort) >= maxNoteRecoveryCohort {
		var oldestID string
		var oldest time.Time
		for id, entry := range e.cohort {
			if oldest.IsZero() || entry.admitted.Before(oldest) {
				oldest, oldestID = entry.admitted, id
			}
		}
		delete(e.cohort, oldestID)
		result := "evicted"
		if now.Sub(oldest) >= noteRecoveryCohortLifetime {
			result = "tracking_expired"
		}
		metrics.IncNoteRecoveryCohort(result)
	}
	e.cohort[sample.note.ID] = noteRecoveryCohortEntry{sample: sample, admitted: now}
	return true
}

func (e *noteLookupEvidence) record(id string, disposition noteLookupDisposition) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if sample := e.samples[id]; time.Now().Before(sample.until) && sample.record(disposition) {
		e.samples[id] = sample
	}
}

func (s *sampledNoteLookup) record(disposition noteLookupDisposition) bool {
	bit := uint16(1 << disposition)
	if s.disposition&bit != 0 {
		return false
	}
	s.disposition |= bit
	metrics.IncNoteLookupLocality(noteLookupDispositionLabels[disposition])
	return true
}

func (e *noteLookupEvidence) recovered(note store.GuardedNoteSource, tags [][]string, receipts []readmodel.RelayEventObservation) {
	if len(receipts) == 0 || maphash.String(e.seed, note.ID)%noteLookupSampleSize != 0 {
		return
	}
	first := receipts[0]
	for _, receipt := range receipts[1:] {
		if receipt.ObservedAt.Before(first.ObservedAt) {
			first = receipt
		}
	}
	now := time.Now()
	e.mu.Lock()
	sample := e.samples[note.ID]
	if !now.Before(sample.until) || !sample.record(noteRelayRecovered) {
		e.mu.Unlock()
		return
	}
	sample.note = note
	sample.expiration = nostr.ParseEventAttributes(note.ID, tags).ExpiresAt
	e.samples[note.ID] = sample
	e.mu.Unlock()
	label := "other"
	if slices.Contains(e.relays, first.RelayURL) {
		label = first.RelayURL
	}
	metrics.ObserveSampledRecoveredNoteRelayAge(label, now.Sub(time.Unix(note.CreatedAt, 0)))
}
