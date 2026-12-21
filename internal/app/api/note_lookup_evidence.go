package appapi

import (
	"hash/maphash"
	"slices"
	"sync"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

const (
	noteLookupSampleSize   = 16
	maxSampledNoteLookups  = 4096
	noteLookupSampleWindow = 30 * time.Minute
	maxNoteRelayLabels     = 20
)

type sampledNoteLookup struct {
	until     time.Time
	admitted  bool
	recovered bool
}

// Track a stable sample of note IDs inside this process. Only aggregate
// counters are exported. An admitted sample is checked by the next real read.
type noteLookupEvidence struct {
	seed    maphash.Seed
	mu      sync.Mutex
	samples map[string]sampledNoteLookup
	relays  []string
}

func newNoteLookupEvidence(relays []string) *noteLookupEvidence {
	return &noteLookupEvidence{
		seed: maphash.MakeSeed(), samples: make(map[string]sampledNoteLookup),
		relays: slices.Clone(relays[:min(len(relays), maxNoteRelayLabels)]),
	}
}

func (e *noteLookupEvidence) observe(id string, hit bool) {
	if maphash.String(e.seed, id)%noteLookupSampleSize != 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	now := time.Now()
	sample := e.samples[id]
	tracked := now.Before(sample.until)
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
		return
	}
	if !tracked {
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
}

func (e *noteLookupEvidence) admitted(id string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if sample := e.samples[id]; time.Now().Before(sample.until) {
		sample.admitted = true
		e.samples[id] = sample
	}
}

func (e *noteLookupEvidence) recovered(note store.GuardedNoteSource, receipts []readmodel.RelayEventObservation) {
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
	if !now.Before(sample.until) || sample.recovered {
		e.mu.Unlock()
		return
	}
	sample.recovered = true
	e.samples[note.ID] = sample
	e.mu.Unlock()
	label := "other"
	if slices.Contains(e.relays, first.RelayURL) {
		label = first.RelayURL
	}
	metrics.ObserveSampledRecoveredNoteRelayAge(label, now.Sub(time.Unix(note.CreatedAt, 0)))
}
