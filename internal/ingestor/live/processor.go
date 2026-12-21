package live

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nostrmash/nostrmash/internal/config"
	"github.com/nostrmash/nostrmash/internal/ingestor/relay"
	"github.com/nostrmash/nostrmash/internal/lifecycle"
	"github.com/nostrmash/nostrmash/internal/metrics"
	"github.com/nostrmash/nostrmash/internal/model"
	"github.com/nostrmash/nostrmash/internal/nostr"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
	"github.com/nostrmash/nostrmash/internal/traceutil"
)

// EventStore contains only the persistence methods needed by live ingest.
type EventStore interface {
	InsertCanonicalEventWithResult(
		ctx context.Context,
		event model.Event,
		tags [][]string,
		relayURL string,
		relaySeenAt time.Time,
	) (store.CanonicalInsertResult, error)
	InsertInvalidEvent(ctx context.Context, invalid model.InvalidEvent) error
	// InsertEventRelayProvenance records a relay sighting of an event that is
	// already canonical, without touching the events/event_tags rows. Used by
	// the dedup cache fast path so relay activity stats stay accurate.
	InsertEventRelayProvenance(
		ctx context.Context,
		eventID string,
		relayURL string,
		seenAt time.Time,
		pubkey string,
	) error
	RecordKindCensus(ctx context.Context, eventID, pubkey string, kind int, createdAt int64) (bool, error)
}

// CheckpointWriter persists durable live checkpoint progress.
type CheckpointWriter interface {
	MarkEventProcessed(ctx context.Context, relayURL string, eventID string, createdAt int64) error
}

// Counters are cumulative ingest metrics for logging/observability.
type Counters struct {
	Valid     uint64
	Duplicate uint64
	Invalid   uint64
	Gated     uint64
}

// Processor validates relay payloads and writes canonical/quarantine rows.
type Processor struct {
	log                       *slog.Logger
	store                     EventStore
	validateOpts              nostr.Options
	lifecyclePreview          *lifecycle.Effective
	lifecycleRehearsal        *store.LifecycleRehearsal
	checkpointWriter          CheckpointWriter
	lifecycleCensusCheckpoint CheckpointWriter
	validCount                atomic.Uint64
	dupeCount                 atomic.Uint64
	invalidCount              atomic.Uint64
	gatedCount                atomic.Uint64

	// Trust gate (optional). When trustedAuthors is nil the gate is disabled
	// and all valid events pass.
	gateMode       string
	trustedAuthors TrustedAuthors
	targetChecker  TargetExistenceChecker
	relayInfo      RelayInfoLookup
	giftWrap       giftWrapBudget

	// blockedAuthors (optional) is consulted before the gate: any event from a
	// blocked author is dropped regardless of gate mode.
	blockedAuthors BlockedAuthors

	// dropBridged drops every event that carries a NIP-48 proxy tag before
	// the trust gate, in any gate mode. The index is Nostr-native content;
	// copies from ActivityPub, RSS, or other networks are out of scope.
	dropBridged bool

	// observationSink (optional) records that a pubkey was seen at ingest
	// (including gated/blocked events). Must be cheap and non-blocking.
	observationSink ObservationSink

	// dedup (optional) short-circuits repeat sightings of already-persisted
	// events before signature verification and the canonical insert
	// transaction. Nil when disabled.
	dedup *dedupCache
}

// BlockedAuthors reports whether a pubkey is explicitly blocked. Satisfied by
// *runtime.TrustedAuthorSet.
type BlockedAuthors interface {
	Blocked(pubkey string) bool
}

// ObservationSink records cheap, counts-only observation accounting for a seen
// pubkey. Implementations must be non-blocking (in-memory buffering); the live
// hot path never performs a synchronous per-event DB write.
type ObservationSink interface {
	Observe(pubkey string)
}

func NewProcessor(log *slog.Logger, store EventStore, validateOpts nostr.Options) (*Processor, error) {
	if store == nil {
		return nil, fmt.Errorf("store is required")
	}
	if log == nil {
		log = slog.Default()
	}
	return &Processor{
		log:          log,
		store:        store,
		validateOpts: validateOpts,
	}, nil
}

// SetCheckpointWriter wires an optional live checkpoint sink.
func (p *Processor) SetCheckpointWriter(writer CheckpointWriter) {
	if p == nil {
		return
	}
	p.checkpointWriter = writer
}

func (p *Processor) SetCensusCheckpointWriter(writer CheckpointWriter) {
	p.lifecycleCensusCheckpoint = writer
}

func (p *Processor) servingIntake(kind int) (lifecycle.Intent, bool) {
	resolver, ok := p.store.(interface {
		IntakeIntent(int) (lifecycle.Intent, bool)
	})
	if !ok {
		return "", false
	}
	return resolver.IntakeIntent(kind)
}

// SetTrustGate enables the trust-bounded ingest gate. mode is "open" (shadow:
// record metrics, never reject) or "trusted_only" (enforce). When this is never
// called the gate stays disabled and all valid events pass.
func (p *Processor) SetTrustGate(mode string, trusted TrustedAuthors, checker TargetExistenceChecker) {
	if p == nil {
		return
	}
	p.gateMode = strings.ToLower(strings.TrimSpace(mode))
	p.trustedAuthors = trusted
	p.targetChecker = checker
}

// SetGiftWrapRecipientLimit caps how many kind-1059 gift wraps one p-tag
// recipient may accept per hour. Zero disables the cap. The limit is
// enforced only after the recipient has already passed the trust check.
func (p *Processor) SetGiftWrapRecipientLimit(perHour int) {
	if p == nil {
		return
	}
	p.giftWrap.setLimit(perHour)
}

// SetRelayInfo wires the NIP-11 pubkey lookup used to admit group metadata
// (kinds 39000-39003) only from the relay that published it.
func (p *Processor) SetRelayInfo(lookup RelayInfoLookup) {
	if p == nil {
		return
	}
	p.relayInfo = lookup
}

// SetBlockedAuthors wires an optional blocked-author drop. Blocked authors have
// all events dropped before the trust gate, in any mode.
func (p *Processor) SetBlockedAuthors(blocked BlockedAuthors) {
	if p == nil {
		return
	}
	p.blockedAuthors = blocked
}

// SetDropBridged controls whether events with a NIP-48 proxy tag are dropped
// at ingest. The drop is a scope rule, not a trust rule: it applies in both
// gate modes, like the blocked-author drop, and the author is not observed,
// so a bridged account never gains an account_states row.
func (p *Processor) SetDropBridged(enabled bool) {
	if p == nil {
		return
	}
	p.dropBridged = enabled
}

// SetObservationSink wires an optional, non-blocking observation accounting
// sink. When set, every valid event's author is recorded (including gated and
// blocked events) so account promotion can be signal-driven.
func (p *Processor) SetObservationSink(sink ObservationSink) {
	if p == nil {
		return
	}
	p.observationSink = sink
}

// SetDedupCache enables the in-memory duplicate short-circuit with the given
// capacity (entries). Size <= 0 disables it.
func (p *Processor) SetDedupCache(size int) {
	if p == nil {
		return
	}
	p.dedup = newDedupCache(size)
}

// dedupProbe is the minimal payload shape needed to consult the dedup cache
// before paying for full validation.
type dedupProbe struct {
	ID        string `json:"id"`
	Pubkey    string `json:"pubkey"`
	CreatedAt int64  `json:"created_at"`
	Kind      int    `json:"kind"`
}

// A matching cache probe establishes a sighting of a known ID. The frame's
// body has not been verified. A conflicting header goes through validation;
// provenance and checkpoints on a hit use the previously verified metadata.
func (p *Processor) handleCachedDuplicate(ctx context.Context, relayURL string, payload []byte, seenAt time.Time, checkpoint CheckpointWriter) (bool, error) {
	if p.dedup == nil {
		return false, nil
	}
	// Valid signed events always have nonnegative kind and timestamp.
	// Unmarshal leaves these sentinels in place for missing or null fields.
	probe := dedupProbe{CreatedAt: -1, Kind: -1}
	if err := json.Unmarshal(payload, &probe); err != nil || probe.ID == "" {
		return false, nil
	}
	entry, hit := p.dedup.Get(probe.ID)
	if !hit {
		return false, nil
	}
	if probe.CreatedAt != entry.createdAt || probe.Kind != entry.kind || probe.Pubkey != entry.pubkey {
		observeIngestEvidence(ctx, -1, "cached_header_mismatch")
		return false, nil
	}
	if intent, active := p.servingIntake(entry.kind); active &&
		(relay.VerifiedSubscriptionLane(ctx, entry.kind) != "primary" ||
			intent != lifecycle.CanonicalCandidate && intent != lifecycle.CurrentCandidate) {
		return false, nil
	}
	if entry.expiresAt != nil && *entry.expiresAt <= seenAt.Unix() ||
		p.blockedAuthors != nil && p.blockedAuthors.Blocked(entry.pubkey) {
		return false, nil
	}
	if err := p.store.InsertEventRelayProvenance(ctx, entry.id, relayURL, seenAt, entry.pubkey); err != nil {
		if errors.Is(err, readmodel.ErrEventWithheld) {
			return true, nil
		}
		if errors.Is(err, store.ErrCachedSourceMissing) {
			p.dedup.Remove(entry.id)
			return false, nil
		}
		if errors.Is(err, store.ErrRecheckReplyPolicy) {
			return false, nil
		}
		return true, fmt.Errorf("store duplicate provenance: %w", err)
	}
	observeSubscriptionMatch(ctx, entry.kind, true)
	if p.observationSink != nil && entry.kind != 1059 {
		p.observationSink.Observe(entry.pubkey)
	}
	if checkpoint != nil {
		if err := checkpoint.MarkEventProcessed(ctx, relayURL, entry.id, entry.createdAt); err != nil {
			observeIngestEvidence(ctx, entry.kind, "checkpoint_error")
			return true, fmt.Errorf("persist live checkpoint (cached duplicate): %w", err)
		}
	}
	p.dupeCount.Add(1)
	metrics.IncIngestOutcome("duplicate_cached")
	observeIngestEvidence(ctx, entry.kind, "duplicate_cached")
	p.log.Debug("ingest_event_duplicate_cached", "relay_url", relayURL, "event_id", probe.ID)
	return true, nil
}

func (p *Processor) Handle(ctx context.Context, relayURL string, payload []byte) error {
	return p.handle(ctx, relayURL, payload, time.Now().UTC(), p.checkpointWriter, nil, nil)
}

type requestedProfile struct {
	pubkey    string
	createdAt int64
}

type requestedObservation struct {
	eventID string
	profile *requestedProfile
	kinds   []int
}

// HandleProfileObservation applies normal canonical admission to a signed
// lookup receipt without advancing a live relay subscription checkpoint.
// The caller owns the renewable admission lease and consumes its write slot.
func (p *Processor) HandleProfileObservation(ctx context.Context, relayURL string, payload []byte, seenAt time.Time, pubkey, eventID string, createdAt int64) error {
	return p.handleObservation(ctx, relayURL, payload, seenAt, requestedObservation{
		eventID: eventID,
		profile: &requestedProfile{pubkey: pubkey, createdAt: createdAt},
	})
}

// HandleEventObservation accepts an exact-ID lookup through normal canonical
// admission. Its caller must acquire the shared lease and write slot.
func (p *Processor) HandleEventObservation(ctx context.Context, relayURL string, payload []byte, seenAt time.Time, eventID string, kinds ...int) error {
	return p.handleObservation(ctx, relayURL, payload, seenAt, requestedObservation{eventID: eventID, kinds: kinds})
}

// SetLifecyclePreview is called at startup, before processing receipts.
func (p *Processor) SetLifecyclePreview(policy lifecycle.Effective) {
	if policy.Application == "preview" {
		p.lifecyclePreview = &policy
	}
}

func (p *Processor) observeLifecyclePreview(ctx context.Context, kind int, lookup *requestedObservation) {
	if p.lifecyclePreview == nil {
		return
	}
	path := lifecycleReceiptPath(ctx, lookup)
	metrics.IncLifecyclePreview(string(path), string(p.lifecyclePreview.AcquisitionIntent(path, kind)))
}

func (p *Processor) handleObservation(ctx context.Context, relayURL string, payload []byte, seenAt time.Time, lookup requestedObservation) error {
	now := time.Now()
	if seenAt.IsZero() || seenAt.After(now) {
		return fmt.Errorf("%w: invalid relay observation time", readmodel.ErrInvalidLookupReceipt)
	}
	if lookup.profile == nil && now.Sub(seenAt) > 10*time.Second {
		return readmodel.ErrLookupReceiptExpired
	}
	return p.handle(ctx, relayURL, payload, seenAt, nil, &lookup, nil)
}

func (p *Processor) handle(ctx context.Context, relayURL string, payload []byte, seenAt time.Time, checkpoint CheckpointWriter, lookup *requestedObservation, page *requestedBackfill) (err error) {
	ctx, span := traceutil.StartSpan(ctx, "ingest.live.handle_event",
		traceutil.KV("relay.url", relayURL),
	)
	defer func() {
		span.End(err)
	}()
	if lookup == nil && page == nil && p.lifecycleRehearsal == nil {
		if handled, dedupErr := p.handleCachedDuplicate(ctx, relayURL, payload, seenAt, checkpoint); handled {
			return dedupErr
		}
	}
	result := nostr.ParseAndValidate(payload, p.validateOpts)
	if page != nil && result.Valid() {
		if !page.matches(result.Event) {
			return nil
		}
		createdAt := result.Event.CreatedAt
		page.verified = &createdAt
	}
	if lookup != nil {
		if !result.Valid() || result.Event.ID != lookup.eventID {
			return fmt.Errorf("%w: signed observation does not match the requested event", readmodel.ErrInvalidLookupReceipt)
		}
		if profile := lookup.profile; profile != nil && (result.Event.Kind != 0 ||
			result.Event.Pubkey != profile.pubkey || result.Event.CreatedAt != profile.createdAt) {
			return fmt.Errorf("%w: signed observation does not match the requested profile", readmodel.ErrInvalidLookupReceipt)
		}
		if len(lookup.kinds) > 0 && !slices.Contains(lookup.kinds, result.Event.Kind) {
			return fmt.Errorf("%w: signed observation is outside the configured event kinds", readmodel.ErrInvalidLookupReceipt)
		}
		if lookup.profile == nil {
			if result.Event.Kind != 1 || slices.ContainsFunc(result.Event.Tags, func(tag []string) bool {
				return len(tag) != 0 && tag[0] == "-"
			}) {
				return readmodel.ErrEventWithheld
			}
		}
	}
	if result.Valid() {
		observeSubscriptionMatch(ctx, result.Event.Kind, false)
		p.observeLifecyclePreview(ctx, result.Event.Kind, lookup)
		censusKind := config.IsCensusKind(result.Event.Kind)
		if intent, active := p.servingIntake(result.Event.Kind); active && lookup == nil && page == nil {
			lane := relay.VerifiedSubscriptionLane(ctx, result.Event.Kind)
			switch intent {
			case lifecycle.CensusOnly:
				if lane != "census" {
					return nil
				}
				censusKind = true
				checkpoint = p.lifecycleCensusCheckpoint
			case lifecycle.CanonicalCandidate, lifecycle.CurrentCandidate:
				if lane != "primary" {
					return nil
				}
				censusKind = false
			default:
				return nil
			}
		}
		if p.lifecycleRehearsal != nil {
			path := lifecycleReceiptPath(ctx, lookup)
			if path == lifecycle.Background {
				checkpoint = p.lifecycleCheckpoint(ctx, result.Event.Kind, checkpoint)
			}
			switch p.lifecycleRehearsal.AcquisitionIntent(path, result.Event.Kind) {
			case lifecycle.SeparateAuthority:
				return errors.New("rehearsal does not own this receipt path")
			case lifecycle.OutsideScope:
				if lookup != nil {
					return readmodel.ErrEventWithheld
				}
				return nil
			}
		}
		attrs := nostr.ParseEventAttributes(result.Event.ID, result.Event.Tags)
		if p.dropBridged && attrs.Bridged() {
			p.gatedCount.Add(1)
			metrics.IncIngestGateDecision(gateKindLabel(result.Event.Kind), gateDecisionRejectBridged)
			metrics.IncIngestOutcome("bridged")
			observeIngestEvidence(ctx, result.Event.Kind, "bridged")
			p.log.Debug(
				"ingest_event_bridged",
				"relay_url", relayURL,
				"event_id", result.Event.ID,
				"kind", result.Event.Kind,
				"protocol", attrs.ProxyProtocol,
			)
			if checkpoint != nil {
				if err := checkpoint.MarkEventProcessed(
					ctx,
					relayURL,
					result.Event.ID,
					result.Event.CreatedAt,
				); err != nil {
					observeIngestEvidence(ctx, result.Event.Kind, "checkpoint_error")
					return fmt.Errorf("persist live checkpoint (bridged): %w", err)
				}
			}
			if lookup != nil {
				return readmodel.ErrEventWithheld
			}
			return nil
		}
		// Kind 1059 is signed by a fresh key. Recording that key creates an
		// account_states row per wrap and is what a gift-wrap flood uses
		// to grow the account table. The trusted recipient is already known.
		if p.observationSink != nil && result.Event.Kind != 1059 {
			p.observationSink.Observe(result.Event.Pubkey)
		}
		if p.blockedAuthors != nil && p.blockedAuthors.Blocked(result.Event.Pubkey) {
			p.gatedCount.Add(1)
			metrics.IncIngestGateDecision(gateKindLabel(result.Event.Kind), gateDecisionRejectBlockedAuthor)
			metrics.IncIngestOutcome("gated")
			observeIngestEvidence(ctx, result.Event.Kind, "gated")
			p.log.Debug(
				"ingest_event_blocked_author",
				"relay_url", relayURL,
				"event_id", result.Event.ID,
				"kind", result.Event.Kind,
			)
			if checkpoint != nil {
				if err := checkpoint.MarkEventProcessed(
					ctx,
					relayURL,
					result.Event.ID,
					result.Event.CreatedAt,
				); err != nil {
					observeIngestEvidence(ctx, result.Event.Kind, "checkpoint_error")
					return fmt.Errorf("persist live checkpoint (blocked): %w", err)
				}
			}
			if lookup != nil {
				return readmodel.ErrEventWithheld
			}
			return nil
		}
		if censusKind {
			if p.lifecycleRehearsal != nil {
				return p.applyLifecycleRehearsal(ctx, relayURL, seenAt, result, checkpoint, lookup)
			}
			record := p.store.RecordKindCensus
			if page != nil {
				record = page.writer.RecordBackfillKindCensus
			}
			inserted, err := record(
				ctx, result.Event.ID, result.Event.Pubkey, result.Event.Kind, result.Event.CreatedAt,
			)
			if err != nil {
				if errors.Is(err, readmodel.ErrEventWithheld) && lookup == nil && page == nil {
					return nil
				}
				return fmt.Errorf("record kind census: %w", err)
			}
			metrics.IncIngestOutcome("census")
			if inserted {
				observeIngestEvidence(ctx, result.Event.Kind, "census_new")
			} else {
				observeIngestEvidence(ctx, result.Event.Kind, "census_duplicate")
			}
			if checkpoint != nil {
				if err := checkpoint.MarkEventProcessed(
					ctx, relayURL, result.Event.ID, result.Event.CreatedAt,
				); err != nil {
					observeIngestEvidence(ctx, result.Event.Kind, "checkpoint_error")
					return fmt.Errorf("persist live checkpoint (census): %w", err)
				}
			}
			return nil
		}
		if p.trustedAuthors != nil {
			decision := p.evaluateGate(ctx, result.Event.Kind, result.Event.Pubkey, result.Event.Tags, relayURL)
			metrics.IncIngestGateDecision(decision.kindLabel, decision.decision)
			if !decision.accept {
				p.gatedCount.Add(1)
				metrics.IncIngestOutcome("gated")
				observeIngestEvidence(ctx, result.Event.Kind, "gated")
				p.log.Debug(
					"ingest_event_gated",
					"relay_url", relayURL,
					"event_id", result.Event.ID,
					"kind", result.Event.Kind,
					"decision", decision.decision,
				)
				// Advance the resume checkpoint even for dropped events so a
				// restart does not re-fetch and re-drop the same span.
				if checkpoint != nil {
					if err := checkpoint.MarkEventProcessed(
						ctx,
						relayURL,
						result.Event.ID,
						result.Event.CreatedAt,
					); err != nil {
						observeIngestEvidence(ctx, result.Event.Kind, "checkpoint_error")
						return fmt.Errorf("persist live checkpoint (gated): %w", err)
					}
				}
				if lookup != nil {
					if decision.decision == gateDecisionRejectUntrustedAuthor {
						return readmodel.ErrLookupTrustExcluded
					}
					return errors.New("relay observation was withheld by canonical admission")
				}
				return nil
			}
		}
		if attrs.Expired(seenAt.Unix()) || (lookup != nil && lookup.profile == nil && attrs.Expired(time.Now().Unix())) {
			metrics.IncIngestOutcome("expired")
			observeIngestEvidence(ctx, result.Event.Kind, "expired")
			p.log.Debug(
				"ingest_event_expired",
				"relay_url", relayURL,
				"event_id", result.Event.ID,
				"kind", result.Event.Kind,
			)
			if checkpoint != nil {
				if err := checkpoint.MarkEventProcessed(
					ctx,
					relayURL,
					result.Event.ID,
					result.Event.CreatedAt,
				); err != nil {
					observeIngestEvidence(ctx, result.Event.Kind, "checkpoint_error")
					return fmt.Errorf("persist live checkpoint (expired): %w", err)
				}
			}
			if lookup != nil {
				return readmodel.ErrEventWithheld
			}
			return nil
		}
		if p.lifecycleRehearsal != nil {
			return p.applyLifecycleRehearsal(ctx, relayURL, seenAt, result, checkpoint, lookup)
		}
		event := model.Event{
			ID:          result.Event.ID,
			Pubkey:      result.Event.Pubkey,
			CreatedAt:   result.Event.CreatedAt,
			Kind:        result.Event.Kind,
			Sig:         result.Event.Sig,
			Content:     result.Event.Content,
			RawJSON:     result.RawJSON,
			FirstSeenAt: seenAt,
			InsertedAt:  seenAt,
		}

		insert := p.store.InsertCanonicalEventWithResult
		if page != nil {
			insert = page.writer.InsertBackfillEvent
		} else if lookup != nil {
			guarded, ok := p.store.(interface {
				InsertGuardedNote(context.Context, model.Event, [][]string, string, time.Time) (store.CanonicalInsertResult, error)
				InsertGuardedProfile(context.Context, model.Event, [][]string, string, time.Time) (store.CanonicalInsertResult, error)
			})
			if !ok {
				return errors.New("canonical store does not support guarded lookup admission")
			}
			insert = guarded.InsertGuardedNote
			if lookup.profile != nil {
				insert = guarded.InsertGuardedProfile
			}
		}
		outcome, err := insert(ctx, event, result.Event.Tags, relayURL, seenAt)
		if err != nil {
			if errors.Is(err, readmodel.ErrEventWithheld) && lookup == nil && page == nil {
				return nil
			}
			return fmt.Errorf("store canonical event: %w", err)
		}
		switch {
		case outcome.ReplyBlocked:
			observeIngestEvidence(ctx, event.Kind, "spam_reply_blocked")
		case lookup != nil && outcome.SkipRelaySightings:
			observeIngestEvidence(ctx, event.Kind, "withheld")
		case outcome.EventInserted:
			observeIngestEvidence(ctx, event.Kind, "inserted")
		default:
			observeIngestEvidence(ctx, event.Kind, "duplicate")
		}
		if checkpoint != nil {
			if err := checkpoint.MarkEventProcessed(
				ctx,
				relayURL,
				event.ID,
				event.CreatedAt,
			); err != nil {
				observeIngestEvidence(ctx, result.Event.Kind, "checkpoint_error")
				return fmt.Errorf("persist live checkpoint: %w", err)
			}
		}

		// Cache only IDs that reached the store with a verified signature —
		// whether newly inserted or confirmed duplicates — so a hit can never
		// be poisoned by an unvalidated payload.
		if outcome.ReplyBlocked {
			p.gatedCount.Add(1)
			metrics.IncIngestOutcome("spam_reply_blocked")
			if lookup != nil && lookup.profile == nil {
				return readmodel.ErrEventWithheld
			}
			return nil
		}
		if lookup != nil && outcome.SkipRelaySightings {
			return errors.New("relay observation was withheld by canonical admission")
		}
		if !outcome.SkipRelaySightings {
			p.dedup.Add(dedupEntry{id: event.ID, pubkey: event.Pubkey, createdAt: event.CreatedAt, kind: event.Kind, expiresAt: attrs.ExpiresAt})
		}

		if outcome.EventInserted {
			p.validCount.Add(1)
			metrics.IncIngestOutcome("valid")
			p.log.Debug("ingest_event_valid", "relay_url", relayURL, "event_id", event.ID, "kind", event.Kind)
			return nil
		}
		p.dupeCount.Add(1)
		metrics.IncIngestOutcome("duplicate")
		p.log.Debug("ingest_event_duplicate", "relay_url", relayURL, "event_id", event.ID, "kind", event.Kind)
		return nil
	}

	p.invalidCount.Add(1)
	metrics.IncIngestOutcome("invalid")
	observeIngestEvidence(ctx, -1, "invalid")
	invalid := model.InvalidEvent{
		SourceRelay:  relayURL,
		ErrorCode:    string(result.Err.Code),
		ErrorMessage: result.Err.Error(),
		RawPayload:   safeJSONPayload(result.RawJSON),
		SeenAt:       seenAt,
	}
	if err := p.store.InsertInvalidEvent(ctx, invalid); err != nil {
		return fmt.Errorf("store invalid event: %w", err)
	}
	p.log.Warn(
		"ingest_event_invalid",
		"relay_url", relayURL,
		"error_code", invalid.ErrorCode,
		"error_stage", string(result.Err.Stage),
		"error", invalid.ErrorMessage,
	)
	return nil
}

func (p *Processor) Snapshot() Counters {
	return Counters{
		Valid:     p.validCount.Load(),
		Duplicate: p.dupeCount.Load(),
		Invalid:   p.invalidCount.Load(),
		Gated:     p.gatedCount.Load(),
	}
}

func safeJSONPayload(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	return raw
}
