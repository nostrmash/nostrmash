package relayintel

import (
	"context"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/nostrmash/nostrmash/internal/nostr"
)

// resolveBarrier runs after a request has read canonical state and before it
// builds the response. Tests use it to commit a concurrent canonical change.
// The read snapshot must not observe that change. Production leaves it unset.
var (
	resolveBarrierMu sync.Mutex
	resolveBarrier   func()
)

// SetResolveBarrier installs the test hook described above. A nil function removes it.
func SetResolveBarrier(fn func()) {
	resolveBarrierMu.Lock()
	resolveBarrier = fn
	resolveBarrierMu.Unlock()
}

func runResolveBarrier() {
	resolveBarrierMu.Lock()
	fn := resolveBarrier
	resolveBarrierMu.Unlock()
	if fn != nil {
		fn()
	}
}

// maxAuthoritativeEndpoints is the largest list this request will optimize.
// The stored analytical projection stays at MaxEndpointsPerEvent. A complete
// source between those two sizes is used in full. A larger source is reported
// as truncated and is not patched.
const maxAuthoritativeEndpoints = 80

// resolvedSource is the one event the optimizer and the patch both use.
type resolvedSource struct {
	Raw       json.RawMessage
	Origin    string
	EventID   string
	CreatedAt int64
	Complete  bool
	Kind      int
	DTag      string
	State     string
	Deletion  DeletionEvidence
}

type sourceNote struct {
	kind   int
	dTag   string
	reason Reason
}

// SourceReport is the locally known relationship between a projection head
// and the canonical replaceable winner.
type SourceReport struct {
	Kind               int               `json:"kind"`
	DTag               string            `json:"d_tag,omitempty"`
	ProjectionEventID  string            `json:"projection_event_id,omitempty"`
	CanonicalEventID   string            `json:"canonical_event_id,omitempty"`
	CanonicalCreatedAt int64             `json:"canonical_created_at,omitempty"`
	Deletion           *DeletionEvidence `json:"deletion,omitempty"`
	ReasonCode         string            `json:"reason_code,omitempty"`
	Status             string            `json:"status"`
	RequiresRefresh    bool              `json:"requires_refresh"`
	Note               string            `json:"note,omitempty"`
}

func sourceReports(before []Head, resolved map[string]resolvedSource, notes []sourceNote) []SourceReport {
	projection := map[string]string{}
	for _, head := range before {
		projection[sourceKey(head.SourceKind, head.DTag)] = head.EventID
	}
	noteBy := map[string]Reason{}
	rank := map[string]int{
		"projection_missing":      1,
		"projection_stale":        1,
		"projection_inconsistent": 2,
		"stale_source":            3,
		"source_too_large":        4,
		"source_unreadable":       5,
		"source_deleted":          6,
	}
	for _, note := range notes {
		key := sourceKey(note.kind, note.dTag)
		if previous, ok := noteBy[key]; ok && rank[previous.Code] > rank[note.reason.Code] {
			continue
		}
		noteBy[key] = note.reason
	}
	keys := map[string]struct{}{}
	for key := range projection {
		keys[key] = struct{}{}
	}
	for key := range resolved {
		keys[key] = struct{}{}
	}
	out := make([]SourceReport, 0, len(keys))
	for key := range keys {
		kind, dTag, ok := splitSourceKey(key)
		if !ok {
			continue
		}
		item := resolved[key]
		status, refresh := "current", false
		if reason, found := noteBy[key]; found {
			switch reason.Code {
			case "projection_stale":
				status, refresh = "stale", true
			case "projection_inconsistent":
				status, refresh = "inconsistent", true
			case "projection_missing":
				status, refresh = "missing", true
			case "source_deleted":
				status, refresh = "deleted", true
			case "source_too_large":
				status, refresh = "too_large", true
			case "source_unreadable":
				status, refresh = "unreadable", true
			case "stale_source":
				status, refresh = "stale_client", true
			}
		}
		canonical := item.EventID
		if projection[key] != "" && canonical != "" && projection[key] != canonical && status == "current" {
			status, refresh = "stale", true
		}
		if projection[key] == "" && canonical != "" && status == "current" {
			status, refresh = "missing", true
		}
		text := ""
		if reason, found := noteBy[key]; found {
			text = reason.Text
		}
		out = append(out, SourceReport{
			Kind: kind, DTag: dTag, ProjectionEventID: projection[key], CanonicalEventID: canonical, CanonicalCreatedAt: item.CreatedAt,
			Deletion: deletionEvidencePointer(item.Deletion), ReasonCode: noteBy[key].Code,
			Status: status, RequiresRefresh: refresh, Note: text,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Kind == out[j].Kind {
			return out[i].DTag < out[j].DTag
		}
		return out[i].Kind < out[j].Kind
	})
	return out
}

type deletionView struct {
	ByEvent    map[string]bool
	EventTimes map[string]int64
	ByCoord    map[string]int64
}

func (s *Service) resolveAccount(ctx context.Context, pubkey string, client map[string][]SourceEvent, extraDeletions deletionView) (AccountConfig, map[string]resolvedSource, []sourceNote, []SourceReport, error) {
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return AccountConfig{}, nil, nil, nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	heads, members, err := loadAccount(ctx, tx, pubkey)
	if err != nil {
		return AccountConfig{}, nil, nil, nil, err
	}
	winners, err := loadCanonical(ctx, tx, pubkey)
	if err != nil {
		return AccountConfig{}, nil, nil, nil, err
	}
	original := append([]Head(nil), heads...)
	known := make([]canonicalWinner, 0, len(heads)+len(winners)+len(client))
	for _, head := range heads {
		known = append(known, canonicalWinner{head.SourceKind, head.DTag, head.EventID, head.CreatedAt})
	}
	for _, winner := range winners {
		if HandlesKind(winner.Kind) {
			known = append(known, winner)
		}
	}
	indexedIDs := make(map[string]bool, len(known))
	for _, entry := range known {
		indexedIDs[entry.EventID] = true
	}
	for _, versions := range client {
		for _, item := range versions {
			known = append(known, canonicalWinner{item.Kind, item.DTag, item.ID, item.CreatedAt})
		}
	}
	ids := make([]string, 0, len(known))
	knownIDs := make(map[string]bool, len(known))
	for _, entry := range known {
		if entry.EventID != "" && !knownIDs[entry.EventID] {
			ids = append(ids, entry.EventID)
			knownIDs[entry.EventID] = true
		}
	}
	// An e tag may refer to a retained signed event no longer represented
	// by a head. Associate it only by exact ID and verified account.
	unknownTargets := make([]string, 0, len(extraDeletions.ByEvent))
	for id := range extraDeletions.ByEvent {
		if !knownIDs[id] {
			unknownTargets = append(unknownTargets, id)
		}
	}
	if len(unknownTargets) > 0 {
		retained, err := loadReferencedSources(ctx, tx, pubkey, unknownTargets)
		if err != nil {
			return AccountConfig{}, nil, nil, nil, err
		}
		for _, entry := range retained {
			known = append(known, entry)
			ids = append(ids, entry.EventID)
			indexedIDs[entry.EventID] = true
		}
	}
	deleted, err := loadDeletions(ctx, tx, pubkey, ids)
	if err != nil {
		return AccountConfig{}, nil, nil, nil, err
	}
	for id := range extraDeletions.ByEvent {
		deleted.ByEvent[id] = true
		deleted.EventTimes[id] = max(deleted.EventTimes[id], extraDeletions.EventTimes[id])
	}
	for key, created := range extraDeletions.ByCoord {
		deleted.ByCoord[key] = max(deleted.ByCoord[key], created)
	}

	liveCanonical := map[string]bool{}
	for _, winner := range winners {
		if winner.EventID != "" && !eventSuppressed(winner.EventID, winner.CreatedAt, winner.Kind, winner.DTag, deleted) {
			liveCanonical[sourceKey(winner.Kind, winner.DTag)] = true
		}
	}
	evidence := map[string]DeletionEvidence{}
	deletedByCoordinate := map[string]canonicalWinner{}
	fallback := map[string]canonicalWinner{}
	for _, entry := range known {
		key := sourceKey(entry.Kind, entry.DTag)
		item := evidence[key]
		if deleted.ByEvent[entry.EventID] && (item.TargetEventID == "" || nostr.Supersedes(entry.CreatedAt, entry.EventID, item.TargetCreatedAt, item.TargetEventID)) {
			item.TargetEventID = entry.EventID
			item.TargetCreatedAt = entry.CreatedAt
			item.TargetDeletedAt = deleted.EventTimes[entry.EventID]
			evidence[key] = item
		}
		if !eventSuppressed(entry.EventID, entry.CreatedAt, entry.Kind, entry.DTag, deleted) {
			continue
		}
		last, ok := deletedByCoordinate[key]
		if !ok || nostr.Supersedes(entry.CreatedAt, entry.EventID, last.CreatedAt, last.EventID) {
			deletedByCoordinate[key] = entry
		}
		if indexedIDs[entry.EventID] && !liveCanonical[key] {
			last, ok := fallback[key]
			if !ok || nostr.Supersedes(entry.CreatedAt, entry.EventID, last.CreatedAt, last.EventID) {
				fallback[key] = entry
			}
		}
	}
	heads, canonNotes := preferCanonical(heads, winners, deleted)
	if len(fallback) > 0 {
		retained, err := loadSurvivingSources(ctx, tx, pubkey, fallback, deleted, extraDeletions)
		if err != nil {
			return AccountConfig{}, nil, nil, nil, err
		}
		var notes []sourceNote
		heads, notes = preferCanonical(heads, retained, deleted)
		canonNotes = append(canonNotes, notes...)
	}

	supplied := make(map[string]SourceEvent, len(client))
	for key, versions := range client {
		var winner SourceEvent
		for _, version := range versions {
			if eventSuppressed(version.ID, version.CreatedAt, version.Kind, version.DTag, deleted) {
				continue
			}
			if winner.ID == "" || nostr.Supersedes(version.CreatedAt, version.ID, winner.CreatedAt, winner.ID) {
				winner = version
			}
		}
		if winner.ID != "" {
			supplied[key] = winner
		}
	}
	chosen := make([]string, 0, len(heads))
	for _, head := range heads {
		if head.EventID != "" && !eventSuppressed(head.EventID, head.CreatedAt, head.SourceKind, head.DTag, deleted) {
			chosen = append(chosen, head.EventID)
		}
	}
	indexed, err := loadEventRaw(ctx, tx, chosen)
	if err != nil {
		return AccountConfig{}, nil, nil, nil, err
	}
	runResolveBarrier()
	if err := tx.Commit(ctx); err != nil {
		return AccountConfig{}, nil, nil, nil, err
	}
	account, resolved, notes := applyAuthoritative(pubkey, heads, members, indexed, supplied, deleted)
	notes = append(notes, canonNotes...)
	for key, entry := range deletedByCoordinate {
		source, exists := resolved[key]
		if exists && source.Origin != "deleted" {
			continue
		}
		if !exists {
			notes = append(notes, sourceNote{kind: entry.Kind, dTag: entry.DTag, reason: Reason{Code: "source_deleted", Text: "Known deletion evidence covers the versions available for this coordinate."}})
		}
		resolved[key] = resolvedSource{Origin: "deleted", Kind: entry.Kind, DTag: entry.DTag, EventID: entry.EventID, CreatedAt: entry.CreatedAt}
	}
	// Explicit sampled evidence containing only deleted versions disagrees
	// with a known live indexed source. Require reconciliation just as we
	// do when the sample supplies an older live version.
	for key := range client {
		src := resolved[key]
		if _, ok := supplied[key]; !ok && src.Origin == "indexed" {
			notes = append(notes, sourceNote{kind: src.Kind, dTag: src.DTag, reason: Reason{Code: "stale_source", Text: "The sampled versions are deleted. A live indexed source still needs to be checked."}})
		}
	}
	for key, src := range resolved {
		src.Deletion = evidence[key]
		src.Deletion.CoordinateDeletedAt = deleted.coordinateTime(src.Kind, src.DTag)
		resolved[key] = src
	}
	legacy := resolved[sourceKey(KindLegacyContact, "")]
	if legacy.State == "no_declaration" {
		account.LegacyEventID, account.LegacyCreatedAt = legacy.EventID, legacy.CreatedAt
	}
	account.PublicConfiguration = describePublicConfiguration(account, resolved)
	account.Blocklist = describeBlocklist(account, resolved, notes)
	return account, resolved, notes, sourceReports(original, resolved, notes), nil
}

type canonicalWinner struct {
	Kind      int
	DTag      string
	EventID   string
	CreatedAt int64
}

func loadCanonical(ctx context.Context, pool dbQuery, pubkey string) ([]canonicalWinner, error) {
	rows, err := pool.Query(ctx, `
		SELECT kind, d_tag, event_id, created_at
		FROM replaceable_state
		WHERE pubkey = $1
	`, pubkey)
	if err != nil {
		if SchemaMissing(err) {
			return nil, nil
		}
		return nil, err
	}
	defer rows.Close()
	var out []canonicalWinner
	for rows.Next() {
		var row canonicalWinner
		if err := rows.Scan(&row.Kind, &row.DTag, &row.EventID, &row.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

// preferCanonical uses canonical replaceable state when it is the NIP-01
// winner, and also when the stored projection is a deleted event. A live
// newer projection is left alone. A deleted canonical row is not installed.
func preferCanonical(heads []Head, winners []canonicalWinner, deleted deletionView) ([]Head, []sourceNote) {
	index := map[string]int{}
	for i, head := range heads {
		index[sourceKey(head.SourceKind, head.DTag)] = i
	}
	var notes []sourceNote
	for _, winner := range winners {
		if winner.EventID == "" || !HandlesKind(winner.Kind) {
			continue
		}
		if eventSuppressed(winner.EventID, winner.CreatedAt, winner.Kind, winner.DTag, deleted) {
			continue
		}
		key := sourceKey(winner.Kind, winner.DTag)
		position, ok := index[key]
		if !ok {
			heads = append(heads, Head{
				SourceKind: winner.Kind, DTag: winner.DTag, EventID: winner.EventID, CreatedAt: winner.CreatedAt,
				DeclarationSource: SourceModern,
			})
			index[key] = len(heads) - 1
			notes = append(notes, sourceNote{kind: winner.Kind, dTag: winner.DTag, reason: Reason{Code: "projection_missing", Text: "Canonical replaceable state has a winner that the relay projection has not stored yet."}})
			continue
		}
		head := heads[position]
		if head.EventID == winner.EventID {
			continue
		}
		if eventSuppressed(head.EventID, head.CreatedAt, head.SourceKind, head.DTag, deleted) {
			heads[position] = Head{
				Pubkey: head.Pubkey, SourceKind: winner.Kind, DTag: winner.DTag,
				EventID: winner.EventID, CreatedAt: winner.CreatedAt,
				DeclarationSource: head.DeclarationSource,
			}
			notes = append(notes, sourceNote{kind: winner.Kind, dTag: winner.DTag, reason: Reason{Code: "projection_inconsistent", Text: "The stored projection is covered by a deletion. The canonical event remains authoritative and was used."}})
			continue
		}
		if nostr.Supersedes(winner.CreatedAt, winner.EventID, head.CreatedAt, head.EventID) {
			heads[position].EventID = winner.EventID
			heads[position].CreatedAt = winner.CreatedAt
			heads[position].ExplicitlyEmpty = false
			heads[position].ClientSideOnly = false
			heads[position].Truncated = false
			heads[position].InvalidEndpoints = 0
			notes = append(notes, sourceNote{kind: winner.Kind, dTag: winner.DTag, reason: Reason{Code: "projection_stale", Text: "The relay projection is older than the canonical replaceable winner. The canonical event was used."}})
		}
	}
	return heads, notes
}

// loadReferencedSources only resolves requested e tags by exact ID. An
// unrelated or purged target cannot establish a configuration coordinate.
func loadReferencedSources(ctx context.Context, pool dbQuery, pubkey string, ids []string) ([]canonicalWinner, error) {
	rows, err := pool.Query(ctx, `
		SELECT kind, CASE WHEN relay_intel_addressable(kind) THEN relay_intel_event_d_tag(id) ELSE '' END, id, created_at
		FROM events
		WHERE pubkey = $1 AND id = ANY($2::text[])
	`, pubkey, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []canonicalWinner
	for rows.Next() {
		var row canonicalWinner
		if err := rows.Scan(&row.Kind, &row.DTag, &row.EventID, &row.CreatedAt); err != nil {
			return nil, err
		}
		if HandlesKind(row.Kind) {
			out = append(out, row)
		}
	}
	return out, rows.Err()
}

// A deleted indexed winner can temporarily precede the repair worker. Read
// the same surviving local version the worker would select, applying request
// tombstones in addition to the durable deletion predicate. Ordinary reads
// use the canonical head without consulting retained version history.
func loadSurvivingSources(ctx context.Context, pool dbQuery, pubkey string, fallback map[string]canonicalWinner, deleted, extra deletionView) ([]canonicalWinner, error) {
	kinds := make([]int, 0, len(fallback))
	dTags := make([]string, 0, len(fallback))
	cutoffs := make([]int64, 0, len(fallback))
	anchors := make([]int64, 0, len(fallback))
	anchorIDs := make([]string, 0, len(fallback))
	for _, entry := range fallback {
		kinds = append(kinds, entry.Kind)
		dTags = append(dTags, entry.DTag)
		cutoffs = append(cutoffs, deleted.coordinateTime(entry.Kind, entry.DTag))
		anchors = append(anchors, entry.CreatedAt)
		anchorIDs = append(anchorIDs, entry.EventID)
	}
	excluded := make([]string, 0, len(extra.ByEvent))
	for id := range extra.ByEvent {
		excluded = append(excluded, id)
	}
	rows, err := pool.Query(ctx, `
		SELECT coords.kind, coords.d_tag, kept.id, kept.created_at
		FROM unnest($2::int[], $3::text[], $4::bigint[], $5::bigint[], $6::text[]) AS coords(kind, d_tag, cutoff, anchor_at, anchor_id)
		CROSS JOIN LATERAL (
			SELECT e.id, e.created_at
			FROM events e
			WHERE e.pubkey = $1 AND e.kind = coords.kind AND e.created_at > coords.cutoff
			  AND e.created_at <= coords.anchor_at
			  AND (e.created_at < coords.anchor_at OR e.id > coords.anchor_id)
			  AND (NOT relay_intel_addressable(e.kind) OR relay_intel_event_d_tag(e.id) = coords.d_tag)
			  AND NOT (e.id = ANY($7::text[]))
			  AND NOT relay_intel_deleted(e.pubkey, e.kind, coords.d_tag, e.id, e.created_at)
			ORDER BY e.created_at DESC, e.id ASC
			LIMIT 1
		) kept
	`, pubkey, kinds, dTags, cutoffs, anchors, anchorIDs, excluded)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []canonicalWinner
	for rows.Next() {
		var row canonicalWinner
		if err := rows.Scan(&row.Kind, &row.DTag, &row.EventID, &row.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func loadDeletions(ctx context.Context, pool dbQuery, pubkey string, ids []string) (deletionView, error) {
	view := deletionView{ByEvent: map[string]bool{}, EventTimes: map[string]int64{}, ByCoord: map[string]int64{}}
	rows, err := pool.Query(ctx, `
		SELECT kind, d_tag, max(created_at)
		FROM deletion_addresses
		WHERE pubkey = $1
		GROUP BY kind, d_tag
	`, pubkey)
	if err != nil {
		if SchemaMissing(err) {
			return view, nil
		}
		return view, err
	}
	defer rows.Close()
	for rows.Next() {
		var kind int
		var dTag string
		var created int64
		if err := rows.Scan(&kind, &dTag, &created); err != nil {
			return view, err
		}
		view.ByCoord[sourceKey(kind, dTag)] = created
	}
	if err := rows.Err(); err != nil {
		return view, err
	}
	rows.Close()
	if len(ids) == 0 {
		return view, nil
	}
	idRows, err := pool.Query(ctx, `
		SELECT target_event_id, max(created_at)
		FROM deletion_events
		WHERE deleter_pubkey = $1 AND target_event_id = ANY($2::text[])
		GROUP BY target_event_id
	`, pubkey, ids)
	if err != nil {
		if SchemaMissing(err) {
			return view, nil
		}
		return view, err
	}
	defer idRows.Close()
	for idRows.Next() {
		var id string
		var created int64
		if err := idRows.Scan(&id, &created); err != nil {
			return view, err
		}
		view.ByEvent[id] = true
		view.EventTimes[id] = created
	}
	return view, idRows.Err()
}

func applyAuthoritative(pubkey string, heads []Head, members []Membership, indexed map[string]json.RawMessage, client map[string]SourceEvent, deleted deletionView) (AccountConfig, map[string]resolvedSource, []sourceNote) {
	if indexed == nil {
		indexed = map[string]json.RawMessage{}
	}
	if deleted.ByEvent == nil {
		deleted.ByEvent = map[string]bool{}
	}
	if deleted.ByCoord == nil {
		deleted.ByCoord = map[string]int64{}
	}
	type coord struct {
		kind int
		dTag string
	}
	order := make([]coord, 0, len(heads)+len(client))
	seen := map[string]struct{}{}
	add := func(kind int, dTag string) {
		key := sourceKey(kind, dTag)
		if _, ok := seen[key]; ok {
			return
		}
		seen[key] = struct{}{}
		order = append(order, coord{kind: kind, dTag: dTag})
	}
	for _, head := range heads {
		add(head.SourceKind, head.DTag)
	}
	for _, item := range client {
		add(item.Kind, item.DTag)
	}

	resolved := map[string]resolvedSource{}
	var notes []sourceNote
	for _, item := range order {
		key := sourceKey(item.kind, item.dTag)
		var head Head
		has := false
		for _, candidate := range heads {
			if candidate.SourceKind == item.kind && candidate.DTag == item.dTag {
				head = candidate
				has = true
				break
			}
		}
		supplied, hasClient := client[key]
		indexedGone := has && eventSuppressed(head.EventID, head.CreatedAt, item.kind, item.dTag, deleted)
		clientGone := hasClient && eventSuppressed(supplied.ID, supplied.CreatedAt, supplied.Kind, supplied.DTag, deleted)
		useClient := false
		switch {
		case hasClient && !clientGone && (!has || indexedGone ||
			supplied.ID == head.EventID && supplied.CreatedAt == head.CreatedAt ||
			nostr.Supersedes(supplied.CreatedAt, supplied.ID, head.CreatedAt, head.EventID)):
			useClient = true
		case has && !indexedGone:
			useClient = false
		default:
			heads, members = dropCoordinate(heads, members, item.kind, item.dTag)
			resolved[key] = resolvedSource{Origin: "deleted", Kind: item.kind, DTag: item.dTag}
			notes = append(notes, sourceNote{kind: item.kind, dTag: item.dTag, reason: Reason{Code: "source_deleted", Text: "A deletion covers this list. The deleted event was not used as the current configuration."}})
			continue
		}
		if hasClient && !useClient && !clientGone && supplied.ID != head.EventID {
			notes = append(notes, sourceNote{kind: item.kind, dTag: item.dTag, reason: Reason{Code: "stale_source", Text: "A supplied event is older than the indexed event under NIP-01 ordering. The newer indexed event was used."}})
		}

		raw := indexed[head.EventID]
		origin := "indexed"
		eventID := head.EventID
		created := head.CreatedAt
		if useClient {
			raw = supplied.Raw
			origin = "client"
			eventID = supplied.ID
			created = supplied.CreatedAt
		}
		itemResolved := resolvedSource{
			Raw: raw, Origin: origin, EventID: eventID, CreatedAt: created,
			Kind: item.kind, DTag: item.dTag, Complete: len(raw) > 0 && has && !head.Truncated,
		}
		if len(raw) > 0 {
			input, err := eventInputFromRaw(raw, maxAuthoritativeEndpoints)
			var parsed Parsed
			var parseErr error
			validCoordinate := input.Kind == item.kind && strings.EqualFold(input.Pubkey, pubkey) &&
				input.EventID == eventID && input.CreatedAt == created &&
				(!AddressableKind(item.kind) || firstD(input.Tags) == item.dTag)
			if err == nil && validCoordinate {
				parsed, parseErr = Parse(input)
			}
			if err != nil || !validCoordinate || parseErr != nil || parsed.Unreadable {
				itemResolved.Complete = false
				itemResolved.State = "unreadable"
				heads, members = dropCoordinate(heads, members, item.kind, item.dTag)
				notes = append(notes, sourceNote{kind: item.kind, dTag: item.dTag, reason: Reason{Code: "source_unreadable", Text: "The authoritative event could not be parsed. No replacement was generated from it."}})
			} else if parsed.Clear {
				itemResolved.Complete = true
				itemResolved.State = "no_declaration"
				heads, members = dropCoordinate(heads, members, item.kind, item.dTag)
			} else {
				heads, members = replaceCoordinate(heads, members, parsed)
				itemResolved.Complete = !parsed.Head.Truncated
				itemResolved.EventID = parsed.Head.EventID
				itemResolved.CreatedAt = parsed.Head.CreatedAt
				if parsed.Head.Truncated {
					itemResolved.State = "incomplete"
					notes = append(notes, sourceNote{kind: item.kind, dTag: item.dTag, reason: Reason{Code: "source_too_large", Text: "This list is larger than the optimizer can represent. It was not silently truncated into a replacement."}})
				}
			}
		} else if has && head.Truncated {
			itemResolved.Complete = false
			itemResolved.State = "incomplete"
			notes = append(notes, sourceNote{kind: item.kind, dTag: item.dTag, reason: Reason{Code: "source_too_large", Text: "The complete signed event is required to recover a truncated projection."}})
		} else if !has {
			itemResolved.Origin = "missing"
			itemResolved.Complete = false
		} else {
			heads, members = dropCoordinate(heads, members, item.kind, item.dTag)
			itemResolved.Complete = false
			itemResolved.Origin = "indexed"
			itemResolved.State = "unreadable"
			notes = append(notes, sourceNote{kind: item.kind, dTag: item.dTag, reason: Reason{Code: "source_unreadable", Text: "The authoritative event could not be loaded. No replacement was generated from the stored projection."}})
		}
		resolved[key] = itemResolved
	}
	for key, created := range deleted.ByCoord {
		if _, ok := resolved[key]; ok {
			continue
		}
		kind, dTag, ok := splitSourceKey(key)
		if !ok || created < 0 {
			continue
		}
		if !AddressableKind(kind) {
			dTag = ""
			key = sourceKey(kind, dTag)
			if _, found := resolved[key]; found {
				continue
			}
		}
		resolved[key] = resolvedSource{Origin: "deleted", Kind: kind, DTag: dTag}
		notes = append(notes, sourceNote{kind: kind, dTag: dTag, reason: Reason{Code: "source_deleted", Text: "A deletion covers this list. The deleted event was not used as the current configuration."}})
	}
	return EffectiveConfig(pubkey, heads, members), resolved, notes
}

func splitSourceKey(key string) (int, string, bool) {
	kindText, dTag, ok := strings.Cut(key, "\x00")
	if !ok {
		return 0, "", false
	}
	kind, err := strconv.Atoi(kindText)
	if err != nil {
		return 0, "", false
	}
	return kind, dTag, true
}

func eventSuppressed(eventID string, created int64, kind int, dTag string, deleted deletionView) bool {
	if eventID != "" && deleted.ByEvent[eventID] {
		return true
	}
	ts := deleted.coordinateTime(kind, dTag)
	return ts > 0 && created <= ts
}

func (deleted deletionView) coordinateTime(kind int, dTag string) int64 {
	if AddressableKind(kind) {
		return deleted.ByCoord[sourceKey(kind, dTag)]
	}
	var latest int64
	for key, ts := range deleted.ByCoord {
		coordKind, _, ok := splitSourceKey(key)
		if ok && coordKind == kind {
			latest = max(latest, ts)
		}
	}
	return latest
}

func eventInputFromRaw(raw json.RawMessage, limit int) (EventInput, error) {
	var ev struct {
		ID        string     `json:"id"`
		Pubkey    string     `json:"pubkey"`
		CreatedAt int64      `json:"created_at"`
		Kind      int        `json:"kind"`
		Content   string     `json:"content"`
		Tags      [][]string `json:"tags"`
	}
	if err := json.Unmarshal(raw, &ev); err != nil {
		return EventInput{}, err
	}
	return EventInput{
		Pubkey: strings.ToLower(ev.Pubkey), EventID: ev.ID, Kind: ev.Kind,
		CreatedAt: ev.CreatedAt, Content: ev.Content, Tags: ev.Tags, EndpointLimit: limit,
	}, nil
}

func replaceCoordinate(heads []Head, members []Membership, parsed Parsed) ([]Head, []Membership) {
	heads, members = dropCoordinate(heads, members, parsed.Head.SourceKind, parsed.Head.DTag)
	heads = append(heads, parsed.Head)
	members = append(members, parsed.Members...)
	return heads, members
}

func dropCoordinate(heads []Head, members []Membership, kind int, dTag string) ([]Head, []Membership) {
	nextHeads := make([]Head, 0, len(heads))
	for _, head := range heads {
		if head.SourceKind == kind && head.DTag == dTag {
			continue
		}
		nextHeads = append(nextHeads, head)
	}
	nextMembers := make([]Membership, 0, len(members))
	for _, member := range members {
		if member.SourceKind == kind && member.DTag == dTag {
			continue
		}
		nextMembers = append(nextMembers, member)
	}
	return nextHeads, nextMembers
}

func foldSharedRoles(roles []string, account AccountConfig, constraints *Constraints) ([]string, []Reason) {
	seen := map[string]struct{}{}
	out := make([]string, 0, len(roles))
	hasKeyPackage := false
	for _, role := range roles {
		if role == RoleKeyPackage {
			hasKeyPackage = true
		}
		if _, ok := seen[role]; ok {
			continue
		}
		seen[role] = struct{}{}
		out = append(out, role)
	}
	if !hasKeyPackage || account.KeyPackageDiscovery != "nip65_outbox" {
		return out, nil
	}
	next := make([]string, 0, len(out)+1)
	for _, role := range out {
		if role == RoleKeyPackage {
			continue
		}
		next = append(next, role)
	}
	if _, ok := seen[RolePublicOutbox]; !ok {
		next = append(next, RolePublicOutbox)
	}
	notes := []Reason{{
		Code: "keypackage_follows_outbox",
		Text: "KeyPackage discovery uses the public outbox. This request optimized that shared kind 10002 list instead of emitting a separate kind 10051 list. A messaging client must publish a new KeyPackage after the outbox changes.",
	}}
	notes = append(notes, mergeKeyPackageConstraints(constraints)...)
	return next, notes
}

// mergeKeyPackageConstraints copies KeyPackage pins, exclusions, and counts
// onto the public outbox, which is the list a modern client actually publishes.
func mergeKeyPackageConstraints(c *Constraints) []Reason {
	if c == nil {
		return nil
	}
	kp, hasKeyPackage := c.ByRole[RoleKeyPackage]
	kMin, hasKeyMinimum := c.Min[RoleKeyPackage]
	kMax, hasKeyMaximum := c.Max[RoleKeyPackage]
	if !hasKeyPackage && !hasKeyMinimum && !hasKeyMaximum {
		return nil
	}
	if kp.Min == nil && hasKeyMinimum {
		kp.Min = &kMin
	}
	if kp.Max == nil && hasKeyMaximum {
		kp.Max = &kMax
	}
	ob := c.ByRole[RolePublicOutbox]
	if minCount, ok := c.Min[RolePublicOutbox]; ob.Min == nil && ok {
		ob.Min = &minCount
	}
	if maxCount, ok := c.Max[RolePublicOutbox]; ob.Max == nil && ok {
		ob.Max = &maxCount
	}
	var notes []Reason
	if pins := unionStrings(c.Pinned, derefStrings(ob.Pinned), derefStrings(kp.Pinned)); ob.Pinned != nil || kp.Pinned != nil {
		ob.Pinned = &pins
	}
	if excluded := unionStrings(derefStrings(ob.Excluded), derefStrings(kp.Excluded)); ob.Excluded != nil || kp.Excluded != nil {
		ob.Excluded = &excluded
	}
	switch {
	case kp.Max != nil && ob.Max != nil && *kp.Max != *ob.Max:
		smaller := *kp.Max
		if *ob.Max < smaller {
			smaller = *ob.Max
		}
		ob.Max = &smaller
	case kp.Max != nil && ob.Max == nil:
		value := *kp.Max
		ob.Max = &value
	}
	if kp.Min != nil && ob.Max != nil && *kp.Min > *ob.Max {
		notes = append(notes, Reason{Code: "shared_constraint_conflict", Text: "The KeyPackage minimum is larger than the shared outbox maximum. Both requirements cannot be met."})
	} else if kp.Min != nil && (ob.Min == nil || *kp.Min > *ob.Min) {
		value := *kp.Min
		ob.Min = &value
	}
	if kp.MinReliability != nil && (ob.MinReliability == nil || *kp.MinReliability > *ob.MinReliability) {
		value := *kp.MinReliability
		ob.MinReliability = &value
	}
	if preferred := unionStrings(derefStrings(ob.Preferred), derefStrings(kp.Preferred)); ob.Preferred != nil || kp.Preferred != nil {
		ob.Preferred = &preferred
	}
	if custom := unionStrings(derefStrings(ob.Custom), derefStrings(kp.Custom)); ob.Custom != nil || kp.Custom != nil {
		ob.Custom = &custom
	}
	if paid := unionStrings(derefStrings(ob.PaidAccess), derefStrings(kp.PaidAccess)); ob.PaidAccess != nil || kp.PaidAccess != nil {
		ob.PaidAccess = &paid
	}
	if kp.FreeOnly != nil && (ob.FreeOnly == nil || *kp.FreeOnly) {
		value := *kp.FreeOnly
		ob.FreeOnly = &value
	}
	if kp.Diversity != nil && (ob.Diversity == nil || *kp.Diversity < *ob.Diversity) {
		value := *kp.Diversity
		ob.Diversity = &value
	}
	if kp.RetainExisting != nil && (ob.RetainExisting == nil || *kp.RetainExisting) {
		value := *kp.RetainExisting
		ob.RetainExisting = &value
	}
	ob.AuthRead, notes = sharedAuthPolicy(ob.AuthRead, kp.AuthRead, "read", c.AuthRead, notes)
	ob.AuthWrite, notes = sharedAuthPolicy(ob.AuthWrite, kp.AuthWrite, "write", c.AuthWrite, notes)
	if c.ByRole == nil {
		c.ByRole = map[string]RoleConstraints{}
	}
	c.ByRole[RolePublicOutbox] = ob
	return notes
}

func sharedAuthPolicy(outbox, keyPackage, direction, global string, notes []Reason) (string, []Reason) {
	if outbox == "" {
		outbox = global
	}
	if keyPackage == "" {
		keyPackage = global
	}
	hardOutbox := outbox == "require" || outbox == "reject"
	hardKeyPackage := keyPackage == "require" || keyPackage == "reject"
	if hardOutbox && hardKeyPackage && outbox != keyPackage {
		notes = append(notes, Reason{Code: "shared_constraint_conflict", Text: "The public outbox and KeyPackage roles disagree about " + direction + " authentication."})
	}
	if !hardOutbox && (hardKeyPackage || outbox == "") {
		return keyPackage, notes
	}
	return outbox, notes
}

func derefStrings(value *[]string) []string {
	if value == nil {
		return nil
	}
	return *value
}

func unionStrings(groups ...[]string) []string {
	seen := map[string]struct{}{}
	var out []string
	for _, group := range groups {
		for _, item := range group {
			if _, ok := seen[item]; ok {
				continue
			}
			seen[item] = struct{}{}
			out = append(out, item)
		}
	}
	return out
}
