package appapi

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/nostrmash/nostrmash/internal/hydration"
	"github.com/nostrmash/nostrmash/internal/readmodel"
	"github.com/nostrmash/nostrmash/internal/store"
)

type bridgeVisibility struct{ retryNoteReader }

func (v bridgeVisibility) GuardedNoteVisible(ctx context.Context, id, author string, created int64) (bool, error) {
	a, err := v.GuardedNoteReadThrough(ctx, []store.GuardedNoteSource{{ID: id, Pubkey: author, CreatedAt: created}})
	return a[id], err
}

func TestBridgedNoteRequiresPolicyBeforeReadThrough(t *testing.T) {
	proxy := [][]string{{"proxy", "external"}}
	protected := [][]string{{"proxy", "", "activitypub"}, {"-"}}
	withheld := readmodel.ErrEventWithheld
	unavailable := readmodel.ErrBridgePolicyUnavailable
	for _, surface := range []readmodel.FallbackSurface{readmodel.FallbackNoteSummary, readmodel.FallbackEventByID} {
		for _, tc := range []struct {
			name                string
			tags                [][]string
			policy              error
			omitReceipt, hidden bool
			want                error
			probes, writes      int
		}{
			{"native", nil, unavailable, false, false, nil, 0, 1},
			{"empty marker", [][]string{{"proxy", ""}}, withheld, false, false, nil, 0, 1},
			{"excluded", proxy, withheld, false, false, withheld, 1, 0},
			{"unattributed", proxy, withheld, true, false, withheld, 1, 0},
			{"protected", protected, withheld, false, false, withheld, 1, 0},
			{"no decision", proxy, unavailable, false, false, unavailable, 1, 0},
			{"protected without decision", protected, unavailable, true, false, unavailable, 1, 0},
			{"disabled", proxy, nil, false, false, nil, 1, 1},
			{"disabled protected", protected, nil, false, false, nil, 1, 0},
			{"deleted", proxy, nil, false, true, withheld, 1, 0},
			{"expired", [][]string{{"proxy", "external"}, {"expiration", "1"}}, nil, false, false, withheld, 1, 0},
		} {
			t.Run(string(surface)+"/"+tc.name, func(t *testing.T) {
				ctx := readmodel.WithDirectLookup(t.Context(), surface, "unspecified")
				probes, writes := 0, 0
				note := store.GuardedNoteSource{ID: "example"}
				reader := bridgeVisibility{retryNoteReader{noteVisibilityCheck: func(context.Context, []store.GuardedNoteSource) (map[string]bool, error) {
					return map[string]bool{note.ID: !tc.hidden}, nil
				}}}
				r := &noteRecovery{ctx: ctx, evidence: newNoteLookupEvidence(nil), reader: reader,
					checkBridge: func(context.Context) error { probes++; return tc.policy },
					write: func(c context.Context, _ string, _ []readmodel.RelayEventObservation) (hydration.NoteAdmission, error) {
						writes++
						if readmodel.AdmissionWorkloadFrom(c) != readmodel.AdmissionPrimaryNote {
							t.Fatal("wrong workload")
						}
						return hydration.NoteAdmission{Present: true}, nil
					}}
				raw, err := json.Marshal(map[string]any{"id": note.ID, "kind": 1, "tags": tc.tags})
				if err != nil {
					t.Fatal(err)
				}
				obs := readmodel.ObservedEvent{RawJSON: raw}
				if !tc.omitReceipt {
					obs.RelayObservations = []readmodel.RelayEventObservation{{RawJSON: raw}}
				}
				var body json.RawMessage
				if surface == readmodel.FallbackNoteSummary {
					body, err = r.admitPrimary(ctx, note, tc.tags, obs)
				} else {
					body, err = r.admitGuardedEvent(ctx, reader, note, tc.tags, obs)
				}
				if !errors.Is(err, tc.want) || writes != tc.writes || probes != tc.probes {
					t.Fatalf("err %v, writes %d, probes %d", err, writes, probes)
				}
				if (tc.want != nil && len(body) > 0) || (tc.want == nil && string(body) != string(raw)) {
					t.Fatal("unexpected response body")
				}
			})
		}
	}
}
