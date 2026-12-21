package query

import (
	"context"
	"testing"
	"time"

	"github.com/nostrmash/nostrmash/internal/readmodel"
)

type workloadReadingProfilePersister chan readmodel.AdmissionWorkload

func (p workloadReadingProfilePersister) PersistFallbackProfile(ctx context.Context, _ readmodel.ObservedProfile) error {
	p <- readmodel.AdmissionWorkloadFrom(ctx)
	return nil
}

func TestProfilePersistencePreservesPrimaryAndEnrichmentWorkload(t *testing.T) {
	for _, tc := range []struct {
		surface readmodel.FallbackSurface
		want    readmodel.AdmissionWorkload
	}{
		{readmodel.FallbackProfileByPubkey, readmodel.AdmissionPrimaryProfile},
		{readmodel.FallbackProfileSummary, readmodel.AdmissionPrimaryProfile},
		{readmodel.FallbackProfileBatch, readmodel.AdmissionOtherProfile},
		{readmodel.FallbackNoteEnrichment, readmodel.AdmissionOtherProfile},
	} {
		persisted := make(workloadReadingProfilePersister, 1)
		ctx := readmodel.WithFallbackSurface(t.Context(), tc.surface)
		profileService{persister: persisted}.persistFallbackProfile(ctx, readmodel.ObservedProfile{})
		select {
		case got := <-persisted:
			if got != tc.want {
				t.Fatalf("%s persistence got workload %q, want %q", tc.surface, got, tc.want)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s persistence did not start", tc.surface)
		}
	}
}
