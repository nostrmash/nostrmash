package readmodel

import "context"

// AdmissionWorkload identifies a bounded class of work on the guarded writer.
type AdmissionWorkload string

const (
	AdmissionPrimaryNote    AdmissionWorkload = "primary_note"
	AdmissionPrimaryProfile AdmissionWorkload = "primary_profile"
	AdmissionProfileRefresh AdmissionWorkload = "profile_refresh"
	AdmissionDeferredNote   AdmissionWorkload = "deferred_note"
	AdmissionOtherNote      AdmissionWorkload = "other_note"
)

type admissionWorkloadKey struct{}

func WithAdmissionWorkload(ctx context.Context, workload AdmissionWorkload) context.Context {
	return context.WithValue(ctx, admissionWorkloadKey{}, workload)
}

func AdmissionWorkloadFrom(ctx context.Context) AdmissionWorkload {
	workload, _ := ctx.Value(admissionWorkloadKey{}).(AdmissionWorkload)
	return workload
}
