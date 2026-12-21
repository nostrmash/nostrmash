package readmodel

import (
	"context"
	"errors"
)

// AdmissionWorkload identifies a bounded class of work on the guarded writer.
type AdmissionWorkload string

const (
	AdmissionPrimaryNote    AdmissionWorkload = "primary_note"
	AdmissionPrimaryProfile AdmissionWorkload = "primary_profile"
	AdmissionProfileRefresh AdmissionWorkload = "profile_refresh"
	AdmissionOtherProfile   AdmissionWorkload = "other_profile"
	AdmissionDeferredNote   AdmissionWorkload = "deferred_note"
	AdmissionOtherNote      AdmissionWorkload = "other_note"
)

// ErrDeferredAdmissionPressure means deferred work yielded a shared resource
// before entering the canonical transaction.
var ErrDeferredAdmissionPressure = errors.New("shared writer busy with primary or continuous work")

// ErrLookupTrustExcluded means a verified receipt does not satisfy current
// admission trust rules. Its caller must still check its own visibility policy.
var ErrLookupTrustExcluded = errors.New("relay receipt excluded by current canonical trust policy")

type admissionWorkloadKey struct{}

func WithAdmissionWorkload(ctx context.Context, workload AdmissionWorkload) context.Context {
	return context.WithValue(ctx, admissionWorkloadKey{}, workload)
}

func AdmissionWorkloadFrom(ctx context.Context) AdmissionWorkload {
	workload, _ := ctx.Value(admissionWorkloadKey{}).(AdmissionWorkload)
	return workload
}

type admissionInsertionObserverKey struct{}

// WithAdmissionInsertionObserver reports a committed insertion to the socket handler.
func WithAdmissionInsertionObserver(ctx context.Context, observe func()) context.Context {
	return context.WithValue(ctx, admissionInsertionObserverKey{}, observe)
}

func ObserveAdmissionInsertion(ctx context.Context) {
	if observe, ok := ctx.Value(admissionInsertionObserverKey{}).(func()); ok {
		observe()
	}
}
