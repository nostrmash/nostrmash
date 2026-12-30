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
	AdmissionDeferredNote   AdmissionWorkload = "deferred_note"
	AdmissionOtherNote      AdmissionWorkload = "other_note"
)

// ErrAuthorVisibilityUnavailable means optional relay additions could not
// be verified. Preserve the local page without another relay attempt.
var ErrAuthorVisibilityUnavailable = errors.New("author note visibility unavailable")

// ErrBridgePolicyUnavailable means the active writer did not confirm how to
// handle a proxied note. Never treat this as a completed negative.
var ErrBridgePolicyUnavailable = errors.New("note bridge policy unavailable")

// ErrLookupTrustExcluded identifies a verified receipt rejected by current trust policy.
var ErrLookupTrustExcluded = errors.New("relay receipt excluded by current canonical trust policy")

// LookupWriteError identifies a failure after a usable relay response.
// Stage and Reason come from the bounded guarded admission classifications.
type LookupWriteError struct {
	Err    error
	Stage  string
	Reason string
}

func (e *LookupWriteError) Error() string { return e.Err.Error() }
func (e *LookupWriteError) Unwrap() error { return e.Err }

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
