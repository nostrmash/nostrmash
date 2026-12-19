package relay

import "testing"

func TestUnexpectedSubscriptionPayloadsStillReachHandler(t *testing.T) {
	primary := &subscriptionEvidence{name: "primary", kinds: []int{1}}
	census := &subscriptionEvidence{name: "census", kinds: []int{9001}}
	unknown := &subscriptionEvidence{name: "unknown"}
	for _, tc := range []struct {
		frame string
		kind  int
		want  string
	}{
		{`["EVENT","sub",{"kind":1}]`, 1, ""},
		{`["EVENT","sub",{"kind":9001}]`, 9001, "unexpected_primary_kind"},
		{`["EVENT","sub-census",{"kind":9001}]`, 9001, ""},
		{`["EVENT","sub-census",{"kind":1}]`, 1, "unexpected_census_kind"},
		{`["EVENT","unknown",{"kind":1}]`, 1, "unexpected_subscription"},
	} {
		m, ok := decodeRelayMessage([]byte(tc.frame), "sub", 0, primary, census, unknown)
		if !ok || len(m.Payload) == 0 {
			t.Fatalf("frame was not delivered: %s", tc.frame)
		}
		if got := SubscriptionMismatch(m.withSubscriptionEvidence(t.Context()), tc.kind); got != tc.want {
			t.Fatalf("frame %s mismatch=%q, want %q", tc.frame, got, tc.want)
		}
	}
}

func TestPrimaryLiveReceiptRequiresDeclaredKindAfterEOSE(t *testing.T) {
	stored := &subscriptionEvidence{name: "primary", kinds: []int{1}}
	live := &subscriptionEvidence{name: "primary", kinds: []int{1}, afterEOSE: true}
	census := &subscriptionEvidence{name: "census", kinds: []int{1}, afterEOSE: true}
	tests := []struct {
		evidence *subscriptionEvidence
		kind     int
		want     bool
	}{
		{nil, 1, false},
		{stored, 1, false},
		{live, 1, true},
		{live, 3, false},
		{census, 1, false},
	}
	for _, test := range tests {
		message := Message{subscription: test.evidence}
		if got := PrimaryLiveReceipt(message.withSubscriptionEvidence(t.Context()), test.kind); got != test.want {
			t.Errorf("evidence %+v, kind %d: got %t, want %t", test.evidence, test.kind, got, test.want)
		}
	}
}
