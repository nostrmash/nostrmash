package relayurl

import (
	"net/netip"
	"testing"
)

func TestPublicAddressPolicy(t *testing.T) {
	for _, value := range []string{"127.0.0.1", "::ffff:10.0.0.1", "169.254.169.254", "100.64.0.10", "192.0.2.1", "::1", "fe80::a", "64:ff9b::a00:1", "2001:db8::1"} {
		if publicIP(netip.MustParseAddr(value)) {
			t.Errorf("unexpectedly allowed non-public address %s", value)
		}
	}
	for _, value := range []string{"1.1.1.1", "2606:4700:4700::1111"} {
		if !publicIP(netip.MustParseAddr(value)) {
			t.Errorf("unexpectedly blocked public address %s", value)
		}
	}
}
