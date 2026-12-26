package api

import (
	"crypto/subtle"
	"hash/maphash"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"time"

	"github.com/nostrmash/nostrmash/internal/metrics"
)

const (
	ingressProofHeader     = "X-NostrMash-Ingress-Proof"
	ingressSourceHeader    = "X-NostrMash-Verified-Source"
	ingressAddressHeader   = "X-NostrMash-Verified-Address"
	callerShadowMaxBuckets = 4096
)

// CallerShadow observes the existing HTTP policy against a candidate key.
// The immediate trusted proxy must strip and replace all three headers after
// verifying upstream identity. It sends its proof only on the private hop.
type CallerShadow struct {
	peer    netip.Addr
	proof   string
	seed    maphash.Seed
	limiter *rateLimiter
}

func NewCallerShadow(proxyIP, proof string) *CallerShadow {
	peer, err := netip.ParseAddr(proxyIP)
	if err != nil || peer.Zone() != "" || len(proof) < 32 {
		return nil
	}
	limiter := newRateLimiter(HTTPRateLimitOptions{})
	limiter.maxKeys = callerShadowMaxBuckets
	limiter.shadowCohort = "verified"
	return &CallerShadow{peer: peer.Unmap(), proof: proof, seed: maphash.MakeSeed(), limiter: limiter}
}

func (s *CallerShadow) attributedCaller(r *http.Request) (source string, address netip.Addr) {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return "unverified", netip.Addr{}
	}
	peer, err := netip.ParseAddr(host)
	if err != nil || peer.Unmap() != s.peer {
		return "unverified", netip.Addr{}
	}
	proof := r.Header.Values(ingressProofHeader)
	if len(proof) != 1 || subtle.ConstantTimeCompare([]byte(proof[0]), []byte(s.proof)) != 1 {
		return "unverified", netip.Addr{}
	}
	sources := r.Header.Values(ingressSourceHeader)
	if len(sources) != 1 {
		return "invalid_attestation", netip.Addr{}
	}
	source = sources[0]
	switch source {
	case "direct", "cloudflare", "web", "smartflow", "verified_crawler":
	case "cross_zone_shared":
		return source, netip.Addr{}
	default:
		return "invalid_attestation", netip.Addr{}
	}
	values := r.Header.Values(ingressAddressHeader)
	if len(values) != 1 {
		return "missing_address", netip.Addr{}
	}
	address, err = netip.ParseAddr(values[0])
	if err != nil || address.Zone() != "" || address.IsUnspecified() || address.IsMulticast() ||
		isCloudflareWorkersSubrequest(address.String()) {
		return "invalid_attestation", netip.Addr{}
	}
	return source, address.Unmap()
}

func (s *CallerShadow) observe(r *http.Request, plan rateLimitPlan, now time.Time, legacyAllowed bool) {
	source, address := s.attributedCaller(r)
	verdict := "untracked"
	if address.IsValid() {
		// Ephemeral in-memory bucket keys. No addresses or bucket identities
		// leave this process through telemetry.
		hash := maphash.String(s.seed, address.String()+":"+plan.bucket)
		allowed, tracked := s.limiter.check(strconv.FormatUint(hash, 16), plan.rpm, plan.burst, now)
		switch {
		case !tracked:
			verdict = "capacity"
		case !allowed:
			verdict = "would_limit"
		default:
			verdict = "allow"
		}
	}
	legacy := "allow"
	if !legacyAllowed {
		legacy = "limited"
	}
	metrics.IncHTTPCallerShadow(source, legacy, verdict)
}
