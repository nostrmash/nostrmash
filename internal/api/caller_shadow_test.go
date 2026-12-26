package api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"testing"
	"time"
)

func TestCallerShadowAuthenticatedProxyBoundary(t *testing.T) {
	proof := strings.Repeat("x", 32)
	shadow := NewCallerShadow("127.0.0.1", proof)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		source, address := shadow.attributedCaller(r)
		_, _ = io.WriteString(w, source+"/"+address.String())
	}))
	defer backend.Close()
	url, err := url.Parse(backend.URL)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, source, address, want string
	}{
		{"ordinary edge IPv4", "cloudflare", "192.0.2.1", "cloudflare/192.0.2.1"},
		{"same-zone verified Web", "web", "2001:db8::1", "web/2001:db8::1"},
		{"cross-zone verified Web", "web", "192.0.2.2", "web/192.0.2.2"},
		{"cross-zone shared egress", "cross_zone_shared", "", "cross_zone_shared/invalid IP"},
		{"missing connecting address", "cloudflare", "", "missing_address/invalid IP"},
		{"direct IPv4-mapped IPv6", "direct", "::ffff:192.0.2.3", "direct/192.0.2.3"},
		{"SmartFlow verified egress", "smartflow", "2001:db8::6", "smartflow/2001:db8::6"},
		{"shared Worker IP is no visitor", "web", "2a06:98c0:3600::103", "invalid_attestation/invalid IP"},
	} {
		t.Run(test.name, func(t *testing.T) {
			proxy := &httputil.ReverseProxy{Rewrite: func(r *httputil.ProxyRequest) {
				r.SetURL(url)
				r.Out.Header.Del(ingressProofHeader)
				r.Out.Header.Del(ingressSourceHeader)
				r.Out.Header.Del(ingressAddressHeader)
				// The fixture supplies the results of upstream verification.
				r.Out.Header.Set(ingressProofHeader, proof)
				r.Out.Header.Set(ingressSourceHeader, test.source)
				if test.address != "" {
					r.Out.Header.Set(ingressAddressHeader, test.address)
				}
			}}
			req := httptest.NewRequest(http.MethodGet, "/api/v1/events/example", nil)
			req.Header.Set("CF-Connecting-IP", "2a06:98c0:3600::103")
			req.Header.Set("CF-Worker", "nostrmash.com")
			req.Header.Set("X-Forwarded-For", "192.0.2.50")
			req.Header.Set(ingressProofHeader, "unverified")
			req.Header.Set(ingressSourceHeader, "smartflow")
			req.Header.Set(ingressAddressHeader, "192.0.2.51")
			rec := httptest.NewRecorder()
			proxy.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK || rec.Body.String() != test.want {
				t.Fatalf("status=%d attribution=%q, want %q", rec.Code, rec.Body.String(), test.want)
			}
		})
	}
}

func TestCallerShadowRequiresProofAndPreservesLegacyDecisions(t *testing.T) {
	proof := strings.Repeat("x", 32)
	shadow := NewCallerShadow("192.0.2.10", proof)
	options := HTTPRateLimitOptions{DefaultRPM: 60, DefaultBurst: 1, CallerShadow: shadow}
	upstream := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	limited := WithHTTPRateLimit(options, upstream)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/events/example", nil)
	req.RemoteAddr = "192.0.2.11:1234"
	req.Header.Set(ingressProofHeader, proof)
	req.Header.Set(ingressSourceHeader, "web")
	req.Header.Set(ingressAddressHeader, "192.0.2.44")
	if source, _ := shadow.attributedCaller(req); source != "unverified" {
		t.Fatalf("untrusted peer was attributed: %s", source)
	}
	req.RemoteAddr = "192.0.2.10:1234"
	req.Header.Add(ingressProofHeader, proof)
	if source, _ := shadow.attributedCaller(req); source != "unverified" {
		t.Fatalf("duplicate proof was accepted: %s", source)
	}
	req.Header.Set(ingressProofHeader, proof)
	for _, test := range []struct {
		address string
		code    int
	}{
		{"192.0.2.44", http.StatusNoContent},
		{"192.0.2.45", http.StatusTooManyRequests},
	} {
		req.Header.Set(ingressAddressHeader, test.address)
		rec := httptest.NewRecorder()
		limited.ServeHTTP(rec, req)
		if rec.Code != test.code {
			t.Fatalf("shadow changed enforcement: %d want %d", rec.Code, test.code)
		}
		if rec.Code == http.StatusTooManyRequests && rec.Header().Get("Retry-After") != "1" {
			t.Fatal("shadow changed the retry contract")
		}
	}
	now := time.Now()
	shadow.limiter.maxKeys = 1
	_, tracked := shadow.limiter.check("another-bucket", 60, 1, now)
	if tracked {
		t.Fatal("shadow exceeded its bucket bound")
	}
}
