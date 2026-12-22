package dnslearn

import (
	"testing"
	"time"
)

// The configurable learn_ttl cap has a hard ceiling (MaxLearnTTL, 24h):
// without it an operator could pin learned IPs indefinitely and keep
// revoked endpoints reachable (CubeSandbox e22c54e8's 86400s bound).
func TestSetLearnTTLClampsToMax(t *testing.T) {
	t.Setenv("PVM_DNS_UPSTREAMS", "")
	for _, tc := range []struct {
		name      string
		ttl, want time.Duration
	}{
		{"above maximum", 48 * time.Hour, MaxLearnTTL},
		{"within maximum", time.Hour, time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, err := New(Config{TaskID: "ttl-check", LearnTTL: tc.ttl})
			if err != nil {
				t.Fatal(err)
			}
			if got := l.LearnTTL(); got != tc.want {
				t.Fatalf("initial LearnTTL = %v, want %v", got, tc.want)
			}
			l.SetLearnTTL(tc.ttl)
			if got := l.LearnTTL(); got != tc.want {
				t.Fatalf("updated LearnTTL = %v, want %v", got, tc.want)
			}
		})
	}
}
