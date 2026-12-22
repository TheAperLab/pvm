package dnslearn

import (
	"testing"
	"time"
)

// The configurable learn_ttl cap has a hard ceiling (MaxLearnTTL, 24h):
// without it an operator could pin learned IPs indefinitely and keep
// revoked endpoints reachable (CubeSandbox e22c54e8's 86400s bound).
func TestSetLearnTTLClampsToMax(t *testing.T) {
	l := &Learner{maxTTL: DefaultLearnTTL}
	l.SetLearnTTL(48 * time.Hour)
	if got := l.LearnTTL(); got != MaxLearnTTL {
		t.Fatalf("LearnTTL after 48h set = %v, want clamped %v", got, MaxLearnTTL)
	}
	l.SetLearnTTL(time.Hour)
	if got := l.LearnTTL(); got != time.Hour {
		t.Fatalf("LearnTTL after 1h set = %v, want %v", got, time.Hour)
	}
}
