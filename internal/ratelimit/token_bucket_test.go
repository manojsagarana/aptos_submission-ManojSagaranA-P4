package ratelimit

import (
	"testing"
	"time"
)

func TestLimiterIsEndpointScoped(t *testing.T) {
	limiter, err := New(Config{RatePerSecond: 1, Burst: 1})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	if _, ok := limiter.Allow("endpoint-a", now); !ok {
		t.Fatal("first request should use the burst token")
	}
	if wait, ok := limiter.Allow("endpoint-a", now); ok || wait <= 0 {
		t.Fatalf("second request = wait %s, allowed %v", wait, ok)
	}
	if _, ok := limiter.Allow("endpoint-b", now); !ok {
		t.Fatal("endpoint b should not inherit endpoint a throttling")
	}
}

func TestLimiterRefills(t *testing.T) {
	limiter, _ := New(Config{RatePerSecond: 2, Burst: 1})
	now := time.Unix(100, 0)
	_, _ = limiter.Allow("endpoint-a", now)
	if _, ok := limiter.Allow("endpoint-a", now.Add(500*time.Millisecond)); !ok {
		t.Fatal("bucket should refill after half a second at 2 req/s")
	}
}
