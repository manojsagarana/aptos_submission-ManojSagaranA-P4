package breaker

import (
	"testing"
	"time"
)

func TestBreakerOpensAndAllowsOneProbe(t *testing.T) {
	b, err := New(Config{FailureThreshold: 5, FailureWindow: 10 * time.Second, OpenFor: 30 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	for i := 0; i < 5; i++ {
		b.Failure(now.Add(time.Duration(i) * time.Second))
	}
	if b.State(now.Add(5*time.Second)) != Open {
		t.Fatalf("state = %s, want open", b.State(now))
	}
	if err := b.Allow(now.Add(20 * time.Second)); err != ErrOpen {
		t.Fatalf("early request error = %v", err)
	}
	probeAt := now.Add(35 * time.Second)
	if err := b.Allow(probeAt); err != nil {
		t.Fatal(err)
	}
	if err := b.Allow(probeAt); err != ErrOpen {
		t.Fatalf("second half-open request error = %v", err)
	}
	b.Success(probeAt)
	if b.State(probeAt) != Closed {
		t.Fatalf("state after successful probe = %s", b.State(probeAt))
	}
}

func TestBreakerFailureWindowExpires(t *testing.T) {
	b, _ := New(Config{FailureThreshold: 2, FailureWindow: 10 * time.Second, OpenFor: time.Second})
	now := time.Unix(100, 0)
	b.Failure(now)
	b.Failure(now.Add(11 * time.Second))
	if b.State(now.Add(11*time.Second)) != Closed {
		t.Fatal("old failure should not count in the new window")
	}
}
