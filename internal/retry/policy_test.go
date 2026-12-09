package retry

import (
	"math/rand"
	"testing"
	"time"
)

func TestRetryAfterTakesPrecedence(t *testing.T) {
	now := time.Unix(100, 0)
	next := Next(now, 1, Policy{Base: time.Second, Max: time.Minute}, 30*time.Second, rand.New(rand.NewSource(1)))
	if !next.Equal(now.Add(30 * time.Second)) {
		t.Fatalf("next retry = %s", next)
	}
}

func TestBackoffIsCappedAndJittered(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for i := 1; i < 20; i++ {
		delay := (Policy{Base: time.Second, Max: 8 * time.Second}).Delay(i, rng)
		if delay < 0 || delay > 8*time.Second {
			t.Fatalf("attempt %d delay = %s", i, delay)
		}
	}
}
