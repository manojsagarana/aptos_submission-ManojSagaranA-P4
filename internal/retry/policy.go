package retry

import (
	"math"
	"math/rand"
	"time"
)

type Policy struct {
	Base time.Duration
	Max  time.Duration
}

// Delay returns full-jitter exponential backoff. The random source is injected
// so tests can be deterministic and workers do not share global RNG state.
func (p Policy) Delay(attempt int, random *rand.Rand) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	if p.Base <= 0 {
		p.Base = time.Second
	}
	if p.Max <= 0 {
		p.Max = 5 * time.Minute
	}
	exponent := math.Pow(2, float64(attempt-1))
	capDelay := time.Duration(float64(p.Base) * exponent)
	if capDelay > p.Max || capDelay < 0 {
		capDelay = p.Max
	}
	if random == nil {
		random = rand.New(rand.NewSource(time.Now().UnixNano()))
	}
	if capDelay <= 1 {
		return capDelay
	}
	return time.Duration(random.Int63n(int64(capDelay) + 1))
}

func Next(now time.Time, attempt int, policy Policy, retryAfter time.Duration, random *rand.Rand) time.Time {
	delay := policy.Delay(attempt, random)
	if retryAfter > delay {
		delay = retryAfter
	}
	return now.Add(delay)
}
