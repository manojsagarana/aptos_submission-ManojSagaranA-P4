package ratelimit

import (
	"errors"
	"math"
	"sync"
	"time"
)

var ErrInvalidRate = errors.New("rate must be positive and burst must be at least one")

type Config struct {
	RatePerSecond float64
	Burst         int
}

type bucket struct {
	tokens float64
	last   time.Time
}

// Limiter is endpoint-scoped. A blocked endpoint does not consume or delay
// capacity belonging to another endpoint, including one owned by the same
// tenant.
type Limiter struct {
	mu      sync.Mutex
	config  Config
	configs map[string]Config
	buckets map[string]*bucket
}

func New(config Config) (*Limiter, error) {
	if config.RatePerSecond <= 0 || config.Burst < 1 {
		return nil, ErrInvalidRate
	}
	return &Limiter{config: config, configs: make(map[string]Config), buckets: make(map[string]*bucket)}, nil
}

func (l *Limiter) SetEndpointConfig(endpointID string, config Config) error {
	if config.RatePerSecond <= 0 || config.Burst < 1 {
		return ErrInvalidRate
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.configs[endpointID] = config
	if b := l.buckets[endpointID]; b != nil {
		b.tokens = math.Min(float64(config.Burst), b.tokens)
	}
	return nil
}

// Allow consumes one token. If no token is available, wait is the earliest
// duration after which the endpoint may be tried; no token is consumed.
func (l *Limiter) Allow(endpointID string, now time.Time) (wait time.Duration, allowed bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.buckets[endpointID]
	config := l.config
	if endpointConfig, exists := l.configs[endpointID]; exists {
		config = endpointConfig
	}
	if b == nil {
		b = &bucket{tokens: float64(config.Burst), last: now}
		l.buckets[endpointID] = b
	}
	if now.Before(b.last) {
		now = b.last
	}
	b.tokens = math.Min(float64(config.Burst), b.tokens+now.Sub(b.last).Seconds()*config.RatePerSecond)
	b.last = now
	if b.tokens >= 1 {
		b.tokens--
		return 0, true
	}
	seconds := (1 - b.tokens) / config.RatePerSecond
	return time.Duration(math.Ceil(seconds * float64(time.Second))), false
}
