package breaker

import (
	"errors"
	"sync"
	"time"
)

var ErrOpen = errors.New("endpoint circuit breaker is open")

type State string

const (
	Closed   State = "closed"
	Open     State = "open"
	HalfOpen State = "half-open"
)

type Config struct {
	FailureThreshold int
	FailureWindow    time.Duration
	OpenFor          time.Duration
}

type Breaker struct {
	mu          sync.Mutex
	config      Config
	state       State
	failures    []time.Time
	openedAt    time.Time
	probeActive bool
}

func New(config Config) (*Breaker, error) {
	if config.FailureThreshold < 1 || config.FailureWindow <= 0 || config.OpenFor <= 0 {
		return nil, errors.New("invalid circuit breaker configuration")
	}
	return &Breaker{config: config, state: Closed}, nil
}

// Allow is endpoint-local. Once the cooldown has elapsed, exactly one caller
// is permitted to make the half-open probe.
func (b *Breaker) Allow(now time.Time) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case Closed:
		return nil
	case Open:
		if now.Before(b.openedAt.Add(b.config.OpenFor)) {
			return ErrOpen
		}
		b.state = HalfOpen
		b.probeActive = true
		return nil
	case HalfOpen:
		if b.probeActive {
			return ErrOpen
		}
		b.probeActive = true
		return nil
	default:
		return ErrOpen
	}
}

func (b *Breaker) Success(_ time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.state = Closed
	b.probeActive = false
	b.failures = nil
}

func (b *Breaker) Failure(now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == HalfOpen {
		b.state = Open
		b.openedAt = now
		b.probeActive = false
		return
	}
	if b.state == Open {
		return
	}
	cutoff := now.Add(-b.config.FailureWindow)
	kept := b.failures[:0]
	for _, failure := range b.failures {
		if !failure.Before(cutoff) {
			kept = append(kept, failure)
		}
	}
	b.failures = append(kept, now)
	if len(b.failures) >= b.config.FailureThreshold {
		b.state = Open
		b.openedAt = now
		b.probeActive = false
	}
}

func (b *Breaker) State(now time.Time) State {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == Open && !now.Before(b.openedAt.Add(b.config.OpenFor)) {
		return HalfOpen
	}
	return b.state
}
