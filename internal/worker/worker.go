package worker

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/example/aptos-event-delivery/internal/breaker"
	"github.com/example/aptos-event-delivery/internal/delivery"
	"github.com/example/aptos-event-delivery/internal/observability"
	"github.com/example/aptos-event-delivery/internal/ratelimit"
	"github.com/example/aptos-event-delivery/internal/retry"
	"github.com/example/aptos-event-delivery/internal/scheduler"
	"github.com/example/aptos-event-delivery/internal/signing"
	"github.com/example/aptos-event-delivery/internal/storage"
)

var ErrMissingDependency = errors.New("worker requires a source, transport, and signer")

type Source interface {
	Ready(now time.Time) ([]storage.Candidate, error)
	Claim(candidate storage.Candidate, token string, now time.Time, leaseDuration time.Duration) (storage.Lease, error)
	MarkAttempt(lease storage.Lease) (storage.Lease, error)
	Renew(lease storage.Lease, now time.Time, leaseDuration time.Duration) error
	Ack(lease storage.Lease) error
	Retry(lease storage.Lease, next time.Time, reason string) error
	MoveToDLQ(lease storage.Lease, reason string) error
	Release(lease storage.Lease, now time.Time) error
}

type TenantStateSource interface {
	TenantState(now time.Time) map[string]storage.TenantState
}

// EndpointLimiter is implemented by durable sources that can coordinate an
// endpoint's token bucket across worker replicas. The in-memory source uses
// the same contract for multiple workers sharing one process.
type EndpointLimiter interface {
	AllowEndpoint(endpointID string, now time.Time) (time.Duration, bool, error)
}

// EndpointCircuit coordinates endpoint breaker state across workers. Sources
// that do not implement it use the worker-local breaker as a safe fallback.
type EndpointCircuit interface {
	AllowEndpointCircuit(endpointID, owner string, now time.Time, config breaker.Config) (breaker.State, error)
	SuccessEndpointCircuit(endpointID, owner string, now time.Time) (breaker.State, error)
	FailureEndpointCircuit(endpointID, owner string, now time.Time, config breaker.Config) (breaker.State, error)
}

type Config struct {
	ID            string
	Concurrency   int
	MaxAttempts   int
	LeaseDuration time.Duration
	PollInterval  time.Duration
	Retry         retry.Policy
	RateLimit     ratelimit.Config
	Circuit       breaker.Config
	TenantWeights map[string]int
}

type Worker struct {
	source    Source
	transport delivery.Transport
	signer    *signing.Signer
	config    Config
	limiter   *ratelimit.Limiter
	metrics   *observability.Metrics
	fair      *scheduler.FairPicker

	mu        sync.Mutex
	breakers  map[string]*breaker.Breaker
	random    *rand.Rand
	draining  atomic.Bool
	active    atomic.Int64
	sequence  atomic.Uint64
	waitGroup sync.WaitGroup
}

func New(source Source, transport delivery.Transport, signer *signing.Signer, config Config, metrics *observability.Metrics) (*Worker, error) {
	if source == nil || transport == nil || signer == nil {
		return nil, ErrMissingDependency
	}
	if config.ID == "" {
		config.ID = "worker"
	}
	if config.Concurrency < 1 {
		config.Concurrency = 1
	}
	if config.MaxAttempts < 1 {
		config.MaxAttempts = 8
	}
	if config.LeaseDuration <= 0 {
		config.LeaseDuration = 60 * time.Second
	}
	if config.PollInterval <= 0 {
		config.PollInterval = 20 * time.Millisecond
	}
	if config.Retry.Base <= 0 {
		config.Retry.Base = time.Second
	}
	if config.Retry.Max <= 0 {
		config.Retry.Max = 5 * time.Minute
	}
	if config.RateLimit.RatePerSecond <= 0 || config.RateLimit.Burst < 1 {
		config.RateLimit = ratelimit.Config{RatePerSecond: 1000, Burst: 100}
	}
	if config.Circuit.FailureThreshold < 1 || config.Circuit.FailureWindow <= 0 || config.Circuit.OpenFor <= 0 {
		config.Circuit = breaker.Config{FailureThreshold: 5, FailureWindow: 10 * time.Second, OpenFor: 30 * time.Second}
	}
	limiter, err := ratelimit.New(config.RateLimit)
	if err != nil {
		return nil, err
	}
	if metrics == nil {
		metrics = observability.NewMetrics()
	}
	return &Worker{
		source: source, transport: transport, signer: signer, config: config,
		limiter: limiter, metrics: metrics, breakers: make(map[string]*breaker.Breaker),
		fair:   scheduler.NewFairPicker(),
		random: rand.New(rand.NewSource(time.Now().UnixNano())),
	}, nil
}

func (w *Worker) Metrics() *observability.Metrics { return w.metrics }
func (w *Worker) Ready() bool                     { return !w.draining.Load() }
func (w *Worker) Stop()                           { w.draining.Store(true) }

func (w *Worker) breaker(endpointID string) *breaker.Breaker {
	w.mu.Lock()
	defer w.mu.Unlock()
	result := w.breakers[endpointID]
	if result == nil {
		result, _ = breaker.New(w.config.Circuit)
		w.breakers[endpointID] = result
	}
	return result
}

func (w *Worker) nextToken() string {
	return fmt.Sprintf("%s-%d", w.config.ID, w.sequence.Add(1))
}

func (w *Worker) schedule(now time.Time, attempt int, retryAfter time.Duration) time.Time {
	w.mu.Lock()
	defer w.mu.Unlock()
	return retry.Next(now, attempt, w.config.Retry, retryAfter, w.random)
}

func (w *Worker) allowEndpoint(endpointID string, now time.Time) (time.Duration, bool, error) {
	if limiter, ok := w.source.(EndpointLimiter); ok {
		return limiter.AllowEndpoint(endpointID, now)
	}
	wait, allowed := w.limiter.Allow(endpointID, now)
	return wait, allowed, nil
}

func (w *Worker) pickCandidate(candidates []storage.Candidate) (storage.Candidate, bool) {
	items := make([]scheduler.Item, 0, len(candidates))
	for _, candidate := range candidates {
		weight := w.config.TenantWeights[candidate.Delivery.TenantID]
		if weight < 1 {
			weight = 1
		}
		w.fair.SetWeight(candidate.Delivery.TenantID, weight)
		items = append(items, scheduler.Item{TenantID: candidate.Delivery.TenantID, Key: candidate.Delivery.PartitionKey + "\x00" + candidate.Endpoint.ID, Value: candidate})
	}
	item, ok := w.fair.Pick(items)
	if !ok {
		return storage.Candidate{}, false
	}
	candidate, ok := item.Value.(storage.Candidate)
	return candidate, ok
}

func (w *Worker) claimNext(now time.Time) (storage.Lease, bool, error) {
	w.metrics.ResetTenantQueueState()
	candidates, err := w.source.Ready(now)
	if err != nil {
		return storage.Lease{}, false, err
	}
	if len(candidates) == 0 {
		return storage.Lease{}, false, nil
	}
	readyByTenant := make(map[string]int64)
	oldestByTenant := make(map[string]time.Duration)
	for _, candidate := range candidates {
		readyByTenant[candidate.Delivery.TenantID]++
		if !candidate.AvailableAt.IsZero() {
			if wait := now.Sub(candidate.AvailableAt); wait >= 0 {
				w.metrics.SchedulerWait(candidate.Delivery.TenantID, wait)
			}
		}
		if age := now.Sub(candidate.Delivery.CreatedAt); age > oldestByTenant[candidate.Delivery.TenantID] {
			oldestByTenant[candidate.Delivery.TenantID] = age
		}
	}
	for tenant, count := range readyByTenant {
		w.metrics.SetTenantReady(tenant, count)
		w.metrics.SetTenantOldestAge(tenant, oldestByTenant[tenant])
	}
	if stateSource, ok := w.source.(TenantStateSource); ok {
		for tenant, state := range stateSource.TenantState(now) {
			w.metrics.SetTenantReady(tenant, state.Ready)
			w.metrics.SetTenantBlocked(tenant, state.Blocked)
			w.metrics.SetTenantOldestAge(tenant, state.OldestAge)
		}
	}
	remaining := append([]storage.Candidate(nil), candidates...)
	for len(remaining) > 0 {
		candidate, ok := w.pickCandidate(remaining)
		if !ok {
			break
		}
		for i := range remaining {
			if remaining[i].Delivery.ID == candidate.Delivery.ID {
				remaining = append(remaining[:i], remaining[i+1:]...)
				break
			}
		}
		lease, err := w.source.Claim(candidate, w.nextToken(), now, w.config.LeaseDuration)
		if err == nil {
			return lease, true, nil
		}
	}
	return storage.Lease{}, false, nil
}

// DeliverOne performs one fair claim and its complete state transition. It is
// useful for deterministic tests and for small embedded deployments.
func (w *Worker) DeliverOne(ctx context.Context, now time.Time) (bool, error) {
	lease, ok, err := w.claimNext(now)
	if err != nil || !ok {
		return ok, err
	}
	return true, w.deliverLease(ctx, lease, now)
}

func (w *Worker) deliverLease(ctx context.Context, lease storage.Lease, now time.Time) error {
	tenant := lease.Candidate.Delivery.TenantID
	endpointID := lease.Candidate.Delivery.EndpointID
	if ctx.Err() != nil {
		return w.source.Release(lease, now)
	}
	stopRenew := w.renewLease(ctx, lease)
	defer stopRenew()
	if lease.Candidate.Endpoint.RatePerSecond > 0 && lease.Candidate.Endpoint.Burst > 0 {
		_ = w.limiter.SetEndpointConfig(endpointID, ratelimit.Config{RatePerSecond: lease.Candidate.Endpoint.RatePerSecond, Burst: lease.Candidate.Endpoint.Burst})
	}
	wait, allowed, limiterErr := w.allowEndpoint(endpointID, now)
	if limiterErr != nil {
		w.metrics.Retried(tenant)
		return w.source.Retry(lease, now.Add(time.Second), "endpoint rate-limit state unavailable: "+limiterErr.Error())
	}
	if !allowed {
		w.metrics.RateLimited()
		w.metrics.Retried(tenant)
		return w.source.Retry(lease, now.Add(wait), "endpoint token bucket")
	}
	var endpointBreaker *breaker.Breaker
	var endpointCircuit EndpointCircuit
	var circuitState breaker.State
	var circuitErr error
	if shared, ok := w.source.(EndpointCircuit); ok {
		endpointCircuit = shared
		circuitState, circuitErr = shared.AllowEndpointCircuit(endpointID, lease.Token, now, w.config.Circuit)
	} else {
		endpointBreaker = w.breaker(endpointID)
		circuitState = endpointBreaker.State(now)
		circuitErr = endpointBreaker.Allow(now)
		circuitState = endpointBreaker.State(now)
	}
	if circuitErr != nil {
		w.metrics.SetEndpointBreaker(endpointID, string(circuitState))
		w.metrics.Retried(tenant)
		if errors.Is(circuitErr, breaker.ErrOpen) {
			w.metrics.BreakerOpened()
			return w.source.Retry(lease, now.Add(w.config.Circuit.OpenFor), "endpoint circuit open")
		}
		return w.source.Retry(lease, now.Add(time.Second), "endpoint circuit state unavailable: "+circuitErr.Error())
	}
	w.metrics.SetEndpointBreaker(endpointID, string(circuitState))
	lease, err := w.source.MarkAttempt(lease)
	if err != nil {
		return err
	}
	w.metrics.Attempt(tenant)
	defer w.metrics.Finished(tenant)

	message, err := lease.Candidate.Delivery.CanonicalMessage()
	if err != nil {
		return w.failOrRetry(lease, now, 0, 0, err, endpointBreaker)
	}
	attemptStarted := time.Now()
	response, transportErr := w.transport.Deliver(ctx, lease.Candidate.Endpoint, lease.Candidate.Delivery, map[string]string{
		"X-Signature": w.signer.Header(message),
	})
	w.metrics.EndpointResult(endpointID, response.StatusCode, time.Since(attemptStarted))
	if ctx.Err() != nil {
		return w.source.Release(lease, now)
	}
	if transportErr == nil && response.StatusCode >= 200 && response.StatusCode <= 299 {
		if endpointCircuit != nil {
			circuitState, _ = endpointCircuit.SuccessEndpointCircuit(endpointID, lease.Token, now)
		} else {
			endpointBreaker.Success(now)
			circuitState = endpointBreaker.State(now)
		}
		w.metrics.SetEndpointBreaker(endpointID, string(circuitState))
		if err := w.source.Ack(lease); err != nil {
			return err
		}
		w.metrics.DeliveredAt(tenant, lease.Candidate.Delivery.CreatedAt, time.Now().UTC())
		return nil
	}
	if response.StatusCode == 429 {
		w.metrics.Response429()
	}
	if transportErr != nil || response.StatusCode >= 500 {
		previous := circuitState
		if endpointCircuit != nil {
			circuitState, _ = endpointCircuit.FailureEndpointCircuit(endpointID, lease.Token, now, w.config.Circuit)
		} else {
			endpointBreaker.Failure(now)
			circuitState = endpointBreaker.State(now)
		}
		if previous != breaker.Open && circuitState == breaker.Open {
			w.metrics.BreakerOpened()
		}
	}
	w.metrics.SetEndpointBreaker(endpointID, string(circuitState))
	return w.failOrRetry(lease, now, response.StatusCode, response.RetryAfter, transportErr, endpointBreaker)
}

func (w *Worker) renewLease(ctx context.Context, lease storage.Lease) func() {
	interval := w.config.LeaseDuration / 3
	if interval < time.Second {
		interval = time.Second
	}
	stop := make(chan struct{})
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-stop:
				return
			case now := <-ticker.C:
				_ = w.source.Renew(lease, now.UTC(), w.config.LeaseDuration)
			}
		}
	}()
	return func() { close(stop) }
}

func (w *Worker) failOrRetry(lease storage.Lease, now time.Time, status int, retryAfter time.Duration, transportErr error, _ *breaker.Breaker) error {
	reason := "partner rejected delivery"
	if transportErr != nil {
		reason = transportErr.Error()
	} else if status != 0 {
		reason = fmt.Sprintf("partner returned HTTP %d", status)
	}
	attempt := lease.Candidate.Delivery.Attempt
	if attempt >= w.config.MaxAttempts {
		if err := w.source.MoveToDLQ(lease, reason); err != nil {
			return err
		}
		w.metrics.DeadLettered(lease.Candidate.Delivery.TenantID)
		return nil
	}
	next := w.schedule(now, attempt, retryAfter)
	if err := w.source.Retry(lease, next, reason); err != nil {
		return err
	}
	w.metrics.Retried(lease.Candidate.Delivery.TenantID)
	return nil
}

// Run stops claiming immediately after Stop is called, lets all claimed calls
// finish, and exits only after their acknowledgements/retries are persisted.
// If ctx is cancelled, in-flight leases are released for another worker.
func (w *Worker) Run(ctx context.Context) error {
	ticker := time.NewTicker(w.config.PollInterval)
	defer ticker.Stop()
	for {
		if ctx.Err() != nil {
			w.Stop()
		}
		if !w.draining.Load() {
			for w.active.Load() < int64(w.config.Concurrency) {
				lease, ok, err := w.claimNext(time.Now().UTC())
				if err != nil {
					return err
				}
				if !ok {
					break
				}
				w.active.Add(1)
				w.waitGroup.Add(1)
				go func(lease storage.Lease) {
					defer w.active.Add(-1)
					defer w.waitGroup.Done()
					_ = w.deliverLease(ctx, lease, time.Now().UTC())
				}(lease)
			}
		}
		if w.draining.Load() && w.active.Load() == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
}

func (w *Worker) Wait() { w.waitGroup.Wait() }
