package storage

import (
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/example/aptos-event-delivery/internal/breaker"
	"github.com/example/aptos-event-delivery/internal/delivery"
	"github.com/example/aptos-event-delivery/internal/ratelimit"
)

var (
	ErrNotReady      = errors.New("delivery is not ready to claim")
	ErrLeaseMismatch = errors.New("delivery lease is missing or fenced")
	ErrEmptyReplay   = errors.New("no matching DLQ entries")
)

type Candidate struct {
	Delivery    delivery.Delivery
	Endpoint    delivery.Endpoint
	AvailableAt time.Time
}

type TenantState struct {
	Ready     int64
	Blocked   int64
	OldestAge time.Duration
}

type Lease struct {
	Candidate Candidate
	Token     string
	ExpiresAt time.Time
}

type record struct {
	candidate  Candidate
	available  time.Time
	attempt    int
	lastError  string
	leaseToken string
	expiresAt  time.Time
}

type stream struct {
	items    []*record
	dlq      []*record
	paused   bool
	endpoint delivery.Endpoint
	key      string
	tenant   string
}

// MemoryStore is a concurrency-safe reference implementation of the durable
// source contract. It models the transaction boundaries used by the future
// PostgreSQL adapter: claim, ack, retry, ordered suffix-to-DLQ, and replay.
// Events remain in process memory and are not a production durability promise.
type MemoryStore struct {
	mu          sync.Mutex
	streams     map[string]*stream
	knownIDs    map[string]struct{}
	rateLimiter *ratelimit.Limiter
	breakers    map[string]*breaker.Breaker
}

func NewMemoryStore() *MemoryStore {
	limiter, _ := ratelimit.New(ratelimit.Config{RatePerSecond: 1000, Burst: 100})
	return &MemoryStore{
		streams:     make(map[string]*stream),
		knownIDs:    make(map[string]struct{}),
		rateLimiter: limiter,
		breakers:    make(map[string]*breaker.Breaker),
	}
}

func streamID(endpointID, tenantID, partitionKey string) string {
	return endpointID + "\x00" + tenantID + "\x00" + partitionKey
}

func normalizeEndpoint(endpoint delivery.Endpoint) delivery.Endpoint {
	if endpoint.RatePerSecond <= 0 {
		endpoint.RatePerSecond = 100
	}
	if endpoint.Burst < 1 {
		endpoint.Burst = 20
	}
	return endpoint
}

// EnqueueFanout creates one deterministic delivery per subscribed endpoint.
// Calling it again with the same event ID is idempotent.
func (s *MemoryStore) EnqueueFanout(event delivery.Event, endpoints []delivery.Endpoint) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.knownIDs[event.ID]; exists {
		return nil
	}
	normalizedEndpoints := make([]delivery.Endpoint, len(endpoints))
	for i, endpoint := range endpoints {
		endpoint = normalizeEndpoint(endpoint)
		normalizedEndpoints[i] = endpoint
		if err := s.rateLimiter.SetEndpointConfig(endpoint.ID, ratelimit.Config{
			RatePerSecond: endpoint.RatePerSecond,
			Burst:         endpoint.Burst,
		}); err != nil {
			return err
		}
		id := streamID(endpoint.ID, event.TenantID, event.PartitionKey)
		if st := s.streams[id]; st != nil && len(st.items) > 0 {
			last := st.items[len(st.items)-1].candidate.Delivery.Sequence
			if event.Sequence != last+1 {
				return errors.New("event sequence is not contiguous for endpoint stream")
			}
		}
	}
	s.knownIDs[event.ID] = struct{}{}
	for _, endpoint := range normalizedEndpoints {
		id := streamID(endpoint.ID, event.TenantID, event.PartitionKey)
		st := s.streams[id]
		if st == nil {
			st = &stream{endpoint: endpoint, key: event.PartitionKey, tenant: event.TenantID}
			s.streams[id] = st
		}
		st.items = append(st.items, &record{candidate: Candidate{
			Endpoint: endpoint,
			Delivery: delivery.Delivery{
				ID: event.ID + ":" + endpoint.ID, EventID: event.ID,
				TenantID: event.TenantID, EndpointID: endpoint.ID,
				PartitionKey: event.PartitionKey, Sequence: event.Sequence,
				Type: event.Type, Payload: append([]byte(nil), event.Payload...),
				CreatedAt: event.AcceptedAt,
			},
		}, available: event.AcceptedAt})
	}
	return nil
}

// AllowEndpoint is shared by every worker using this store. It models the
// durable SQL bucket and prevents multiple in-process workers from multiplying
// an endpoint's configured request budget.
func (s *MemoryStore) AllowEndpoint(endpointID string, now time.Time) (time.Duration, bool, error) {
	wait, allowed := s.rateLimiter.Allow(endpointID, now)
	return wait, allowed, nil
}

func (s *MemoryStore) sharedBreaker(endpointID string, config breaker.Config) (*breaker.Breaker, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing := s.breakers[endpointID]; existing != nil {
		return existing, nil
	}
	created, err := breaker.New(config)
	if err != nil {
		return nil, err
	}
	s.breakers[endpointID] = created
	return created, nil
}

// The memory source shares breaker state across workers using the same store,
// matching the durable SQL implementation's endpoint-scoped state machine.
func (s *MemoryStore) AllowEndpointCircuit(endpointID, owner string, now time.Time, config breaker.Config) (breaker.State, error) {
	_ = owner
	endpointBreaker, err := s.sharedBreaker(endpointID, config)
	if err != nil {
		return breaker.Closed, err
	}
	err = endpointBreaker.Allow(now)
	return endpointBreaker.State(now), err
}

func (s *MemoryStore) SuccessEndpointCircuit(endpointID, owner string, now time.Time) (breaker.State, error) {
	_ = owner
	endpointBreaker, err := s.sharedBreaker(endpointID, breaker.Config{FailureThreshold: 1, FailureWindow: time.Second, OpenFor: time.Second})
	if err != nil {
		return breaker.Closed, err
	}
	endpointBreaker.Success(now)
	return endpointBreaker.State(now), nil
}

func (s *MemoryStore) FailureEndpointCircuit(endpointID, owner string, now time.Time, config breaker.Config) (breaker.State, error) {
	_ = owner
	endpointBreaker, err := s.sharedBreaker(endpointID, config)
	if err != nil {
		return breaker.Closed, err
	}
	endpointBreaker.Failure(now)
	return endpointBreaker.State(now), nil
}

func (s *MemoryStore) Ready(now time.Time) ([]Candidate, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]Candidate, 0, len(s.streams))
	for _, stream := range s.streams {
		if stream.paused || len(stream.items) == 0 {
			continue
		}
		record := stream.items[0]
		if record.leaseToken != "" && now.Before(record.expiresAt) {
			continue
		}
		if !now.Before(record.available) {
			candidate := record.candidate
			candidate.AvailableAt = record.available
			result = append(result, candidate)
		}
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Delivery.TenantID != result[j].Delivery.TenantID {
			return result[i].Delivery.TenantID < result[j].Delivery.TenantID
		}
		if result[i].Delivery.EndpointID != result[j].Delivery.EndpointID {
			return result[i].Delivery.EndpointID < result[j].Delivery.EndpointID
		}
		return result[i].Delivery.PartitionKey < result[j].Delivery.PartitionKey
	})
	return result, nil
}

func (s *MemoryStore) TenantState(now time.Time) map[string]TenantState {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make(map[string]TenantState)
	for _, stream := range s.streams {
		state := result[stream.tenant]
		if stream.paused || len(stream.dlq) > 0 {
			state.Blocked++
		}
		if !stream.paused && len(stream.items) > 0 && !now.Before(stream.items[0].available) {
			state.Ready++
		}
		for _, record := range stream.items {
			if age := now.Sub(record.candidate.Delivery.CreatedAt); age > state.OldestAge {
				state.OldestAge = age
			}
		}
		result[stream.tenant] = state
	}
	return result
}

func (s *MemoryStore) Claim(candidate Candidate, token string, now time.Time, leaseDuration time.Duration) (Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stream := s.streams[streamID(candidate.Endpoint.ID, candidate.Delivery.TenantID, candidate.Delivery.PartitionKey)]
	if stream == nil || stream.paused || len(stream.items) == 0 {
		return Lease{}, ErrNotReady
	}
	record := stream.items[0]
	if record.candidate.Delivery.ID != candidate.Delivery.ID || (record.leaseToken != "" && now.Before(record.expiresAt)) || now.Before(record.available) {
		return Lease{}, ErrNotReady
	}
	record.leaseToken = token
	record.expiresAt = now.Add(leaseDuration)
	return Lease{Candidate: record.candidate, Token: token, ExpiresAt: record.expiresAt}, nil
}

// MarkAttempt is deliberately separate from Claim: rate limiting and an open
// circuit do not count as partner attempts and therefore cannot prematurely
// exhaust the DLQ threshold.
func (s *MemoryStore) MarkAttempt(lease Lease) (Lease, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, err := s.findLeaseLocked(lease)
	if err != nil {
		return Lease{}, err
	}
	record.attempt++
	record.candidate.Delivery.Attempt = record.attempt
	lease.Candidate = record.candidate
	return lease, nil
}

func (s *MemoryStore) Renew(lease Lease, now time.Time, leaseDuration time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, err := s.findLeaseLocked(lease)
	if err != nil {
		return err
	}
	record.expiresAt = now.Add(leaseDuration)
	return nil
}

func (s *MemoryStore) Ack(lease Lease) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	stream, record, err := s.findLeaseStreamLocked(lease)
	if err != nil {
		return err
	}
	if stream.items[0] != record {
		return ErrLeaseMismatch
	}
	stream.items = stream.items[1:]
	return nil
}

func (s *MemoryStore) Retry(lease Lease, next time.Time, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, err := s.findLeaseLocked(lease)
	if err != nil {
		return err
	}
	record.available = next
	record.lastError = reason
	record.leaseToken = ""
	record.expiresAt = time.Time{}
	return nil
}

// MoveToDLQ moves the failed head and every later event for that exact
// endpoint/key into one ordered suffix. New arrivals remain paused until replay.
func (s *MemoryStore) MoveToDLQ(lease Lease, reason string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	stream, record, err := s.findLeaseStreamLocked(lease)
	if err != nil {
		return err
	}
	index := -1
	for i, candidate := range stream.items {
		if candidate == record {
			index = i
			break
		}
	}
	if index < 0 {
		return ErrLeaseMismatch
	}
	for _, moved := range stream.items[index:] {
		moved.lastError = reason
		moved.leaseToken = ""
		moved.expiresAt = time.Time{}
		stream.dlq = append(stream.dlq, moved)
	}
	stream.items = stream.items[:index]
	stream.paused = true
	return nil
}

func (s *MemoryStore) Replay(endpointID, tenantID, partitionKey string) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stream := s.streams[streamID(endpointID, tenantID, partitionKey)]
	if stream == nil || len(stream.dlq) == 0 {
		return 0, ErrEmptyReplay
	}
	stream.items = append(stream.items, stream.dlq...)
	sort.SliceStable(stream.items, func(i, j int) bool {
		return stream.items[i].candidate.Delivery.Sequence < stream.items[j].candidate.Delivery.Sequence
	})
	for _, record := range stream.items {
		record.available = time.Now().UTC()
		record.attempt = 0
		record.candidate.Delivery.Attempt = 0
		record.lastError = ""
		record.leaseToken = ""
		record.expiresAt = time.Time{}
	}
	count := len(stream.dlq)
	stream.dlq = nil
	stream.paused = false
	return count, nil
}

func (s *MemoryStore) DLQLength(endpointID, tenantID, partitionKey string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	stream := s.streams[streamID(endpointID, tenantID, partitionKey)]
	if stream == nil {
		return 0
	}
	return len(stream.dlq)
}

func (s *MemoryStore) Release(lease Lease, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	record, err := s.findLeaseLocked(lease)
	if err != nil {
		return err
	}
	record.leaseToken = ""
	record.expiresAt = time.Time{}
	record.available = now
	return nil
}

func (s *MemoryStore) findLeaseLocked(lease Lease) (*record, error) {
	_, record, err := s.findLeaseStreamLocked(lease)
	return record, err
}

func (s *MemoryStore) findLeaseStreamLocked(lease Lease) (*stream, *record, error) {
	stream := s.streams[streamID(lease.Candidate.Endpoint.ID, lease.Candidate.Delivery.TenantID, lease.Candidate.Delivery.PartitionKey)]
	if stream == nil || len(stream.items) == 0 {
		return nil, nil, ErrLeaseMismatch
	}
	record := stream.items[0]
	if record.candidate.Delivery.ID != lease.Candidate.Delivery.ID || record.leaseToken != lease.Token {
		return nil, nil, ErrLeaseMismatch
	}
	return stream, record, nil
}
