package ingest

import (
	"errors"
	"sync"
	"time"

	"github.com/example/aptos-event-delivery/internal/delivery"
)

var ErrInvalidEvent = errors.New("tenant_id, partition_key, type, and payload are required")

type Store struct {
	mu          sync.Mutex
	sequence    map[string]int64
	events      []delivery.Event
	idempotency map[string]delivery.Event
}

func NewStore() *Store {
	return &Store{sequence: make(map[string]int64), idempotency: make(map[string]delivery.Event)}
}

func (s *Store) Append(tenant, key, eventType string, payload []byte, id string) (delivery.Event, error) {
	return s.AppendWithIdempotency(tenant, key, eventType, payload, id, "")
}

func (s *Store) AppendWithIdempotency(tenant, key, eventType string, payload []byte, id, idempotencyKey string) (delivery.Event, error) {
	if tenant == "" || key == "" || eventType == "" || len(payload) == 0 {
		return delivery.Event{}, ErrInvalidEvent
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if idempotencyKey != "" {
		lookup := tenant + "\x00" + idempotencyKey
		if event, exists := s.idempotency[lookup]; exists {
			return event, nil
		}
	}
	stream := tenant + "\x00" + key
	s.sequence[stream]++
	event := delivery.Event{
		ID: id, TenantID: tenant, PartitionKey: key, Sequence: s.sequence[stream],
		Type: eventType, Payload: append([]byte(nil), payload...), AcceptedAt: time.Now().UTC(),
	}
	s.events = append(s.events, event)
	if idempotencyKey != "" {
		s.idempotency[tenant+"\x00"+idempotencyKey] = event
	}
	return event, nil
}

func (s *Store) Len() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.events)
}
