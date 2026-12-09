package ordering

import (
	"errors"
	"sort"
	"sync"
	"time"
)

var (
	ErrKeyInFlight = errors.New("partition key already has an in-flight event")
	ErrEmptyKey    = errors.New("partition key is empty")
	ErrOutOfOrder  = errors.New("event sequence is not the next sequence")
)

type Item struct {
	Key      string
	Sequence int64
	ID       string
	Value    any
}

type stream struct {
	items       []Item
	inFlight    bool
	blockedTill time.Time
}

// Queue is an in-memory model of the per-endpoint ordering gate. It is used by
// tests and local development; durable leasing belongs in the storage adapter.
// A key can have one claimed head, while other keys remain claimable.
type Queue struct {
	mu      sync.Mutex
	streams map[string]*stream
}

func NewQueue() *Queue { return &Queue{streams: make(map[string]*stream)} }

func (q *Queue) Enqueue(item Item) error {
	if item.Key == "" {
		return ErrEmptyKey
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	s := q.streams[item.Key]
	if s == nil {
		s = &stream{}
		q.streams[item.Key] = s
	}
	if len(s.items) > 0 && item.Sequence != s.items[len(s.items)-1].Sequence+1 {
		return ErrOutOfOrder
	}
	s.items = append(s.items, item)
	return nil
}

// Ready returns one claimable head per key. It does not mark items in-flight;
// callers use Claim to make the lease explicit.
func (q *Queue) Ready(now time.Time) []Item {
	q.mu.Lock()
	defer q.mu.Unlock()
	result := make([]Item, 0, len(q.streams))
	for key, s := range q.streams {
		if !s.inFlight && len(s.items) > 0 && !now.Before(s.blockedTill) {
			result = append(result, s.items[0])
		}
		_ = key
	}
	sort.Slice(result, func(i, j int) bool {
		if result[i].Key == result[j].Key {
			return result[i].Sequence < result[j].Sequence
		}
		return result[i].Key < result[j].Key
	})
	return result
}

func (q *Queue) Claim(key string, sequence int64, now time.Time) (Item, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	s := q.streams[key]
	if s == nil || len(s.items) == 0 || now.Before(s.blockedTill) {
		return Item{}, ErrOutOfOrder
	}
	if s.inFlight {
		return Item{}, ErrKeyInFlight
	}
	if s.items[0].Sequence != sequence {
		return Item{}, ErrOutOfOrder
	}
	s.inFlight = true
	return s.items[0], nil
}

func (q *Queue) Complete(key string, sequence int64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	s := q.streams[key]
	if s == nil || !s.inFlight || len(s.items) == 0 || s.items[0].Sequence != sequence {
		return ErrOutOfOrder
	}
	s.items = s.items[1:]
	s.inFlight = false
	s.blockedTill = time.Time{}
	if len(s.items) == 0 {
		delete(q.streams, key)
	}
	return nil
}

func (q *Queue) Block(key string, until time.Time) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	s := q.streams[key]
	if s == nil || !s.inFlight {
		return ErrOutOfOrder
	}
	s.inFlight = false
	s.blockedTill = until
	return nil
}

func (q *Queue) Len(key string) int {
	q.mu.Lock()
	defer q.mu.Unlock()
	if s := q.streams[key]; s != nil {
		return len(s.items)
	}
	return 0
}
