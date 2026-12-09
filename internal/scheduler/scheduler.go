package scheduler

import "sync"

type Item struct {
	TenantID string
	Key      string
	Value    any
}

type tenantQueue struct {
	weight int
	items  []Item
}

// Scheduler is a weighted round-robin scheduler over independent tenant
// queues. Each tenant gets weight consecutive service credits per cycle, while
// empty tenants are skipped. This is the fairness boundary: no global FIFO is
// used and a tenant's queue cannot own another tenant's slot.
type Scheduler struct {
	mu      sync.Mutex
	queues  map[string]*tenantQueue
	order   []string
	cursor  int
	credits map[string]int
}

// FairPicker keeps only the scheduling state, not the candidate queue. This
// is useful when candidates are read from a shared broker on every claim: the
// broker remains the source of truth, while the worker retains its weighted
// fair cursor across claims instead of restarting at the first tenant.
type FairPicker struct {
	mu      sync.Mutex
	weights map[string]int
	order   []string
	cursor  int
	credits map[string]int
}

func NewFairPicker() *FairPicker {
	return &FairPicker{
		weights: make(map[string]int),
		credits: make(map[string]int),
	}
}

// SetWeight registers or updates a tenant without resetting an existing
// quantum. Resetting on every Ready() snapshot would reintroduce starvation.
func (p *FairPicker) SetWeight(tenant string, weight int) {
	if weight < 1 {
		weight = 1
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if current, ok := p.weights[tenant]; ok {
		p.weights[tenant] = weight
		if current != weight && p.credits[tenant] > weight {
			p.credits[tenant] = weight
		}
		return
	}
	p.weights[tenant] = weight
	p.order = append(p.order, tenant)
	p.credits[tenant] = weight
}

// Pick returns one candidate using the persistent weighted round-robin
// cursor. Candidates are grouped only for this call, so stale candidates are
// never retained after another worker claims them.
func (p *FairPicker) Pick(items []Item) (Item, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(items) == 0 || len(p.order) == 0 {
		return Item{}, false
	}
	byTenant := make(map[string][]Item)
	for _, item := range items {
		byTenant[item.TenantID] = append(byTenant[item.TenantID], item)
	}
	choose := func() (Item, bool) {
		for checked := 0; checked < len(p.order); checked++ {
			if p.cursor >= len(p.order) {
				p.cursor = 0
			}
			tenant := p.order[p.cursor]
			queue := byTenant[tenant]
			if len(queue) > 0 && p.credits[tenant] > 0 {
				item := queue[0]
				byTenant[tenant] = queue[1:]
				p.credits[tenant]--
				if p.credits[tenant] == 0 {
					p.cursor = (p.cursor + 1) % len(p.order)
				}
				return item, true
			}
			p.cursor = (p.cursor + 1) % len(p.order)
		}
		return Item{}, false
	}
	if item, ok := choose(); ok {
		return item, true
	}
	// Every tenant with a candidate exhausted its quantum. Start a new cycle,
	// preserving the cursor so the first tenant cannot monopolize each refill.
	for tenant := range byTenant {
		p.credits[tenant] = p.weights[tenant]
	}
	return choose()
}

func New() *Scheduler {
	return &Scheduler{
		queues:  make(map[string]*tenantQueue),
		credits: make(map[string]int),
	}
}

func (s *Scheduler) SetWeight(tenant string, weight int) {
	if weight < 1 {
		weight = 1
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	q := s.ensure(tenant)
	q.weight = weight
	// A weight change starts the tenant with a full quantum. This also makes
	// configuring a newly created tenant deterministic before its first lease.
	s.credits[tenant] = weight
}

func (s *Scheduler) Enqueue(item Item) {
	s.mu.Lock()
	defer s.mu.Unlock()
	q := s.ensure(item.TenantID)
	q.items = append(q.items, item)
}

func (s *Scheduler) ensure(tenant string) *tenantQueue {
	if q := s.queues[tenant]; q != nil {
		return q
	}
	q := &tenantQueue{weight: 1}
	s.queues[tenant] = q
	s.order = append(s.order, tenant)
	s.credits[tenant] = q.weight
	return q
}

func (s *Scheduler) Next() (Item, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.order) == 0 {
		return Item{}, false
	}

	// Visit each tenant once per call. A cycle is replenished only when all
	// existing credits have been spent, preserving the configured ratio.
	for checked := 0; checked < len(s.order); checked++ {
		if s.cursor >= len(s.order) {
			s.cursor = 0
		}
		name := s.order[s.cursor]
		q := s.queues[name]
		if len(q.items) > 0 && s.credits[name] > 0 {
			item := q.items[0]
			q.items = q.items[1:]
			s.credits[name]--
			if s.credits[name] == 0 {
				s.cursor = (s.cursor + 1) % len(s.order)
			}
			return item, true
		}
		s.cursor = (s.cursor + 1) % len(s.order)
	}

	// All eligible queues either exhausted their credits or are empty. Start a
	// new weighted cycle and retry once, which also handles a single busy tenant.
	for _, name := range s.order {
		s.credits[name] = s.queues[name].weight
	}
	return s.NextUnlocked()
}

func (s *Scheduler) NextUnlocked() (Item, bool) {
	for checked := 0; checked < len(s.order); checked++ {
		if s.cursor >= len(s.order) {
			s.cursor = 0
		}
		name := s.order[s.cursor]
		q := s.queues[name]
		if len(q.items) > 0 && s.credits[name] > 0 {
			item := q.items[0]
			q.items = q.items[1:]
			s.credits[name]--
			if s.credits[name] == 0 {
				s.cursor = (s.cursor + 1) % len(s.order)
			}
			return item, true
		}
		s.cursor = (s.cursor + 1) % len(s.order)
	}
	return Item{}, false
}

func (s *Scheduler) Len(tenant string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if q := s.queues[tenant]; q != nil {
		return len(q.items)
	}
	return 0
}
